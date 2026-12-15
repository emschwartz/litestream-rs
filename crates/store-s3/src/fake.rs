//! An in-memory S3 that answers the nine request shapes the store builds.
//!
//! It reproduces what the MinIO spike measured (docs/spikes.md): a body that is
//! not the SHA-256 its `x-amz-content-sha256` names is 400 XAmzContentSHA256Mismatch, a
//! wrong Content-MD5 is 400 BadDigest and a malformed one 400 InvalidDigest; any
//! range on a zero-byte object, or one starting at or past the end, is 416
//! InvalidRange, while a range that straddles the end is clipped to a 206; a
//! listing url-encodes its keys; of two multipart uploads to one key the last
//! one completed survives; a quiet DeleteObjects of a missing key reports
//! nothing. A multipart upload's non-final parts under 5 MiB are refused
//! (EntityTooSmall), as S3 does.
//!
//! `If-None-Match: *` on a PUT or a CompleteMultipartUpload is honoured as
//! the MinIO and Tigris spikes measured: a taken key answers 412
//! `PreconditionFailed`, changes nothing, and leaves a refused upload open.
//! [`FakeS3::refuse_conditional_writes`] makes it a provider without
//! conditional writes instead, which answers 501 `NotImplemented`.
//!
//! It does not check signatures. It checks the signing rule MinIO enforces both
//! ways: every `x-amz-*` header and `Content-MD5` sent must be named in its `SignedHeaders`,
//! and every header named there (but `host`) must be sent, else 400 AccessDenied.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;
use std::ops::{Bound, ControlFlow};
use std::sync::{Mutex, MutexGuard, PoisonError};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use lsr_core::{BoxFuture, Clock};
use lsr_ltx::Timestamp;
use md5::{Digest as _, Md5};
use percent_encoding::{AsciiSet, percent_decode_str, utf8_percent_encode};

use crate::config::{S3Config, UrlStyle};
use crate::fault::{Shape, error_response};
use crate::payload::PayloadHash;
use crate::request::HttpRequest;
use crate::transport::{HttpResponse, Transport, TransportError};

/// What a query or a listed key encodes (RFC 3986): every byte but the unreserved characters.
const UNRESERVED: &AsciiSet = &percent_encoding::NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// The quoted hex MD5 of `body`, as a part's ETag reads on S3.
#[must_use]
pub fn quoted_md5(body: &[u8]) -> String {
    format!("\"{}\"", hex::encode(Md5::digest(body)))
}

/// S3's smallest part, the last one excepted.
const MIN_PART: usize = 5 * 1024 * 1024;

/// ListObjectsV2's ceiling and default.
const MAX_KEYS: usize = 1000;

const NS: &str = "http://s3.amazonaws.com/doc/2006-03-01/";

const METADATA_PREFIX: &str = "x-amz-meta-";

#[derive(Clone)]
struct Object {
    body: Vec<u8>,
    etag: String,
    meta: Vec<(String, String)>,
    modified: Timestamp,
}

struct Pending {
    key: String,
    /// When CreateMultipartUpload ran: S3's `LastModified` for the finished object (ruling Q3).
    initiated: Timestamp,
    meta: Vec<(String, String)>,
    parts: BTreeMap<u16, Vec<u8>>,
}

#[derive(Default)]
struct State {
    objects: BTreeMap<String, Object>,
    uploads: BTreeMap<String, Pending>,
    next_upload: u64,
    denied_deletes: BTreeSet<String>,
    refused_deletes: u64,
    no_conditional_writes: bool,
    /// Lists in Cloudflare R2's order: a name that is the start of others after all of them.
    r2_order: bool,
    /// Names objects as MinIO does ([`FakeS3::name_like_minio`]).
    like_minio: bool,
    /// Takes a part below [`MIN_PART`] anywhere in an upload.
    small_parts: bool,
    /// Parts that arrived for an upload that was not open.
    parts_after_the_end: u64,
}

/// What [`FakeS3::scan_under`] reports of one object.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ObjectHead<'a> {
    /// The object's key.
    pub key: &'a str,
    /// Its length in bytes.
    pub size: usize,
    /// What LIST and HEAD report as its last-modified time.
    pub modified: Timestamp,
    /// Its metadata as stored, names lower-cased.
    pub meta: &'a [(String, String)],
}

/// An in-memory bucket behind the [`Transport`] trait.
pub struct FakeS3 {
    bucket: String,
    style: UrlStyle,
    clock: Box<dyn Clock>,
    state: Mutex<State>,
}

impl fmt::Debug for FakeS3 {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeS3")
            .field("bucket", &self.bucket)
            .field("objects", &self.state().objects.len())
            .finish_non_exhaustive()
    }
}

impl FakeS3 {
    /// An empty bucket named and addressed as `config` says. `clock` created-at times
    /// each object's `LastModified`.
    #[must_use]
    pub fn new(config: &S3Config, clock: impl Clock + 'static) -> Self {
        Self {
            bucket: config.bucket().as_str().to_owned(),
            style: config.style(),
            clock: Box::new(clock),
            state: Mutex::new(State::default()),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Stores an object directly: a stray name, or an LTX file written without
    /// metadata. `meta` holds `(name, value)` pairs with names as sent, such
    /// as `x-amz-meta-litestream-timestamp`.
    pub fn put_raw(&self, key: &str, body: Vec<u8>, meta: &[(&str, &str)]) {
        let object = Object {
            etag: quoted_md5(&body),
            body,
            meta: meta
                .iter()
                .map(|(name, value)| (name.to_ascii_lowercase(), (*value).to_owned()))
                .collect(),
            modified: self.clock.now(),
        };
        self.state().objects.insert(key.to_owned(), object);
    }

    /// Sets what LIST and HEAD report as an object's last-modified time, which
    /// is not the stored created-at time and may be anything.
    pub fn set_last_modified(&self, key: &str, at: Timestamp) {
        if let Some(object) = self.state().objects.get_mut(key) {
            object.modified = at;
        }
    }

    /// An object's bytes, `None` when absent.
    #[must_use]
    pub fn body_of(&self, key: &str) -> Option<Vec<u8>> {
        self.state()
            .objects
            .get(key)
            .map(|object| object.body.clone())
    }

    /// An object's metadata as stored, names lower-cased; `None` when absent.
    #[must_use]
    pub fn meta_of(&self, key: &str) -> Option<Vec<(String, String)>> {
        self.state()
            .objects
            .get(key)
            .map(|object| object.meta.clone())
    }

    /// An object's length in bytes; `None` when absent.
    #[must_use]
    pub fn size_of(&self, key: &str) -> Option<usize> {
        self.state()
            .objects
            .get(key)
            .map(|object| object.body.len())
    }

    /// What LIST and HEAD report as an object's last-modified time; `None` when absent.
    #[must_use]
    pub fn last_modified_of(&self, key: &str) -> Option<Timestamp> {
        self.state().objects.get(key).map(|object| object.modified)
    }

    /// Removes an object directly, as an edit of the bucket outside the store.
    pub fn delete_raw(&self, key: &str) {
        self.state().objects.remove(key);
    }

    /// Strips an object's metadata, as a bucket copy that drops it does; its body, ETag and
    /// last-modified time stay.
    pub fn drop_meta(&self, key: &str) {
        if let Some(object) = self.state().objects.get_mut(key) {
            object.meta.clear();
        }
    }

    /// Shows `visit` each object whose key starts with `prefix` and sorts after `after`, in
    /// listing order, as one look at the bucket: what a LIST and a HEAD of each would report,
    /// with no copy of any key. It stops at the first object `visit` breaks on, so a page of a
    /// listing costs the page and not the level.
    pub fn scan_under(
        &self,
        prefix: &str,
        after: Option<&str>,
        mut visit: impl FnMut(ObjectHead<'_>) -> ControlFlow<()>,
    ) {
        let start = after.map_or(Bound::Included(prefix), Bound::Excluded);
        let state = self.state();
        let heads = state
            .objects
            .range::<str, _>((start, Bound::Unbounded))
            .take_while(|(key, _)| key.starts_with(prefix));
        for (key, object) in heads {
            let head = ObjectHead {
                key,
                size: object.body.len(),
                modified: object.modified,
                meta: &object.meta,
            };
            if visit(head).is_break() {
                break;
            }
        }
    }

    /// Every key, in listing order.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        self.state().objects.keys().cloned().collect()
    }

    /// How many multipart uploads are begun and neither completed nor aborted.
    #[must_use]
    pub fn open_uploads(&self) -> usize {
        self.state().uploads.len()
    }

    /// Takes parts below S3's 5 MiB minimum from now on, for a simulator whose files are
    /// small.
    pub fn accept_small_parts(&self) {
        self.state().small_parts = true;
    }

    /// How many parts arrived for an upload that was already completed or aborted, or never
    /// begun; each was answered 404 `NoSuchUpload`. S3 may keep a part still on its way when
    /// the upload is aborted, so a client that does not wait for its parts can leave storage
    /// behind.
    #[must_use]
    pub fn parts_after_the_end(&self) -> u64 {
        self.state().parts_after_the_end
    }

    /// Counts `request`, kept to land late, as a part after the end when its sender sent it for
    /// an upload that was not open then: that is the client's doing, not the network's.
    pub fn note_late(&self, request: &HttpRequest) {
        let mut state = self.state();
        let ended = query(request, "uploadId").is_some_and(|id| !state.uploads.contains_key(&id));
        if Shape::of(request) == Some(Shape::UploadPart) && ended {
            state.parts_after_the_end = state.parts_after_the_end.saturating_add(1);
        }
    }

    /// Makes every conditional write answer 501 `NotImplemented`, as a
    /// provider without conditional writes does.
    pub fn refuse_conditional_writes(&self) {
        self.state().no_conditional_writes = true;
    }

    /// Lists as Cloudflare R2 does: where one name extends another the longer lists first
    /// (`X.ltx.tmp`, `X.ltx`, `X`), as if a name ended in a byte above every other. Pages, the
    /// continuation token and `start-after` all follow that order.
    pub fn list_like_r2(&self) {
        self.state().r2_order = true;
    }

    /// Names objects as MinIO does: a request for `/name` reaches the object `name`, a listing of
    /// `/` is empty, and a listing of `./` is 400 `XMinioInvalidResourceName`.
    pub fn name_like_minio(&self) {
        self.state().like_minio = true;
    }

    /// Lifts every [`FakeS3::deny_delete`].
    pub fn allow_deletes(&self) {
        self.state().denied_deletes.clear();
    }

    /// How many keys a DeleteObjects was refused for so far.
    #[must_use]
    pub fn refused_deletes(&self) -> u64 {
        self.state().refused_deletes
    }

    /// Makes DeleteObjects report `AccessDenied` for `key` and leave it in place.
    pub fn deny_delete(&self, key: &str) {
        self.state().denied_deletes.insert(key.to_owned());
    }

    fn handle(&self, request: &HttpRequest) -> HttpResponse {
        if let Err(refused) = check_signed_headers(request).and_then(|()| check_payload(request)) {
            return refused;
        }
        let Some(shape) = Shape::of(request) else {
            return error_response(400, Some("InvalidRequest"), None);
        };
        let Some(key) = self.target_key(request) else {
            return error_response(404, Some("NoSuchBucket"), None);
        };
        let mut state = self.state();
        match shape {
            Shape::List => self.list(&state, request),
            Shape::Head => head(&state, &key),
            Shape::Get => get(&state, request, &key),
            Shape::Put => self.put(&mut state, request, key),
            Shape::CreateMultipart => {
                create(&mut state, request, &self.bucket, key, self.clock.now())
            }
            Shape::UploadPart => upload_part(&mut state, request, &key),
            Shape::Complete => self.complete(&mut state, request, &key),
            Shape::Abort => abort(&mut state, request),
            Shape::DeleteObjects => delete_objects(&mut state, request),
            Shape::ListUploads => self.list_uploads(&state, request),
        }
    }

    /// The object key the URL names, `None` when it names another bucket.
    fn target_key(&self, request: &HttpRequest) -> Option<String> {
        let path = request.url().path().strip_prefix('/')?;
        let encoded = match self.style {
            UrlStyle::Path => {
                let (bucket, rest) = path.split_once('/').unwrap_or((path, ""));
                (bucket == self.bucket).then_some(rest)?
            }
            UrlStyle::VirtualHost => path,
        };
        let key = percent_decode_str(encoded).decode_utf8().ok()?;
        let key = if self.state().like_minio {
            key.trim_start_matches('/')
        } else {
            &key
        };
        Some(key.to_owned())
    }

    fn put(&self, state: &mut State, request: &HttpRequest, key: String) -> HttpResponse {
        if let Err(refused) = check_md5(request, true) {
            return refused;
        }
        if let Err(refused) = check_key_free(state, request, &key) {
            return refused;
        }
        let object = Object {
            etag: quoted_md5(request.body()),
            body: request.body().to_vec(),
            meta: metadata(request),
            modified: self.clock.now(),
        };
        let etag = object.etag.clone();
        state.objects.insert(key, object);
        reply(200, vec![("etag", etag)], Vec::new())
    }

    fn complete(&self, state: &mut State, request: &HttpRequest, key: &str) -> HttpResponse {
        let Some(id) = query(request, "uploadId") else {
            return error_response(400, Some("InvalidArgument"), None);
        };
        let Some(upload) = state.uploads.get(&id).filter(|up| up.key == key) else {
            return error_response(404, Some("NoSuchUpload"), None);
        };
        let listed = parse_parts(request.body());
        let min_part = if state.small_parts { 0 } else { MIN_PART };
        let joined = match join_parts(upload, &listed, min_part) {
            Ok(joined) => joined,
            Err(refused) => return refused,
        };
        if let Err(refused) = check_key_free(state, request, key) {
            return refused;
        }
        let object = Object {
            etag: joined.etag.clone(),
            body: joined.body,
            meta: upload.meta.clone(),
            modified: upload.initiated,
        };
        state.objects.insert(key.to_owned(), object);
        state.uploads.remove(&id);
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><CompleteMultipartUploadResult xmlns=\"{NS}\"><Bucket>{}</Bucket><Key>{}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
            xml_escape(&self.bucket),
            xml_escape(key),
            joined.etag.replace('"', "&#34;"),
        );
        reply(200, vec![("etag", joined.etag)], xml.into_bytes())
    }

    /// ListMultipartUploads under `prefix`, keys then ids ascending, one page of at most
    /// 1000 after the markers.
    fn list_uploads(&self, state: &State, request: &HttpRequest) -> HttpResponse {
        let prefix = query(request, "prefix").unwrap_or_default();
        let after = query(request, "key-marker").zip(query(request, "upload-id-marker"));
        let mut open: Vec<(&String, &String)> = state
            .uploads
            .iter()
            .filter(|(_, up)| up.key.starts_with(&prefix))
            .map(|(id, up)| (&up.key, id))
            .filter(|(key, id)| {
                after
                    .as_ref()
                    .is_none_or(|(k, i)| (key.as_str(), id.as_str()) > (k.as_str(), i.as_str()))
            })
            .collect();
        open.sort();
        let more = open.len() > MAX_KEYS;
        open.truncate(MAX_KEYS);
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListMultipartUploadsResult xmlns=\"{NS}\"><Bucket>{}</Bucket><IsTruncated>{more}</IsTruncated>",
            xml_escape(&self.bucket),
        );
        if let (true, Some((key, id))) = (more, open.last()) {
            xml.push_str(&format!(
                "<NextKeyMarker>{}</NextKeyMarker><NextUploadIdMarker>{}</NextUploadIdMarker>",
                xml_escape(key),
                xml_escape(id)
            ));
        }
        for (key, id) in &open {
            xml.push_str(&format!(
                "<Upload><Key>{}</Key><UploadId>{}</UploadId></Upload>",
                xml_escape(key),
                xml_escape(id)
            ));
        }
        xml.push_str("</ListMultipartUploadsResult>");
        reply(200, Vec::new(), xml.into_bytes())
    }

    fn list(&self, state: &State, request: &HttpRequest) -> HttpResponse {
        let prefix = query(request, "prefix").unwrap_or_default();
        if state.like_minio && prefix.starts_with("./") {
            return error_response(400, Some("XMinioInvalidResourceName"), None);
        }
        let max = query(request, "max-keys")
            .and_then(|text| text.parse::<usize>().ok())
            .map_or(MAX_KEYS, |asked| asked.min(MAX_KEYS));
        let after = match query(request, "continuation-token") {
            Some(token) => match decode_token(&token) {
                Some(key) => Some(key),
                None => return error_response(400, Some("InvalidArgument"), None),
            },
            None => query(request, "start-after"),
        };
        let from = after.as_deref().map_or(Bound::Unbounded, Bound::Excluded);
        let mut hits: Vec<_> = if state.r2_order {
            let mut all: Vec<_> = state
                .objects
                .iter()
                .filter(|(key, _)| key.starts_with(&prefix))
                .filter(|(key, _)| after.as_deref().is_none_or(|a| r2_key(key) > r2_key(a)))
                .collect();
            all.sort_by_key(|(key, _)| r2_key(key));
            all
        } else {
            state
                .objects
                .range::<str, _>((from, Bound::Unbounded))
                .filter(|(key, _)| key.starts_with(&prefix))
                .collect()
        };
        let more = hits.len() > max;
        hits.truncate(max);
        let page = hits;
        let mut xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?><ListBucketResult xmlns=\"{NS}\"><Name>{}</Name><KeyCount>{}</KeyCount><MaxKeys>{max}</MaxKeys><EncodingType>url</EncodingType><IsTruncated>{more}</IsTruncated>",
            xml_escape(&self.bucket),
            page.len(),
        );
        if let (true, Some((last, _))) = (more, page.last()) {
            xml.push_str(&format!(
                "<NextContinuationToken>{}</NextContinuationToken>",
                hex::encode(last)
            ));
        }
        for (key, object) in &page {
            xml.push_str(&format!(
                "<Contents><Key>{}</Key><LastModified>{}</LastModified><ETag>{}</ETag><Size>{}</Size><StorageClass>STANDARD</StorageClass></Contents>",
                url_encode(key),
                whole_seconds(object.modified),
                object.etag.replace('"', "&#34;"),
                object.body.len(),
            ));
        }
        xml.push_str("</ListBucketResult>");
        reply(200, Vec::new(), xml.into_bytes())
    }
}

impl Transport for FakeS3 {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(std::future::ready(Ok(self.handle(&request))))
    }
}

fn reply(status: u16, headers: Vec<(&str, String)>, body: Vec<u8>) -> HttpResponse {
    let headers = headers
        .into_iter()
        .map(|(name, value)| (name.to_owned(), value))
        .collect();
    HttpResponse::new(status, headers, body, true)
}

fn query(request: &HttpRequest, name: &str) -> Option<String> {
    request
        .url()
        .query_pairs()
        .find(|(have, _)| have == name)
        .map(|(_, value)| value.into_owned())
}

fn metadata(request: &HttpRequest) -> Vec<(String, String)> {
    request
        .headers()
        .iter()
        .filter(|(name, _)| name.starts_with(METADATA_PREFIX))
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

/// MinIO's signing rule, both directions (docs/spikes.md).
fn check_signed_headers(request: &HttpRequest) -> Result<(), HttpResponse> {
    let denied = || error_response(400, Some("AccessDenied"), None);
    let signed = request
        .header("authorization")
        .and_then(|auth| auth.split_once("SignedHeaders="))
        .and_then(|(_, rest)| rest.split(',').next())
        .ok_or_else(denied)?;
    let named: BTreeSet<&str> = signed.split(';').collect();
    if request.headers().iter().any(|(name, _)| {
        (name.starts_with("x-amz-") || name == "content-md5") && !named.contains(name.as_str())
    }) {
        return Err(denied());
    }
    if named
        .iter()
        .any(|name| *name != "host" && request.header(name).is_none())
    {
        return Err(denied());
    }
    Ok(())
}

/// Checks the body against the SHA-256 its `x-amz-content-sha256` names, as S3 and MinIO do
/// for a signed payload: a request without the header is refused as unsigned.
fn check_payload(request: &HttpRequest) -> Result<(), HttpResponse> {
    match request.header("x-amz-content-sha256") {
        None => Err(error_response(400, Some("AccessDenied"), None)),
        Some(sent) if sent == PayloadHash::of(request.body()).to_hex() => Ok(()),
        Some(_) => Err(error_response(400, Some("XAmzContentSHA256Mismatch"), None)),
    }
}

/// `If-None-Match: *`: the key must be free.
fn check_key_free(state: &State, request: &HttpRequest, key: &str) -> Result<(), HttpResponse> {
    match request.header("if-none-match") {
        None => Ok(()),
        Some(_) if state.no_conditional_writes => {
            Err(error_response(501, Some("NotImplemented"), None))
        }
        Some("*") if state.objects.contains_key(key) => {
            Err(error_response(412, Some("PreconditionFailed"), None))
        }
        Some("*") => Ok(()),
        Some(_) => Err(error_response(400, Some("InvalidArgument"), None)),
    }
}

/// Checks `Content-MD5` against the body. A write need not carry one; a
/// DeleteObjects must (`optional` false).
fn check_md5(request: &HttpRequest, optional: bool) -> Result<(), HttpResponse> {
    let Some(text) = request.header("content-md5") else {
        return if optional {
            Ok(())
        } else {
            Err(error_response(400, Some("InvalidRequest"), None))
        };
    };
    let sent = STANDARD
        .decode(text)
        .ok()
        .filter(|bytes| bytes.len() == 16)
        .ok_or_else(|| error_response(400, Some("InvalidDigest"), None))?;
    if sent.as_slice() == Md5::digest(request.body()).as_slice() {
        Ok(())
    } else {
        Err(error_response(400, Some("BadDigest"), None))
    }
}

/// S3 lists `LastModified` to the second, so it never equals a millisecond created-at time.
fn whole_seconds(at: Timestamp) -> Timestamp {
    Timestamp::from_unix_millis(at.unix_millis().div_euclid(1000).saturating_mul(1000))
}

/// A HEAD's `Last-Modified` is an HTTP-date (`Fri, 20 Nov 2026 13:49:45 GMT`).
fn http_date(at: Timestamp) -> String {
    jiff::Timestamp::from_millisecond(at.unix_millis())
        .unwrap_or(jiff::Timestamp::UNIX_EPOCH)
        .strftime("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn object_headers(object: &Object, length: usize) -> Vec<(&str, String)> {
    let mut headers = vec![
        ("etag", object.etag.clone()),
        ("content-length", length.to_string()),
        ("last-modified", http_date(object.modified)),
    ];
    headers.extend(
        object
            .meta
            .iter()
            .map(|(name, value)| (name.as_str(), value.clone())),
    );
    headers
}

fn head(state: &State, key: &str) -> HttpResponse {
    match state.objects.get(key) {
        Some(object) => reply(200, object_headers(object, object.body.len()), Vec::new()),
        None => error_response(404, None, None),
    }
}

fn get(state: &State, request: &HttpRequest, key: &str) -> HttpResponse {
    let Some(object) = state.objects.get(key) else {
        return error_response(404, Some("NoSuchKey"), None);
    };
    let Some(range) = request.header("range") else {
        return reply(
            200,
            object_headers(object, object.body.len()),
            object.body.clone(),
        );
    };
    serve_range(object, range)
}

fn serve_range(object: &Object, range: &str) -> HttpResponse {
    let unsatisfiable = || error_response(416, Some("InvalidRange"), None);
    let Some((start, end)) = parse_range(range) else {
        return unsatisfiable();
    };
    let size = u64::try_from(object.body.len()).unwrap_or(u64::MAX);
    if start >= size {
        return unsatisfiable();
    }
    let last = end.unwrap_or(u64::MAX).min(size.saturating_sub(1));
    let (Ok(from), Ok(to)) = (usize::try_from(start), usize::try_from(last)) else {
        return unsatisfiable();
    };
    let Some(slice) = object.body.get(from..=to) else {
        return unsatisfiable();
    };
    let mut headers = object_headers(object, slice.len());
    headers.push(("content-range", format!("bytes {start}-{last}/{size}")));
    reply(206, headers, slice.to_vec())
}

fn parse_range(text: &str) -> Option<(u64, Option<u64>)> {
    let (start, end) = text.strip_prefix("bytes=")?.split_once('-')?;
    let end = if end.is_empty() {
        None
    } else {
        Some(end.parse().ok()?)
    };
    Some((start.parse().ok()?, end))
}

fn create(
    state: &mut State,
    request: &HttpRequest,
    bucket: &str,
    key: String,
    initiated: Timestamp,
) -> HttpResponse {
    state.next_upload = state.next_upload.saturating_add(1);
    let id = format!("upload-{}", state.next_upload);
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?><InitiateMultipartUploadResult xmlns=\"{NS}\"><Bucket>{}</Bucket><Key>{}</Key><UploadId>{id}</UploadId></InitiateMultipartUploadResult>",
        xml_escape(bucket),
        xml_escape(&key),
    );
    state.uploads.insert(
        id,
        Pending {
            key,
            initiated,
            meta: metadata(request),
            parts: BTreeMap::new(),
        },
    );
    reply(200, Vec::new(), xml.into_bytes())
}

fn upload_part(state: &mut State, request: &HttpRequest, key: &str) -> HttpResponse {
    let number = query(request, "partNumber").and_then(|text| text.parse::<u16>().ok());
    let Some(number) = number.filter(|n| (1..=10_000).contains(n)) else {
        return error_response(400, Some("InvalidArgument"), None);
    };
    let id = query(request, "uploadId").unwrap_or_default();
    let Some(upload) = state.uploads.get_mut(&id).filter(|up| up.key == key) else {
        state.parts_after_the_end = state.parts_after_the_end.saturating_add(1);
        return error_response(404, Some("NoSuchUpload"), None);
    };
    if let Err(refused) = check_md5(request, true) {
        return refused;
    }
    upload.parts.insert(number, request.body().to_vec());
    reply(200, vec![("etag", quoted_md5(request.body()))], Vec::new())
}

fn abort(state: &mut State, request: &HttpRequest) -> HttpResponse {
    let id = query(request, "uploadId").unwrap_or_default();
    match state.uploads.remove(&id) {
        Some(_) => reply(204, Vec::new(), Vec::new()),
        None => error_response(404, Some("NoSuchUpload"), None),
    }
}

struct Joined {
    body: Vec<u8>,
    etag: String,
}

fn parse_parts(body: &[u8]) -> Vec<(u16, String)> {
    let text = String::from_utf8_lossy(body);
    text.split("<Part>")
        .skip(1)
        .filter_map(|part| {
            let number = between(part, "<PartNumber>", "</PartNumber>")?
                .trim()
                .parse()
                .ok()?;
            let etag = xml_unescape(between(part, "<ETag>", "</ETag>")?);
            Some((number, etag.trim_matches('"').to_owned()))
        })
        .collect()
}

/// Validates a completion against the stored parts and concatenates them.
fn join_parts(
    upload: &Pending,
    listed: &[(u16, String)],
    min_part: usize,
) -> Result<Joined, HttpResponse> {
    let invalid = |code| error_response(400, Some(code), None);
    if listed.is_empty() || listed.windows(2).any(|pair| pair.first() >= pair.get(1)) {
        return Err(invalid("InvalidPartOrder"));
    }
    let mut body = Vec::new();
    let mut digests = Vec::new();
    for (position, (number, etag)) in listed.iter().enumerate() {
        let part = upload
            .parts
            .get(number)
            .ok_or_else(|| invalid("InvalidPart"))?;
        let digest = Md5::digest(part);
        if hex::encode(digest) != *etag {
            return Err(invalid("InvalidPart"));
        }
        let is_last = position.saturating_add(1) == listed.len();
        if !is_last && part.len() < min_part {
            return Err(invalid("EntityTooSmall"));
        }
        body.extend_from_slice(part);
        digests.extend_from_slice(&digest);
    }
    let etag = format!(
        "\"{}-{}\"",
        hex::encode(Md5::digest(&digests)),
        listed.len()
    );
    Ok(Joined { body, etag })
}

fn delete_objects(state: &mut State, request: &HttpRequest) -> HttpResponse {
    if let Err(refused) = check_md5(request, false) {
        return refused;
    }
    let text = String::from_utf8_lossy(request.body());
    let quiet = text.contains("<Quiet>true</Quiet>");
    let mut xml =
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?><DeleteResult xmlns=\"{NS}\">");
    for entry in text.split("<Object>").skip(1) {
        let Some(raw) = between(entry, "<Key>", "</Key>") else {
            return error_response(400, Some("MalformedXML"), None);
        };
        let key = xml_unescape(raw);
        let shown = xml_escape(&key);
        if state.denied_deletes.contains(&key) {
            state.refused_deletes = state.refused_deletes.saturating_add(1);
            xml.push_str(&format!(
                "<Error><Key>{shown}</Key><Code>AccessDenied</Code><Message>Access Denied.</Message></Error>"
            ));
            continue;
        }
        state.objects.remove(&key);
        if !quiet {
            xml.push_str(&format!("<Deleted><Key>{shown}</Key></Deleted>"));
        }
    }
    xml.push_str("</DeleteResult>");
    reply(200, Vec::new(), xml.into_bytes())
}

/// A key's place in R2's listing order: the name with a byte after it that no key holds.
fn r2_key(key: &str) -> Vec<u8> {
    let mut bytes = key.as_bytes().to_vec();
    bytes.push(0xFF);
    bytes
}

fn decode_token(token: &str) -> Option<String> {
    String::from_utf8(hex::decode(token).ok()?).ok()
}

/// Go's `url.QueryEscape` with `/` kept, which is how MinIO writes keys under
/// `encoding-type=url`: a space is `+`, a literal `+` is `%2B`.
fn url_encode(key: &str) -> String {
    const KEPT: &AsciiSet = &UNRESERVED.remove(b'/');
    // A `%20` in the output is always an encoded space: a literal `%` encodes as `%25`.
    utf8_percent_encode(key, KEPT)
        .to_string()
        .replace("%20", "+")
}

fn between<'a>(text: &'a str, open: &str, close: &str) -> Option<&'a str> {
    let (_, rest) = text.split_once(open)?;
    rest.split_once(close).map(|(inner, _)| inner)
}

fn xml_escape(text: &str) -> String {
    text.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;")
        .replace('\'', "&apos;")
}

fn xml_unescape(text: &str) -> String {
    let mut out = String::new();
    let mut rest = text;
    while let Some((head, tail)) = rest.split_once('&') {
        out.push_str(head);
        match tail.split_once(';') {
            Some((entity, after)) => {
                out.push_str(&entity_text(entity));
                rest = after;
            }
            None => {
                out.push('&');
                rest = tail;
            }
        }
    }
    out.push_str(rest);
    out
}

fn entity_text(entity: &str) -> String {
    let numeric =
        entity
            .strip_prefix('#')
            .and_then(|digits| match digits.strip_prefix(['x', 'X']) {
                Some(hexits) => u32::from_str_radix(hexits, 16).ok(),
                None => digits.parse().ok(),
            });
    match (entity, numeric.and_then(char::from_u32)) {
        (_, Some(found)) => found.to_string(),
        ("amp", None) => "&".to_owned(),
        ("lt", None) => "<".to_owned(),
        ("gt", None) => ">".to_owned(),
        ("quot", None) => "\"".to_owned(),
        ("apos", None) => "'".to_owned(),
        (other, None) => format!("&{other};"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn last_modified_is_an_http_date_to_the_second() {
        let at = Timestamp::parse_rfc3339("2026-11-20T13:49:45.678Z").unwrap();
        assert_eq!(http_date(at), "Fri, 20 Nov 2026 13:49:45 GMT");
    }
}
