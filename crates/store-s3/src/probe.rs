//! Test-only: the store's requests as data and its answers read back, both through the SDK
//! the store sends with, so a suite that drives a transport by hand (the in-memory bucket, the
//! fault layer, a real server) sends what the store sends and reads what the store reads.
//!
//! A request is built by running the SDK's call against a transport that keeps the request and
//! answers nothing useful; an answer is read by running the call against a transport that hands
//! back the answer given. [`RequestBuilder::raw`] builds a request the store never makes: the
//! SDK signs it after an interceptor has rewritten a HeadBucket into it.

use std::future::Future;
use std::sync::{Arc, Mutex, PoisonError};

use aws_sdk_s3::primitives::ByteStream;
use aws_sdk_s3::types::{CompletedMultipartUpload, CompletedPart, Delete, ObjectIdentifier};
use aws_smithy_types::body::SdkBody;
use lsr_core::{BoxFuture, Clock, FileKey, Level, PageLimit, PartNumber, ReadLen};
use lsr_ltx::{Timestamp, TxidRange};
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use thiserror::Error;

use crate::classify::S3Code;
use crate::config::{ConfigError, Prefix, Provider, S3Config};
use crate::credentials::S3Credentials;
use crate::list::{ListPage, page_of};
use crate::payload::PayloadHash;
use crate::request::{
    CREATED_AT_KEY, HttpRequest, MAX_DELETE_KEYS, Method, Precondition, UploadId, level_prefix,
    object_key, range_header, start_after,
};
use crate::sdk::{Keys, Md5OnDelete, Sdk, Signed};
use crate::transport::{HttpResponse, Transport, TransportError, block};
use lsr_core::Denial;

/// What a query or a path segment encodes: every byte but the unreserved characters.
const QUERY: &AsciiSet = &NON_ALPHANUMERIC
    .remove(b'-')
    .remove(b'_')
    .remove(b'.')
    .remove(b'~');

/// A key in a path: [`QUERY`] with `/` kept.
const PATH: &AsciiSet = &QUERY.remove(b'/');

/// Why a request could not be built.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum RequestError {
    /// A batch with no entries or more than the call takes.
    #[error("a batch of {len} entries, outside 1..={max}")]
    BadBatch {
        /// Entries given.
        len: usize,
        /// The most the call takes.
        max: usize,
    },
    /// The SDK refused to build the request (the time cannot be signed, or a field).
    #[error("the request could not be built")]
    Unbuilt,
}

/// Why an answer could not be read.
#[derive(Clone, Copy, PartialEq, Eq, Debug, Error)]
pub enum ResponseError {
    /// The SDK could not read it as the call's answer.
    #[error("response is malformed")]
    Malformed,
    /// The created-at time metadata is present and does not parse.
    #[error("litestream-timestamp metadata does not parse")]
    BadCreatedAt,
}

/// A fixed time to sign at.
struct At(Timestamp);

impl Clock for At {
    fn now(&self) -> Timestamp {
        self.0
    }
}

/// A transport that keeps the one request it is handed and answers with `answer`.
struct Canned {
    answer: HttpResponse,
    sent: Mutex<Option<HttpRequest>>,
}

impl Transport for Canned {
    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        *self.sent.lock().unwrap_or_else(PoisonError::into_inner) = Some(request);
        let answer = self.answer.clone();
        Box::pin(async move { Ok(answer) })
    }
}

/// Runs `call` on a client over a transport that answers `answer`, signed at `now`; the
/// request it sent and what the call returned.
fn run<R: Send + 'static, F>(
    (config, credentials): (&S3Config, &S3Credentials),
    now: Timestamp,
    answer: HttpResponse,
    call: impl FnOnce(aws_sdk_s3::Client, String) -> F,
) -> (Option<HttpRequest>, Option<R>)
where
    F: Future<Output = R> + Send,
{
    let canned = Arc::new(Canned {
        answer,
        sent: Mutex::new(None),
    });
    let sdk = Sdk::new(
        config,
        Arc::clone(&canned),
        Arc::new(At(now)),
        Keys::new(credentials.clone()),
    );
    let called = call(sdk.client.clone(), sdk.bucket.clone());
    let got = block(async { Ok(called.await) }).ok();
    let sent = canned
        .sent
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take();
    (sent, got)
}

/// An answer no call accepts, for a run that only wants the request.
fn refusal() -> HttpResponse {
    HttpResponse::new(501, Vec::new(), Vec::new(), true)
}

/// Reads `answer` as `call`'s, the way the store reads it; any bucket and endpoint will do.
fn read<R: Send + 'static, F>(
    answer: &HttpResponse,
    call: impl FnOnce(aws_sdk_s3::Client, String) -> F,
) -> Result<R, ResponseError>
where
    F: Future<Output = Option<R>> + Send,
{
    let config = S3Config::new(
        crate::config::Endpoint::new("http://127.0.0.1:1")
            .map_err(|_bad| ResponseError::Malformed)?,
        crate::config::BucketName::new("probe").map_err(|_bad| ResponseError::Malformed)?,
        Prefix::default_root(),
    );
    let credentials = S3Credentials::new(
        "probe".to_owned(),
        crate::credentials::SecretString::new("probe".to_owned()),
    );
    run(
        (&config, &credentials),
        Timestamp::from_unix_millis(1_700_000_000_000),
        answer.clone(),
        call,
    )
    .1
    .flatten()
    .ok_or(ResponseError::Malformed)
}

/// Builds the signed requests of one replica, as the store builds them.
pub struct RequestBuilder {
    config: S3Config,
    credentials: S3Credentials,
}

impl std::fmt::Debug for RequestBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestBuilder")
            .field("bucket", &self.config.bucket())
            .finish_non_exhaustive()
    }
}

impl RequestBuilder {
    /// # Errors
    /// [`ConfigError::BadUrl`] when the endpoint cannot address the bucket in the chosen style
    /// (virtual-host style with an IP address).
    pub fn new(config: &S3Config, credentials: &S3Credentials) -> Result<Self, ConfigError> {
        if config.style() == crate::config::UrlStyle::VirtualHost
            && config
                .endpoint()
                .url()
                .host()
                .is_some_and(|host| !matches!(host, url::Host::Domain(_)))
        {
            return Err(ConfigError::BadUrl);
        }
        Ok(Self {
            config: config.clone(),
            credentials: credentials.clone(),
        })
    }

    fn object(&self, key: &FileKey) -> String {
        object_key(self.config.prefix(), key)
    }

    /// The request `call` sends, signed at `now`.
    fn capture<R: Send + 'static, F>(
        &self,
        now: Timestamp,
        call: impl FnOnce(aws_sdk_s3::Client, String) -> F,
    ) -> Result<HttpRequest, RequestError>
    where
        F: Future<Output = R> + Send,
    {
        run((&self.config, &self.credentials), now, refusal(), call)
            .0
            .ok_or(RequestError::Unbuilt)
    }

    /// A signed request the store has no call for: any method and query, `headers` after the
    /// SDK's own. `object` is a full key; `None` addresses the bucket.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn raw(
        &self,
        now: Timestamp,
        method: Method,
        object: Option<&str>,
        query: &[(&str, &str)],
        headers: Vec<(&'static str, String)>,
        body: Vec<u8>,
    ) -> Result<HttpRequest, RequestError> {
        let path = object.map(|key| utf8_percent_encode(key, PATH).to_string());
        let mut pairs: Vec<String> = query
            .iter()
            .map(|(name, value)| {
                format!(
                    "{}={}",
                    utf8_percent_encode(name, QUERY),
                    utf8_percent_encode(value, QUERY)
                )
            })
            .collect();
        pairs.sort();
        let query = pairs.join("&");
        let hash = PayloadHash::of(&body);
        let body = bytes::Bytes::from(body);
        let len = body.len().to_string();
        self.capture(now, move |client, bucket| {
            client
                .head_bucket()
                .bucket(bucket)
                .customize()
                .interceptor(Signed(hash))
                .mutate_request(move |request| {
                    let base = request.uri().split('?').next().unwrap_or_default();
                    let mut uri = base.trim_end_matches('/').to_owned();
                    if let Some(path) = &path {
                        uri.push('/');
                        uri.push_str(path);
                    } else if !base.ends_with('/') || uri.matches('/').count() <= 2 {
                        uri.push('/');
                    }
                    if !query.is_empty() {
                        uri.push('?');
                        uri.push_str(&query);
                    }
                    drop(request.set_uri(uri));
                    drop(request.set_method(method.as_str()));
                    for (name, value) in &headers {
                        request.headers_mut().insert(*name, value.clone());
                    }
                    if body.is_empty() {
                        request.headers_mut().remove("content-length");
                    } else {
                        request.headers_mut().insert("content-length", len.clone());
                    }
                    *request.body_mut() = SdkBody::from(body.clone());
                })
                .send()
        })
    }

    /// ListMultipartUploads under this replica's prefix, after `markers` (`key-marker`,
    /// `upload-id-marker`) when given; the bucket's uploads on MinIO, as the store asks.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn list_uploads(
        &self,
        now: Timestamp,
        markers: Option<(&str, &str)>,
    ) -> Result<HttpRequest, RequestError> {
        let lead = (self.config.provider() != Provider::Minio).then(|| self.config.prefix().dir());
        let markers = markers.map(|(key, id)| (key.to_owned(), id.to_owned()));
        self.capture(now, |client, bucket| {
            client
                .list_multipart_uploads()
                .bucket(bucket)
                .set_prefix(lead)
                .set_key_marker(markers.as_ref().map(|(key, _)| key.clone()))
                .set_upload_id_marker(markers.map(|(_, id)| id))
                .send()
        })
    }

    /// ListObjectsV2 of one level, `max_keys` entries, after `after` when given.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn list_page(
        &self,
        now: Timestamp,
        level: Level,
        after: Option<TxidRange>,
        max_keys: PageLimit,
    ) -> Result<HttpRequest, RequestError> {
        let prefix = self.config.prefix();
        let after = after.map(|cursor| start_after(prefix, level, cursor));
        self.list(now, level, (after, None), max_keys)
    }

    /// The next page of a listing: `token` is the previous page's `NextContinuationToken`.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn list_continue(
        &self,
        now: Timestamp,
        level: Level,
        token: &str,
        max_keys: PageLimit,
    ) -> Result<HttpRequest, RequestError> {
        self.list(now, level, (None, Some(token.to_owned())), max_keys)
    }

    fn list(
        &self,
        now: Timestamp,
        level: Level,
        (after, token): (Option<String>, Option<String>),
        max_keys: PageLimit,
    ) -> Result<HttpRequest, RequestError> {
        let lead = level_prefix(self.config.prefix(), level);
        self.list_lead(now, &lead, (after.as_deref(), token.as_deref()), max_keys)
    }

    /// ListObjectsV2 of the keys that start with `lead`, a full key prefix, as the look at a
    /// bare bucket's layouts lists (`store/root.rs`).
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn list_lead(
        &self,
        now: Timestamp,
        lead: &str,
        (after, token): (Option<&str>, Option<&str>),
        max_keys: PageLimit,
    ) -> Result<HttpRequest, RequestError> {
        let lead = lead.to_owned();
        let after = after.map(str::to_owned);
        let token = token.map(str::to_owned);
        self.capture(now, |client, bucket| {
            client
                .list_objects_v2()
                .bucket(bucket)
                .prefix(lead)
                .encoding_type(aws_sdk_s3::types::EncodingType::Url)
                .max_keys(i32::try_from(max_keys.get()).unwrap_or(i32::MAX))
                .set_start_after(after)
                .set_continuation_token(token)
                .send()
        })
    }

    /// HEAD of one object.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn head(&self, now: Timestamp, key: &FileKey) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        self.capture(now, |client, bucket| {
            client.head_object().bucket(bucket).key(object).send()
        })
    }

    fn get(
        &self,
        now: Timestamp,
        key: &FileKey,
        range: Option<String>,
    ) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        self.capture(now, |client, bucket| {
            client
                .get_object()
                .bucket(bucket)
                .key(object)
                .set_range(range)
                .send()
        })
    }

    /// A GET of the object from `offset` to its end: no `Range` from the first byte.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn get_from(
        &self,
        now: Timestamp,
        key: &FileKey,
        offset: u64,
    ) -> Result<HttpRequest, RequestError> {
        self.get(now, key, (offset > 0).then(|| format!("bytes={offset}-")))
    }

    /// A GET of bytes `offset` to `end` (exclusive); an empty span asks for its first byte.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn get_span(
        &self,
        now: Timestamp,
        key: &FileKey,
        offset: u64,
        end: u64,
    ) -> Result<HttpRequest, RequestError> {
        let last = end.saturating_sub(1).max(offset);
        self.get(now, key, Some(format!("bytes={offset}-{last}")))
    }

    /// A ranged GET of `len` bytes from `offset`.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn get_range(
        &self,
        now: Timestamp,
        key: &FileKey,
        offset: u64,
        len: ReadLen,
    ) -> Result<HttpRequest, RequestError> {
        self.get(now, key, Some(range_header(offset, len)))
    }

    /// A single PUT with the created-at time and the body's signed SHA-256.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn put_object(
        &self,
        now: Timestamp,
        key: &FileKey,
        body: Vec<u8>,
        created_at: Timestamp,
    ) -> Result<HttpRequest, RequestError> {
        self.put_object_if(now, key, body, created_at, Precondition::None)
    }

    /// [`Self::put_object`], with `precondition` sent when it names one.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn put_object_if(
        &self,
        now: Timestamp,
        key: &FileKey,
        body: Vec<u8>,
        created_at: Timestamp,
        precondition: Precondition,
    ) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        let hash = PayloadHash::of(&body);
        let len = i64::try_from(body.len()).map_err(|_wide| RequestError::Unbuilt)?;
        self.capture(now, |client, bucket| {
            client
                .put_object()
                .bucket(bucket)
                .key(object)
                .content_length(len)
                .metadata(CREATED_AT_KEY, created_at.to_string())
                .set_if_none_match(precondition.if_none_match().map(str::to_owned))
                .body(ByteStream::from(body))
                .customize()
                .interceptor(Signed(hash))
                .send()
        })
    }

    /// Starts a multipart upload; the created-at time is set here, on the object.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn create_multipart(
        &self,
        now: Timestamp,
        key: &FileKey,
        created_at: Timestamp,
    ) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        self.capture(now, |client, bucket| {
            client
                .create_multipart_upload()
                .bucket(bucket)
                .key(object)
                .metadata(CREATED_AT_KEY, created_at.to_string())
                .send()
        })
    }

    /// One part, with `Content-Length` and the body's signed SHA-256.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn upload_part(
        &self,
        now: Timestamp,
        key: &FileKey,
        upload: &UploadId,
        part: PartNumber,
        body: Vec<u8>,
    ) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        let hash = PayloadHash::of(&body);
        let len = i64::try_from(body.len()).map_err(|_wide| RequestError::Unbuilt)?;
        let id = upload.as_str().to_owned();
        self.capture(now, |client, bucket| {
            client
                .upload_part()
                .bucket(bucket)
                .key(object)
                .upload_id(id)
                .part_number(i32::from(part.get()))
                .content_length(len)
                .body(ByteStream::from(body))
                .customize()
                .interceptor(Signed(hash))
                .send()
        })
    }

    /// Completes an upload from its parts' ETags, in part order (the n-th is part n).
    ///
    /// # Errors
    /// [`RequestError::BadBatch`] for no parts or more than 10000.
    pub fn complete_multipart(
        &self,
        now: Timestamp,
        key: &FileKey,
        upload: &UploadId,
        etags: &[String],
    ) -> Result<HttpRequest, RequestError> {
        self.complete_multipart_if(now, key, upload, etags, Precondition::None)
    }

    /// [`Self::complete_multipart`], with `precondition` sent when it names one.
    ///
    /// # Errors
    /// As [`Self::complete_multipart`].
    pub fn complete_multipart_if(
        &self,
        now: Timestamp,
        key: &FileKey,
        upload: &UploadId,
        etags: &[String],
        precondition: Precondition,
    ) -> Result<HttpRequest, RequestError> {
        let max = usize::from(PartNumber::MAX_RAW);
        if etags.is_empty() || etags.len() > max {
            return Err(RequestError::BadBatch {
                len: etags.len(),
                max,
            });
        }
        let parts: Vec<CompletedPart> = (1_i32..)
            .zip(etags)
            .map(|(number, etag)| {
                CompletedPart::builder()
                    .part_number(number)
                    .e_tag(etag)
                    .build()
            })
            .collect();
        let object = self.object(key);
        let id = upload.as_str().to_owned();
        self.capture(now, |client, bucket| {
            client
                .complete_multipart_upload()
                .bucket(bucket)
                .key(object)
                .upload_id(id)
                .multipart_upload(
                    CompletedMultipartUpload::builder()
                        .set_parts(Some(parts))
                        .build(),
                )
                .set_if_none_match(precondition.if_none_match().map(str::to_owned))
                .send()
        })
    }

    /// Abandons an upload.
    ///
    /// # Errors
    /// [`RequestError::Unbuilt`].
    pub fn abort_multipart(
        &self,
        now: Timestamp,
        key: &FileKey,
        upload: &UploadId,
    ) -> Result<HttpRequest, RequestError> {
        let object = self.object(key);
        let id = upload.as_str().to_owned();
        self.capture(now, |client, bucket| {
            client
                .abort_multipart_upload()
                .bucket(bucket)
                .key(object)
                .upload_id(id)
                .send()
        })
    }

    /// Deletes up to `MAX_DELETE_KEYS` objects in quiet mode, with `Content-MD5`.
    ///
    /// # Errors
    /// [`RequestError::BadBatch`] for none or more than 1000.
    pub fn delete_objects(
        &self,
        now: Timestamp,
        keys: &[FileKey],
    ) -> Result<HttpRequest, RequestError> {
        if keys.is_empty() || keys.len() > MAX_DELETE_KEYS {
            return Err(RequestError::BadBatch {
                len: keys.len(),
                max: MAX_DELETE_KEYS,
            });
        }
        let objects = keys
            .iter()
            .map(|key| ObjectIdentifier::builder().key(self.object(key)).build())
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_bad| RequestError::Unbuilt)?;
        let delete = Delete::builder()
            .set_objects(Some(objects))
            .quiet(true)
            .build()
            .map_err(|_bad| RequestError::Unbuilt)?;
        self.capture(now, |client, bucket| {
            client
                .delete_objects()
                .bucket(bucket)
                .delete(delete)
                .customize()
                .interceptor(Md5OnDelete)
                .send()
        })
    }
}

/// What a HEAD tells.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct Head {
    /// `Content-Length`.
    pub size: u64,
    /// The stored created-at time, `None` when the object has no created-at time metadata.
    pub created_at: Option<Timestamp>,
}

/// Reads a HEAD answer.
///
/// # Errors
/// [`ResponseError::Malformed`] for no length or an answer that is not a HEAD's;
/// [`ResponseError::BadCreatedAt`] when the created-at time is present and does not parse.
pub fn parse_head(r: &HttpResponse) -> Result<Head, ResponseError> {
    let out = read(r, |client, bucket| async move {
        client
            .head_object()
            .bucket(bucket)
            .key("k")
            .send()
            .await
            .ok()
    })?;
    let size = out
        .content_length()
        .and_then(|len| u64::try_from(len).ok())
        .ok_or(ResponseError::Malformed)?;
    let created_at =
        crate::store::created_at_of(out.metadata()).map_err(|_bad| ResponseError::BadCreatedAt)?;
    Ok(Head { size, created_at })
}

/// Reads a CreateMultipartUpload answer: the upload's id.
///
/// # Errors
/// [`ResponseError::Malformed`].
pub fn parse_create(r: &HttpResponse) -> Result<UploadId, ResponseError> {
    read(r, |client, bucket| async move {
        let out = client
            .create_multipart_upload()
            .bucket(bucket)
            .key("k")
            .send()
            .await
            .ok()?;
        out.upload_id().map(|id| UploadId::new(id.to_owned()))
    })
}

/// Reads a CompleteMultipartUpload answer: the object's ETag. An error document inside a 200
/// fails here, as it fails the store.
///
/// # Errors
/// [`ResponseError::Malformed`].
pub fn parse_complete(r: &HttpResponse) -> Result<String, ResponseError> {
    read(r, |client, bucket| async move {
        let out = client
            .complete_multipart_upload()
            .bucket(bucket)
            .key("k")
            .upload_id("u")
            .send()
            .await
            .ok()?;
        out.e_tag().map(str::to_owned)
    })
}

/// The code of each entry of a DeleteObjects result that failed for a reason other than the
/// key being gone already, in the order the result lists them.
///
/// # Errors
/// [`ResponseError::Malformed`].
pub fn parse_delete_failure_codes(
    r: &HttpResponse,
) -> Result<Vec<(S3Code, Denial)>, ResponseError> {
    read(r, |client, bucket| async move {
        let delete = Delete::builder()
            .objects(ObjectIdentifier::builder().key("k").build().ok()?)
            .build()
            .ok()?;
        let out = client
            .delete_objects()
            .bucket(bucket)
            .delete(delete)
            .send()
            .await
            .ok()?;
        Some(
            out.errors()
                .iter()
                .map(|entry| {
                    let code = entry.code().unwrap_or_default();
                    let denial = Denial::new(Some(code), entry.message().unwrap_or_default());
                    (S3Code::from_name(code), denial)
                })
                .filter(|(code, _)| *code != S3Code::NoSuchKey)
                .collect(),
        )
    })
}

/// How many entries of a DeleteObjects result failed for a reason other than the key being
/// gone already.
///
/// # Errors
/// [`ResponseError::Malformed`].
pub fn parse_delete_failures(r: &HttpResponse) -> Result<usize, ResponseError> {
    parse_delete_failure_codes(r).map(|codes| codes.len())
}

/// Reads a ListObjectsV2 answer for `level` under `prefix`, as the store reads a page.
///
/// # Errors
/// [`ResponseError::Malformed`] for an answer that is not a listing, or a page the store
/// refuses (a key outside the level, a key listed twice, a truncated page with no token).
pub fn parse_list(
    r: &HttpResponse,
    prefix: &Prefix,
    level: Level,
) -> Result<ListPage, ResponseError> {
    let lead = level_prefix(prefix, level);
    let out = read(r, |client, bucket| async move {
        client
            .list_objects_v2()
            .bucket(bucket)
            .encoding_type(aws_sdk_s3::types::EncodingType::Url)
            .send()
            .await
            .ok()
    })?;
    page_of(lsr_core::StoreOp::List, &out, &lead, level)
        .map_err(|_refused| ResponseError::Malformed)
}

/// One page of open multipart uploads: each upload's full key and id, and the markers of the
/// next page when the listing is truncated.
pub(crate) type UploadsPage = (Vec<(String, UploadId)>, Option<(String, String)>);

/// Reads a ListMultipartUploads answer.
///
/// # Errors
/// [`ResponseError::Malformed`].
pub(crate) fn parse_uploads(r: &HttpResponse) -> Result<UploadsPage, ResponseError> {
    read(r, |client, bucket| async move {
        let out = client
            .list_multipart_uploads()
            .bucket(bucket)
            .send()
            .await
            .ok()?;
        let mut open = Vec::new();
        for upload in out.uploads() {
            open.push((
                upload.key()?.to_owned(),
                UploadId::new(upload.upload_id()?.to_owned()),
            ));
        }
        let next = if out.is_truncated() == Some(true) {
            Some((
                out.next_key_marker()?.to_owned(),
                out.next_upload_id_marker()?.to_owned(),
            ))
        } else {
            None
        };
        Some((open, next))
    })
}
#[cfg(test)]
mod tests {
    //! The request shapes the store depends on, as the SDK builds them: what a server checks
    //! an upload against (D222), what Go reads, and what a bare bucket keeps.

    use lsr_ltx::Txid;

    use super::*;
    use crate::config::{BucketName, Endpoint, UrlStyle};
    use crate::credentials::SecretString;

    const NOW: i64 = 1_369_353_600_000;

    fn now() -> Timestamp {
        Timestamp::from_unix_millis(NOW)
    }

    fn range(min: u64, max: u64) -> TxidRange {
        TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap()
    }

    fn key(level: u8, min: u64, max: u64) -> FileKey {
        FileKey::new(Level::new(level).unwrap(), range(min, max))
    }

    fn upload() -> UploadId {
        UploadId::new("abc".to_owned())
    }

    fn credentials() -> S3Credentials {
        S3Credentials::new(
            "AKIAIOSFODNN7EXAMPLE".to_owned(),
            SecretString::new("wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_owned()),
        )
    }

    fn builder_with(endpoint: &str, prefix: &str, style: Option<UrlStyle>) -> RequestBuilder {
        let mut config = S3Config::new(
            Endpoint::new(endpoint).unwrap(),
            BucketName::new("examplebucket").unwrap(),
            Prefix::new(prefix).unwrap(),
        );
        if let Some(style) = style {
            // MinIO is asked for every upload and the caller filters; this one sends the prefix.
            config = config.with_style(style).with_provider(Provider::Other);
        }
        RequestBuilder::new(&config, &credentials()).unwrap()
    }

    fn minio() -> RequestBuilder {
        builder_with("http://localhost:9000", "db/one", None)
    }

    fn tigris() -> RequestBuilder {
        builder_with("https://fly.storage.tigris.dev", "db/one", None)
    }

    fn query(req: &HttpRequest, name: &str) -> Option<String> {
        req.url()
            .query_pairs()
            .find(|(have, _)| have == name)
            .map(|(_, value)| value.into_owned())
    }

    fn signed(req: &HttpRequest) -> Vec<String> {
        req.header("authorization")
            .and_then(|auth| auth.split_once("SignedHeaders="))
            .and_then(|(_, rest)| rest.split(',').next())
            .map(|list| list.split(';').map(str::to_owned).collect())
            .unwrap_or_default()
    }

    fn every_request(b: &RequestBuilder) -> Vec<HttpRequest> {
        let k = key(1, 1, 5);
        let etags = vec!["\"d41d8cd98f00b204e9800998ecf8427e\"".to_owned()];
        vec![
            b.list_page(now(), Level::ZERO, Some(range(1, 2)), PageLimit::MAX)
                .unwrap(),
            b.list_uploads(now(), None).unwrap(),
            b.head(now(), &k).unwrap(),
            b.get_range(now(), &k, 10, ReadLen::new(100).unwrap())
                .unwrap(),
            b.put_object(now(), &k, b"hello".to_vec(), now()).unwrap(),
            b.put_object_if(now(), &k, b"new".to_vec(), now(), Precondition::KeyIsFree)
                .unwrap(),
            b.create_multipart(now(), &k, now()).unwrap(),
            b.upload_part(
                now(),
                &k,
                &upload(),
                PartNumber::new(1).unwrap(),
                vec![1, 2, 3],
            )
            .unwrap(),
            b.complete_multipart(now(), &k, &upload(), &etags).unwrap(),
            b.abort_multipart(now(), &k, &upload()).unwrap(),
            b.delete_objects(now(), &[k]).unwrap(),
        ]
    }

    /// The integrity gate (D222): every request signs the SHA-256 of the body it sends, in
    /// `x-amz-content-sha256`, never `UNSIGNED-PAYLOAD` or a streaming trailer, and no request
    /// carries an SDK checksum of its own.
    #[test]
    fn every_request_signs_the_hash_of_its_own_body() {
        for req in every_request(&minio()) {
            let want = PayloadHash::of(req.body()).to_hex();
            assert_eq!(
                req.header("x-amz-content-sha256"),
                Some(want.as_str()),
                "{req:?}"
            );
            assert!(
                signed(&req)
                    .iter()
                    .any(|name| name == "x-amz-content-sha256")
            );
            assert!(req.header("content-encoding").is_none(), "{req:?}");
            assert!(req.header("x-amz-trailer").is_none(), "{req:?}");
            assert!(
                req.headers()
                    .iter()
                    .all(|(name, _)| !name.starts_with("x-amz-checksum")),
                "{req:?} {:?}",
                req.headers()
            );
        }
    }

    /// Every header a server checks is signed: the `x-amz-*` headers, `host`, the digest and
    /// the condition. The SDK's bookkeeping (`amz-sdk-*`, `user-agent`) goes unsigned, which
    /// MinIO and S3 accept.
    #[test]
    fn every_header_a_server_checks_is_signed() {
        for b in [minio(), tigris()] {
            for req in every_request(&b) {
                let signed = signed(&req);
                assert!(signed.iter().any(|name| name == "host"), "{req:?}");
                // No server-side encryption is asked for: the bucket's default applies.
                assert!(
                    req.headers()
                        .iter()
                        .all(|(name, _)| !name.starts_with("x-amz-server-side-encryption")),
                    "{req:?}"
                );
                for (name, _) in req.headers() {
                    let checked = name.starts_with("x-amz-")
                        || name == "content-md5"
                        || name == "if-none-match"
                        || name == "range"
                        || name == "x-tigris-consistent";
                    assert!(
                        !checked || signed.contains(name),
                        "{name} unsigned: {req:?}"
                    );
                }
            }
        }
    }

    #[test]
    fn tigris_requests_ask_for_consistent_reads() {
        for req in every_request(&minio()) {
            assert_eq!(req.header("x-tigris-consistent"), None);
        }
        for req in every_request(&tigris()) {
            assert_eq!(req.header("x-tigris-consistent"), Some("true"));
        }
    }

    /// Temporary credentials put their session token in a signed header, never in the URL.
    #[test]
    fn a_session_token_is_a_signed_header() {
        let config = S3Config::new(
            Endpoint::new("http://localhost:9000").unwrap(),
            BucketName::new("examplebucket").unwrap(),
            Prefix::new("db/one").unwrap(),
        );
        let credentials =
            credentials().with_session_token(SecretString::new("the-token".to_owned()));
        let b = RequestBuilder::new(&config, &credentials).unwrap();
        let req = b.head(now(), &key(0, 1, 1)).unwrap();
        assert_eq!(req.header("x-amz-security-token"), Some("the-token"));
        assert!(!req.url().as_str().contains("the-token"));
        assert!(
            signed(&req)
                .iter()
                .any(|name| name == "x-amz-security-token")
        );
        let plain = minio().head(now(), &key(0, 1, 1)).unwrap();
        assert_eq!(plain.header("x-amz-security-token"), None);
    }

    /// A PUT carries its length, its signed hash and the created-at time Go reads
    /// (millisecond RFC 3339 with `Z`, rc.go:892-898), and the condition when it has one.
    #[test]
    fn put_carries_length_hash_and_created_at() {
        let k = key(0, 1, 1);
        let created_at = Timestamp::from_unix_millis(1_795_182_585_566);
        let req = minio()
            .put_object(now(), &k, b"hello".to_vec(), created_at)
            .unwrap();
        assert_eq!(req.method(), Method::Put);
        assert_eq!(req.header("content-length"), Some("5"));
        assert_eq!(
            req.header("x-amz-content-sha256"),
            Some("2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824")
        );
        assert_eq!(req.header("content-md5"), None);
        assert_eq!(req.header("if-none-match"), None);
        assert_eq!(
            req.header("x-amz-meta-litestream-timestamp"),
            Some("2026-11-20T13:49:45.566Z")
        );
        assert_eq!(req.body(), b"hello");
        let empty = minio()
            .put_object(now(), &k, Vec::new(), created_at)
            .unwrap();
        assert_eq!(empty.header("content-length"), Some("0"));
        assert_eq!(
            empty.header("x-amz-content-sha256"),
            Some(PayloadHash::of(&[]).to_hex().as_str())
        );
        let new = minio()
            .put_object_if(
                now(),
                &k,
                b"x".to_vec(),
                created_at,
                Precondition::KeyIsFree,
            )
            .unwrap();
        assert_eq!(new.header("if-none-match"), Some("*"));
    }

    #[test]
    fn list_page_seeks_with_start_after_and_url_encoded_keys() {
        let b = minio();
        let first = b
            .list_page(now(), Level::ZERO, None, PageLimit::MAX)
            .unwrap();
        assert_eq!(query(&first, "list-type").as_deref(), Some("2"));
        assert_eq!(query(&first, "encoding-type").as_deref(), Some("url"));
        assert_eq!(query(&first, "prefix").as_deref(), Some("db/one/0000/"));
        assert_eq!(query(&first, "max-keys").as_deref(), Some("1000"));
        assert_eq!(query(&first, "start-after"), None);
        assert_eq!(query(&first, "delimiter"), None);
        let next = b
            .list_page(now(), Level::ZERO, Some(range(3, 7)), PageLimit::MAX)
            .unwrap();
        assert_eq!(
            query(&next, "start-after").as_deref(),
            Some("db/one/0000/0000000000000003-0000000000000007.ltx")
        );
        let more = b
            .list_continue(now(), Level::ZERO, "t", PageLimit::MAX)
            .unwrap();
        assert_eq!(query(&more, "continuation-token").as_deref(), Some("t"));
        assert_eq!(query(&more, "start-after"), None);
    }

    #[test]
    fn multipart_part_and_complete_shapes() {
        let b = minio();
        let k = key(1, 1, 5);
        let part = b
            .upload_part(
                now(),
                &k,
                &upload(),
                PartNumber::new(3).unwrap(),
                vec![0; 4],
            )
            .unwrap();
        assert_eq!(query(&part, "partNumber").as_deref(), Some("3"));
        assert_eq!(query(&part, "uploadId").as_deref(), Some("abc"));
        assert_eq!(part.header("content-md5"), None);
        let etags = vec!["\"a\"".to_owned(), "\"b\"".to_owned()];
        let done = b.complete_multipart(now(), &k, &upload(), &etags).unwrap();
        let body = String::from_utf8(done.body().to_vec()).unwrap();
        assert!(
            body.find("<PartNumber>1</PartNumber>").unwrap()
                < body.find("<PartNumber>2</PartNumber>").unwrap(),
            "{body}"
        );
        assert_eq!(
            done.header("content-length"),
            Some(body.len().to_string().as_str())
        );
        let create = b.create_multipart(now(), &k, now()).unwrap();
        assert!(create.header("x-amz-meta-litestream-timestamp").is_some());
    }

    /// A batch delete is quiet and carries `Content-MD5` over its body, as Go sends it; the
    /// batches are bounded.
    #[test]
    fn batches_are_bounded_and_a_delete_carries_its_md5() {
        let b = minio();
        let k = key(0, 1, 1);
        assert_eq!(
            b.delete_objects(now(), &[]).unwrap_err(),
            RequestError::BadBatch { len: 0, max: 1000 }
        );
        assert_eq!(
            b.delete_objects(now(), &vec![k; 1001]).unwrap_err(),
            RequestError::BadBatch {
                len: 1001,
                max: 1000
            }
        );
        let req = b.delete_objects(now(), &vec![k; 1000]).unwrap();
        assert_eq!(req.method(), Method::Post);
        let md5 = {
            use base64::Engine as _;
            use md5::Digest as _;
            base64::engine::general_purpose::STANDARD.encode(md5::Md5::digest(req.body()))
        };
        assert_eq!(req.header("content-md5"), Some(md5.as_str()));
        assert!(String::from_utf8_lossy(req.body()).contains("<Quiet>true</Quiet>"));
        assert_eq!(
            b.complete_multipart(now(), &k, &upload(), &[]).unwrap_err(),
            RequestError::BadBatch {
                len: 0,
                max: 10_000
            }
        );
    }

    /// With no path, the object URL has an empty first segment (`/examplebucket//0000/<file>`
    /// in path style, `//0000/<file>` in virtual-host style), and the listings ask for
    /// `/0000/` and `/`. Go's keys are the same.
    #[test]
    fn a_bare_bucket_keeps_the_leading_slash_in_every_request() {
        let file = "0000000000000001-0000000000000001.ltx";
        let k = key(0, 1, 1);
        for (style, endpoint, path) in [
            (
                UrlStyle::Path,
                "http://localhost:9000",
                format!("/examplebucket//0000/{file}"),
            ),
            (
                UrlStyle::VirtualHost,
                "https://s3.example.com",
                format!("//0000/{file}"),
            ),
        ] {
            let b = builder_with(endpoint, "", Some(style));
            let list = b
                .list_page(now(), Level::ZERO, Some(range(1, 1)), PageLimit::MAX)
                .unwrap();
            assert_eq!(
                query(&list, "prefix").as_deref(),
                Some("/0000/"),
                "{style:?}"
            );
            assert_eq!(
                query(&list, "start-after"),
                Some(format!("/0000/{file}")),
                "{style:?}"
            );
            let uploads = b.list_uploads(now(), None).unwrap();
            assert_eq!(query(&uploads, "prefix").as_deref(), Some("/"), "{style:?}");
            let etags = vec!["\"d41d8cd98f00b204e9800998ecf8427e\"".to_owned()];
            for request in [
                b.head(now(), &k).unwrap(),
                b.get_range(now(), &k, 0, ReadLen::new(1).unwrap()).unwrap(),
                b.put_object(now(), &k, b"x".to_vec(), now()).unwrap(),
                b.create_multipart(now(), &k, now()).unwrap(),
                b.upload_part(now(), &k, &upload(), PartNumber::new(1).unwrap(), vec![1])
                    .unwrap(),
                b.complete_multipart(now(), &k, &upload(), &etags).unwrap(),
                b.abort_multipart(now(), &k, &upload()).unwrap(),
            ] {
                assert_eq!(request.url().path(), path, "{style:?} {request:?}");
            }
            let delete = b.delete_objects(now(), &[k, key(1, 2, 3)]).unwrap();
            let body = String::from_utf8(delete.body().to_vec()).unwrap();
            assert!(
                body.contains(&format!("<Key>/0000/{file}</Key>"))
                    && body.contains("<Key>/0001/0000000000000002-0000000000000003.ltx</Key>"),
                "{style:?} {body}"
            );
        }
    }

    /// The look at `./0000/` names it in the query, the dot sent as it is and signed: the
    /// same look without the dot signs otherwise.
    #[test]
    fn a_listing_of_the_dot_folder_keeps_and_signs_the_dot() {
        let b = builder_with("http://localhost:9000", "", Some(UrlStyle::Path));
        for lead in ["./000", "./0000/"] {
            let sent = b
                .list_lead(now(), lead, (None, None), PageLimit::ONE)
                .unwrap();
            assert_eq!(query(&sent, "prefix").as_deref(), Some(lead));
            let undotted = b
                .list_lead(
                    now(),
                    lead.trim_start_matches("./"),
                    (None, None),
                    PageLimit::ONE,
                )
                .unwrap();
            assert_ne!(
                sent.header("authorization"),
                undotted.header("authorization"),
                "the dot is signed"
            );
        }
    }

    /// An answer is read as the store reads it: a HEAD's length and created-at time, and an
    /// error document inside a 200 to a complete is no ETag.
    #[test]
    fn answers_read_back_through_the_sdk() {
        let head = HttpResponse::new(
            200,
            vec![
                ("content-length".to_owned(), "5".to_owned()),
                (
                    "x-amz-meta-litestream-timestamp".to_owned(),
                    "2026-11-20T13:49:45.566Z".to_owned(),
                ),
            ],
            Vec::new(),
            true,
        );
        assert_eq!(
            parse_head(&head),
            Ok(Head {
                size: 5,
                created_at: Some(Timestamp::from_unix_millis(1_795_182_585_566)),
            })
        );
        let bad = HttpResponse::new(
            200,
            vec![
                ("content-length".to_owned(), "5".to_owned()),
                (
                    "x-amz-meta-litestream-timestamp".to_owned(),
                    "yesterday".to_owned(),
                ),
            ],
            Vec::new(),
            true,
        );
        assert_eq!(parse_head(&bad), Err(ResponseError::BadCreatedAt));
        let error_in_ok = HttpResponse::new(
            200,
            Vec::new(),
            b"<Error><Code>InternalError</Code><Message>m</Message></Error>".to_vec(),
            true,
        );
        assert_eq!(parse_complete(&error_in_ok), Err(ResponseError::Malformed));
    }
}
