//! What a request is, as the store's transports take it, and the keys it names.
//!
//! The requests themselves are built and signed by the AWS SDK (`sdk.rs`); a transport
//! receives each as an [`HttpRequest`]: method, URL, headers, body. Nothing here prints a URL,
//! a header value or a body: [`HttpRequest`]'s `Debug` is the method and the path, because
//! the headers hold the signature and, for temporary credentials, the session token.

use std::fmt;

use bytes::Bytes;
use lsr_core::{FileKey, Level, ReadLen};
use lsr_ltx::TxidRange;
use url::Url;

use crate::config::Prefix;

#[cfg(feature = "testing")]
mod raw;
#[cfg(feature = "testing")]
mod tamper;

#[cfg(feature = "testing")]
pub use raw::{OpenUpload, abandon_upload, abort_upload, open_uploads};

/// Go's `MaxKeys`: the most one DeleteObjects may name.
pub(crate) const MAX_DELETE_KEYS: usize = 1000;

// S3's DeleteObjects cap, and room for a whole delete job (core keeps one under
// `MAX_DELETE`) in one request.
const _: () = assert!(MAX_DELETE_KEYS <= 1000);
const _: () = assert!(MAX_DELETE_KEYS >= lsr_core::MAX_DELETE);

/// The object metadata key Go stores a file's timestamp under, without the `x-amz-meta-`
/// prefix the header carries.
pub(crate) const CREATED_AT_KEY: &str = "litestream-timestamp";

/// An HTTP method a request uses.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Method {
    /// `GET`.
    Get,
    /// `HEAD`.
    Head,
    /// `PUT`.
    Put,
    /// `POST`.
    Post,
    /// `DELETE`.
    Delete,
}

impl Method {
    /// The method's name on the wire, for a request built by hand in a test.
    #[cfg(any(test, feature = "testing"))]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::Get => "GET",
            Self::Head => "HEAD",
            Self::Put => "PUT",
            Self::Post => "POST",
            Self::Delete => "DELETE",
        }
    }
}

/// A request ready to send: the URL, the exact headers to send (signature included), the body.
#[derive(Clone, PartialEq, Eq)]
pub struct HttpRequest {
    method: Method,
    url: Url,
    headers: Vec<(String, String)>,
    /// Shared, so the buffer of a part held for a second try is lent to its request and comes
    /// back (`upload.rs`), never copied.
    body: Bytes,
}

impl HttpRequest {
    /// A request with these parts: one the SDK signed (`sdk.rs`), or one a test server read.
    pub(crate) fn new(
        method: Method,
        url: Url,
        headers: Vec<(String, String)>,
        body: Bytes,
    ) -> Self {
        Self {
            method,
            url,
            headers,
            body,
        }
    }

    /// A request as a test server read it off a socket, for [`FakeS3`](crate::FakeS3).
    #[cfg(feature = "testing")]
    #[must_use]
    pub fn from_wire<N: Into<String>>(
        method: Method,
        url: Url,
        headers: Vec<(N, String)>,
        body: Vec<u8>,
    ) -> Self {
        let headers = headers
            .into_iter()
            .map(|(name, value)| (name.into(), value))
            .collect();
        Self::new(method, url, headers, body.into())
    }

    /// A request with no body, for a transport's own tests.
    #[cfg(test)]
    pub(crate) fn for_test(method: Method, url: Url, headers: Vec<(&'static str, String)>) -> Self {
        Self::with_body(method, url, headers, Vec::new())
    }

    /// A request with `body`, for a transport's own tests.
    #[cfg(test)]
    pub(crate) fn with_body(
        method: Method,
        url: Url,
        headers: Vec<(&'static str, String)>,
        body: Vec<u8>,
    ) -> Self {
        let headers = headers
            .into_iter()
            .map(|(name, value)| (name.to_owned(), value))
            .collect();
        Self::new(method, url, headers, body.into())
    }

    /// The same request to another URL, for tests that point it at a local socket.
    #[cfg(test)]
    pub(crate) fn with_url(mut self, url: Url) -> Self {
        self.url = url;
        self
    }

    /// The method.
    #[must_use]
    pub fn method(&self) -> Method {
        self.method
    }

    /// The URL. Holds the bucket and key: never log it.
    #[must_use]
    pub fn url(&self) -> &Url {
        &self.url
    }

    /// The headers to send, names lowercase, exactly these and no others.
    #[must_use]
    pub fn headers(&self) -> &[(String, String)] {
        &self.headers
    }

    /// One header's value.
    #[must_use]
    pub fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(have, _)| have.eq_ignore_ascii_case(name))
            .map(|(_, value)| value.as_str())
    }

    /// The body.
    #[must_use]
    pub fn body(&self) -> &[u8] {
        &self.body
    }

    /// The body, shared: a client sends it without a copy.
    pub(crate) fn shared_body(&self) -> &Bytes {
        &self.body
    }

    /// Gives a request built without its body the body read for it
    /// ([`StreamedRequest::into_buffered`](crate::StreamedRequest::into_buffered)).
    pub(crate) fn set_body(&mut self, body: impl Into<Bytes>) {
        self.body = body.into();
    }
}

impl fmt::Debug for HttpRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "HttpRequest {{ method: {:?}, path: {:?} }}",
            self.method,
            self.url.path()
        )
    }
}

/// The id a store gave a multipart upload.
#[derive(Clone, PartialEq, Eq)]
pub struct UploadId(String);

impl UploadId {
    /// Wraps an id read from a create response.
    #[must_use]
    pub fn new(id: String) -> Self {
        Self(id)
    }

    /// The id as sent in the query of later requests.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for UploadId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("UploadId(..)")
    }
}

/// The key of an object: `<prefix>/<level as 4 hex digits>/<file name>`, Go's
/// `c.Path + "/" + fmt.Sprintf("%04x/%s", level, filename)` (rc.go:702).
#[must_use]
pub fn object_key(prefix: &Prefix, key: &FileKey) -> String {
    format!("{}{}", level_prefix(prefix, key.level()), key.file_name())
}

/// What every key of a level starts with, trailing slash included (rc.go:1575).
#[must_use]
pub fn level_prefix(prefix: &Prefix, level: Level) -> String {
    format!("{}{:04x}/", prefix.dir(), level.get())
}

/// The key a listing seeks past to start after `cursor`: the cursor's own full key.
#[must_use]
pub(crate) fn start_after(prefix: &Prefix, level: Level, cursor: TxidRange) -> String {
    format!("{}{}.ltx", level_prefix(prefix, level), cursor)
}

/// `Range: bytes=<offset>-<end>`. The end saturates at `u64::MAX`, which is
/// valid HTTP; Go computes `off+size-1` unchecked (rc.go:693-707).
#[must_use]
pub(crate) fn range_header(offset: u64, len: ReadLen) -> String {
    let end = offset.saturating_add(len.get().saturating_sub(1));
    format!("bytes={offset}-{end}")
}

/// A condition a write asks the bucket to check before it publishes.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Precondition {
    /// No condition: the write replaces whatever the key holds.
    None,
    /// `If-None-Match: *`: publish only into a free key, else 412
    /// `PreconditionFailed` and nothing changes.
    KeyIsFree,
}

impl Precondition {
    /// The `If-None-Match` value the write sends, `None` for no condition.
    pub(crate) const fn if_none_match(self) -> Option<&'static str> {
        match self {
            Self::None => None,
            Self::KeyIsFree => Some("*"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsr_core::parse_file_name;
    use lsr_ltx::Txid;
    use proptest::prelude::*;

    fn range(min: u64, max: u64) -> TxidRange {
        TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap()
    }

    fn key(level: u8, min: u64, max: u64) -> FileKey {
        FileKey::new(Level::new(level).unwrap(), range(min, max))
    }

    #[test]
    fn object_key_matches_go() {
        let prefix = Prefix::new("db/one").unwrap();
        let cases = [
            (0, 1, 1, "db/one/0000/0000000000000001-0000000000000001.ltx"),
            (
                1,
                1,
                0x20,
                "db/one/0001/0000000000000001-0000000000000020.ltx",
            ),
            (
                9,
                0xff,
                u64::MAX,
                "db/one/0009/00000000000000ff-ffffffffffffffff.ltx",
            ),
        ];
        for (level, min, max, want) in cases {
            assert_eq!(object_key(&prefix, &key(level, min, max)), want);
        }
        assert_eq!(
            level_prefix(&prefix, Level::new(9).unwrap()),
            "db/one/0009/"
        );
        assert_eq!(
            start_after(&prefix, Level::ZERO, range(3, 7)),
            "db/one/0000/0000000000000003-0000000000000007.ltx"
        );
    }

    /// With no path Go's expression is `"" + "/" + "0000/<file>"`: the key starts with a slash,
    /// and so does the listing prefix (rc.go:702, 1326, 1575).
    #[test]
    fn object_key_matches_go_with_no_path() {
        let bare = Prefix::new("").unwrap();
        assert_eq!(
            object_key(&bare, &key(0, 1, 1)),
            "/0000/0000000000000001-0000000000000001.ltx"
        );
        assert_eq!(
            object_key(&bare, &key(9, 0xff, u64::MAX)),
            "/0009/00000000000000ff-ffffffffffffffff.ltx"
        );
        assert_eq!(level_prefix(&bare, Level::new(9).unwrap()), "/0009/");
        assert_eq!(
            start_after(&bare, Level::ZERO, range(3, 7)),
            "/0000/0000000000000003-0000000000000007.ltx"
        );
    }

    #[test]
    fn range_header_saturates() {
        let one = ReadLen::new(1).unwrap();
        let big = ReadLen::new(16 * 1024 * 1024).unwrap();
        assert_eq!(range_header(0, one), "bytes=0-0");
        assert_eq!(range_header(10, one), "bytes=10-10");
        assert_eq!(range_header(0, big), "bytes=0-16777215");
        assert_eq!(
            range_header(u64::MAX - 1, one),
            format!("bytes={0}-{0}", u64::MAX - 1)
        );
        assert_eq!(
            range_header(u64::MAX - 1, big),
            format!("bytes={}-{}", u64::MAX - 1, u64::MAX)
        );
        assert_eq!(
            range_header(u64::MAX, big),
            format!("bytes={0}-{0}", u64::MAX)
        );
    }

    proptest! {
        #[test]
        fn object_key_round_trips(level in 0u8..=9, min in 1u64.., len in 0u64..1000) {
            let max = min.saturating_add(len);
            for text in ["p/q", ""] {
                let prefix = Prefix::new(text).unwrap();
                let k = key(level, min, max);
                let full = object_key(&prefix, &k);
                let name = full.strip_prefix(level_prefix(&prefix, k.level()).as_str()).unwrap();
                prop_assert_eq!(parse_file_name(name).unwrap(), k.range());
                // The empty prefix is the same key under a leading slash, not a different shape.
                prop_assert_eq!(full, format!("{text}/{level:04x}/{}", k.file_name()));
            }
        }

        #[test]
        fn range_header_is_a_valid_range(offset in any::<u64>(), len in 1u32..=ReadLen::MAX_RAW) {
            let text = range_header(offset, ReadLen::new(len).unwrap());
            let (start, end) = text.strip_prefix("bytes=").unwrap().split_once('-').unwrap();
            let (start, end): (u64, u64) = (start.parse().unwrap(), end.parse().unwrap());
            prop_assert_eq!(start, offset);
            prop_assert!(end >= start);
        }
    }
}
