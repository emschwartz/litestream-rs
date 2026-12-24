//! What a response means: S3 status and error code to [`StoreError`].
//!
//! Pure functions over [`HttpResponse`]. Nothing here keeps a URL or a header value: the result
//! holds a status, a [`FileKey`], a closed [`S3Code`] or, for an access refusal, the provider's
//! error code and message cut to a bound ([`Denial`]).
//!
//! A code that names an access refusal decides before the status, since S3
//! sends unrelated refusals under one status (403) and one refusal under
//! several (`ExpiredToken` is 400 or 403 by provider). Every refusal is one
//! [`StoreError::Denied`] carrying the provider's own words, which tell a person what to fix
//! (`docs/decisions/D611.md`):
//!
//! | Seen | Class |
//! |---|---|
//! | `InvalidAccessKeyId`, `SignatureDoesNotMatch`, `ExpiredToken`, `InvalidToken`, `TokenRefreshRequired`, any 401 | `Denied` |
//! | `AccessDenied`, `AllAccessDisabled`, a 403 with no code or another code; `KMS.DisabledException`, `KMS.InvalidKeyUsageException`, `KMS.KMSInvalidStateException`, `KMS.NotFoundException` (400) | `Denied` |
//! | `RequestTimeTooSkewed`, `ExpiredRequest` | `Denied` |
//! | `NoSuchBucket`, any status, keyed or not | `Denied` |
//! | a 301, `PermanentRedirect`, `IncorrectEndpoint`, or `AuthorizationHeaderMalformed` naming a region: the signing region is not the bucket's | `Denied`, saying which region to set |
//! | a TLS handshake or certificate failure | `Denied` |
//! | `InvalidObjectState` (403, an archived object) | `Refused` |
//! | 429 or `SlowDown` | `Throttled` |
//! | 404 on a keyed request with `NoSuchKey` or no code | `NotFound` |
//! | other 404, 501, other 3xx, other 4xx, `InvalidDigest`, `InvalidRange`, `NoSuchUpload` | `Refused` |
//! | 400 `BadDigest` or `XAmzContentSHA256Mismatch`; 400 `InvalidPart` (a part's ETag is not the one the store holds) | `Corrupt` |
//! | 408, `RequestTimeout` (S3's 400 for a body that stopped arriving), 5xx, a body cut short (any status), a timeout, reset, refused connection or other I/O | `Transient` |
//!
//! A DeleteObjects result lists a code per key it could not delete; those
//! follow the same rule ([`classify_delete_failures`]), so object lock
//! refusing one delete is a permission, never a transient failure.

use std::io;
use std::time::Duration;

use lsr_core::{CorruptCause, Denial, FileKey, PartNumber, StoreError, StoreOp};

use crate::transport::{HttpResponse, TransportError};

/// The S3 error codes that change a decision; every other code is `Other`.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum S3Code {
    /// `NoSuchKey`.
    NoSuchKey,
    /// `NoSuchUpload`: the multipart upload id is unknown (finished or aborted).
    NoSuchUpload,
    /// `NoSuchBucket`.
    NoSuchBucket,
    /// `SlowDown`.
    SlowDown,
    /// `RequestTimeout` or `RequestTimeoutException`: the request's body stopped arriving.
    RequestTimeout,
    /// `AccessDenied`.
    AccessDenied,
    /// `InvalidAccessKeyId`.
    InvalidAccessKeyId,
    /// `SignatureDoesNotMatch`.
    SignatureDoesNotMatch,
    /// `ExpiredToken`.
    ExpiredToken,
    /// `InvalidToken`: the session token is malformed.
    InvalidToken,
    /// `TokenRefreshRequired`: the session token must be refreshed.
    TokenRefreshRequired,
    /// `AllAccessDisabled`: every access to the bucket is disabled.
    AllAccessDisabled,
    /// `RequestTimeTooSkewed`.
    RequestTimeTooSkewed,
    /// `ExpiredRequest`: R2's answer to a signed URL past its expiry, which for this
    /// store's five-minute signatures means the host clock is behind.
    ExpiredRequest,
    /// The KMS key the request needs cannot be used: `KMS.DisabledException`,
    /// `KMS.InvalidKeyUsageException`, `KMS.KMSInvalidStateException` or
    /// `KMS.NotFoundException`, each 400 in S3's published error list.
    KmsKeyUnusable,
    /// `InvalidObjectState`: the object is in an archive tier and must be
    /// restored before it can be read.
    InvalidObjectState,
    /// `BadDigest`, or `XAmzContentSHA256Mismatch`: the body does not match the digest
    /// sent with it (its Content-MD5, or the SHA-256 it was signed with).
    BadDigest,
    /// `InvalidDigest`: the Content-MD5 itself is malformed.
    InvalidDigest,
    /// `InvalidPart`: a CompleteMultipartUpload named a part, or a part's ETag, that the
    /// store does not hold. The store checked each part against its signed SHA-256, so the
    /// ETag that came back was not the store's: the upload is redone, never published.
    InvalidPart,
    /// `InvalidRange`.
    InvalidRange,
    /// `PreconditionFailed`: a conditional write found its condition false
    /// (for `If-None-Match: *`, the key is taken).
    PreconditionFailed,
    /// `ConditionalRequestConflict`: another conditional write to the key is
    /// in flight (AWS); worth trying again.
    ConditionalRequestConflict,
    /// `NotImplemented`: the provider does not support a header the request
    /// sent, such as a conditional one.
    NotImplemented,
    /// `XMinioInvalidResourceName`: MinIO takes no name with a `.` or `..` segment.
    InvalidResourceName,
    /// `IncorrectEndpoint` or `PermanentRedirect`: the bucket lives in another region.
    WrongRegion,
    /// `AuthorizationHeaderMalformed`: S3 sends it for a signing region that is not the bucket's, and
    /// for other faults in the header.
    AuthorizationMalformed,
    /// Any code not listed.
    Other,
}

impl S3Code {
    /// The code for a name from an `<Code>` element.
    #[must_use]
    pub fn from_name(name: &str) -> Self {
        match name {
            "NoSuchKey" => Self::NoSuchKey,
            "NoSuchUpload" => Self::NoSuchUpload,
            "NoSuchBucket" => Self::NoSuchBucket,
            "SlowDown" => Self::SlowDown,
            "RequestTimeout" | "RequestTimeoutException" => Self::RequestTimeout,
            "AccessDenied" => Self::AccessDenied,
            "InvalidAccessKeyId" => Self::InvalidAccessKeyId,
            "SignatureDoesNotMatch" => Self::SignatureDoesNotMatch,
            "ExpiredToken" => Self::ExpiredToken,
            "InvalidToken" => Self::InvalidToken,
            "TokenRefreshRequired" => Self::TokenRefreshRequired,
            "AllAccessDisabled" => Self::AllAccessDisabled,
            "RequestTimeTooSkewed" => Self::RequestTimeTooSkewed,
            "ExpiredRequest" => Self::ExpiredRequest,
            "KMS.DisabledException"
            | "KMS.InvalidKeyUsageException"
            | "KMS.KMSInvalidStateException"
            | "KMS.NotFoundException" => Self::KmsKeyUnusable,
            "InvalidObjectState" => Self::InvalidObjectState,
            "BadDigest" | "XAmzContentSHA256Mismatch" => Self::BadDigest,
            "InvalidDigest" => Self::InvalidDigest,
            "InvalidPart" => Self::InvalidPart,
            "InvalidRange" => Self::InvalidRange,
            "PreconditionFailed" => Self::PreconditionFailed,
            "ConditionalRequestConflict" => Self::ConditionalRequestConflict,
            "NotImplemented" => Self::NotImplemented,
            "XMinioInvalidResourceName" => Self::InvalidResourceName,
            "IncorrectEndpoint" | "PermanentRedirect" => Self::WrongRegion,
            "AuthorizationHeaderMalformed" => Self::AuthorizationMalformed,
            _ => Self::Other,
        }
    }

    /// The code in an error body, `None` when it has no `<Code>` (a HEAD has no body).
    #[must_use]
    pub fn from_body(body: &[u8]) -> Option<Self> {
        let text = std::str::from_utf8(body).ok()?;
        let (_, rest) = text.split_once("<Code>")?;
        let (name, _) = rest.split_once("</Code>")?;
        Some(Self::from_name(name.trim()))
    }

    /// The access refusal a code names, whatever the status: `ExpiredToken` is 400 or 403 by
    /// provider.
    const fn is_denial(self) -> bool {
        match self {
            Self::InvalidAccessKeyId
            | Self::SignatureDoesNotMatch
            | Self::ExpiredToken
            | Self::InvalidToken
            | Self::TokenRefreshRequired
            | Self::AccessDenied
            | Self::AllAccessDisabled
            | Self::KmsKeyUnusable
            | Self::RequestTimeTooSkewed
            | Self::ExpiredRequest
            | Self::NoSuchBucket => true,
            Self::NoSuchKey
            | Self::NoSuchUpload
            | Self::SlowDown
            | Self::RequestTimeout
            | Self::InvalidObjectState
            | Self::BadDigest
            | Self::InvalidDigest
            | Self::InvalidPart
            | Self::InvalidRange
            | Self::PreconditionFailed
            | Self::ConditionalRequestConflict
            | Self::NotImplemented
            | Self::InvalidResourceName
            | Self::WrongRegion
            | Self::AuthorizationMalformed
            | Self::Other => false,
        }
    }
}

/// The text between `<name>` and `</name>` in an error body, `None` when the body has no such
/// element or is not text.
fn body_element<'a>(body: &'a str, name: &str) -> Option<&'a str> {
    let (_, rest) = body.split_once(&format!("<{name}>"))?;
    let (text, _) = rest.split_once(&format!("</{name}>"))?;
    Some(text.trim())
}

/// The provider's own words for a refusal: the error body's `<Code>` and `<Message>`, or the
/// status when the response (a HEAD's) has no body.
fn denial_of(r: &HttpResponse) -> Denial {
    let body = std::str::from_utf8(r.body()).unwrap_or("");
    let (code, message) = (body_element(body, "Code"), body_element(body, "Message"));
    if code.is_none() && message.is_none() {
        return Denial::said(&format!("HTTP status {}", r.status()));
    }
    Denial::new(code, message.unwrap_or(""))
}

/// The refusal for a request signed for a region the bucket is not in: a 301, `PermanentRedirect`
/// or `IncorrectEndpoint`, or `AuthorizationHeaderMalformed` that names a region. It names the
/// region S3 reported (`x-amz-bucket-region`, else the body's `<Region>`) and says to set `region`,
/// since litestream-rs never asks the bucket where it is (`docs/decisions/D655.md`). A bucket
/// region that is not a plain name is not repeated.
fn wrong_region(r: &HttpResponse, code: Option<S3Code>) -> Option<Denial> {
    let body = std::str::from_utf8(r.body()).unwrap_or("");
    let reported = r
        .header("x-amz-bucket-region")
        .or_else(|| body_element(body, "Region"))
        .map(str::trim)
        .filter(|region| {
            !region.is_empty()
                && region.len() <= 32
                && region
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
        });
    let wrong = r.status() == 301
        || code == Some(S3Code::WrongRegion)
        || (code == Some(S3Code::AuthorizationMalformed) && reported.is_some());
    if !wrong {
        return None;
    }
    let message = match reported {
        Some(region) => format!(
            "the bucket is in region {region}; set region: {region} on the replica, or ?region={region} on its url"
        ),
        None => {
            "the bucket is in another region; set region on the replica, or ?region= on its url"
                .to_owned()
        }
    };
    Some(Denial::new(body_element(body, "Code"), &message))
}

/// `Retry-After` as whole seconds. The HTTP-date form is ignored.
fn retry_after(r: &HttpResponse) -> Option<Duration> {
    let seconds: u64 = r.header("retry-after")?.trim().parse().ok()?;
    Some(Duration::from_secs(seconds))
}

/// Whether the range starts at or past the end (416, as MinIO answers; docs/spikes.md). A read
/// treats it as zero bytes.
#[must_use]
pub fn is_range_past_end(r: &HttpResponse) -> bool {
    r.status() == 416
}

/// Judges a response. `key` is the object a keyed request named, `part` the multipart part.
///
/// # Errors
/// The [`StoreError`] the status and code map to; see the table in the tests.
pub fn classify(
    op: StoreOp,
    key: Option<&FileKey>,
    part: Option<PartNumber>,
    r: &HttpResponse,
) -> Result<(), StoreError> {
    // A body cut short is retried whatever its status: an error's code may be in the part
    // that never arrived.
    if !r.body_complete() {
        return Err(StoreError::Transient {
            op,
            kind: io::ErrorKind::UnexpectedEof,
        });
    }
    let status = r.status();
    if (200..300).contains(&status) {
        return Ok(());
    }
    let code = S3Code::from_body(r.body());
    if status == 429 || code == Some(S3Code::SlowDown) {
        return Err(StoreError::Throttled {
            op,
            retry_after: retry_after(r),
        });
    }
    if let Some(denial) = wrong_region(r, code) {
        return Err(StoreError::Denied { op, denial });
    }
    if code.is_some_and(S3Code::is_denial) {
        return Err(StoreError::Denied {
            op,
            denial: denial_of(r),
        });
    }
    match status {
        401 => Err(StoreError::Denied {
            op,
            denial: denial_of(r),
        }),
        403 if code == Some(S3Code::InvalidObjectState) => Err(StoreError::Refused { op, status }),
        // A 403 with no code (a HEAD has no body) or an unlisted one: a credentials failure
        // shows its own code on the next request that carries a body.
        403 => Err(StoreError::Denied {
            op,
            denial: denial_of(r),
        }),
        404 => Err(not_found(op, key, code, status)),
        412 => Err(match key {
            Some(key) => StoreError::AlreadyExists { key: *key },
            None => StoreError::Refused { op, status },
        }),
        409 if code == Some(S3Code::ConditionalRequestConflict) => Err(StoreError::Transient {
            op,
            kind: io::ErrorKind::ResourceBusy,
        }),
        400 if matches!(code, Some(S3Code::BadDigest | S3Code::InvalidPart)) => {
            Err(StoreError::Corrupt {
                key: key.copied(),
                cause: CorruptCause::ChecksumMismatch { part },
            })
        }
        // S3 answers a body that stopped arriving with 400 `RequestTimeout`, which Go's SDK
        // retries by its code.
        _ if status == 408 || code == Some(S3Code::RequestTimeout) => Err(StoreError::Transient {
            op,
            kind: io::ErrorKind::TimedOut,
        }),
        501 => Err(StoreError::Refused { op, status }),
        500..=599 => Err(transient_other(op)),
        _ => Err(StoreError::Refused { op, status }),
    }
}

/// A response or body that cannot be what the provider meant to send.
pub(crate) const fn invalid_data(op: StoreOp) -> StoreError {
    StoreError::Transient {
        op,
        kind: io::ErrorKind::InvalidData,
    }
}

/// A failure with no better kind: retry it.
pub(crate) const fn transient_other(op: StoreOp) -> StoreError {
    StoreError::Transient {
        op,
        kind: io::ErrorKind::Other,
    }
}

fn not_found(op: StoreOp, key: Option<&FileKey>, code: Option<S3Code>, status: u16) -> StoreError {
    match (key, code) {
        (Some(key), None | Some(S3Code::NoSuchKey)) => StoreError::NotFound { key: *key },
        _ => StoreError::Refused { op, status },
    }
}

/// Whether the provider refused a header it does not implement (501, or the `NotImplemented`
/// code under any status): for a conditional write, no conditional writes.
#[must_use]
pub fn is_not_implemented(r: &HttpResponse) -> bool {
    r.status() == 501 || S3Code::from_body(r.body()) == Some(S3Code::NotImplemented)
}

/// Whether the provider refused a listing because it takes no name with a `.` segment, so it
/// holds no such key: MinIO's whole 400 answer with its own code, and nothing else.
pub(crate) fn refuses_dot_names(r: &HttpResponse) -> bool {
    r.body_complete()
        && r.status() == 400
        && S3Code::from_body(r.body()) == Some(S3Code::InvalidResourceName)
}

/// The error a 2xx answer carries in its body, as S3 can send for a CompleteMultipartUpload
/// that failed after the status line went out; `None` when the body is no error document.
/// `PreconditionFailed` is [`StoreError::AlreadyExists`], `SlowDown` a throttle,
/// `NoSuchUpload` what a 404 with that code is, and any other code is worth asking again.
#[must_use]
pub fn error_in_ok_body(op: StoreOp, key: &FileKey, r: &HttpResponse) -> Option<StoreError> {
    if !(200..300).contains(&r.status()) {
        return None;
    }
    let code = S3Code::from_body(r.body())?;
    let err = match code {
        S3Code::PreconditionFailed => StoreError::AlreadyExists { key: *key },
        S3Code::SlowDown => StoreError::Throttled {
            op,
            retry_after: None,
        },
        S3Code::NoSuchUpload => not_found(op, Some(key), Some(code), 404),
        S3Code::NoSuchKey
        | S3Code::NoSuchBucket
        | S3Code::AccessDenied
        | S3Code::InvalidAccessKeyId
        | S3Code::SignatureDoesNotMatch
        | S3Code::ExpiredToken
        | S3Code::InvalidToken
        | S3Code::TokenRefreshRequired
        | S3Code::AllAccessDisabled
        | S3Code::RequestTimeTooSkewed
        | S3Code::ExpiredRequest
        | S3Code::InvalidObjectState
        | S3Code::KmsKeyUnusable
        | S3Code::BadDigest
        | S3Code::InvalidDigest
        | S3Code::InvalidPart
        | S3Code::InvalidRange
        | S3Code::RequestTimeout
        | S3Code::ConditionalRequestConflict
        | S3Code::NotImplemented
        | S3Code::InvalidResourceName
        | S3Code::WrongRegion
        | S3Code::AuthorizationMalformed
        | S3Code::Other => invalid_data(op),
    };
    Some(err)
}

/// Judges the per-key failures (`codes`, from `parse_delete_failure_codes`) of a DeleteObjects
/// result that otherwise succeeded. An access refusal is named as on a whole response: object
/// lock refusing a delete is a permission, not a transient failure. Any other failed entry may
/// pass on retry.
///
/// # Errors
/// [`StoreError::Denied`] when an entry names an access refusal, else
/// [`StoreError::Throttled`] for a `SlowDown` entry, else
/// [`StoreError::Transient`] when any entry failed.
pub fn classify_delete_failures(op: StoreOp, codes: &[(S3Code, Denial)]) -> Result<(), StoreError> {
    if let Some((_, denial)) = codes.iter().find(|(code, _)| code.is_denial()) {
        return Err(StoreError::Denied {
            op,
            denial: denial.clone(),
        });
    }
    if codes.iter().any(|(code, _)| *code == S3Code::SlowDown) {
        return Err(StoreError::Throttled {
            op,
            retry_after: None,
        });
    }
    if codes.is_empty() {
        return Ok(());
    }
    Err(transient_other(op))
}

/// Maps a failure to get any response.
#[must_use]
pub fn classify_transport(op: StoreOp, err: &TransportError) -> StoreError {
    match *err {
        TransportError::Timeout => StoreError::Transient {
            op,
            kind: io::ErrorKind::TimedOut,
        },
        TransportError::ConnectionReset => StoreError::Transient {
            op,
            kind: io::ErrorKind::ConnectionReset,
        },
        TransportError::Connect => StoreError::Transient {
            op,
            kind: io::ErrorKind::ConnectionRefused,
        },
        TransportError::Tls => StoreError::Denied {
            op,
            denial: Denial::said("tls handshake or certificate check failed"),
        },
        TransportError::Io(kind) => StoreError::Transient { op, kind },
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lsr_core::Level;
    use lsr_ltx::{Txid, TxidRange};

    fn key() -> FileKey {
        let id = Txid::new(1).unwrap();
        FileKey::new(Level::ZERO, TxidRange::new(id, id).unwrap())
    }

    fn error_body(code: &str) -> Vec<u8> {
        format!("<?xml version=\"1.0\"?><Error><Code>{code}</Code><Message>m</Message></Error>")
            .into_bytes()
    }

    fn resp(status: u16, code: Option<&str>, retry: Option<&str>) -> HttpResponse {
        let headers = retry
            .map(|v| ("Retry-After".to_owned(), v.to_owned()))
            .into_iter()
            .collect();
        HttpResponse::new(
            status,
            headers,
            code.map(error_body).unwrap_or_default(),
            true,
        )
    }

    const OP: StoreOp = StoreOp::Read;
    const TRANSIENT: StoreError = StoreError::Transient {
        op: OP,
        kind: io::ErrorKind::Other,
    };

    fn throttled(secs: Option<u64>) -> StoreError {
        StoreError::Throttled {
            op: OP,
            retry_after: secs.map(Duration::from_secs),
        }
    }

    type Cases = Vec<(HttpResponse, Result<(), StoreError>)>;

    fn check(cases: Cases) {
        let (k, part) = (key(), PartNumber::new(2));
        for (response, want) in cases {
            let got = classify(OP, Some(&k), part, &response);
            assert!(same_class(&got, &want), "{response:?}: {got:?}");
        }
    }

    #[test]
    fn classify_success_retry_and_throttle() {
        let date = "Wed, 21 Oct 2015 07:28:00 GMT";
        check(vec![
            (resp(200, None, None), Ok(())),
            (resp(206, None, None), Ok(())),
            (resp(204, None, None), Ok(())),
            (
                HttpResponse::new(200, vec![], vec![1], false),
                Err(StoreError::Transient {
                    op: OP,
                    kind: io::ErrorKind::UnexpectedEof,
                }),
            ),
            (
                resp(408, None, None),
                Err(StoreError::Transient {
                    op: OP,
                    kind: io::ErrorKind::TimedOut,
                }),
            ),
            // S3's answer to a request body that stopped arriving.
            (
                resp(400, Some("RequestTimeout"), None),
                Err(StoreError::Transient {
                    op: OP,
                    kind: io::ErrorKind::TimedOut,
                }),
            ),
            (
                resp(400, Some("RequestTimeoutException"), None),
                Err(StoreError::Transient {
                    op: OP,
                    kind: io::ErrorKind::TimedOut,
                }),
            ),
            (resp(500, Some("InternalError"), None), Err(TRANSIENT)),
            (resp(502, None, None), Err(TRANSIENT)),
            (resp(503, None, None), Err(TRANSIENT)),
            (resp(503, Some("ServiceUnavailable"), None), Err(TRANSIENT)),
            (resp(504, None, None), Err(TRANSIENT)),
            (resp(503, Some("SlowDown"), None), Err(throttled(None))),
            (
                resp(503, Some("SlowDown"), Some("3")),
                Err(throttled(Some(3))),
            ),
            (resp(429, None, Some("0")), Err(throttled(Some(0)))),
            (resp(429, None, Some(date)), Err(throttled(None))),
            (resp(429, None, None), Err(throttled(None))),
        ]);
    }

    /// Any refusal: the tests of the class ignore the words, which have a test of their own.
    fn denied() -> Result<(), StoreError> {
        Err(StoreError::Denied {
            op: OP,
            denial: Denial::said(""),
        })
    }

    fn same_class(got: &Result<(), StoreError>, want: &Result<(), StoreError>) -> bool {
        matches!(
            (got, want),
            (
                Err(StoreError::Denied { .. }),
                Err(StoreError::Denied { .. })
            )
        ) || got == want
    }

    /// A refusal carries the provider's own code and message, cut to a bound, or the status
    /// when the answer has no body.
    #[test]
    fn a_refusal_carries_the_providers_words() {
        let words = |response: &HttpResponse| match classify(OP, None, None, response) {
            Err(StoreError::Denied { denial, .. }) => (
                denial.code().map(str::to_owned),
                denial.message().to_owned(),
            ),
            other => panic!("{other:?}"),
        };
        assert_eq!(
            words(&resp(403, Some("AccessDenied"), None)),
            (Some("AccessDenied".to_owned()), "m".to_owned())
        );
        assert_eq!(
            words(&resp(401, None, None)),
            (None, "HTTP status 401".to_owned())
        );
        let long = "x".repeat(1_000);
        let (code, message) = words(&HttpResponse::new(
            403,
            vec![],
            format!("<Error><Code>{long}</Code><Message>{long}</Message></Error>").into_bytes(),
            true,
        ));
        assert_eq!(code.map(|code| code.len()), Some(Denial::MAX_CODE));
        assert_eq!(message.len(), Denial::MAX_MESSAGE);
    }

    fn refused(status: u16) -> Result<(), StoreError> {
        Err(StoreError::Refused { op: OP, status })
    }

    /// Each refusal names what to fix. A code, when the body has one, decides
    /// before the status: S3 sends several unrelated refusals as 403.
    #[test]
    fn classify_denials_by_what_to_fix() {
        check(vec![
            (resp(401, None, None), denied()),
            (resp(403, Some("InvalidAccessKeyId"), None), denied()),
            (resp(403, Some("SignatureDoesNotMatch"), None), denied()),
            (resp(403, Some("ExpiredToken"), None), denied()),
            (resp(400, Some("ExpiredToken"), None), denied()),
            (resp(400, Some("InvalidToken"), None), denied()),
            (resp(400, Some("TokenRefreshRequired"), None), denied()),
            (resp(403, Some("AccessDenied"), None), denied()),
            (resp(403, Some("AllAccessDisabled"), None), denied()),
            // A HEAD's 403 has no body to say why; the store said forbidden.
            (resp(403, None, None), denied()),
            (resp(403, Some("AccountProblem"), None), denied()),
            (resp(403, Some("RequestTimeTooSkewed"), None), denied()),
            (resp(404, Some("NoSuchBucket"), None), denied()),
            // An archived object is one object out of reach, not an access refusal.
            (resp(403, Some("InvalidObjectState"), None), refused(403)),
            // The KMS key an object or bucket needs is disabled, missing, in the wrong state
            // or of the wrong kind: S3 sends these as 400 (its published error list).
            (resp(400, Some("KMS.DisabledException"), None), denied()),
            (
                resp(400, Some("KMS.InvalidKeyUsageException"), None),
                denied(),
            ),
            (
                resp(400, Some("KMS.KMSInvalidStateException"), None),
                denied(),
            ),
            (resp(400, Some("KMS.NotFoundException"), None), denied()),
            // A KMS code not on that list goes by its status.
            (resp(400, Some("KMS.SomethingElse"), None), refused(400)),
        ]);
    }

    /// The whole 400 with MinIO's own code, and no other answer.
    #[test]
    fn only_minios_whole_answer_refuses_dot_names() {
        let code = Some("XMinioInvalidResourceName");
        assert!(refuses_dot_names(&resp(400, code, None)));
        for other in [
            resp(403, code, None),
            resp(200, code, None),
            resp(400, Some("XMinioInvalidObjectName"), None),
            resp(400, None, None),
            HttpResponse::new(
                400,
                Vec::new(),
                error_body("XMinioInvalidResourceName"),
                false,
            ),
        ] {
            assert!(!refuses_dot_names(&other), "{other:?}");
        }
    }

    /// An error answer cut short says nothing of its code: a part's `InvalidPart` read as a bare
    /// 400 would stop the engine for a refusal the store never made.
    #[test]
    fn an_error_answer_cut_short_is_retried() {
        let whole = resp(400, Some("InvalidPart"), None);
        let cut = HttpResponse::new(
            400,
            Vec::new(),
            whole.body().get(..16).unwrap().to_vec(),
            false,
        );
        assert_eq!(
            classify(OP, Some(&key()), None, &cut),
            Err(StoreError::Transient {
                op: OP,
                kind: io::ErrorKind::UnexpectedEof,
            })
        );
    }

    #[test]
    fn a_missing_bucket_is_denied_on_an_unkeyed_request_too() {
        assert!(matches!(
            classify(
                StoreOp::List,
                None,
                None,
                &resp(404, Some("NoSuchBucket"), None)
            ),
            Err(StoreError::Denied {
                op: StoreOp::List,
                ..
            })
        ));
    }

    #[test]
    fn classify_missing_corrupt_and_refused() {
        let k = key();
        let part = PartNumber::new(2);
        check(vec![
            (
                resp(404, Some("NoSuchKey"), None),
                Err(StoreError::NotFound { key: k }),
            ),
            (resp(404, None, None), Err(StoreError::NotFound { key: k })),
            (
                resp(404, Some("NoSuchUpload"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 404,
                }),
            ),
            (
                resp(400, Some("BadDigest"), None),
                Err(StoreError::Corrupt {
                    key: Some(k),
                    cause: CorruptCause::ChecksumMismatch { part },
                }),
            ),
            // The signed payload's answer to a body changed in flight, read the same way.
            (
                resp(400, Some("XAmzContentSHA256Mismatch"), None),
                Err(StoreError::Corrupt {
                    key: Some(k),
                    cause: CorruptCause::ChecksumMismatch { part },
                }),
            ),
            // A part's ETag the store does not hold: the upload is redone, as for a bad body.
            (
                resp(400, Some("InvalidPart"), None),
                Err(StoreError::Corrupt {
                    key: Some(k),
                    cause: CorruptCause::ChecksumMismatch { part },
                }),
            ),
            (
                resp(400, Some("InvalidDigest"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 400,
                }),
            ),
            (
                resp(400, Some("MalformedXML"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 400,
                }),
            ),
            (
                resp(413, None, None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 413,
                }),
            ),
            (
                resp(416, Some("InvalidRange"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 416,
                }),
            ),
            (
                resp(501, Some("NotImplemented"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 501,
                }),
            ),
            (
                resp(307, None, None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 307,
                }),
            ),
        ]);
    }

    fn region_answer(
        status: u16,
        code: Option<&str>,
        header: Option<&str>,
        body_region: Option<&str>,
    ) -> HttpResponse {
        let headers = header
            .map(|region| ("X-Amz-Bucket-Region".to_owned(), region.to_owned()))
            .into_iter()
            .collect();
        let body = match (code, body_region) {
            (None, None) => String::new(),
            (code, region) => format!(
                "<Error>{}<Message>m</Message>{}</Error>",
                code.map(|c| format!("<Code>{c}</Code>"))
                    .unwrap_or_default(),
                region
                    .map(|r| format!("<Region>{r}</Region>"))
                    .unwrap_or_default()
            ),
        };
        HttpResponse::new(status, headers, body.into_bytes(), true)
    }

    fn said(response: &HttpResponse) -> (Option<String>, String) {
        match classify(OP, None, None, response) {
            Err(StoreError::Denied { denial, .. }) => (
                denial.code().map(str::to_owned),
                denial.message().to_owned(),
            ),
            other => panic!("{other:?}"),
        }
    }

    /// A signing region that is not the bucket's is a refusal that names the region S3 reported
    /// and says to set `region`, whichever way S3 answers: a 301, `IncorrectEndpoint`, or
    /// `AuthorizationHeaderMalformed`.
    #[test]
    fn a_wrong_region_names_the_region_s3_reported() {
        let named = "the bucket is in region eu-west-1; set region: eu-west-1 on the replica, or ?region=eu-west-1 on its url";
        for response in [
            region_answer(301, Some("PermanentRedirect"), Some("eu-west-1"), None),
            region_answer(301, None, Some("eu-west-1"), None),
            region_answer(400, Some("IncorrectEndpoint"), Some("eu-west-1"), None),
            region_answer(
                400,
                Some("AuthorizationHeaderMalformed"),
                Some("eu-west-1"),
                None,
            ),
            region_answer(
                400,
                Some("AuthorizationHeaderMalformed"),
                None,
                Some("eu-west-1"),
            ),
        ] {
            assert_eq!(said(&response).1, named, "{response:?}");
        }
        assert_eq!(
            said(&region_answer(
                400,
                Some("AuthorizationHeaderMalformed"),
                Some("eu-west-1"),
                None
            ))
            .0,
            Some("AuthorizationHeaderMalformed".to_owned())
        );
    }

    /// With no region reported the refusal still says to set one; a reported name that is not a
    /// plain region name is not repeated; an `AuthorizationHeaderMalformed` that names no region
    /// is another fault and stays what it was.
    #[test]
    fn a_wrong_region_without_a_usable_region_still_says_to_set_one() {
        let unnamed =
            "the bucket is in another region; set region on the replica, or ?region= on its url";
        assert_eq!(said(&region_answer(301, None, None, None)).1, unnamed);
        assert_eq!(
            said(&region_answer(301, None, Some("eu west/1\n"), None)).1,
            unnamed
        );
        assert_eq!(
            said(&region_answer(
                400,
                Some("IncorrectEndpoint"),
                Some(&"x".repeat(33)),
                None
            ))
            .1,
            unnamed
        );
        assert_eq!(
            classify(
                OP,
                None,
                None,
                &region_answer(400, Some("AuthorizationHeaderMalformed"), None, None)
            ),
            refused(400)
        );
    }

    /// The answers a real provider gave to a read signed an hour in the past and an hour ahead
    /// (docs/spikes.md, the provider checks): AWS and Tigris say AccessDenied with a message that
    /// names the clock. Every refusal is one `Denied` carrying those words, so the message needs
    /// no branch of its own.
    #[test]
    fn a_signature_outside_its_time_window_is_the_clock() {
        let answer = |code: &str, message: &str| {
            let body = format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code>\
                 <Message>{message}</Message></Error>"
            );
            HttpResponse::new(403, Vec::new(), body.into_bytes(), true)
        };
        for (code, message) in [
            ("AccessDenied", "Request has expired"),
            ("AccessDenied", "Request is not yet valid"),
            ("AccessDenied", "Request is not valid yet"),
            ("ExpiredRequest", "Request has expired"),
            (
                "RequestTimeTooSkewed",
                "The difference between the request time and the server's time is too large.",
            ),
        ] {
            assert!(
                same_class(&classify(OP, None, None, &answer(code, message)), &denied()),
                "{code}: {message}"
            );
        }
        // An AccessDenied for any other reason stays a permission.
        assert!(same_class(
            &classify(OP, None, None, &answer("AccessDenied", "Access Denied")),
            &denied()
        ));
    }

    #[test]
    fn classify_conditional_write_answers() {
        let k = key();
        check(vec![
            (
                resp(412, Some("PreconditionFailed"), None),
                Err(StoreError::AlreadyExists { key: k }),
            ),
            (
                resp(409, Some("ConditionalRequestConflict"), None),
                Err(StoreError::Transient {
                    op: OP,
                    kind: io::ErrorKind::ResourceBusy,
                }),
            ),
            (
                resp(409, Some("OperationAborted"), None),
                Err(StoreError::Refused {
                    op: OP,
                    status: 409,
                }),
            ),
        ]);
        assert_eq!(
            classify(OP, None, None, &resp(412, Some("PreconditionFailed"), None)),
            Err(StoreError::Refused {
                op: OP,
                status: 412
            })
        );
        assert!(is_not_implemented(&resp(501, None, None)));
        assert!(is_not_implemented(&resp(400, Some("NotImplemented"), None)));
        assert!(!is_not_implemented(&resp(
            412,
            Some("PreconditionFailed"),
            None
        )));
    }

    #[test]
    fn an_error_inside_a_200_is_read_by_its_code() {
        let k = key();
        let op = StoreOp::Upload;
        let ok = |code| error_in_ok_body(op, &k, &resp(200, Some(code), None));
        assert_eq!(
            ok("PreconditionFailed"),
            Some(StoreError::AlreadyExists { key: k })
        );
        assert_eq!(
            ok("SlowDown"),
            Some(StoreError::Throttled {
                op,
                retry_after: None
            })
        );
        assert_eq!(
            ok("InternalError"),
            Some(StoreError::Transient {
                op,
                kind: io::ErrorKind::InvalidData
            })
        );
        assert_eq!(error_in_ok_body(op, &k, &resp(200, None, None)), None);
        assert_eq!(
            error_in_ok_body(op, &k, &resp(500, Some("InternalError"), None)),
            None
        );
    }

    #[test]
    fn unkeyed_404_is_refused_not_not_found() {
        assert_eq!(
            classify(
                StoreOp::List,
                None,
                None,
                &resp(404, Some("NoSuchKey"), None)
            ),
            Err(StoreError::Refused {
                op: StoreOp::List,
                status: 404
            })
        );
    }

    #[test]
    fn delete_failures_name_a_denial_before_anything_else() {
        let op = StoreOp::Delete;
        let cases = [
            (vec![], Ok(())),
            (
                vec![S3Code::Other],
                Err(StoreError::Transient {
                    op,
                    kind: io::ErrorKind::Other,
                }),
            ),
            (
                vec![S3Code::Other, S3Code::SlowDown],
                Err(StoreError::Throttled {
                    op,
                    retry_after: None,
                }),
            ),
            (
                vec![S3Code::SlowDown, S3Code::AccessDenied],
                Err(StoreError::Denied {
                    op,
                    denial: lsr_core::Denial::said("denied"),
                }),
            ),
            (
                vec![S3Code::InvalidAccessKeyId],
                Err(StoreError::Denied {
                    op,
                    denial: lsr_core::Denial::said("denied"),
                }),
            ),
        ];
        for (codes, want) in cases {
            let failures: Vec<_> = codes.iter().map(|c| (*c, Denial::said(""))).collect();
            let got = classify_delete_failures(op, &failures);
            assert!(same_class(&got, &want), "{codes:?}: {got:?}");
        }
    }

    #[test]
    fn range_past_end_is_only_416() {
        assert!(is_range_past_end(&resp(416, Some("InvalidRange"), None)));
        assert!(!is_range_past_end(&resp(206, None, None)));
    }

    #[test]
    fn transport_errors_map_by_kind() {
        let op = StoreOp::Upload;
        let cases = [
            (
                TransportError::Timeout,
                StoreError::Transient {
                    op,
                    kind: io::ErrorKind::TimedOut,
                },
            ),
            (
                TransportError::ConnectionReset,
                StoreError::Transient {
                    op,
                    kind: io::ErrorKind::ConnectionReset,
                },
            ),
            (
                TransportError::Connect,
                StoreError::Transient {
                    op,
                    kind: io::ErrorKind::ConnectionRefused,
                },
            ),
            (
                TransportError::Tls,
                StoreError::Denied {
                    op,
                    denial: lsr_core::Denial::said("tls handshake or certificate check failed"),
                },
            ),
            (
                TransportError::Io(io::ErrorKind::BrokenPipe),
                StoreError::Transient {
                    op,
                    kind: io::ErrorKind::BrokenPipe,
                },
            ),
        ];
        for (err, want) in cases {
            assert_eq!(classify_transport(op, &err), want);
        }
    }

    #[test]
    fn code_is_read_from_the_body() {
        assert_eq!(
            S3Code::from_body(&error_body("SlowDown")),
            Some(S3Code::SlowDown)
        );
        for (name, code) in [
            ("AllAccessDisabled", S3Code::AllAccessDisabled),
            ("InvalidDigest", S3Code::InvalidDigest),
            ("InvalidPart", S3Code::InvalidPart),
            ("InvalidRange", S3Code::InvalidRange),
        ] {
            assert_eq!(S3Code::from_body(&error_body(name)), Some(code), "{name}");
        }
        assert_eq!(S3Code::from_body(&error_body("Weird")), Some(S3Code::Other));
        assert_eq!(S3Code::from_body(b""), None);
        assert_eq!(S3Code::from_body(&[0xff, 0xfe]), None);
    }
}
