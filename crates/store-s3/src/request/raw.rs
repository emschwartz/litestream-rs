//! Test-only: requests the store never makes, built and signed by the SDK as the store's own
//! are (`probe.rs`), for suites against a real server; and the listing of open multipart
//! uploads a cleanup needs, which no store call does. The S3 conformance suite and the Tigris runs of `lsr` share these, so their
//! signing cannot drift apart.

use lsr_core::Clock;
use thiserror::Error;

use super::{Method, UploadId};
use crate::probe::{RequestBuilder, RequestError, parse_create, parse_uploads};
use crate::transport::{HttpResponse, Transport, TransportError};

/// The most pages of open uploads [`open_uploads`] follows before it gives up.
pub(super) const MAX_UPLOAD_PAGES: usize = 100;

/// Why a raw request or the upload listing failed.
#[derive(Debug, Error)]
pub enum RawError {
    /// The request could not be signed.
    #[error("{0}")]
    Request(#[from] RequestError),
    /// No response arrived.
    #[error("{0}")]
    Transport(#[from] TransportError),
    /// The server answered outside 2xx.
    #[error("status {status}")]
    Status {
        /// The status.
        status: u16,
    },
    /// The listing is not the XML expected.
    #[error("the multipart upload listing is malformed")]
    Malformed,
    /// More than [`MAX_UPLOAD_PAGES`] pages of open uploads.
    #[error("more than {MAX_UPLOAD_PAGES} pages of open uploads")]
    TooManyPages,
}

/// One open multipart upload: its full key and id.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OpenUpload {
    /// The full key.
    pub key: String,
    /// The upload's id.
    pub id: UploadId,
}

/// Sends a raw request and requires a 2xx answer.
///
/// # Errors
/// [`RawError`].
pub(super) async fn send_raw(
    transport: &dyn Transport,
    builder: &RequestBuilder,
    clock: &dyn Clock,
    method: Method,
    object: Option<&str>,
    query: &[(&str, &str)],
    body: Vec<u8>,
) -> Result<HttpResponse, RawError> {
    let request = builder.raw(clock.now(), method, object, query, Vec::new(), body)?;
    let response = transport.send(request).await?;
    if (200..300).contains(&response.status()) {
        Ok(response)
    } else {
        Err(RawError::Status {
            status: response.status(),
        })
    }
}

/// Every multipart upload open under `prefix` (a full key prefix), following the listing's
/// markers. Keys outside `prefix` are dropped, in case a server ignores it.
///
/// # Errors
/// [`RawError`].
pub async fn open_uploads(
    transport: &dyn Transport,
    builder: &RequestBuilder,
    clock: &dyn Clock,
    prefix: &str,
) -> Result<Vec<OpenUpload>, RawError> {
    let mut open = Vec::new();
    let mut markers: Option<(String, String)> = None;
    for _page in 0..MAX_UPLOAD_PAGES {
        let mut query = vec![("uploads", ""), ("prefix", prefix)];
        if let Some((key, id)) = &markers {
            query.push(("key-marker", key.as_str()));
            query.push(("upload-id-marker", id.as_str()));
        }
        let response = send_raw(
            transport,
            builder,
            clock,
            Method::Get,
            None,
            &query,
            Vec::new(),
        )
        .await?;
        let (listed, next) = parse_uploads(&response).map_err(|_bad| RawError::Malformed)?;
        open.extend(
            listed
                .into_iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(key, id)| OpenUpload { key, id }),
        );
        let Some(next) = next else {
            return Ok(open);
        };
        markers = Some(next);
    }
    Err(RawError::TooManyPages)
}

/// Aborts one open upload.
///
/// # Errors
/// [`RawError`].
pub async fn abort_upload(
    transport: &dyn Transport,
    builder: &RequestBuilder,
    clock: &dyn Clock,
    upload: &OpenUpload,
) -> Result<(), RawError> {
    let query = [("uploadId", upload.id.as_str())];
    let key = Some(upload.key.as_str());
    send_raw(
        transport,
        builder,
        clock,
        Method::Delete,
        key,
        &query,
        Vec::new(),
    )
    .await
    .map(drop)
}

/// Starts a multipart upload of `key` (a full key), sends one part and leaves it open, as
/// a process stopped mid-upload leaves one.
///
/// # Errors
/// [`RawError`].
pub async fn abandon_upload(
    transport: &dyn Transport,
    builder: &RequestBuilder,
    clock: &dyn Clock,
    key: &str,
    part: Vec<u8>,
) -> Result<OpenUpload, RawError> {
    let query = [("uploads", "")];
    let created = send_raw(
        transport,
        builder,
        clock,
        Method::Post,
        Some(key),
        &query,
        Vec::new(),
    )
    .await?;
    let id = parse_create(&created).map_err(|_xml| RawError::Malformed)?;
    let query = [("partNumber", "1"), ("uploadId", id.as_str())];
    send_raw(
        transport,
        builder,
        clock,
        Method::Put,
        Some(key),
        &query,
        part,
    )
    .await?;
    Ok(OpenUpload {
        key: key.to_owned(),
        id,
    })
}
