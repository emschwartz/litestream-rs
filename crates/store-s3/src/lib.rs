//! ObjectStore on an S3-compatible bucket.
//!
//! Two halves. The sans-IO half is configuration, credentials that cannot print and the error
//! classification: pure and testable without a network. The requests themselves are built,
//! signed and parsed by the AWS SDK for Rust (`aws-sdk-s3`, the `sdk` module), which hands
//! each to the store's transport. The I/O half is the [`S3Store`] itself (the `store`, `list`,
//! `upload` and `multipart` modules) over a [`Transport`], the HTTP client,
//! [`ReqwestTransport`], and the [`CredentialChain`] that finds credentials the caller does
//! not hand over, through aws-config's providers.
//!
//! The store's futures run on Tokio: the client is reqwest, a part of an upload is a task on
//! the runtime that polls the store, and its bounds are that runtime's timers. An application
//! may hand the store its own `reqwest::Client` ([`ReqwestTransport::with_client`]). The
//! client the store builds trusts the system's certificate authorities (the operating system's
//! verifier on macOS and Windows), or Mozilla's when a Linux or BSD system has none, and the
//! replica's own CA file ([`CaFile`], Go's `ca-file`) besides (the `trust` module). The
//! in-memory bucket and the fault layer need no runtime: their futures are ready at once.

mod again;
mod ca;
mod chain;
mod classify;
mod config;
mod credentials;
#[cfg(feature = "testing")]
mod fake;
#[cfg(feature = "testing")]
mod fault;
mod list;
mod multipart;
mod orphans;
mod part_plan;
mod payload;
#[cfg(any(test, feature = "testing"))]
mod probe;
mod region;
mod request;
mod reqwest_transport;
mod sdk;
#[cfg(test)]
mod secrets;
mod signer;
mod source;
mod store;
mod transport;
mod trust;
mod upload;

pub use ca::CaFile;
pub use chain::{
    CredentialChain, CredentialError, FETCH_DEADLINE, MAX_SHARED_FILE_BYTES, Metadata, Resolved,
    Source,
};
pub use classify::{
    S3Code, classify, classify_delete_failures, classify_transport, error_in_ok_body,
    is_not_implemented, is_range_past_end,
};
pub use config::{
    BucketName, CREATION_TIME_CONCURRENCY, ConfigError, DEFAULT_REGION, Endpoint, PartSize, Prefix,
    Provider, READ_CONCURRENCY, Region, S3Config, UrlStyle,
};
pub use credentials::{S3Credentials, SecretString};
#[cfg(feature = "testing")]
pub use fake::quoted_md5;
#[cfg(feature = "testing")]
pub use fake::{FakeS3, ObjectHead};
#[cfg(feature = "testing")]
pub use fault::{Fault, FaultTransport, RequestShape, Shape};
pub use list::{ListPage, ListedFile, Unrecognized};
pub use payload::PayloadHash;
#[cfg(feature = "testing")]
pub use probe::{
    Head, RequestBuilder, RequestError, ResponseError, parse_complete, parse_create,
    parse_delete_failure_codes, parse_delete_failures, parse_head, parse_list,
};
pub use region::{RegionSource, ambient_region};
pub use request::{HttpRequest, Method, Precondition, UploadId, level_prefix, object_key};
#[cfg(feature = "testing")]
pub use request::{OpenUpload, abandon_upload, abort_upload, open_uploads};
pub use reqwest_transport::ReqwestTransport;
pub use source::{CredentialSource, Expiring, REFRESH_BEFORE};
pub use store::{ListStats, S3Store, SystemClock, WriteStats};
#[cfg(feature = "testing")]
pub use transport::Manual;
pub use transport::{
    Body, Chunks, HttpResponse, Opened, StreamedRequest, Task, Transport, TransportError,
    run_inline,
};
pub use upload::S3Upload;
