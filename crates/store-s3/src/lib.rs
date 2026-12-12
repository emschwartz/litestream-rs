//! ObjectStore on an S3-compatible bucket.
//!
//! Two halves. The sans-IO half is configuration, credentials that cannot print, the
//! credential chain that finds them (explicit values, the environment, the AWS shared files;
//! see the `chain` module for what it does not cover), signed requests as data, response
//! parsers and the error classification: pure and testable without a network. The I/O half is
//! the [`S3Store`] itself (the `store`, `list`, `upload` and `multipart` modules) over a
//! [`Transport`], and the HTTP client, [`ReqwestTransport`].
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
mod request;
mod reqwest_transport;
mod response;
#[cfg(test)]
mod secrets;
mod signer;
mod sigv4;
mod source;
mod store;
mod transport;
mod trust;
mod upload;

pub use ca::CaFile;
pub use chain::{
    CredentialChain, CredentialError, EnvGap, FileOutcome, MetadataLook, Resolved, Source,
    SourceError, Tried,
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
pub use fake::{FakeS3, ObjectHead};
#[cfg(feature = "testing")]
pub use fault::{Fault, FaultTransport, RequestShape, Shape};
pub use request::{
    HttpRequest, Method, Precondition, RequestBuilder, RequestError, UploadId, level_prefix,
    object_key,
};
#[cfg(feature = "testing")]
pub use request::{OpenUpload, abandon_upload, abort_upload, open_uploads};
pub use reqwest_transport::ReqwestTransport;
pub use response::{
    Head, ListPage, ListedFile, ResponseError, Unrecognized, parse_complete, parse_create,
    parse_delete_failure_codes, parse_head, parse_list,
};
#[cfg(feature = "testing")]
pub use response::{parse_delete_failures, quoted_md5};
pub use sigv4::PayloadHash;
pub use source::{CredentialSource, Expiring, REFRESH_BEFORE};
pub use store::{ListStats, S3Store, SystemClock, WriteStats};
#[cfg(feature = "testing")]
pub use transport::Manual;
pub use transport::{
    Body, Chunks, HttpResponse, Opened, StreamedRequest, Task, Transport, TransportError,
    run_inline,
};
pub use upload::S3Upload;
