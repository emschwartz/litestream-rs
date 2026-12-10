//! ObjectStore on an S3-compatible bucket.
//!
//! Two halves. The sans-IO half is configuration, credentials that cannot print, the
//! credential chain that finds them (explicit values, the environment, the AWS shared files;
//! see the `chain` module for what it does not cover), signed requests as data, response
//! parsers and the error classification: pure and testable without a network. The I/O half is
//! the [`S3Store`] itself (the `store`, `list`, `upload` and `multipart` modules) over a
//! [`Transport`], the blocking HTTP clients (`ureq_transport`, `reqwest_transport`) and
//! [`send_on_threads`], which runs a batch of independent requests at once.
//!
//! The HTTP client is a feature: `ureq` (the default, no async runtime) or
//! `reqwest`. An application that already builds reqwest depends on this crate with
//! `default-features = false, features = ["reqwest"]`, so ureq and its copy of
//! the TLS stack stay out of its build. Either client, when the store builds
//! it, trusts the system's certificate authorities (the operating system's verifier on macOS and
//! Windows), or Mozilla's when a Linux or BSD system has none, and the replica's own CA file
//! ([`CaFile`], Go's `ca-file`) besides (the `trust` module).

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
mod lanes;
mod list;
mod multipart;
mod orphans;
mod part_plan;
mod request;
#[cfg(feature = "reqwest")]
mod reqwest_transport;
mod response;
#[cfg(test)]
mod secrets;
mod signer;
mod sigv4;
mod source;
mod store;
mod transport;
#[cfg(any(feature = "ureq", feature = "reqwest"))]
mod trust;
mod upload;
#[cfg(feature = "ureq")]
mod ureq_transport;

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
#[cfg(feature = "testing")]
pub use lanes::Manual;
pub use lanes::{Inline, Lanes, Sender, Task};
pub use request::{
    HttpRequest, Method, Precondition, RequestBuilder, RequestError, UploadId, level_prefix,
    object_key,
};
#[cfg(feature = "testing")]
pub use request::{OpenUpload, abandon_upload, abort_upload, open_uploads};
#[cfg(feature = "reqwest")]
pub use reqwest_transport::{ReqwestSetupError, ReqwestTransport};
pub use response::{
    Head, ListPage, ListedFile, ResponseError, Unrecognized, parse_complete, parse_create,
    parse_delete_failure_codes, parse_head, parse_list,
};
#[cfg(feature = "testing")]
pub use response::{parse_delete_failures, quoted_md5};
pub use sigv4::PayloadHash;
pub use source::{CredentialSource, Expiring, REFRESH_BEFORE};
pub use store::{ListStats, S3Store, SystemClock, WriteStats};
pub use transport::{
    Body, HttpResponse, Opened, StreamedRequest, Transport, TransportError, send_on_threads,
};
pub use upload::S3Upload;
#[cfg(feature = "ureq")]
pub use ureq_transport::UreqTransport;
