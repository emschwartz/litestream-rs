//! The recorded-fault layer: a [`Transport`] wrapper that answers named
//! requests with a scripted failure, for the cases a healthy bucket never
//! produces.
//!
//! A fault applies to the next request of its [`Shape`], once, in push order.
//! Each variant models one provider behaviour: a throttle (503 SlowDown,
//! 429 with Retry-After), Tigris shedding load with 408 (Go rc.go:596-626), a
//! 500 that arrives after the object was published, a body that ends before
//! its `Content-Length`, an error document inside a 200, `Pass` to aim a fault at a
//! later request of the same shape, and Tigris accepting a Content-MD5 or checksum it did
//! not verify, so the ETag it returns belongs to other bytes. Nothing here
//! prints a URL, a header value or a body.

use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use crate::request::{HttpRequest, Method};
use crate::response::quoted_md5;
use lsr_core::BoxFuture;

use crate::transport::{HttpResponse, Task, Transport, TransportError};

/// The ten request shapes [`RequestBuilder`](crate::RequestBuilder) builds.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum Shape {
    /// ListObjectsV2.
    List,
    /// HEAD of one object.
    Head,
    /// GET of one object.
    Get,
    /// A single PUT.
    Put,
    /// CreateMultipartUpload.
    CreateMultipart,
    /// One part of a multipart upload.
    UploadPart,
    /// CompleteMultipartUpload.
    Complete,
    /// AbortMultipartUpload.
    Abort,
    /// DeleteObjects.
    DeleteObjects,
    /// ListMultipartUploads.
    ListUploads,
}

impl Shape {
    /// The shape of `request`, `None` for a request no builder makes.
    #[must_use]
    pub fn of(request: &HttpRequest) -> Option<Self> {
        let has = |name: &str| request.url().query_pairs().any(|(have, _)| have == name);
        match request.method() {
            Method::Get if has("list-type") => Some(Self::List),
            Method::Get if has("uploads") => Some(Self::ListUploads),
            Method::Get => Some(Self::Get),
            Method::Head => Some(Self::Head),
            Method::Put if has("partNumber") => Some(Self::UploadPart),
            Method::Put => Some(Self::Put),
            Method::Post if has("uploads") => Some(Self::CreateMultipart),
            Method::Post if has("uploadId") => Some(Self::Complete),
            Method::Post if has("delete") => Some(Self::DeleteObjects),
            Method::Delete if has("uploadId") => Some(Self::Abort),
            Method::Post | Method::Delete => None,
        }
    }
}

/// One scripted failure.
#[derive(Clone, PartialEq, Eq, Debug)]
pub enum Fault {
    /// Answer with `status` instead of forwarding: the request never reaches
    /// the bucket. `code` is the S3 error code in the body, `retry_after` the
    /// header's text.
    Status {
        /// The request shape it applies to.
        on: Shape,
        /// The HTTP status to answer.
        status: u16,
        /// The S3 error code in the body, if any.
        code: Option<&'static str>,
        /// The `Retry-After` header text, if any.
        retry_after: Option<&'static str>,
    },
    /// Forward the request, then answer `status` with an empty body: the
    /// object is published and the caller sees an error (a lost acknowledgement).
    AfterPublish {
        /// The request shape it applies to.
        on: Shape,
        /// The HTTP status the caller sees.
        status: u16,
    },
    /// Forward, then cut the body to its first `keep` bytes and mark it
    /// incomplete, as a client reports a body that ends before its `Content-Length`.
    TruncateBody {
        /// The request shape it applies to.
        on: Shape,
        /// How many body bytes survive.
        keep: usize,
    },
    /// Forward, then rewrite the ETag (header, and a complete's body) to the
    /// MD5 of other bytes: a store that accepted a digest it did not verify.
    WrongEtag {
        /// The request shape it applies to.
        on: Shape,
    },
    /// As [`Fault::WrongEtag`], with the ETag of an upload of another number of parts.
    WrongPartCount {
        /// The request shape it applies to.
        on: Shape,
    },
    /// Answer 200 with an S3 error document instead of forwarding: S3 can fail
    /// a CompleteMultipartUpload after it sent the 200 status line, so the
    /// error arrives in the body. The request never reaches the bucket.
    ErrorInOkBody {
        /// The request shape it applies to.
        on: Shape,
        /// The S3 error code in the body.
        code: &'static str,
    },
    /// Forward, then answer what the same request sent again would get once
    /// the first landed: 404 `NoSuchUpload` for a complete (the id is spent).
    /// A client or proxy that retries a complete whose answer it lost sees this.
    SpentAfterPublish {
        /// The request shape it applies to.
        on: Shape,
    },
    /// Forward untouched. Consumes one request of the shape, so a script can
    /// aim the next fault at the second request of that shape.
    Pass {
        /// The request shape it applies to.
        on: Shape,
    },
    /// No response at all.
    Transport {
        /// The request shape it applies to.
        on: Shape,
        /// What the client reports.
        err: TransportError,
    },
    /// The client gives up waiting, and the request is still on its way:
    /// [`FaultTransport::land_late`] delivers it, after any later request.
    LandsLate {
        /// The request shape it applies to.
        on: Shape,
    },
}

impl Fault {
    /// The shape this fault waits for.
    #[must_use]
    pub fn on(&self) -> Shape {
        match self {
            Self::Status { on, .. }
            | Self::AfterPublish { on, .. }
            | Self::TruncateBody { on, .. }
            | Self::WrongEtag { on }
            | Self::WrongPartCount { on }
            | Self::ErrorInOkBody { on, .. }
            | Self::SpentAfterPublish { on }
            | Self::Pass { on }
            | Self::LandsLate { on }
            | Self::Transport { on, .. } => *on,
        }
    }
}

/// What the wrapper saw of one request. The path is the URL's path only (the
/// query holds the signature).
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct RequestShape {
    /// The shape, `None` for a request no builder makes.
    pub shape: Option<Shape>,
    /// The URL path, percent-encoded.
    pub path: String,
    /// The body length.
    pub body_len: usize,
}

#[derive(Debug, Default)]
struct Script {
    pending: VecDeque<Fault>,
    seen: Vec<RequestShape>,
    fired: Vec<Fault>,
    // The URL path of the request each fault in `fired` met, in the same order.
    fired_paths: Vec<String>,
    paused: Vec<Duration>,
    late: VecDeque<HttpRequest>,
}

/// A [`Transport`] that plays its script over `inner`.
#[derive(Debug)]
pub struct FaultTransport<T> {
    inner: T,
    script: Mutex<Script>,
    /// Told of each request as it is kept to land late: when its sender sent it.
    on_late: Option<fn(&T, &HttpRequest)>,
}

impl<T: Transport> FaultTransport<T> {
    /// Wraps `inner` with an empty script.
    #[must_use]
    pub fn new(inner: T) -> Self {
        Self {
            inner,
            script: Mutex::new(Script::default()),
            on_late: None,
        }
    }

    /// Calls `note` with each request kept to land late, as it is kept.
    #[must_use]
    pub fn noting_late(mut self, note: fn(&T, &HttpRequest)) -> Self {
        self.on_late = Some(note);
        self
    }

    /// The wrapped transport.
    #[must_use]
    pub fn inner(&self) -> &T {
        &self.inner
    }

    /// Queues a fault for the next request of its shape.
    pub fn push(&self, fault: Fault) {
        self.script().pending.push_back(fault);
    }

    /// Drops every fault pushed and not yet used.
    pub fn clear(&self) {
        self.script().pending.clear();
    }

    /// Faults pushed and not yet used.
    #[must_use]
    pub fn pending(&self) -> usize {
        self.script().pending.len()
    }

    /// Every fault a request met so far, oldest first.
    #[must_use]
    pub fn fired(&self) -> Vec<Fault> {
        self.script().fired.clone()
    }

    /// The URL path of the request each fault of [`Self::fired`] met, in the same order.
    #[must_use]
    pub fn fired_paths(&self) -> Vec<String> {
        self.script().fired_paths.clone()
    }

    /// Requests the client gave up on that have not reached the bucket yet.
    #[must_use]
    pub fn late(&self) -> usize {
        self.script().late.len()
    }

    /// Whether the late request at `at`, oldest first, is a create-only write.
    #[must_use]
    pub fn late_is_create_only(&self, at: usize) -> bool {
        self.script()
            .late
            .get(at)
            .is_some_and(|request| request.header("if-none-match").is_some())
    }

    /// Delivers the late request at `at`, oldest first, to the bucket. `None` when there is
    /// no such request; its answer reaches no client.
    pub async fn land_late(&self, at: usize) -> Option<Result<HttpResponse, TransportError>> {
        let request = self.script().late.remove(at)?;
        Some(self.inner.send(request).await)
    }

    /// Every wait a part asked for between two tries, oldest first; none is waited out.
    #[must_use]
    pub fn pauses(&self) -> Vec<Duration> {
        self.script().paused.clone()
    }

    /// Every request seen so far, oldest first.
    #[must_use]
    pub fn requests(&self) -> Vec<RequestShape> {
        self.script().seen.clone()
    }

    /// How many requests were seen so far; a caller that polls it each tick must not clone the
    /// whole log to count it.
    #[must_use]
    pub fn request_count(&self) -> usize {
        self.script().seen.len()
    }

    /// The requests seen from the `start`-th on, oldest first.
    #[must_use]
    pub fn requests_from(&self, start: usize) -> Vec<RequestShape> {
        self.script().seen.get(start..).unwrap_or_default().to_vec()
    }

    fn script(&self) -> MutexGuard<'_, Script> {
        self.script.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn record_and_take(&self, request: &HttpRequest, shape: Option<Shape>) -> Option<Fault> {
        let mut script = self.script();
        script.seen.push(RequestShape {
            shape,
            path: request.url().path().to_owned(),
            body_len: request.body().len(),
        });
        let at = script
            .pending
            .iter()
            .position(|fault| Some(fault.on()) == shape)?;
        let fault = script.pending.remove(at)?;
        script.fired.push(fault.clone());
        script.fired_paths.push(request.url().path().to_owned());
        Some(fault)
    }
}

impl<T: Transport> Transport for FaultTransport<T> {
    fn pause(&self, wait: Duration) -> BoxFuture<'_, ()> {
        self.script().paused.push(wait);
        Box::pin(std::future::ready(()))
    }

    /// The inner transport's: a socket client's parts run on its runtime.
    fn spawn(&self, task: Task) {
        self.inner.spawn(task);
    }

    fn help(&self) -> bool {
        self.inner.help()
    }

    fn send(&self, request: HttpRequest) -> BoxFuture<'_, Result<HttpResponse, TransportError>> {
        Box::pin(self.faulted(request))
    }
}

impl<T: Transport> FaultTransport<T> {
    async fn faulted(&self, request: HttpRequest) -> Result<HttpResponse, TransportError> {
        let shape = Shape::of(&request);
        let Some(fault) = self.record_and_take(&request, shape) else {
            return self.inner.send(request).await;
        };
        match fault {
            Fault::Status {
                status,
                code,
                retry_after,
                ..
            } => Ok(error_response(status, code, retry_after)),
            Fault::Transport { err, .. } => Err(err),
            Fault::LandsLate { .. } => {
                if let Some(note) = self.on_late {
                    note(&self.inner, &request);
                }
                self.script().late.push_back(request);
                Err(TransportError::Timeout)
            }
            Fault::Pass { .. } => self.inner.send(request).await,
            Fault::ErrorInOkBody { code, .. } => Ok(error_response(200, Some(code), None)),
            Fault::SpentAfterPublish { .. } => {
                self.inner.send(request).await?;
                Ok(error_response(404, Some("NoSuchUpload"), None))
            }
            Fault::AfterPublish { status, .. } => {
                self.inner.send(request).await?;
                Ok(error_response(status, None, None))
            }
            Fault::TruncateBody { keep, .. } => {
                let mut response = self.inner.send(request).await?;
                response.body.truncate(keep);
                response.body_complete = false;
                Ok(response)
            }
            Fault::WrongEtag { .. } | Fault::WrongPartCount { .. } => {
                let mut response = self.inner.send(request).await?;
                let mut other = quoted_md5(b"bytes the store never saw");
                if matches!(fault, Fault::WrongPartCount { .. }) {
                    other = format!("\"{}-9999\"", other.trim_matches('"'));
                }
                response
                    .headers
                    .retain(|(name, _)| !name.eq_ignore_ascii_case("etag"));
                // A complete names its ETag in the body as well.
                if let Ok(text) = std::str::from_utf8(&response.body)
                    && let Some((head, rest)) = text.split_once("<ETag>")
                    && let Some((_, tail)) = rest.split_once("</ETag>")
                {
                    response.body = format!("{head}<ETag>{other}</ETag>{tail}").into_bytes();
                }
                response.headers.push(("etag".to_owned(), other));
                Ok(response)
            }
        }
    }
}

/// An S3 error response. With no `code` the body is empty, as on a HEAD.
pub(crate) fn error_response(
    status: u16,
    code: Option<&str>,
    retry_after: Option<&str>,
) -> HttpResponse {
    let mut headers = Vec::new();
    if let Some(text) = retry_after {
        headers.push(("retry-after".to_owned(), text.to_owned()));
    }
    let body = match code {
        Some(code) => {
            headers.push(("content-type".to_owned(), "application/xml".to_owned()));
            format!(
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>{code}</Code><Message>fault</Message></Error>"
            )
            .into_bytes()
        }
        None => Vec::new(),
    };
    HttpResponse::new(status, headers, body, true)
}
