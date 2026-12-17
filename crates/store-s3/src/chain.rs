//! Where S3 credentials come from when the caller does not hand them over: the AWS SDK for
//! Rust's credential providers (`aws-config`), tried in the order Go Litestream's SDK (the AWS
//! SDK for Go v2's default chain) tries them.
//!
//! 0. **The shared files, first, whatever source wins.** Go loads the shared config and
//!    credentials files before it looks at any credentials, so a file that cannot be parsed or
//!    read, a profile a non-empty `AWS_PROFILE` names that neither file has, or a chosen
//!    profile that fails the SDK's checks (half a static key in one file, two credential kinds,
//!    no `role_arn` where one is needed) stops every resolution, explicit and environment keys
//!    included ([`CredentialError::Invalid`]). aws-config makes none of these checks up front, so
//!    they are made here, once: a refresh does not make them again, as Go loads the files once.
//! 1. Explicit values (a library caller's [`CredentialChain::with_explicit`], and the daemon's
//!    `access-key-id` and `secret-access-key`).
//! 2. The environment's keys, by Go's names: the key id from `AWS_ACCESS_KEY_ID`, else
//!    `AWS_ACCESS_KEY`; the secret from `AWS_SECRET_ACCESS_KEY`, else `AWS_SECRET_KEY`; with
//!    both, `AWS_SESSION_TOKEN`. An empty variable counts as unset. `LITESTREAM_ACCESS_KEY_ID`
//!    and `LITESTREAM_SECRET_ACCESS_KEY` stand in for their `AWS_*` names only when those are
//!    unset, as Go Litestream copies them. Read here, not by aws-config's environment provider,
//!    which knows neither short name nor the copy.
//! 3. Web identity from the environment (`AWS_WEB_IDENTITY_TOKEN_FILE`), before the profile as
//!    in Go; aws-config's own default chain tries the profile first.
//! 4. The profile (`AWS_PROFILE`, else `AWS_DEFAULT_PROFILE`, else `default`): static keys,
//!    an assumed role (`source_profile` or `credential_source`, through STS `AssumeRole`), web
//!    identity, IAM Identity Center (`sso_*`) and `credential_process`. Login sessions
//!    (`login_session`) are not built: aws-config's `credentials-login` feature is off.
//! 5. Container credentials, then the EC2 instance metadata service.
//!
//! The shared files are read here, once per resolution, as Go reads them: a file that cannot be
//! opened is skipped, one that opens and cannot be read (a directory) or is larger than
//! [`MAX_SHARED_FILE_BYTES`] refuses, and aws-config parses the text. Steps 3 to 5 are
//! aws-config's providers, built for each resolution: their HTTP clients pool connections on
//! the runtime that made them, and each resolution runs on a runtime of its own (the store's
//! futures ask from inside the runtime that polls them), cut off after [`FETCH_DEADLINE`].
//! aws-config's own retries inside it are bounded (`docs/decisions/D620.md`). Temporary
//! credentials carry their expiry, and the [`Resolved`] keeps the chain so the store fetches again
//! before they run out (the `signer` module).

use std::borrow::Cow;
use std::fs::File;
use std::io::Read as _;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use aws_config::ecs::EcsCredentialsProvider;
use aws_config::imds::client::error::ImdsError;
use aws_config::imds::credentials::ImdsCredentialsProvider;
use aws_config::profile::{Profile, ProfileFileCredentialsProvider, ProfileFileLoadError};
use aws_config::provider_config::ProviderConfig;
use aws_config::web_identity_token::WebIdentityTokenCredentialsProvider;
use aws_credential_types::Credentials;
use aws_credential_types::provider::error::CredentialsError;
use aws_credential_types::provider::{ProvideCredentials as _, SharedCredentialsProvider};
use aws_runtime::env_config::file::{EnvConfigFileKind, EnvConfigFiles};
use aws_sdk_sso::error::ProvideErrorMetadata as _;
use aws_sdk_sso::operation::get_role_credentials::GetRoleCredentialsError;
use aws_sdk_sts::operation::assume_role::AssumeRoleError;
use aws_sdk_sts::operation::assume_role_with_web_identity::AssumeRoleWithWebIdentityError;
use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::client::result::{ConnectorError, SdkError};
use aws_types::os_shim_internal::{Env, Fs};
use aws_types::region::Region;
use lsr_ltx::Timestamp;
use thiserror::Error;

use crate::credentials::{S3Credentials, SecretString};
use crate::source::{CredentialSource, Expiring};

/// The longest one fetch of credentials may take, aws-config's own retries included.
pub const FETCH_DEADLINE: Duration = Duration::from_secs(60);

/// The largest shared file read; a larger one refuses rather than fill memory.
pub const MAX_SHARED_FILE_BYTES: u64 = 1024 * 1024;

/// The sources credentials are looked for in.
#[derive(Debug, Clone)]
pub struct CredentialChain {
    explicit: Option<S3Credentials>,
    /// The signing region, for STS's regional endpoint.
    region: Option<String>,
}

/// A source that resolves the chain's sources each time it is asked, without the load-time
/// checks of the shared files: the refresh of temporary credentials, and a store opened before
/// the chain could answer (`S3Store::deferred`), whose open made those checks.
#[derive(Debug)]
pub(crate) struct Deferred(pub(crate) CredentialChain);

impl CredentialSource for Deferred {
    fn fetch(&self) -> Result<Expiring, CredentialError> {
        self.0
            .resolve_with(Load::Done)
            .map(|resolved| resolved.expiring())
    }

    fn name(&self) -> &'static str {
        "credential chain"
    }
}

/// Whether a resolution makes Go's load-time checks of the shared files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Load {
    Check,
    Done,
}

impl CredentialChain {
    /// The chain over this process's environment and files.
    #[must_use]
    pub fn from_process() -> Self {
        Self {
            explicit: None,
            region: None,
        }
    }

    /// The replica's signing region, which picks STS's regional endpoint.
    #[must_use]
    pub fn with_region(mut self, region: &str) -> Self {
        self.region = Some(region.to_owned());
        self
    }

    /// Credentials that win over every other source.
    #[must_use]
    pub fn with_explicit(mut self, credentials: S3Credentials) -> Self {
        self.explicit = Some(credentials);
        self
    }

    /// The first source's credentials.
    ///
    /// # Errors
    /// [`CredentialError`]: no source has credentials, the configuration cannot yield them, or a
    /// source failed to answer.
    pub fn resolve(&self) -> Result<Resolved, CredentialError> {
        self.resolve_with(Load::Check)
    }

    fn resolve_with(&self, load: Load) -> Result<Resolved, CredentialError> {
        crate::transport::block(async { Ok(self.resolve_now(load).await) })
            .map_err(|_not_run| CredentialError::NotRun)?
    }

    /// [`Self::resolve`], on the runtime of its own that `resolve` starts.
    async fn resolve_now(&self, load: Load) -> Result<Resolved, CredentialError> {
        let shared = SharedFiles::read()?;
        if load == Load::Check {
            shared.check().await?;
        }
        if let Some(credentials) = &self.explicit {
            return Ok(Resolved::fixed(credentials.clone(), Source::Explicit));
        }
        if let Some(credentials) = env_keys() {
            return Ok(Resolved::fixed(credentials, Source::Environment));
        }
        // Go takes a web identity token from the environment as the source, and refuses it
        // without a role; aws-config would skip it and try the next.
        if var("AWS_WEB_IDENTITY_TOKEN_FILE").is_some() && var("AWS_ROLE_ARN").is_none() {
            return Err(CredentialError::Invalid(
                "AWS_WEB_IDENTITY_TOKEN_FILE is set and AWS_ROLE_ARN is not".to_owned(),
            ));
        }
        let fetched = tokio::time::timeout(FETCH_DEADLINE, self.fetch(&shared))
            .await
            .map_err(|_elapsed| CredentialError::TimedOut)??;
        let values = [fetched.access_key_id(), fetched.secret_access_key()];
        if values
            .into_iter()
            .chain(fetched.session_token())
            .any(garbled)
        {
            return Err(CredentialError::Invalid(
                "a credential is empty or holds a quote, a space or a line break: a shared \
                 file's value is empty, quoted, commented or continued on the next line, which \
                 Go reads differently"
                    .to_owned(),
            ));
        }
        let credentials = S3Credentials::new(
            fetched.access_key_id().to_owned(),
            SecretString::new(fetched.secret_access_key().to_owned()),
        );
        let credentials = match fetched.session_token() {
            Some(token) => credentials.with_session_token(SecretString::new(token.to_owned())),
            None => credentials,
        };
        Ok(Resolved {
            credentials,
            source: Source::Provider,
            expires: fetched.expiry().map(timestamp),
            refresh: Some(Arc::new(Deferred(self.clone()))),
        })
    }

    /// The first of aws-config's providers to answer, in Go's order. A provider with nothing
    /// to offer passes to the next; any other failure ends the search, as in Go.
    async fn fetch(&self, shared: &SharedFiles) -> Result<Credentials, CredentialError> {
        let config = ProviderConfig::default().with_region(self.region.clone().map(Region::new));
        let mut profile = ProfileFileCredentialsProvider::builder()
            .configure(&config)
            .profile_files(shared.files(None));
        if var(PROFILE_VAR).is_none() {
            profile = profile.profile_name(unnamed_profile());
        }
        let web_identity = WebIdentityTokenCredentialsProvider::builder().configure(&config);
        let sources = [
            (
                "web identity",
                SharedCredentialsProvider::new(web_identity.build()),
            ),
            ("profile", SharedCredentialsProvider::new(profile.build())),
            (
                "container",
                SharedCredentialsProvider::new(
                    EcsCredentialsProvider::builder().configure(&config).build(),
                ),
            ),
        ];
        let mut tried = Vec::new();
        for (name, source) in sources {
            match source.provide_credentials().await {
                Ok(credentials) => return Ok(credentials),
                Err(err) if matches!(err, CredentialsError::CredentialsNotLoaded(_)) => {
                    tried.push(format!("{name}: {}", facts(&err)));
                }
                Err(err) => return Err(CredentialError::from_sdk(name, &err)),
            }
        }
        let metadata = ImdsCredentialsProvider::builder()
            .configure(&config)
            .build();
        let err = match metadata.provide_credentials().await {
            Ok(credentials) => return Ok(credentials),
            Err(err) if matches!(err, CredentialsError::CredentialsNotLoaded(_)) => err,
            Err(err) => return Err(CredentialError::from_sdk("instance metadata", &err)),
        };
        tried.push(format!("instance metadata: {}", facts(&err)));
        let off = var(IMDS_DISABLED_VAR).is_some_and(|v| v.eq_ignore_ascii_case("true"));
        Err(CredentialError::Missing {
            why: format!("{}; tried {}", env_gap(), tried.join("; ")),
            metadata: Metadata::after(&err, off),
        })
    }
}

/// The shared files' text, by Go's paths and rules (the module doc).
pub(crate) struct SharedFiles {
    config: Option<(PathBuf, String)>,
    credentials: Option<(PathBuf, String)>,
}

impl SharedFiles {
    fn read() -> Result<Self, CredentialError> {
        Self::read_with(&var, std::env::home_dir().as_deref())
    }

    /// The files by the paths `vars` (an unset or empty variable is unset) and `home` give, so
    /// the region lookup reads the files of the environment it was handed.
    pub(crate) fn read_with(
        vars: &dyn Fn(&str) -> Option<String>,
        home: Option<&Path>,
    ) -> Result<Self, CredentialError> {
        Ok(Self {
            config: read_shared(vars, home, "AWS_CONFIG_FILE", "config")?,
            credentials: read_shared(vars, home, "AWS_SHARED_CREDENTIALS_FILE", "credentials")?,
        })
    }

    /// Both files, or `only` one, for aws-config. A missing file is an empty one, as
    /// aws-config refuses a set of no files.
    pub(crate) fn files(&self, only: Option<Only>) -> EnvConfigFiles {
        let mut files = EnvConfigFiles::builder()
            .include_default_config_file(false)
            .include_default_credentials_file(false);
        let kinds = [
            (Only::Config, EnvConfigFileKind::Config, &self.config),
            (
                Only::Credentials,
                EnvConfigFileKind::Credentials,
                &self.credentials,
            ),
        ];
        for (which, kind, text) in kinds {
            if only.is_none_or(|only| only == which) {
                let text = text
                    .as_ref()
                    .map_or_else(String::new, |(_, text)| text.clone());
                files = files.with_contents(kind, text);
            }
        }
        files.build()
    }

    /// Go's load of the shared files, which refuses every source, explicit keys included: a
    /// file it cannot parse, a profile `AWS_PROFILE` names that is not there, or a chosen profile
    /// that fails the SDK's checks: half a static key in either file (Go checks each file before
    /// it merges them), and `check_profile`.
    async fn check(&self) -> Result<(), CredentialError> {
        let named = var(PROFILE_VAR);
        let fallback = match named {
            Some(_) => None,
            None => Some(Cow::Owned(unnamed_profile())),
        };
        let load = async |files: EnvConfigFiles| {
            aws_config::profile::load(&Fs::real(), &Env::real(), &files, fallback.clone()).await
        };
        let alone = [
            (Only::Credentials, &self.credentials),
            (Only::Config, &self.config),
        ];
        for (which, read) in alone {
            let Some((path, _)) = read else { continue };
            let refuse =
                |why: String| CredentialError::Invalid(format!("{}: {why}", path.display()));
            let profiles = load(self.files(Some(which)))
                .await
                .map_err(|err| refuse(load_text(&err)))?;
            if let Some(half) = profiles.get_profile(profiles.selected_profile())
                && half.get(KEY_ID).is_some() != half.get(SECRET).is_some()
            {
                return Err(refuse(format!(
                    "profile {:?} holds only one of {KEY_ID} and {SECRET}",
                    profiles.selected_profile()
                )));
            }
        }
        let profiles = load(self.files(None))
            .await
            .map_err(|err| CredentialError::Invalid(load_text(&err)))?;
        let chosen = profiles.selected_profile();
        match (profiles.get_profile(chosen), named) {
            (Some(profile), _) => check_profile(profile, chosen),
            (None, Some(_)) => Err(CredentialError::Invalid(format!(
                "profile {chosen:?} named by {PROFILE_VAR} is in neither shared file"
            ))),
            (None, None) => Ok(()),
        }
    }
}

/// A shared file's path and text: `AWS_CONFIG_FILE` or `AWS_SHARED_CREDENTIALS_FILE` (an empty one
/// counts as unset, as in Go), else the file under `~/.aws`. Go skips a file it cannot open,
/// and fails its load on one it opens and cannot read (a directory).
fn read_shared(
    vars: &dyn Fn(&str) -> Option<String>,
    home: Option<&Path>,
    name: &str,
    file: &str,
) -> Result<Option<(PathBuf, String)>, CredentialError> {
    let path = vars(name)
        .filter(|path| !path.is_empty())
        .map(PathBuf::from)
        .or_else(|| home.map(|home| home.join(".aws").join(file)));
    let Some(path) = path else { return Ok(None) };
    Ok(read_path(&path)?.map(|text| (path, text)))
}

/// A shared file's text; `None` when it cannot be opened.
fn read_path(path: &Path) -> Result<Option<String>, CredentialError> {
    let Ok(opened) = File::open(path) else {
        return Ok(None);
    };
    let refuse = |why: String| CredentialError::Invalid(format!("{}: {why}", path.display()));
    let mut bytes = Vec::new();
    opened
        .take(MAX_SHARED_FILE_BYTES.saturating_add(1))
        .read_to_end(&mut bytes)
        .map_err(|err| refuse(err.to_string()))?;
    if u64::try_from(bytes.len()).unwrap_or(u64::MAX) > MAX_SHARED_FILE_BYTES {
        return Err(refuse(format!("larger than {MAX_SHARED_FILE_BYTES} bytes")));
    }
    Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
}

/// One of the two shared files.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Only {
    Config,
    Credentials,
}

/// A static key's two halves in a shared file.
const KEY_ID: &str = "aws_access_key_id";
const SECRET: &str = "aws_secret_access_key";
/// The variable naming the profile; a profile it names must exist.
pub(crate) const PROFILE_VAR: &str = "AWS_PROFILE";
/// The profile variable Go reads when [`PROFILE_VAR`] is unset, and aws-config does not.
const DEFAULT_PROFILE_VAR: &str = "AWS_DEFAULT_PROFILE";
/// The variable that turns the instance metadata service off.
const IMDS_DISABLED_VAR: &str = "AWS_EC2_METADATA_DISABLED";

/// The SDK's load-time checks of the chosen profile (`validateCredentialType`,
/// `validateCredentialsRequireARN`), which aws-config makes only once it reaches the profile,
/// after the explicit and environment keys.
fn check_profile(profile: &Profile, name: &str) -> Result<(), CredentialError> {
    let has = |key: &str| profile.get(key).is_some_and(|value| !value.is_empty());
    let invalid = |why: &str| Err(CredentialError::Invalid(format!("profile {name:?}: {why}")));
    let kinds = [
        "source_profile",
        "credential_source",
        "credential_process",
        "web_identity_token_file",
    ];
    if kinds.iter().filter(|kind| has(kind)).count() > 1 {
        return invalid("only one credential type may be specified per profile");
    }
    let needs_role =
        has("source_profile") || has("credential_source") || has("web_identity_token_file");
    if needs_role && !has("role_arn") {
        return invalid("this credential type requires role_arn");
    }
    Ok(())
}

/// Whether a credential is empty or holds what no AWS key, secret or token does, and what
/// aws-config keeps where Go strips it: the quotes around a value, an inline comment, an indented
/// next line. Go skips a profile with an empty key; aws-config signs with it.
fn garbled(value: &str) -> bool {
    value.is_empty() || value.contains(|ch: char| ch == '"' || ch.is_whitespace())
}

/// The profile when `AWS_PROFILE` names none (unset or empty): `AWS_DEFAULT_PROFILE`, else
/// `default`. aws-config reads neither the second variable nor an empty first one as Go does.
fn unnamed_profile() -> String {
    unnamed_profile_in(&var)
}

/// [`unnamed_profile`] by the variables `vars` gives.
pub(crate) fn unnamed_profile_in(vars: &dyn Fn(&str) -> Option<String>) -> String {
    vars(DEFAULT_PROFILE_VAR)
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "default".to_owned())
}

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|value| !value.is_empty())
}

/// An `AWS_*` variable as the SDK sees it in Go Litestream, whose `Run` first copies
/// `LITESTREAM_*` into it only when it is unset (an empty `AWS_*` stays).
fn aws_var(aws: &str, litestream: &str) -> Option<String> {
    std::env::var(aws)
        .or_else(|_unset| std::env::var(litestream))
        .ok()
        .filter(|value| !value.is_empty())
}

/// Which of the environment's two keys is missing, for an operator who meant to set them.
fn env_gap() -> &'static str {
    let id = aws_var("AWS_ACCESS_KEY_ID", "LITESTREAM_ACCESS_KEY_ID")
        .or_else(|| var("AWS_ACCESS_KEY"))
        .is_some();
    let secret = aws_var("AWS_SECRET_ACCESS_KEY", "LITESTREAM_SECRET_ACCESS_KEY")
        .or_else(|| var("AWS_SECRET_KEY"))
        .is_some();
    match (id, secret) {
        (true, false) => "AWS_ACCESS_KEY_ID is set and AWS_SECRET_ACCESS_KEY is not",
        (false, true) => "AWS_SECRET_ACCESS_KEY is set and AWS_ACCESS_KEY_ID is not",
        (false, false) | (true, true) => {
            "neither AWS_ACCESS_KEY_ID nor AWS_SECRET_ACCESS_KEY is set"
        }
    }
}

/// The environment's keys by Go's names, when both are set.
fn env_keys() -> Option<S3Credentials> {
    let id = aws_var("AWS_ACCESS_KEY_ID", "LITESTREAM_ACCESS_KEY_ID")
        .or_else(|| var("AWS_ACCESS_KEY"))?;
    let secret = aws_var("AWS_SECRET_ACCESS_KEY", "LITESTREAM_SECRET_ACCESS_KEY")
        .or_else(|| var("AWS_SECRET_KEY"))?;
    let credentials = S3Credentials::new(id, SecretString::new(secret));
    Some(match var("AWS_SESSION_TOKEN") {
        Some(token) => credentials.with_session_token(SecretString::new(token)),
        None => credentials,
    })
}

fn timestamp(at: SystemTime) -> Timestamp {
    let millis = at.duration_since(UNIX_EPOCH).map_or(0, |since| {
        i64::try_from(since.as_millis()).unwrap_or(i64::MAX)
    });
    Timestamp::from_unix_millis(millis)
}

/// A shared-file load error and its causes, in one line. Safe to print: the parser's messages
/// are fixed words and a line number, never the file's text, and the read error names a path.
fn load_text(error: &ProfileFileLoadError) -> String {
    let mut text = error.to_string();
    let mut cause = std::error::Error::source(error);
    while let Some(next) = cause {
        text.push_str(": ");
        text.push_str(&next.to_string());
        cause = next.source();
    }
    text
}

/// What went wrong in a provider's error, as facts the SDK's types state: the kind of failure,
/// and along its causes a failed or timed-out connection, an HTTP status, a service error code.
/// Never a provider's own words: a `credential_process` puts its stderr and stdout into its
/// error, and the container, STS and IAM Identity Center providers can put a response body into
/// theirs, where a token or a secret may be (`docs/decisions/D629.md`). What this leaves out, an
/// operator finds by running the provider's command or request by hand.
fn facts(error: &CredentialsError) -> String {
    let mut text = match error {
        CredentialsError::CredentialsNotLoaded(_) => "nothing to load",
        CredentialsError::InvalidConfiguration(_) => "invalid configuration",
        CredentialsError::ProviderTimedOut(_) => "timed out",
        CredentialsError::ProviderError(_) | CredentialsError::Unhandled(_) | _ => "provider error",
    }
    .to_owned();
    let mut next = std::error::Error::source(error);
    while let Some(err) = next {
        if let Some(fact) = fact(err) {
            text.push_str("; ");
            text.push_str(&fact);
        }
        next = err.source();
    }
    text
}

/// One cause's facts, when it is a type whose words are ours.
fn fact(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    if let Some(connector) = err.downcast_ref::<ConnectorError>() {
        return Some(
            if connector.is_timeout() {
                "connection timed out"
            } else if connector.is_io() {
                "connection failed"
            } else {
                "request not sent"
            }
            .to_owned(),
        );
    }
    if let Some(imds) = err.downcast_ref::<ImdsError>() {
        return Some(match imds {
            ImdsError::IoError(_) => "metadata service unreachable".to_owned(),
            ImdsError::ErrorResponse(answer) => {
                format!("metadata service answered {}", answer.response().status())
            }
            ImdsError::FailedToLoadToken(_) => "metadata token not obtained".to_owned(),
            ImdsError::Unexpected(_) | _ => "metadata service gave an unexpected answer".to_owned(),
        });
    }
    sdk_fact::<AssumeRoleError>("STS", err)
        .or_else(|| sdk_fact::<AssumeRoleWithWebIdentityError>("STS", err))
        .or_else(|| sdk_fact::<GetRoleCredentialsError>("IAM Identity Center", err))
}

/// The facts of an SDK call that failed: how, with what HTTP status, and with which error code
/// (kept only when it is a plain token, as the codes AWS defines are).
fn sdk_fact<E>(service: &str, err: &(dyn std::error::Error + 'static)) -> Option<String>
where
    E: std::error::Error + aws_sdk_sso::error::ProvideErrorMetadata + 'static,
{
    let err = err.downcast_ref::<SdkError<E, HttpResponse>>()?;
    let how = match err {
        SdkError::ConstructionFailure(_) => "request not built",
        SdkError::TimeoutError(_) => "timed out",
        SdkError::DispatchFailure(_) => "request not sent",
        SdkError::ResponseError(_) => "unreadable answer",
        SdkError::ServiceError(_) | _ => "refused",
    };
    let mut text = format!("{service} {how}");
    if let Some(answer) = err.raw_response() {
        text.push_str(&format!(" (HTTP {}", answer.status()));
        if let Some(code) = err.code().filter(|code| plain_token(code)) {
            text.push_str(&format!(", {code}"));
        }
        text.push(')');
    }
    Some(text)
}

/// Whether a service's error code is a short token of letters, digits and `_.-`, which no
/// response body of free text is.
fn plain_token(code: &str) -> bool {
    code.len() <= 64
        && !code.is_empty()
        && code
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '.' | '-'))
}

/// Credentials and the source that gave them.
#[derive(Debug, Clone)]
pub struct Resolved {
    credentials: S3Credentials,
    source: Source,
    expires: Option<Timestamp>,
    refresh: Option<Arc<dyn CredentialSource>>,
}

impl Resolved {
    fn fixed(credentials: S3Credentials, source: Source) -> Self {
        Self {
            credentials,
            source,
            expires: None,
            refresh: None,
        }
    }

    /// The credentials with their expiry, for a store to sign with.
    #[must_use]
    pub fn expiring(&self) -> Expiring {
        match self.expires {
            Some(at) => Expiring::until(self.credentials.clone(), at),
            None => Expiring::forever(self.credentials.clone()),
        }
    }

    /// The source to fetch from again before they expire; `None` for keys that never do.
    #[must_use]
    pub fn refresh(&self) -> Option<Arc<dyn CredentialSource>> {
        self.refresh.clone()
    }

    /// The credentials.
    #[must_use]
    pub fn credentials(&self) -> &S3Credentials {
        &self.credentials
    }

    /// The credentials, for a store to take.
    #[must_use]
    pub fn into_credentials(self) -> S3Credentials {
        self.credentials
    }

    /// Where they came from, for a log line.
    #[must_use]
    pub fn source(&self) -> &Source {
        &self.source
    }
}

/// A source that gave credentials.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Source {
    /// The caller's explicit values.
    Explicit,
    /// The environment variables.
    Environment,
    /// One of aws-config's providers: the profile, web identity, the container or the instance
    /// metadata service. Their credentials are temporary, except a profile's static keys.
    Provider,
}

/// Why the chain gave no credentials. No variant holds a credential.
#[derive(Debug, Error)]
pub enum CredentialError {
    /// No source had credentials. `metadata` says what the instance metadata service, the
    /// last source, did, which decides whether a later try may change it.
    #[error("no S3 credentials found: {why}")]
    Missing {
        /// Which of the environment's keys is missing, and every source tried.
        why: String,
        /// What the instance metadata service did.
        metadata: Metadata,
    },
    /// The configuration cannot yield credentials: a shared file that cannot be read or parsed, a
    /// profile that is not there or cannot be used.
    #[error("S3 credentials cannot be resolved: {0}")]
    Invalid(String),
    /// A source that fetches credentials failed.
    #[error("an S3 credential source failed: {why}")]
    Source {
        /// The source's error and its causes.
        why: String,
        /// Whether asking again may answer: the source could not be reached or did not answer in
        /// time, or answered with a server error or throttling, not a refusal.
        transient: bool,
    },
    /// The fetch took longer than [`FETCH_DEADLINE`].
    #[error("no S3 credentials within {} s", FETCH_DEADLINE.as_secs())]
    TimedOut,
    /// The fetch could not run to its end: no runtime could be started for it, or it panicked.
    #[error("the S3 credential fetch could not run: no runtime, or it panicked")]
    NotRun,
}

/// What the instance metadata service did when no source had credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Metadata {
    /// It is turned off (`AWS_EC2_METADATA_DISABLED`).
    Off,
    /// It could not be reached or did not answer in time.
    Unreachable,
    /// It answered without credentials: no role is attached to the instance.
    NoCredentials,
}

impl Metadata {
    /// What the service did, from its provider's "nothing here" error.
    fn after(error: &CredentialsError, off: bool) -> Self {
        if off {
            Self::Off
        } else if passing(error) {
            Self::Unreachable
        } else {
            Self::NoCredentials
        }
    }
}

impl CredentialError {
    /// A failure of the provider called `source`, in the facts of [`facts`].
    fn from_sdk(source: &str, error: &CredentialsError) -> Self {
        let why = format!("{source}: {}", facts(error));
        match error {
            CredentialsError::CredentialsNotLoaded(_) => Self::Missing {
                why,
                metadata: Metadata::Off,
            },
            CredentialsError::InvalidConfiguration(_) => Self::Invalid(why),
            CredentialsError::ProviderTimedOut(_) => Self::TimedOut,
            CredentialsError::ProviderError(_) | CredentialsError::Unhandled(_) | _ => {
                Self::Source {
                    why,
                    transient: passing(error),
                }
            }
        }
    }

    /// Whether a source failed to answer, so asking again later may succeed: a store can open
    /// and fetch with its requests (`docs/decisions/D209.md`). The rest is about the
    /// configuration, which another try cannot change.
    #[must_use]
    pub fn deferrable(&self) -> bool {
        match self {
            Self::Missing { metadata, .. } => match metadata {
                Metadata::Unreachable | Metadata::NoCredentials => true,
                Metadata::Off => false,
            },
            Self::Source { .. } | Self::TimedOut | Self::NotRun => true,
            Self::Invalid(_) => false,
        }
    }

    /// Whether waiting may fix it: a source that did not answer, not one that refused.
    #[must_use]
    pub fn transient(&self) -> bool {
        match self {
            Self::Missing { metadata, .. } => match metadata {
                Metadata::Unreachable => true,
                Metadata::Off | Metadata::NoCredentials => false,
            },
            Self::Source { transient, .. } => *transient,
            Self::TimedOut | Self::NotRun => true,
            Self::Invalid(_) => false,
        }
    }
}

/// Whether an aws-config error says asking again may answer: somewhere in its causes, a
/// connection that failed, an answer that did not come in time, or a server error or throttling
/// from the metadata service, STS or IAM Identity Center. The container provider reports its
/// status only in words, so its server errors read as refusals (`docs/decisions/D620.md`).
fn passing(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut next = Some(error);
    while let Some(err) = next {
        if err.is::<ConnectorError>() || imds_passing(err) || sdk_passing(err) {
            return true;
        }
        next = err.source();
    }
    false
}

fn imds_passing(err: &(dyn std::error::Error + 'static)) -> bool {
    match err.downcast_ref::<ImdsError>() {
        Some(ImdsError::IoError(_)) => true,
        Some(ImdsError::ErrorResponse(answer)) => server_side(answer.response().status().as_u16()),
        Some(ImdsError::FailedToLoadToken(_) | ImdsError::Unexpected(_) | _) | None => false,
    }
}

fn sdk_passing(err: &(dyn std::error::Error + 'static)) -> bool {
    fn judged<E>(err: &SdkError<E, HttpResponse>) -> bool {
        matches!(
            err,
            SdkError::TimeoutError(_) | SdkError::DispatchFailure(_)
        ) || err
            .raw_response()
            .is_some_and(|answer| server_side(answer.status().as_u16()))
    }
    let sts = err
        .downcast_ref::<SdkError<AssumeRoleError, HttpResponse>>()
        .map(judged);
    let web = || {
        err.downcast_ref::<SdkError<AssumeRoleWithWebIdentityError, HttpResponse>>()
            .map(judged)
    };
    let sso = || {
        err.downcast_ref::<SdkError<GetRoleCredentialsError, HttpResponse>>()
            .map(judged)
    };
    sts.or_else(web).or_else(sso).unwrap_or(false)
}

/// A status that says the server, not the request, is at fault: a server error or throttling.
fn server_side(status: u16) -> bool {
    status >= 500 || status == 429
}

#[cfg(test)]
mod tests;
