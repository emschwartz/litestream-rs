//! The chain's own decisions that need no process environment: how a shared file is read,
//! and how an aws-config error is classified. The order of sources and the shared-file checks
//! read the process environment, so the compat differentials against Go check them
//! (`dropin_creds`, `dropin_roles`), each case in a child process.

use std::io::Write as _;

use aws_smithy_runtime_api::client::orchestrator::HttpResponse;
use aws_smithy_runtime_api::http::StatusCode;
use aws_smithy_types::body::SdkBody;
use aws_smithy_types::error::ErrorMetadata;

use super::*;

fn answered(status: u16) -> CredentialsError {
    let raw = HttpResponse::new(StatusCode::try_from(status).unwrap(), SdkBody::empty());
    let err = AssumeRoleError::generic(ErrorMetadata::builder().code("Code").build());
    CredentialsError::provider_error(SdkError::service_error(err, raw))
}

fn transient(error: &CredentialsError) -> bool {
    match CredentialError::from_sdk("test", error) {
        CredentialError::Source { transient, .. } => transient,
        other @ (CredentialError::Missing { .. }
        | CredentialError::Invalid(_)
        | CredentialError::TimedOut
        | CredentialError::NotRun) => panic!("not a source failure: {other:?}"),
    }
}

/// A source that answered with a server error or throttling may answer next time; one that
/// refused will refuse again, and the store reports it as a credentials refusal.
#[test]
fn a_server_error_or_throttling_is_transient_and_a_refusal_is_not() {
    for status in [500, 503, 429] {
        assert!(transient(&answered(status)), "{status}");
    }
    for status in [400, 403, 404] {
        assert!(!transient(&answered(status)), "{status}");
    }
}

#[test]
fn a_source_not_reached_or_too_slow_is_transient() {
    let down: SdkError<AssumeRoleError, HttpResponse> =
        SdkError::dispatch_failure(ConnectorError::io("connection refused".into()));
    let slow: SdkError<AssumeRoleError, HttpResponse> = SdkError::timeout_error("slow");
    assert!(transient(&CredentialsError::provider_error(down)));
    assert!(transient(&CredentialsError::provider_error(slow)));
    let words =
        CredentialsError::provider_error("Non-success status from HTTP credential provider");
    assert!(!transient(&words));
}

/// The metadata service that answers "no role here" (a 404) is told apart from one that is
/// not there: only the second may answer later without anyone acting.
#[test]
fn the_metadata_service_is_off_unreachable_or_without_a_role() {
    let no_role = CredentialsError::not_loaded("received 404 from IMDS");
    let down = CredentialsError::not_loaded(ConnectorError::io("connection refused".into()));
    assert_eq!(Metadata::after(&no_role, false), Metadata::NoCredentials);
    assert_eq!(Metadata::after(&down, false), Metadata::Unreachable);
    assert_eq!(Metadata::after(&down, true), Metadata::Off);
    let missing = |metadata| CredentialError::Missing {
        why: String::new(),
        metadata,
    };
    let judged = |metadata| {
        let error = missing(metadata);
        (error.deferrable(), error.transient())
    };
    assert_eq!(judged(Metadata::Unreachable), (true, true));
    assert_eq!(judged(Metadata::NoCredentials), (true, false));
    assert_eq!(judged(Metadata::Off), (false, false));
}

/// Go skips a shared file it cannot open and fails on one it opens and cannot read; a file
/// larger than the bound is refused rather than read into memory.
#[test]
fn a_shared_file_is_skipped_unopened_and_refused_unreadable_or_too_large() {
    let dir = tempfile::tempdir().unwrap();
    let plain = dir.path().join("credentials");
    std::fs::write(&plain, "[default]\n").unwrap();
    assert_eq!(read_path(&plain).unwrap().as_deref(), Some("[default]\n"));
    assert_eq!(read_path(&dir.path().join("absent")).unwrap(), None);
    assert!(matches!(
        read_path(dir.path()),
        Err(CredentialError::Invalid(_))
    ));
    let large = dir.path().join("large");
    let mut file = std::fs::File::create(&large).unwrap();
    let chunk = vec![b'#'; 64 * 1024];
    for _ in 0..=(MAX_SHARED_FILE_BYTES / 65536) {
        file.write_all(&chunk).unwrap();
    }
    drop(file);
    assert!(
        matches!(read_path(&large), Err(CredentialError::Invalid(why)) if why.contains("larger than"))
    );
}

/// A file the process may not open is skipped, as Go skips it. Root opens it anyway.
#[cfg(unix)]
#[test]
fn a_shared_file_that_cannot_be_opened_is_skipped() {
    use std::os::unix::fs::PermissionsExt as _;
    let dir = tempfile::tempdir().unwrap();
    let locked = dir.path().join("credentials");
    std::fs::write(&locked, "[default]\n").unwrap();
    std::fs::set_permissions(&locked, std::fs::Permissions::from_mode(0o000)).unwrap();
    if std::fs::File::open(&locked).is_ok() {
        return; // root: permission bits do not stop it
    }
    assert_eq!(read_path(&locked).unwrap(), None);
}

/// What a provider's error becomes, by running the real provider on profile text.
fn profile_failure(text: &str) -> CredentialsError {
    let files = EnvConfigFiles::builder()
        .include_default_config_file(false)
        .include_default_credentials_file(false)
        .with_contents(EnvConfigFileKind::Config, text.to_owned())
        .build();
    let provider = ProfileFileCredentialsProvider::builder()
        .configure(&ProviderConfig::default())
        .profile_files(files)
        .profile_name("p")
        .build();
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(provider.provide_credentials())
        .expect_err("the profile's process gives no credentials")
}

const CANARY: &str = "CANARY-secret-9f3a1c";

/// A `credential_process` that writes a secret to its stderr or prints a malformed answer
/// holding one must not put it in the error an operator's log or the health handle shows: the
/// error says which source failed and how, never what the source said.
#[cfg(unix)]
#[test]
fn a_credential_process_output_never_reaches_the_error_text() {
    let scripts = [
        format!("echo {CANARY} >&2; exit 3"),
        format!("echo '{{\"Version\": 1, \"AccessKeyId\": \"{CANARY}\"'"),
        format!("echo '{{\"Version\": 1, \"SecretAccessKey\": \"{CANARY}\"}}'"),
        format!("echo {CANARY}; echo {CANARY} >&2"),
    ];
    for script in scripts {
        let profile = format!("[profile p]\ncredential_process = sh -c '{script}'\n");
        let failure = profile_failure(&profile);
        let error = CredentialError::from_sdk("profile", &failure);
        let shown = format!("{error} | {error:?}");
        assert!(!shown.contains(CANARY), "{script}: {shown}");
        assert!(!shown.contains("CANARY"), "{script}: {shown}");
    }
}
