//! What a CA file must hold, as Go's `buildTLSConfig` refuses it: missing, empty, or without a
//! certificate.

use std::io::ErrorKind;

use super::*;

/// A self-signed certificate (P-256, CN "lsr test ca", valid to 2126), made once with
/// `openssl req -x509`; only its encoding is read here.
const CERT: &str = "-----BEGIN CERTIFICATE-----
MIIBYjCCAQigAwIBAgIUfEvwUWEZRGpqqIZgIvKuosiQqHwwCgYIKoZIzj0EAwIw
FjEUMBIGA1UEAwwLbHNyIHRlc3QgY2EwIBcNMjYxMjEwMDEyMzAwWhgPMjEyNjEx
MTYwMTIzMDBaMBYxFDASBgNVBAMMC2xzciB0ZXN0IGNhMFkwEwYHKoZIzj0CAQYI
KoZIzj0DAQcDQgAEo1fCBExHHjEnpVKOrHod9Alev8aW0Qou08smQlJGat3q5HDw
F7VYwA8hGrgdKs5zxz9tM+TJEdC+vnFXX/NAYqMyMDAwHQYDVR0OBBYEFMeavid4
zDw2D/kqkl/LADwYWLgAMA8GA1UdEwEB/wQFMAMBAf8wCgYIKoZIzj0EAwIDSAAw
RQIgQkWbXgCSmG0LEqu+H3HlgXDfXdfZ9wL+2B9hUxoxz7sCIQCZTY+qjLSZ8K2L
1xHUeg7wuIrZGH5eq0nm2171Bw090w==
-----END CERTIFICATE-----
";

fn read(contents: &[u8]) -> Result<CaFile, ConfigError> {
    let dir = written(contents);
    CaFile::read(&dir.path().join("ca.pem"))
}

/// A directory holding `ca.pem` with `contents`.
fn written(contents: &[u8]) -> tempfile::TempDir {
    let dir = tempfile::tempdir().expect("tempdir");
    std::fs::write(dir.path().join("ca.pem"), contents).expect("write");
    dir
}

#[test]
fn a_missing_file_is_unreadable() {
    let dir = tempfile::tempdir().expect("tempdir");
    assert_eq!(
        CaFile::read(&dir.path().join("absent.pem")),
        Err(ConfigError::CaFileUnreadable(ErrorKind::NotFound))
    );
}

#[test]
fn a_file_with_no_certificate_is_refused() {
    let key = "-----BEGIN PRIVATE KEY-----\nAAEC\n-----END PRIVATE KEY-----\n";
    for contents in [
        "",
        "not a valid pem file",
        key,
        "-----BEGIN CERTIFICATE-----\nAAEC\n-----END CERTIFICATE-----\n",
    ] {
        assert_eq!(
            read(contents.as_bytes()),
            Err(ConfigError::CaFileNoCertificates),
            "{contents:?}"
        );
    }
}

/// Text between blocks, blocks of another type and a certificate block that holds no
/// certificate are skipped, as Go skips them.
#[test]
fn certificates_are_read_past_other_text_and_blocks() {
    let key = "-----BEGIN PRIVATE KEY-----\nAAEC\n-----END PRIVATE KEY-----\n";
    let junk = "-----BEGIN CERTIFICATE-----\nAAEC\n-----END CERTIFICATE-----\n";
    let text = format!("a comment\n{key}{CERT}\nbetween\n{junk}{CERT}");
    let ca = read(text.as_bytes()).expect("two certificates");
    assert_eq!(ca.certs.len(), 2);
}

/// A block that is not PEM at all refuses the whole file: Go skips it and reads on, but a
/// file that is damaged there may be damaged past what a skip can see.
#[test]
fn a_malformed_block_refuses_the_file() {
    for text in [
        format!("{CERT}-----BEGIN CERTIFICATE-----\nnot base64!\n-----END CERTIFICATE-----\n"),
        format!("{CERT}-----BEGIN CERTIFICATE-----\nAAEC\n"),
    ] {
        assert_eq!(
            read(text.as_bytes()),
            Err(ConfigError::CaFileMalformed),
            "{text}"
        );
    }
}

#[test]
fn a_file_over_the_cap_is_refused() {
    let mut contents = CERT.as_bytes().to_vec();
    contents.resize(usize::try_from(MAX_CA_FILE).expect("fits") + 1, b'\n');
    assert_eq!(read(&contents), Err(ConfigError::CaFileTooLarge));
}
