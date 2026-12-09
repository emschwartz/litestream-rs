//! The probe's reading of `-shm` once SQLite's statement has run.

use rusqlite::ffi;

use super::{ProbeError, read_index};

/// `SQLITE_IOERR_SHMSIZE`: `unixShmMap` could not grow `-shm` to the region asked for.
const IOERR_SHMSIZE: i32 = 4874;

fn failed(extended_code: i32, message: &str) -> rusqlite::Error {
    rusqlite::Error::SqliteFailure(ffi::Error::new(extended_code), Some(message.to_owned()))
}

/// A wal-index header SQLite's recovery wrote: `isInit` set, three frames, two pages.
fn recovered() -> Vec<u8> {
    let mut shm = vec![0_u8; 32_768];
    let mut put = |at: usize, bytes: &[u8]| {
        if let Some(slot) = shm.get_mut(at..at.saturating_add(bytes.len())) {
            slot.copy_from_slice(bytes);
        }
    };
    put(12, &[1]);
    put(16, &3_u32.to_ne_bytes());
    put(20, &2_u32.to_ne_bytes());
    shm
}

/// A full disk stops SQLite growing `-shm` to its first 32 KiB region: the statement fails
/// with `SQLITE_IOERR_SHMSIZE` and the file holds zeros where the header goes (measured on a
/// 4 MiB disk image filled to within 32 to 48 KiB). The probe names SQLite's failure, so a
/// seed failed by the host does not read as a recovery that made no header.
#[test]
fn a_statement_that_failed_before_recovery_is_named() {
    let shm = vec![0_u8; 24_576];
    let err = read_index(&shm, Err(failed(IOERR_SHMSIZE, "disk I/O error"))).unwrap_err();
    assert!(matches!(err, ProbeError::Refused(_)), "{err:?}");
    let told = err.to_string();
    assert!(
        told.contains("disk I/O error") && told.contains("4874"),
        "{told}"
    );
}

/// The `-shm` file cut to SQLite's first three bytes: still no header, still SQLite's error.
#[test]
fn a_shm_file_shorter_than_its_header_names_the_statement_error() {
    let err = read_index(&[0, 0, 0], Err(failed(IOERR_SHMSIZE, "disk I/O error"))).unwrap_err();
    assert!(matches!(err, ProbeError::Refused(_)), "{err:?}");
}

/// Recovery runs before the B-tree reads page 1, so a statement that fails on the rules' page 1
/// (`SQLITE_NOTADB`) still leaves the header recovery wrote, and that header is the answer.
#[test]
fn a_header_stands_whatever_the_statement_says() {
    let (mx_frame, db_pages, ..) = read_index(
        &recovered(),
        Err(failed(ffi::SQLITE_NOTADB, "file is not a database")),
    )
    .unwrap();
    assert_eq!((mx_frame, db_pages), (3, 2));
}

/// A statement that ran and left no header is SQLite's recovery not writing one.
#[test]
fn no_header_after_a_statement_that_ran_is_no_index() {
    let err = read_index(&vec![0_u8; 32_768], Ok(())).unwrap_err();
    assert!(matches!(err, ProbeError::NoIndex), "{err:?}");
}
