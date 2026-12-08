//! The reader's own `sqlite3_file`, and database pages read through it.
//!
//! `SQLITE_FCNTL_FILE_POINTER` hands out the pager's file handle (`sqlite3.c:192592`). Its methods
//! are copied out of the VFS's `sqlite3_io_methods` once, field by field through raw pointers
//! (never a reference to the whole table, so a shorter version 1 table is not read past its end):
//! `xRead` and `xFileSize` for pages, `xShmMap` for the wal-index. The handle lives as long as the
//! reader connection, which [`crate::Sqlite`] owns, so the copies stay valid by construction.
//!
//! Reading pages this way opens no descriptor: the unix VFS's `xRead` is a `pread` on the
//! descriptor SQLite already holds. A `std::fs` descriptor would have to be closed one day, and
//! closing it drops every POSIX lock the process holds on the database.

use std::ffi::{CStr, c_int, c_void};
use std::io;
use std::mem::offset_of;
use std::ptr::NonNull;

use crate::capi::Handle;
use crate::error::{Refusal, rc_error};
use crate::{Sqlite, ffi};
use lsr_core::{PageSource, ReadLockHold, SourceError};
use lsr_ltx::{DbPages, PageNo};

type XRead = unsafe extern "C" fn(*mut ffi::sqlite3_file, *mut c_void, c_int, i64) -> c_int;
type XFileSize = unsafe extern "C" fn(*mut ffi::sqlite3_file, *mut i64) -> c_int;
/// `xShmMap(file, region, size, extend, &out)`.
pub(crate) type XShmMap =
    unsafe extern "C" fn(*mut ffi::sqlite3_file, c_int, c_int, c_int, *mut *mut c_void) -> c_int;

/// A connection's main database file and the three methods this crate calls on it.
#[derive(Debug)]
pub(crate) struct FileHandle {
    pub(crate) file: NonNull<ffi::sqlite3_file>,
    read: XRead,
    file_size: XFileSize,
    pub(crate) shm_map: XShmMap,
}

/// The pager's `sqlite3_file` for `schema` (`sqlite3.c:192592`).
pub(crate) fn file_pointer(
    conn: Handle<'_>,
    schema: &CStr,
) -> Result<NonNull<ffi::sqlite3_file>, Refusal> {
    let file = conn
        .file_pointer(schema)
        .map_err(|rc| Refusal::NoFilePointer { rc })?;
    NonNull::new(file).ok_or(Refusal::FileNotOpen)
}

type XSync = unsafe extern "C" fn(*mut ffi::sqlite3_file, c_int) -> c_int;

/// Why [`sync_wal`] did not make the WAL durable.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WalSync {
    /// The connection has no open WAL file to sync: nothing was asked of the disk.
    NoWal,
    /// The VFS's `xSync` answered this result code.
    Failed(c_int),
}

/// Syncs `conn`'s own WAL descriptor through its VFS's `xSync`, with `SQLITE_SYNC_FULL`
/// (`F_FULLFSYNC` on macOS, `fsync` elsewhere in the unix VFS).
///
/// `SQLITE_FCNTL_JOURNAL_POINTER` hands out the pager's WAL file in WAL mode. That descriptor
/// is this connection's alone and open for its whole life, so the kernel reports to it every
/// writeback error on the WAL since it was opened, once, whichever other descriptor saw it
/// first; a descriptor opened per sync would miss an error an application's checkpoint had
/// already been told of. Going through the VFS also means a test VFS sees the sync, as it sees
/// SQLite's own.
#[expect(
    unsafe_code,
    reason = "the WAL's io_methods table is C memory, and xSync is a call through the VFS"
)]
pub(crate) fn sync_wal(conn: Handle<'_>) -> Result<(), WalSync> {
    let file = conn
        .journal_pointer()
        .ok()
        .and_then(NonNull::new)
        .ok_or(WalSync::NoWal)?;
    // SAFETY: `file` points to a live `sqlite3_file`, whose first field is `pMethods`.
    let methods = unsafe { (*file.as_ptr()).pMethods };
    if methods.is_null() {
        return Err(WalSync::NoWal);
    }
    // SAFETY: `xSync` is a version 1 field, present in every table.
    let sync = unsafe {
        methods
            .wrapping_byte_add(offset_of!(ffi::sqlite3_io_methods, xSync))
            .cast::<Option<XSync>>()
            .read()
    }
    .ok_or(WalSync::NoWal)?;
    // SAFETY: the method belongs to `file`, which is live while `conn` is borrowed.
    let rc = unsafe { sync(file.as_ptr(), ffi::SQLITE_SYNC_FULL) };
    if rc == ffi::SQLITE_OK {
        Ok(())
    } else {
        Err(WalSync::Failed(rc))
    }
}

impl FileHandle {
    /// The methods of `file`, refused when the table predates shared memory or lacks one.
    #[expect(
        unsafe_code,
        reason = "the io_methods table is C memory read field by field through raw pointers"
    )]
    pub(crate) fn new(file: NonNull<ffi::sqlite3_file>) -> Result<Self, Refusal> {
        // SAFETY: `file` points to a live `sqlite3_file`, whose first field is `pMethods`.
        let methods = unsafe { (*file.as_ptr()).pMethods };
        if methods.is_null() {
            return Err(Refusal::FileNotOpen);
        }
        let at = |offset: usize| methods.wrapping_byte_add(offset);
        // SAFETY: every io_methods table starts with `iVersion`.
        let version = unsafe {
            at(offset_of!(ffi::sqlite3_io_methods, iVersion))
                .cast::<c_int>()
                .read()
        };
        if version < 2 {
            return Err(Refusal::OldIoMethods { version });
        }
        // SAFETY: `xRead` is a version 1 field, present in every table.
        let read = unsafe {
            at(offset_of!(ffi::sqlite3_io_methods, xRead))
                .cast::<Option<XRead>>()
                .read()
        };
        // SAFETY: `xFileSize` is a version 1 field, present in every table.
        let file_size = unsafe {
            at(offset_of!(ffi::sqlite3_io_methods, xFileSize))
                .cast::<Option<XFileSize>>()
                .read()
        };
        // SAFETY: version 2 and later tables include `xShmMap` (`sqlite3.h`, `sqlite3_io_methods`).
        let shm_map = unsafe {
            at(offset_of!(ffi::sqlite3_io_methods, xShmMap))
                .cast::<Option<XShmMap>>()
                .read()
        };
        Ok(Self {
            file,
            read: read.ok_or(Refusal::MissingMethod { name: "xRead" })?,
            file_size: file_size.ok_or(Refusal::MissingMethod { name: "xFileSize" })?,
            shm_map: shm_map.ok_or(Refusal::MissingMethod { name: "xShmMap" })?,
        })
    }

    /// Fills `buf` from `offset`; SQLite's result code.
    #[expect(unsafe_code, reason = "a call through the VFS's xRead")]
    fn read_at(&self, buf: &mut [u8], offset: u64) -> Result<(), c_int> {
        let amount = c_int::try_from(buf.len()).map_err(|_big| ffi::SQLITE_RANGE)?;
        let offset = i64::try_from(offset).map_err(|_big| ffi::SQLITE_RANGE)?;
        // SAFETY: the method belongs to `file`, which is live; `buf` is valid for `amount`
        // bytes of writes, and xRead writes no more than that (zero-filling a short read).
        let rc = unsafe {
            (self.read)(
                self.file.as_ptr(),
                buf.as_mut_ptr().cast::<c_void>(),
                amount,
                offset,
            )
        };
        if rc == ffi::SQLITE_OK {
            Ok(())
        } else {
            Err(rc)
        }
    }

    #[expect(unsafe_code, reason = "a call through the VFS's xFileSize")]
    fn size(&self) -> Result<u64, c_int> {
        let mut size: i64 = 0;
        // SAFETY: the method belongs to `file`, which is live, and writes one `i64`.
        let rc = unsafe { (self.file_size)(self.file.as_ptr(), &raw mut size) };
        if rc != ffi::SQLITE_OK {
            return Err(rc);
        }
        u64::try_from(size).map_err(|_neg| ffi::SQLITE_IOERR_FSTAT)
    }
}

/// The byte offset of `pgno`, `(pgno - 1) * page_size`, checked.
fn page_offset(pgno: PageNo, page_size: u32) -> Option<u64> {
    u64::from(pgno.get())
        .checked_sub(1)?
        .checked_mul(u64::from(page_size))
}

impl PageSource for Sqlite {
    fn page_count(&mut self) -> Result<DbPages, SourceError> {
        let mut inner = self.lock();
        inner.ensure_read_lock_held()?;
        let len = inner.file().size().map_err(rc_error)?;
        let pages = len
            .checked_div(u64::from(inner.page_size().get()))
            .unwrap_or(0);
        u32::try_from(pages)
            .map(DbPages::new)
            .map_err(|_big| SourceError::Io(io::ErrorKind::InvalidData))
    }

    fn read_page(&mut self, pgno: PageNo, buf: &mut [u8]) -> Result<(), SourceError> {
        let mut inner = self.lock();
        inner.ensure_read_lock_held()?;
        let size = inner.page_size().get();
        if u32::try_from(buf.len()) != Ok(size) {
            return Err(SourceError::Io(io::ErrorKind::InvalidInput));
        }
        let hold = inner.epoch;
        // Taken out so the run and the file handle, both parts of `inner`, are borrowed apart.
        let mut ahead = std::mem::take(&mut inner.ahead);
        let read = ahead.serve(inner.file(), hold, pgno, size, buf);
        inner.ahead = ahead;
        read
    }
}

/// The most bytes one run of read-ahead holds. A sequential copy then costs one `pread` per
/// 256 KiB instead of one per page; the size is the encoder's flush quantum (`sync.rs`
/// `FLUSH_AT`), so a run is consumed by about one hand-over to the store, and the buffer stays
/// a fixed 256 KiB per source however large the database.
const READ_AHEAD_BYTES: usize = 256 * 1024;

/// A bounded read-ahead over the database file, served under the one read transaction it was
/// read in (`docs/decisions/D454.md` argues that its bytes are as valid as on-demand ones).
///
/// It fills only when the page asked for follows the one served last, so a plan that skips
/// pages (the WAL holds them) or reads out of order never reads a byte it did not need to
/// start, and only ever serves a page that was asked for. It belongs to one [`ReadLockHold`]:
/// the first read under another hold, which includes any renewed read lock, stops serving it. The
/// buffer itself is kept for the source's life (a fixed `READ_AHEAD_BYTES`) and refilled in place.
#[derive(Debug, Default)]
pub(crate) struct ReadAhead {
    hold: Option<ReadLockHold>,
    /// The page served last under `hold`; 0 before the first.
    last: u32,
    /// The page number at the start of `buf`, and how many pages of it are valid.
    first: u32,
    pages: usize,
    buf: Vec<u8>,
    /// The file ended inside a run, so it is not the length it was stat'ed at: every later page
    /// under this hold is read alone, where a short page is reported at its own number.
    off: bool,
}

impl ReadAhead {
    /// Fills `out` with page `pgno`, from the run when it holds it, from a new run when `pgno`
    /// follows the page served last, else from the file alone.
    fn serve(
        &mut self,
        file: &FileHandle,
        hold: ReadLockHold,
        pgno: PageNo,
        page_size: u32,
        out: &mut [u8],
    ) -> Result<(), SourceError> {
        if self.hold != Some(hold) {
            self.hold = Some(hold);
            self.last = 0;
            self.pages = 0;
            self.off = false;
        }
        let invalid = SourceError::Io(io::ErrorKind::InvalidInput);
        let offset = page_offset(pgno, page_size).ok_or(invalid)?;
        let page = usize::try_from(page_size).map_err(|_big| invalid)?;
        let n = pgno.get();
        if let Some(from) = n
            .checked_sub(self.first)
            .and_then(|at| usize::try_from(at).ok())
            .filter(|at| *at < self.pages)
            .and_then(|at| at.checked_mul(page))
        {
            let src = from
                .checked_add(page)
                .and_then(|end| self.buf.get(from..end))
                .ok_or(invalid)?;
            out.copy_from_slice(src);
            self.last = n;
            return Ok(());
        }
        self.pages = 0;
        if n.checked_sub(1) == Some(self.last) && self.last != 0 && !self.off {
            let in_file = file
                .size()
                .map_err(rc_error)?
                .checked_div(u64::from(page_size))
                .and_then(|total| total.checked_sub(u64::from(n.saturating_sub(1))))
                .and_then(|left| usize::try_from(left).ok())
                .unwrap_or(0);
            let run = (READ_AHEAD_BYTES.checked_div(page).unwrap_or(0)).min(in_file);
            let bytes = run.checked_mul(page).ok_or(invalid)?;
            if run >= 2 {
                self.buf.resize(bytes, 0);
                match file.read_at(&mut self.buf, offset) {
                    Ok(()) => {
                        self.first = n;
                        self.pages = run;
                        out.copy_from_slice(self.buf.get(..page).ok_or(invalid)?);
                        self.last = n;
                        return Ok(());
                    }
                    Err(ffi::SQLITE_IOERR_SHORT_READ) => self.off = true,
                    Err(rc) => return Err(rc_error(rc)),
                }
            }
        }
        file.read_at(out, offset).map_err(|rc| {
            if rc == ffi::SQLITE_IOERR_SHORT_READ {
                SourceError::Short { pgno }
            } else {
                rc_error(rc)
            }
        })?;
        self.last = n;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::ptr;

    use super::*;

    #[test]
    fn a_missing_table_or_method_is_refused_before_any_call() {
        let mut no_methods = ffi::sqlite3_file {
            pMethods: ptr::null(),
        };
        assert_eq!(
            FileHandle::new(NonNull::from(&mut no_methods)).err(),
            Some(Refusal::FileNotOpen)
        );
        #[expect(
            unsafe_code,
            reason = "a synthetic io_methods table for the refusal test"
        )]
        // SAFETY: every field is an integer or an `Option` of a function pointer; zero is valid.
        let mut methods: ffi::sqlite3_io_methods = unsafe { std::mem::zeroed() };
        for version in [0, 1] {
            methods.iVersion = version;
            let mut file = ffi::sqlite3_file {
                pMethods: &raw const methods,
            };
            assert_eq!(
                FileHandle::new(NonNull::from(&mut file)).err(),
                Some(Refusal::OldIoMethods { version })
            );
        }
        methods.iVersion = 3;
        let mut file = ffi::sqlite3_file {
            pMethods: &raw const methods,
        };
        assert_eq!(
            FileHandle::new(NonNull::from(&mut file)).err(),
            Some(Refusal::MissingMethod { name: "xRead" })
        );
    }

    #[test]
    fn an_unknown_schema_has_no_file_pointer() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        assert_eq!(
            file_pointer(Handle::of_rusqlite(&conn).unwrap(), c"nope").err(),
            Some(Refusal::NoFilePointer {
                rc: ffi::SQLITE_ERROR
            })
        );
    }

    #[test]
    fn page_offsets_are_checked() {
        let size = lsr_ltx::PageSize::new(4096).unwrap();
        assert_eq!(page_offset(PageNo::new(1, size).unwrap(), 4096), Some(0));
        assert_eq!(page_offset(PageNo::new(3, size).unwrap(), 4096), Some(8192));
        let big = lsr_ltx::PageSize::new(65536).unwrap();
        assert_eq!(
            page_offset(PageNo::new(u32::MAX, big).unwrap(), 65536),
            Some(u64::from(u32::MAX - 1) * 65536)
        );
    }
}
