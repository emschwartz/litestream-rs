//! How many reads and seeks a scan and a page read cost: one pair per window of
//! contiguous frames, not one per frame.

use std::cell::Cell;
use std::io::{self, Cursor, Read, Seek, SeekFrom};
use std::rc::Rc;

use lsr_wal::{CommittedEnd, Salts, ScanLimit, TxOutcome, WalReader};

use crate::common::{Mem, Wal, size};

const PS: u32 = 4096;
const SALTS: (u32, u32) = (0xaaaa_0001, 0xbbbb_0002);

/// A reader that counts the `read` and `seek` calls made on it.
struct Counting {
    inner: Mem,
    reads: Rc<Cell<u32>>,
    seeks: Rc<Cell<u32>>,
}

impl Read for Counting {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        self.reads.set(self.reads.get() + 1);
        self.inner.read(buf)
    }
}

impl Seek for Counting {
    fn seek(&mut self, pos: SeekFrom) -> io::Result<u64> {
        self.seeks.set(self.seeks.get() + 1);
        self.inner.seek(pos)
    }
}

/// One transaction of `frames` pages, scanned and then read back page by page. Returns
/// the (reads, seeks) of the scan and of the page reads, each after the open.
fn costs(frames: u32) -> ((u32, u32), (u32, u32)) {
    let mut wal = Wal::new(PS, false, SALTS);
    let pgnos: Vec<u32> = (1..=frames).collect();
    wal.tx(&pgnos, frames, 0);
    let (reads, seeks) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let counting = Counting {
        inner: Cursor::new(wal.bytes.clone()),
        reads: Rc::clone(&reads),
        seeks: Rc::clone(&seeks),
    };
    let mut reader = WalReader::open(counting).unwrap();
    let salts = Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    };
    let end = CommittedEnd::new(frames, salts, size(PS));
    let cursor = reader.cursor_at_start();
    let (r0, s0) = (reads.get(), seeks.get());
    let TxOutcome::Tx(tx) = reader.next_tx(&cursor, ScanLimit::Committed(end)).unwrap() else {
        panic!("the transaction is committed");
    };
    let scan = (reads.get() - r0, seeks.get() - s0);
    assert_eq!(tx.frames().len(), usize::try_from(frames).unwrap());
    let (r1, s1) = (reads.get(), seeks.get());
    let mut buf = vec![0; usize::try_from(PS).unwrap()];
    let mut run = reader.page_run();
    for frame in tx.frames() {
        run.read_page(frame, &mut buf).unwrap();
    }
    (scan, (reads.get() - r1, seeks.get() - s1))
}

/// A hundred contiguous frames cost ten windows in each pass (1, 2, 4 and 8 frames while
/// the run proves itself, then 15 a time, which is 64 KiB of 4120-byte frames), where
/// each pass read and sought once per frame before (100 and 100, twice).
#[test]
fn contiguous_frames_cost_one_read_and_seek_per_window_in_each_pass() {
    let (scan, pages) = costs(100);
    assert_eq!(scan, (10, 10), "the scan");
    // The last page window asks for more frames than the file holds, so its read is
    // followed by one that finds the end.
    assert_eq!(pages, (11, 10), "the page reads");
}

/// A hundred one-frame transactions scanned one call each cost the same ten windows as
/// one long one: what a call reads ahead serves the calls after it.
#[test]
fn small_transactions_share_the_window_read_ahead_by_the_call_before() {
    let mut wal = Wal::new(PS, false, SALTS);
    for pgno in 1..=100 {
        wal.tx(&[pgno], pgno, 0);
    }
    let (reads, seeks) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let counting = Counting {
        inner: Cursor::new(wal.bytes.clone()),
        reads: Rc::clone(&reads),
        seeks: Rc::clone(&seeks),
    };
    let mut reader = WalReader::open(counting).unwrap();
    let salts = Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    };
    let end = CommittedEnd::new(100, salts, size(PS));
    let (r0, s0) = (reads.get(), seeks.get());
    let mut cursor = reader.cursor_at_start();
    for _ in 0..100 {
        let TxOutcome::Tx(tx) = reader.next_tx(&cursor, ScanLimit::Committed(end)).unwrap() else {
            panic!("the transaction is committed");
        };
        cursor = *tx.end();
    }
    assert_eq!((reads.get() - r0, seeks.get() - s0), (10, 10));
}

/// A transaction of one frame costs one read and seek per pass, as it always did, so a
/// small commit never fetches a window it does not use.
#[test]
fn a_one_frame_transaction_costs_one_read_and_seek_per_pass() {
    let (scan, pages) = costs(1);
    assert_eq!(scan, (1, 1), "the scan");
    assert_eq!(pages, (1, 1), "the page reads");
}
