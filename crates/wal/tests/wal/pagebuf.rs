//! Bounded in-memory verified page buffering and `pread` file reads.

use std::fs::File;
use std::io::{Cursor, Seek, Write};
use std::num::NonZeroU32;

use lsr_ltx::PageNo;
use lsr_wal::{CommittedEnd, PageBuffer, PageMap, Salts, ScanLimit, TxOutcome, WalReader};

use crate::common::{Wal, size};

const PS: u32 = 4096;
const SALTS: (u32, u32) = (0x1234_0001, 0x5678_0002);

fn salts() -> Salts {
    Salts {
        salt1: SALTS.0,
        salt2: SALTS.1,
    }
}

#[test]
fn page_buffer_keeps_winning_pages_across_overwrites_and_shrinks() {
    let mut wal = Wal::new(PS, false, SALTS);
    wal.tx(&[1, 2, 3], 3, 1);
    // Overwrite page 2 and shrink to 2 pages (dropping page 3).
    wal.tx(&[2], 2, 2);
    // Grow back to 3 pages with new bytes for page 3.
    wal.tx(&[3], 3, 3);

    let mut reader = WalReader::open(Cursor::new(wal.bytes.clone())).unwrap();
    let end = CommittedEnd::new(5, salts(), size(PS));
    let mut cursor = reader.cursor_at_start();
    let mut map = PageMap::new(size(PS));
    let mut buf = PageBuffer::new(size(PS), 4 * usize::try_from(PS).unwrap());
    let mut first_p2 = None;

    let mut run = reader.tx_run();
    while let TxOutcome::Tx(tx) = run
        .next_tx_buffered(&cursor, ScanLimit::Committed(end), &mut buf)
        .unwrap()
    {
        if first_p2.is_none() {
            first_p2 = tx.frames().iter().find(|f| f.pgno().get() == 2).copied();
        }
        map.apply(&tx).unwrap();
        cursor = *tx.end();
    }

    assert!(!buf.overflowed());
    assert_eq!(buf.len(), 3);
    assert_eq!(buf.bytes(), 3 * usize::try_from(PS).unwrap());
    // Stale frame ref for page 2 is refused.
    assert!(buf.get(&first_p2.unwrap()).is_none());

    let mut page = vec![0_u8; usize::try_from(PS).unwrap()];
    for frame in map.pages() {
        reader.read_page(frame, &mut page).unwrap();
        let buffered = buf.get(frame).expect("winning frame buffered");
        assert_eq!(buffered, page.as_slice());
    }
}

#[test]
fn page_buffer_discards_uncommitted_and_invalid_tails() {
    let mut wal = Wal::new(PS, false, SALTS);
    wal.tx(&[1, 2], 2, 1);
    // Uncommitted overwrite of page 1 that never commits.
    wal.frame(1, 0, 99);

    let mut reader = WalReader::open(Cursor::new(wal.bytes.clone())).unwrap();
    let mut cursor = reader.cursor_at_start();
    let mut map = PageMap::new(size(PS));
    let mut buf = PageBuffer::new(size(PS), 2 * usize::try_from(PS).unwrap());

    let mut run = reader.tx_run();
    while let TxOutcome::Tx(tx) = run
        .next_tx_buffered(&cursor, ScanLimit::FirstInvalidFrame, &mut buf)
        .unwrap()
    {
        map.apply(&tx).unwrap();
        cursor = *tx.end();
    }

    assert!(!buf.overflowed());
    assert_eq!(buf.len(), 2);
    let mut page = vec![0_u8; usize::try_from(PS).unwrap()];
    for frame in map.pages() {
        reader.read_page(frame, &mut page).unwrap();
        assert_eq!(buf.get(frame).unwrap(), page.as_slice());
    }
}

#[test]
fn page_buffer_overflows_cleanly_at_cap_and_drops_memory() {
    let mut wal = Wal::new(PS, false, SALTS);
    wal.tx(&[1, 2, 3], 3, 1);

    let mut reader = WalReader::open(Cursor::new(wal.bytes.clone())).unwrap();
    let end = CommittedEnd::new(3, salts(), size(PS));
    let cursor = reader.cursor_at_start();
    // Cap holds only 2 pages; 3 distinct pages must overflow.
    let mut buf = PageBuffer::new(size(PS), 2 * usize::try_from(PS).unwrap());
    let TxOutcome::Tx(tx) = reader
        .tx_run()
        .next_tx_buffered(&cursor, ScanLimit::Committed(end), &mut buf)
        .unwrap()
    else {
        panic!("expected committed tx");
    };
    assert!(buf.overflowed());
    assert!(buf.is_empty());
    assert_eq!(buf.bytes(), 0);
    for frame in tx.frames() {
        assert!(buf.get(frame).is_none());
    }

    // Zero cap overflows on the first frame.
    let mut zero_buf = PageBuffer::new(size(PS), 0);
    let TxOutcome::Tx(_) = reader
        .tx_run()
        .next_tx_buffered(&cursor, ScanLimit::Committed(end), &mut zero_buf)
        .unwrap()
    else {
        panic!("expected committed tx");
    };
    assert!(zero_buf.overflowed());
    assert!(zero_buf.is_empty());
}

#[test]
fn open_file_reads_identically_via_pread_without_moving_file_offset() {
    let mut wal = Wal::new(PS, false, SALTS);
    wal.tx(&[1, 2], 2, 1);
    wal.tx(&[3, 1], 3, 2);

    let mut tmp = tempfile::NamedTempFile::new().unwrap();
    tmp.write_all(&wal.bytes).unwrap();
    tmp.flush().unwrap();

    let file = File::open(tmp.path()).unwrap();
    let mut probe = file.try_clone().unwrap();
    assert_eq!(probe.stream_position().unwrap(), 0);

    let mut reader = WalReader::open_file(file).unwrap();
    let end = CommittedEnd::new(4, salts(), size(PS));
    let mut cursor = reader.cursor_at_start();
    let mut map = PageMap::new(size(PS));
    let mut buf = PageBuffer::new(size(PS), 8 * usize::try_from(PS).unwrap());

    let mut run = reader.tx_run();
    while let TxOutcome::Tx(tx) = run
        .next_tx_buffered(&cursor, ScanLimit::Committed(end), &mut buf)
        .unwrap()
    {
        map.apply(&tx).unwrap();
        cursor = *tx.end();
    }

    assert_eq!(map.commit(), NonZeroU32::new(3));
    assert!(reader.generation_unchanged().unwrap());
    let resumed = reader.resume(cursor.next(), salts(), end).unwrap();
    assert_eq!(resumed, cursor);
    assert!(!reader.commit_follows(&cursor).unwrap());

    let mut page = vec![0_u8; usize::try_from(PS).unwrap()];
    let mut page_run = reader.page_run();
    for pgno in 1..=3 {
        let frame = map.get(PageNo::new(pgno, size(PS)).unwrap()).unwrap();
        page_run.read_page(frame, &mut page).unwrap();
        assert_eq!(buf.get(frame).unwrap(), page.as_slice());
    }

    #[cfg(unix)]
    assert_eq!(
        probe.stream_position().unwrap(),
        0,
        "pread must leave the file descriptor offset untouched"
    );
}
