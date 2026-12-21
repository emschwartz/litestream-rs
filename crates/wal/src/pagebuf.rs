//! Bounded in-memory buffer of verified WAL page bytes captured during a scan.
//!
//! A scan verifies every frame's salts and cumulative WAL checksum as it reads the WAL.
//! Keeping the winning page bytes in a bounded [`PageBuffer`] lets the encode step write
//! them straight into the LTX file without seeking back into the WAL or hashing them a
//! second time. Once the pages held by a scan would exceed the cap, the buffer drops its
//! storage and marks itself overflowed so callers fall back to reading from the WAL file
//! and checking each page's digest.

use std::collections::BTreeMap;
use std::num::NonZeroU32;

use lsr_ltx::{PageNo, PageSize};

use crate::frame::FrameRef;

/// Verified page bytes collected for one in-flight transaction before its commit frame is seen.
///
/// Discarded untouched if the transaction is uncommitted or invalid.
#[derive(Debug)]
pub(crate) struct TxPages {
    page_size: usize,
    slab: Vec<u8>,
    slots: BTreeMap<PageNo, (FrameRef, usize)>,
    overflowed: bool,
}

impl TxPages {
    pub(crate) const fn new(page_size: PageSize) -> Self {
        Self {
            page_size: page_size.bytes(),
            slab: Vec::new(),
            slots: BTreeMap::new(),
            overflowed: false,
        }
    }

    /// Records a verified frame if `buffer`'s held bytes plus this transaction's bytes stay
    /// within `buffer.cap_bytes`. Never mutates `buffer`: an uncommitted transaction that
    /// overflows or aborts leaves `buffer` untouched.
    pub(crate) fn record(&mut self, buffer: &PageBuffer, frame: FrameRef, page: &[u8]) {
        if buffer.overflowed || self.overflowed {
            return;
        }
        if page.len() != self.page_size || buffer.page_size.bytes() != self.page_size {
            self.mark_overflow();
            return;
        }
        if let Some((stored, offset)) = self.slots.get_mut(&frame.pgno()) {
            let end = offset.saturating_add(self.page_size);
            if let Some(dst) = self.slab.get_mut(*offset..end) {
                dst.copy_from_slice(page);
                *stored = frame;
                return;
            }
            self.mark_overflow();
            return;
        }
        let needed = buffer
            .slab
            .len()
            .saturating_add(self.slab.len())
            .saturating_add(self.page_size);
        if needed > buffer.cap_bytes {
            self.mark_overflow();
            return;
        }
        let offset = self.slab.len();
        self.slab.extend_from_slice(page);
        self.slots.insert(frame.pgno(), (frame, offset));
    }

    fn mark_overflow(&mut self) {
        self.overflowed = true;
        self.slab = Vec::new();
        self.slots.clear();
    }
}

/// Bounded in-memory cache of winning verified WAL pages captured during a scan.
#[derive(Debug)]
pub struct PageBuffer {
    page_size: PageSize,
    cap_bytes: usize,
    slab: Vec<u8>,
    pages: BTreeMap<PageNo, (FrameRef, usize)>,
    free: Vec<usize>,
    overflowed: bool,
}

impl PageBuffer {
    /// An empty buffer for `page_size`-byte pages that holds at most `cap_bytes` of page data.
    #[must_use]
    pub const fn new(page_size: PageSize, cap_bytes: usize) -> Self {
        Self {
            page_size,
            cap_bytes,
            slab: Vec::new(),
            pages: BTreeMap::new(),
            free: Vec::new(),
            overflowed: false,
        }
    }

    /// The verified page bytes for `frame`, if still buffered.
    ///
    /// Matches the full [`FrameRef`] (page number, WAL offset and digest), so a caller never
    /// receives bytes belonging to another frame.
    #[must_use]
    pub fn get(&self, frame: &FrameRef) -> Option<&[u8]> {
        if self.overflowed {
            return None;
        }
        let (stored, offset) = self.pages.get(&frame.pgno())?;
        if stored != frame {
            return None;
        }
        let end = offset.checked_add(self.page_size.bytes())?;
        self.slab.get(*offset..end)
    }

    /// Whether the scan exceeded `cap_bytes` and dropped its buffered pages.
    #[must_use]
    pub const fn overflowed(&self) -> bool {
        self.overflowed
    }

    /// How many distinct winning pages are currently buffered.
    #[must_use]
    pub fn len(&self) -> usize {
        self.pages.len()
    }

    /// Whether no pages are buffered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.pages.is_empty()
    }

    /// Total page bytes currently buffered.
    #[must_use]
    pub fn bytes(&self) -> usize {
        self.pages.len().saturating_mul(self.page_size.bytes())
    }

    pub(crate) fn mark_overflow(&mut self) {
        self.overflowed = true;
        self.slab = Vec::new();
        self.pages.clear();
        self.free = Vec::new();
    }

    /// Merges a committed transaction's verified pages into the buffer and drops any pages
    /// above `commit` (database shrink).
    pub(crate) fn commit_tx(&mut self, mut tx: TxPages, commit: NonZeroU32) {
        if self.overflowed {
            return;
        }
        if tx.overflowed {
            self.mark_overflow();
            return;
        }
        let page_len = self.page_size.bytes();
        if self.pages.is_empty() && self.slab.is_empty() {
            self.slab = std::mem::take(&mut tx.slab);
            self.pages = std::mem::take(&mut tx.slots);
            self.trim_above(commit);
            return;
        }
        for (pgno, (frame, tx_offset)) in tx.slots {
            if pgno.get() > commit.get() {
                continue;
            }
            let Some(src) = tx_offset
                .checked_add(page_len)
                .and_then(|end| tx.slab.get(tx_offset..end))
            else {
                self.mark_overflow();
                return;
            };
            if let Some((stored, offset)) = self.pages.get_mut(&pgno) {
                let Some(dst) = offset
                    .checked_add(page_len)
                    .and_then(|end| self.slab.get_mut(*offset..end))
                else {
                    self.mark_overflow();
                    return;
                };
                dst.copy_from_slice(src);
                *stored = frame;
            } else if let Some(offset) = self.free.pop() {
                let Some(dst) = offset
                    .checked_add(page_len)
                    .and_then(|end| self.slab.get_mut(offset..end))
                else {
                    self.mark_overflow();
                    return;
                };
                dst.copy_from_slice(src);
                self.pages.insert(pgno, (frame, offset));
            } else if self.slab.len().saturating_add(page_len) <= self.cap_bytes {
                let offset = self.slab.len();
                self.slab.extend_from_slice(src);
                self.pages.insert(pgno, (frame, offset));
            } else {
                self.mark_overflow();
                return;
            }
        }
        self.trim_above(commit);
    }

    fn trim_above(&mut self, commit: NonZeroU32) {
        while let Some(top) = self.pages.last_entry() {
            if top.key().get() <= commit.get() {
                break;
            }
            let (_, offset) = top.remove();
            self.free.push(offset);
        }
    }
}
