//! The dry run: the real [restore] of the latest state into a sink that
//! keeps a checksum per page.

use std::collections::BTreeMap;
use std::io;

use lsr_ltx::{DbChecksum, DbPages, PageChecksum, PageNo, PageRef, PageSize};

use super::VerifyError;
use crate::inventory::Inventory;
use crate::layout::FileKey;
use crate::plan::RestoreTarget;
use crate::restore::{DatabaseSink, Reads, RestoreError, RestoreOptions, Restored, restore_within};
use crate::store::ObjectStore;

/// A [DatabaseSink] that keeps each page's checksum and nothing else: a map entry
/// a page (about 26 bytes), no page bytes, and nothing is ever published.
pub(crate) struct DigestSink<'a> {
    /// Page number to checksum.
    pub(crate) pages: &'a mut BTreeMap<u32, PageChecksum>,
}

impl DatabaseSink for DigestSink<'_> {
    fn write_page(&mut self, page: PageRef<'_>) -> io::Result<()> {
        self.pages.insert(page.pgno().get(), page.checksum());
        Ok(())
    }

    fn truncate(&mut self, pages: DbPages, _page_size: PageSize) -> io::Result<()> {
        let pages = pages.get();
        drop(self.pages.split_off(&pages.saturating_add(1)));
        Ok(())
    }

    fn reset(&mut self) -> io::Result<()> {
        self.pages.clear();
        Ok(())
    }

    fn checksum(&mut self, pages: DbPages, page_size: PageSize) -> io::Result<DbChecksum> {
        let zero_page = vec![0; page_size.bytes()];
        let mut total = DbChecksum::EMPTY;
        for n in 1..=pages.get() {
            // The lock page is the one number PageNo refuses.
            let Some(pgno) = PageNo::new(n, page_size) else {
                continue;
            };
            let page = self
                .pages
                .get(&n)
                .copied()
                .unwrap_or_else(|| PageChecksum::of(pgno, &zero_page));
            total = total.toggle(page);
        }
        Ok(total)
    }

    type PublishError = std::convert::Infallible;

    fn publish(self) -> Result<(), Self::PublishError> {
        Ok(())
    }
}

/// What the dry run did.
pub(super) struct DryRun {
    /// The failure, with the file it names when it names one.
    pub fault: Option<(Option<FileKey>, RestoreError)>,
    pub files_read: usize,
    pub bytes_read: u64,
}

/// Runs `restore(Latest)`. A listing or read failure says nothing about the
/// replica, so it stops the walk as in the per-file pass; every other failure
/// is the replica's. `last` is the plan's last file, which a checksum
/// mismatch of the whole database is blamed on.
pub(super) async fn latest_restore<S: ObjectStore>(
    store: &S,
    listed: &Inventory,
    last: FileKey,
) -> Result<DryRun, VerifyError> {
    let mut pages = BTreeMap::new();
    let (result, files_read, bytes_read) =
        digest_restore(store, listed, RestoreTarget::Latest, &mut pages).await;
    let fault = match result {
        Ok(_) => None,
        Err(RestoreError::Inventory(err)) => return Err(VerifyError::Inventory(err)),
        Err(RestoreError::Store(err)) => return Err(VerifyError::Store(err)),
        Err(err) => Some((named_file(&err, last), err)),
    };
    Ok(DryRun {
        fault,
        files_read,
        bytes_read,
    })
}

/// The real restore of `target`, planned over `listed`, into `pages` (one checksum a page,
/// nothing published), with the files and bytes it read. The store is not wrapped, so the
/// restore reads it as any restore does.
pub(super) async fn digest_restore<S: ObjectStore>(
    store: &S,
    listed: &Inventory,
    target: RestoreTarget,
    pages: &mut BTreeMap<u32, PageChecksum>,
) -> (Result<Restored, RestoreError>, usize, u64) {
    let mut reads = Reads::default();
    let result = restore_within(
        store,
        Some(listed),
        target,
        RestoreOptions::default(),
        DigestSink { pages },
        &mut reads,
        &mut |_| {},
    )
    .await;
    (result, reads.files, reads.bytes)
}

fn named_file(error: &RestoreError, last: FileKey) -> Option<FileKey> {
    match error {
        RestoreError::File { key, .. } => Some(*key),
        RestoreError::Unstable { missing, .. } => Some(*missing),
        RestoreError::StampedLater(file) => Some(file.key()),
        RestoreError::DatabaseChecksum { .. } => Some(last),
        RestoreError::CreatedAtRepeated { key } => Some(*key),
        RestoreError::Inventory(_)
        | RestoreError::NoPlan(_)
        | RestoreError::Store(_)
        | RestoreError::Sink { .. }
        | RestoreError::Publish { .. } => None,
    }
}
