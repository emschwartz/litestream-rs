//! One complete picture of a replica: every level's files, listed once.
//!
//! The planner works on an [`Inventory`], never on the store, so a plan is a
//! pure function of what one paging saw. A part-way listing failure is an
//! error here; an inventory with a missing level or a short level cannot be
//! built, which keeps "the history looks shorter than it is" out of every
//! later decision.

use std::collections::{BTreeMap, BTreeSet};

use lsr_ltx::Txid;
use thiserror::Error;

use crate::layout::{FileInfo, FileKey, Level, ListedTime};
use crate::plan::touches;
use crate::store::{BatchKind, ListAt, ListingStalled, ObjectStore, PageLimit, StoreError};

/// [`SCAN_PAGE`] as a count. Checked at build time: `PageLimit::new` would refuse
/// zero or a count over the cap, and the fallback to the cap would then
/// quietly bring back the doubled requests this size avoids.
const SCAN_PAGE_RAW: u16 = PageLimit::MAX_RAW - 1;
const _: () = assert!(SCAN_PAGE_RAW >= 1 && SCAN_PAGE_RAW < PageLimit::MAX_RAW);

/// The page size a full scan asks for. A backend that proves "more follows"
/// with one key past the page (S3 caps a request at [`PageLimit::MAX`] keys)
/// needs a second request for a page of exactly that size, and the next page
/// then fetches the same keys again. One short of the cap fills a request.
const SCAN_PAGE: PageLimit = match PageLimit::new(SCAN_PAGE_RAW) {
    Some(limit) => limit,
    None => PageLimit::MAX,
};

/// Why an inventory could not be built.
#[derive(Clone, PartialEq, Eq, Debug, Error)]
pub enum InventoryError {
    /// A page of a listing failed; the inventory would have been short.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// One key appeared twice with different sizes or timestamps. A real
    /// listing cannot do that, and which copy is right would decide an `AsOf`
    /// plan, so there is no inventory rather than a guess.
    #[error("key {key} listed twice with different size or timestamp")]
    ConflictingDuplicate {
        /// The key that appeared twice.
        key: FileKey,
    },
    /// A store returned a cursor that does not move forward, which would page
    /// forever.
    #[error(transparent)]
    ListingStalled(#[from] ListingStalled),
}

/// Whether a file can be the start of a restore chain: its range begins at
/// transaction 1, at any level. LTX defines a snapshot as a file that starts
/// at transaction 1, and the decoder proves such a file holds every page, so a
/// young replica's level-0 file from transaction 1 is as good a base as a
/// level-9 one (Go's `CalcRestorePlan` does the same). A level-9 file that
/// begins later is still never a base: it skips transactions, so it cannot be
/// proven to hold every page.
#[must_use]
pub fn is_snapshot_start(info: &FileInfo) -> bool {
    info.key.range().min() == Txid::MIN
}

/// The levels 1 to 8 that the last listing of each found empty: no file and no unrecognized
/// name. Only an earlier configuration or another process puts a file at a level above the
/// configured top, so once a listing of every level (the boot's) has found one empty, a whole
/// maintenance listing leaves it out ([`Self::whole`]) and pays its LIST once per boot, not
/// on every whole listing (`docs/decisions/D294.md`).
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub(crate) struct EmptyLevels(BTreeSet<Level>);

impl EmptyLevels {
    /// Learns from `inventory`, a listing of `listed`, which of those levels are empty; the
    /// levels it did not list stay as they were known.
    pub(crate) fn learn(&mut self, inventory: &Inventory, listed: &[ListAt]) {
        for at in listed
            .iter()
            .filter(|at| Level::COMPACTION.contains(&at.level))
        {
            if inventory.level(at.level).is_empty() && inventory.skipped(at.level) == 0 {
                self.0.insert(at.level);
            } else {
                self.0.remove(&at.level);
            }
        }
    }

    /// What a whole maintenance listing reads: every level from its first page, but the ones
    /// above `top` known empty. Levels 0 to `top` and the snapshots are always listed.
    pub(crate) fn whole(&self, top: Level) -> Vec<ListAt> {
        Level::ALL
            .iter()
            .filter(|level| **level <= top || !self.0.contains(level))
            .map(|&level| ListAt::first(level))
            .collect()
    }
}

/// Every file of a replica, ascending by key, plus the count of unrecognized names
/// each level held.
#[derive(Clone, PartialEq, Eq, Debug, Default)]
pub struct Inventory {
    files: Vec<FileInfo>,
    skipped: BTreeMap<Level, usize>,
}

impl Inventory {
    /// Lists every level to the end. The only async code in the planner.
    ///
    /// Up to the store's [`BatchKind::Lists`] width of levels are listed at
    /// once: each round asks for the next page of the first that many levels
    /// still going, in level order, so at width one this is level 0 to the
    /// end, then level 1, as one loop would do it.
    ///
    /// Every level is listed, the ones the configuration does not compact into too (4 to 8
    /// by default): one LIST each that Go does not send. Go lists only its configured levels,
    /// so its retention (`store.go:871-879`, `EnforceSnapshotRetention`) never deletes a file
    /// an earlier configuration left at another level, which stays billed and stays in the
    /// chain Go's restore builds. A restore and a boot here see the whole replica; maintenance
    /// lists again only the levels above the top that held something ([`EmptyLevels`]).
    ///
    /// # Errors
    /// The first failed page in level order, or a cursor that does not
    /// advance. Never a partial inventory.
    pub async fn load<S: ObjectStore>(store: &S) -> Result<Self, InventoryError> {
        Self::load_from(store, &Level::ALL.map(ListAt::first)).await
    }

    /// Lists each of `starts` to the end and returns what was listed: an inventory of those
    /// listings only, which is **not** a picture of the replica unless `starts` holds every
    /// level from its first page, or every level but ones known empty ([`EmptyLevels::whole`]).
    /// Only the maintenance tail view ([`crate::maintain`]'s `Tail`) builds a narrower one on
    /// purpose, and says what it may decide from it.
    ///
    /// # Errors
    /// As [`Self::load`].
    pub(crate) async fn load_from<S: ObjectStore>(
        store: &S,
        starts: &[ListAt],
    ) -> Result<Self, InventoryError> {
        let mut listing = Listing::new(starts);
        while !listing.is_complete() {
            listing.advance(store, Scope::All).await?;
        }
        listing.inventory()
    }

    /// An inventory of exactly these files, for tests and callers that
    /// already hold a listing. The order of the input never matters. A key
    /// given twice with the same size and timestamp keeps one entry.
    ///
    /// # Errors
    /// [`InventoryError::ConflictingDuplicate`] when a key is given twice with
    /// a different size or timestamp.
    pub fn from_files(files: impl IntoIterator<Item = FileInfo>) -> Result<Self, InventoryError> {
        Self::from_parts(files.into_iter().collect(), BTreeMap::new())
    }

    /// This inventory without the level-0 files that end inside `doubted`: what maintenance
    /// plans from while a put whose answer was lost may still land there
    /// (`docs/decisions/D425.md`). A file ending past it stays, for the other-writer check.
    /// Part of a sorted list of distinct keys is one.
    #[must_use]
    pub(crate) fn hiding(&self, doubted: lsr_ltx::TxidRange) -> Self {
        let files = self
            .files
            .iter()
            .filter(|info| {
                info.key.level() != Level::ZERO || !doubted.contains(info.key.range().max())
            })
            .copied()
            .collect();
        Self {
            files,
            skipped: self.skipped.clone(),
        }
    }

    /// This inventory with the files and unrecognized-name counts of `levels` taken from
    /// `fetched` instead: a kept listing refreshed where a newer one was made.
    ///
    /// # Errors
    /// As [`Self::from_files`].
    pub(crate) fn replacing_levels(
        &self,
        levels: &[Level],
        fetched: &Self,
    ) -> Result<Self, InventoryError> {
        let kept = self
            .files
            .iter()
            .filter(|info| !levels.contains(&info.key.level()))
            .chain(fetched.files.iter())
            .copied()
            .collect();
        let mut skipped: BTreeMap<Level, usize> = self
            .skipped
            .iter()
            .filter(|(level, _)| !levels.contains(level))
            .map(|(level, count)| (*level, *count))
            .collect();
        for (level, count) in &fetched.skipped {
            let entry = skipped.entry(*level).or_default();
            *entry = entry.saturating_add(*count);
        }
        Self::from_parts(kept, skipped)
    }

    /// Records the unrecognized names a level held, as a store's listings counted them.
    #[must_use]
    #[cfg(test)]
    pub fn with_skipped(mut self, level: Level, count: usize) -> Self {
        self.skipped.insert(level, count);
        self
    }

    /// The same inventory with every file's created-at time read from the store, one
    /// created-at time (a HEAD on S3) per file, so each is `Stored` afterwards. Reads go
    /// out [`BatchKind::ResolvedCreatedAt`] width at a time through [`ObjectStore::created_at_many`].
    ///
    /// # Errors
    /// The first failed read in key order; never an inventory with some created-at times missing.
    pub async fn with_created_at<S: ObjectStore>(mut self, store: &S) -> Result<Self, StoreError> {
        let width = store.batch_width(BatchKind::ResolvedCreatedAt).get();
        for files in self.files.chunks_mut(width) {
            let read = store.created_at_many(files).await;
            if read.len() != files.len() {
                return Err(StoreError::Transient {
                    op: crate::store::StoreOp::Read,
                    kind: std::io::ErrorKind::InvalidData,
                });
            }
            for (info, created_at) in files.iter_mut().zip(read) {
                info.listed = ListedTime::Created(created_at?);
            }
        }
        Ok(self)
    }

    fn from_parts(
        mut files: Vec<FileInfo>,
        skipped: BTreeMap<Level, usize>,
    ) -> Result<Self, InventoryError> {
        files.sort_by_key(|info| info.key);
        // Equal keys are adjacent, and any set of copies that is not all
        // identical has an adjacent pair that differs.
        if let Some(pair) = files.windows(2).find(|pair| {
            pair.first().map(|a| a.key) == pair.get(1).map(|b| b.key) && pair.first() != pair.get(1)
        }) && let Some(first) = pair.first()
        {
            return Err(InventoryError::ConflictingDuplicate { key: first.key });
        }
        files.dedup_by_key(|info| info.key);
        Ok(Self { files, skipped })
    }

    /// Every file, ascending by key.
    #[must_use]
    pub fn files(&self) -> &[FileInfo] {
        &self.files
    }

    /// The files of one level, ascending by key.
    #[must_use]
    pub fn level(&self, level: Level) -> &[FileInfo] {
        let start = self.files.partition_point(|info| info.key.level() < level);
        let end = self.files.partition_point(|info| info.key.level() <= level);
        self.files.get(start..end).unwrap_or_default()
    }

    /// Whether the replica holds no LTX file at all.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.files.is_empty()
    }

    /// The last transaction any file covers.
    #[must_use]
    pub fn newest(&self) -> Option<Txid> {
        Listed::all(self).newest()
    }

    /// Unrecognized names seen in one level.
    #[must_use]
    pub fn skipped(&self, level: Level) -> usize {
        self.skipped.get(&level).copied().unwrap_or(0)
    }

    /// Unrecognized names seen in every level together.
    #[must_use]
    pub fn skipped_total(&self) -> usize {
        self.skipped
            .values()
            .fold(0, |sum, n| sum.saturating_add(*n))
    }

    /// Level-9 files that do not start at transaction 1: never used as a
    /// snapshot, always worth telling an operator about.
    #[must_use]
    pub fn malformed_snapshots(&self) -> Vec<FileKey> {
        Listed::all(self).malformed_snapshots()
    }
}

/// Which of a [`Listing`]'s unfinished levels one round pages.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Scope {
    /// Every one.
    All,
    /// A replica's first look: level 9 to the end (every snapshot is a candidate base, and Go
    /// lists them all too) and the first page of every other level.
    Start,
    /// The levels whose last listed file still touches a chain ending at this transaction,
    /// or that have none listed: a chain stops looking at the first file past it (Go's
    /// `restoreLevelCursor.refresh`).
    Past(Txid),
}

/// Pages of a replica's levels listed so far, a prefix of each level in key order. A restore
/// to an instant lists no further than its chain's end ([`Scope::Past`]), as Go does, and
/// plans over what it has ([`Self::inventory`]).
#[derive(Clone, Debug)]
pub(crate) struct Listing {
    files: Vec<FileInfo>,
    skipped: BTreeMap<Level, usize>,
    /// The cursor of every level with more pages.
    going: Vec<ListAt>,
}

impl Listing {
    fn new(starts: &[ListAt]) -> Self {
        Self {
            files: Vec::new(),
            skipped: BTreeMap::new(),
            going: starts.to_vec(),
        }
    }

    /// Nothing is left to page: the listing is the whole of what it was started on.
    pub(crate) fn is_complete(&self) -> bool {
        self.going.is_empty()
    }

    /// The first look at every level, as [`Scope::Start`] describes.
    ///
    /// # Errors
    /// As [`Inventory::load`].
    pub(crate) async fn begin<S: ObjectStore>(store: &S) -> Result<Self, InventoryError> {
        let mut listing = Self::new(&Level::ALL.map(ListAt::first));
        while listing
            .going
            .iter()
            .any(|at| Self::wants(&listing.files, Scope::Start, at))
        {
            listing.advance(store, Scope::Start).await?;
        }
        Ok(listing)
    }

    /// Whether a chain ending at `reach` needs nothing more from the listing: every level
    /// still paging has listed a file that starts past `reach` and one, so no later file
    /// can touch the chain.
    pub(crate) fn is_past(&self, reach: Txid) -> bool {
        !self
            .going
            .iter()
            .any(|at| Self::wants(&self.files, Scope::Past(reach), at))
    }

    fn wants(files: &[FileInfo], scope: Scope, at: &ListAt) -> bool {
        match scope {
            Scope::All => true,
            Scope::Start => at.level.is_snapshot() || at.after.is_none(),
            Scope::Past(reach) => {
                let last = files
                    .iter()
                    .filter(|info| info.key.level() == at.level)
                    .map(|info| info.key.range().min())
                    .max();
                last.is_none_or(|min| touches(min, reach))
            }
        }
    }

    /// Lists the next page of the first `width` levels in `scope`, one round of requests.
    ///
    /// # Errors
    /// The first failed page in level order, or a cursor that does not advance.
    pub(crate) async fn advance<S: ObjectStore>(
        &mut self,
        store: &S,
        scope: Scope,
    ) -> Result<(), InventoryError> {
        let width = store.batch_width(BatchKind::Lists).get();
        let mut round: Vec<ListAt> = Vec::new();
        let mut rest: Vec<ListAt> = Vec::new();
        for at in std::mem::take(&mut self.going) {
            if round.len() < width && Self::wants(&self.files, scope, &at) {
                round.push(at);
            } else {
                rest.push(at);
            }
        }
        let pages = store.list_many(&round, SCAN_PAGE).await;
        for (at, page) in round.iter().zip(pages) {
            let page = page?;
            let seen: &mut usize = self.skipped.entry(at.level).or_default();
            *seen = seen.saturating_add(page.skipped);
            self.files.extend(page.files);
            self.going.extend(at.following(page.next)?);
        }
        self.going.extend(rest);
        Ok(())
    }

    /// An inventory of what was listed. It is the replica only where [`Self::is_past`] says
    /// the chain it will be asked for is covered.
    ///
    /// # Errors
    /// [`InventoryError::ConflictingDuplicate`], as [`Inventory::from_files`].
    pub(crate) fn inventory(&self) -> Result<Inventory, InventoryError> {
        Inventory::from_parts(self.files.clone(), self.skipped.clone())
    }
}

/// An [`Inventory`] with some keys left out, borrowed rather than copied.
///
/// Retention and the audit ask "would a restore still plan if these files were
/// gone". Building a second inventory without them copies and re-sorts every
/// file; this view answers the same question by skipping the few keys as it
/// reads, so a plan costs the inventory once, not once more per question.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Listed<'a> {
    inventory: &'a Inventory,
    /// Ascending, as [`FileKey`] sorts; searched, never scanned.
    gone: &'a [FileKey],
}

impl<'a> Listed<'a> {
    /// Every file of `inventory`.
    pub(crate) const fn all(inventory: &'a Inventory) -> Self {
        Self::without(inventory, &[])
    }

    /// Every file of `inventory` except the keys in `gone`, which must ascend.
    pub(crate) const fn without(inventory: &'a Inventory, gone: &'a [FileKey]) -> Self {
        Self { inventory, gone }
    }

    /// Whether `info` is still listed.
    pub(crate) fn keeps(&self, info: &FileInfo) -> bool {
        self.gone.binary_search(&info.key).is_err()
    }

    /// Every file still listed, ascending by key.
    pub(crate) fn files(&self) -> impl Iterator<Item = &'a FileInfo> + Clone + use<'a> {
        let gone = self.gone;
        self.inventory
            .files()
            .iter()
            .filter(move |info| gone.binary_search(&info.key).is_err())
    }

    /// The files of one level as the inventory holds them: a caller drops the
    /// ones [`Self::keeps`] refuses.
    pub(crate) fn level_slice(&self, level: Level) -> &'a [FileInfo] {
        self.inventory.level(level)
    }

    /// The last transaction any listed file covers.
    pub(crate) fn newest(&self) -> Option<Txid> {
        self.files().map(|info| info.key.range().max()).max()
    }

    /// [`Inventory::malformed_snapshots`] over the files still listed.
    pub(crate) fn malformed_snapshots(&self) -> Vec<FileKey> {
        self.files()
            .filter(|info| info.key.level().is_snapshot() && !is_snapshot_start(info))
            .map(|info| info.key)
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::conformance::block_on;
    use crate::layout::CreatedAt;
    use crate::layout::ListedTime;
    use crate::mem::{MemStore, MemUpload};
    use crate::store::WriteMode;
    use crate::store::{Listing, ReadLen, StoreOp, Upload};
    use lsr_ltx::{Timestamp, TxidRange};
    use std::future::{Future, ready};

    fn key(level: u8, min: u64, max: u64) -> FileKey {
        let range = TxidRange::new(Txid::new(min).unwrap(), Txid::new(max).unwrap()).unwrap();
        FileKey::new(Level::new(level).unwrap(), range)
    }

    fn info(level: u8, min: u64, max: u64) -> FileInfo {
        FileInfo {
            key: key(level, min, max),
            size: 1,
            listed: ListedTime::Created(CreatedAt::mtime(Timestamp::from_unix_millis(0))),
        }
    }

    async fn put(store: &MemStore, k: FileKey) {
        let at = Timestamp::from_unix_millis(7);
        let mut up = store
            .begin_upload(&k, at, WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"x").await.unwrap();
        up.commit().await.unwrap();
    }

    /// A refreshed level takes the fetched files and unrecognized-name count; every other level
    /// keeps its own.
    #[test]
    fn replacing_levels_swaps_those_levels_and_keeps_the_rest() {
        let kept = Inventory::from_files([info(0, 1, 1), info(1, 1, 4), info(2, 1, 8)])
            .unwrap()
            .with_skipped(Level::ZERO, 5)
            .with_skipped(Level::new(1).unwrap(), 3);
        let fetched = Inventory::from_files([info(0, 1, 1), info(0, 2, 2)])
            .unwrap()
            .with_skipped(Level::ZERO, 2);
        let merged = kept.replacing_levels(&[Level::ZERO], &fetched).unwrap();
        let keys: Vec<FileKey> = merged.files().iter().map(|f| f.key).collect();
        assert_eq!(
            keys,
            vec![key(0, 1, 1), key(0, 2, 2), key(1, 1, 4), key(2, 1, 8)]
        );
        assert_eq!(merged.skipped(Level::ZERO), 2);
        assert_eq!(merged.skipped(Level::new(1).unwrap()), 3);
        assert_eq!(merged.skipped_total(), 5);
    }

    #[test]
    fn from_files_sorts_and_dedups() {
        let inv = Inventory::from_files([info(1, 5, 6), info(0, 2, 2), info(0, 2, 2)]).unwrap();
        let keys: Vec<FileKey> = inv.files().iter().map(|f| f.key).collect();
        assert_eq!(keys, vec![key(0, 2, 2), key(1, 5, 6)]);
        assert_eq!(inv.newest(), Txid::new(6));
        assert!(!inv.is_empty() && Inventory::default().is_empty());
    }

    #[test]
    fn a_key_given_twice_with_different_details_is_an_error_in_any_order() {
        let early = info(0, 4, 4);
        let late = FileInfo {
            listed: ListedTime::Created(CreatedAt::mtime(Timestamp::from_unix_millis(900))),
            ..early
        };
        let bigger = FileInfo { size: 9, ..early };
        let other = info(1, 5, 6);
        let conflict = Err(InventoryError::ConflictingDuplicate { key: early.key });
        for order in [
            [early, late, other],
            [late, early, other],
            [other, early, late],
            [early, other, late],
            [early, bigger, early],
        ] {
            assert_eq!(Inventory::from_files(order), conflict, "{order:?}");
        }
    }

    #[test]
    fn input_order_never_changes_the_inventory() {
        let files = [info(9, 1, 3), info(0, 4, 4), info(1, 4, 9), info(0, 5, 5)];
        let want = Inventory::from_files(files).unwrap();
        let mut rotated = files;
        for _ in 0..files.len() {
            rotated.rotate_left(1);
            assert_eq!(Inventory::from_files(rotated).unwrap(), want);
            let mut reversed = rotated;
            reversed.reverse();
            assert_eq!(Inventory::from_files(reversed).unwrap(), want);
        }
    }

    #[test]
    fn level_is_the_slice_of_that_level_in_key_order() {
        let inv = Inventory::from_files([
            info(9, 1, 3),
            info(1, 4, 9),
            info(0, 5, 5),
            info(0, 4, 4),
            info(1, 1, 3),
        ])
        .unwrap();
        let keys = |l: u8| -> Vec<FileKey> {
            inv.level(Level::new(l).unwrap())
                .iter()
                .map(|f| f.key)
                .collect()
        };
        assert_eq!(keys(0), vec![key(0, 4, 4), key(0, 5, 5)]);
        assert_eq!(keys(1), vec![key(1, 1, 3), key(1, 4, 9)]);
        assert_eq!(keys(9), vec![key(9, 1, 3)]);
        assert!(keys(2).is_empty() && keys(5).is_empty());
        assert!(Inventory::default().level(Level::ZERO).is_empty());
    }

    /// The levels each whole listing reads, from a listing of every level of `store`.
    fn whole_after(store: &MemStore, top: u8) -> Vec<u8> {
        let all: Vec<ListAt> = Level::ALL.iter().map(|&l| ListAt::first(l)).collect();
        let mut empty = EmptyLevels::default();
        empty.learn(&block_on(Inventory::load(store)).unwrap(), &all);
        let levels = empty.whole(Level::new(top).unwrap());
        levels.iter().map(|at| at.level.get()).collect()
    }

    /// Nothing learned: every level is listed. Then the empty levels above the top drop out,
    /// and a level above it that holds a file or only an unrecognized name stays.
    #[test]
    fn a_whole_listing_leaves_out_only_the_empty_levels_above_the_top() {
        let none = EmptyLevels::default().whole(Level::new(3).unwrap());
        assert_eq!(none.len(), 10);
        let store = MemStore::new();
        assert_eq!(whole_after(&store, 3), [0, 1, 2, 3, 9]);
        block_on(put(&store, key(5, 1, 8)));
        store.plant_unrecognized(Level::new(7).unwrap(), "junk.tmp");
        assert_eq!(whole_after(&store, 3), [0, 1, 2, 3, 5, 7, 9]);
        assert_eq!(whole_after(&store, 1), [0, 1, 5, 7, 9]);
    }

    /// A listing of some levels changes what is known of those alone: a level found empty
    /// drops out, one found holding a file comes back, an unlisted one stays as it was.
    #[test]
    fn a_partial_listing_teaches_only_the_levels_it_read() {
        let store = MemStore::new();
        let all: Vec<ListAt> = Level::ALL.iter().map(|&l| ListAt::first(l)).collect();
        let mut empty = EmptyLevels::default();
        empty.learn(&block_on(Inventory::load(&store)).unwrap(), &all);
        block_on(put(&store, key(5, 1, 8)));
        block_on(put(&store, key(6, 1, 8)));
        let five = [ListAt::first(Level::new(5).unwrap())];
        empty.learn(
            &block_on(Inventory::load_from(&store, &five)).unwrap(),
            &five,
        );
        let top = Level::new(3).unwrap();
        let read: Vec<u8> = empty.whole(top).iter().map(|at| at.level.get()).collect();
        assert_eq!(read, [0, 1, 2, 3, 5, 9]);
    }

    #[test]
    fn malformed_snapshots_are_level_nine_not_starting_at_one() {
        let inv = Inventory::from_files([info(9, 1, 4), info(9, 2, 6), info(1, 2, 6)]).unwrap();
        assert_eq!(inv.malformed_snapshots(), vec![key(9, 2, 6)]);
    }

    #[test]
    fn load_reads_every_level_across_pages_and_counts_unrecognized_names() {
        let store = MemStore::new();
        block_on(async {
            for n in 1..=1005u64 {
                put(&store, key(0, n, n)).await;
            }
            put(&store, key(9, 1, 3)).await;
            put(&store, key(4, 1, 8)).await;
        });
        store.plant_unrecognized(Level::ZERO, "zzz.tmp");
        store.plant_unrecognized(Level::SNAPSHOT, "lock.json");
        let inv = block_on(Inventory::load(&store)).unwrap();
        assert_eq!(inv.files().len(), 1007);
        assert_eq!(inv.skipped(Level::ZERO), 1);
        assert_eq!(inv.skipped(Level::SNAPSHOT), 1);
        assert_eq!(inv.skipped_total(), 2);
        assert_eq!(inv.newest(), Txid::new(1005));
    }

    #[test]
    fn with_created_at_keeps_every_file_and_gives_each_its_stored_created_at() {
        let store = MemStore::with_listed_last_modified();
        block_on(async {
            for n in 1..=3u64 {
                put(&store, key(0, n, n)).await;
            }
            put(&store, key(9, 1, 3)).await;
        });
        let listed = block_on(Inventory::load(&store)).unwrap();
        assert!(listed.files().iter().all(|f| f.created_at().is_none()));
        let keys: Vec<FileKey> = listed.files().iter().map(|f| f.key).collect();
        let with_created_at = block_on(listed.with_created_at(&store)).unwrap();
        assert_eq!(
            with_created_at
                .files()
                .iter()
                .map(|f| f.key)
                .collect::<Vec<_>>(),
            keys
        );
        for file in with_created_at.files() {
            let created_at = file.created_at().unwrap();
            assert_eq!(
                created_at.at(),
                Timestamp::from_unix_millis(7),
                "{}",
                file.key
            );
        }
        assert_eq!(store.created_at_calls(), 4);
    }

    #[test]
    fn a_failed_page_is_an_error_not_a_short_inventory() {
        let store = MemStore::new();
        block_on(put(&store, key(0, 1, 1)));
        let fault = StoreError::Transient {
            op: StoreOp::List,
            kind: std::io::ErrorKind::TimedOut,
        };
        store.inject_failure(StoreOp::List, fault.clone());
        let got = block_on(Inventory::load(&store));
        assert_eq!(got, Err(InventoryError::Store(fault)));
    }

    /// A store whose cursor never moves.
    #[derive(Debug)]
    struct Stuck;

    impl ObjectStore for Stuck {
        type Upload = MemUpload;

        async fn remove_scratch(&self) -> Result<u64, StoreError> {
            Ok(0)
        }

        fn list(
            &self,
            _level: Level,
            _after: Option<TxidRange>,
            _limit: PageLimit,
        ) -> impl Future<Output = Result<Listing, StoreError>> + Send {
            ready(Ok(Listing {
                files: vec![info(0, 1, 1)],
                next: Some(key(0, 1, 1).range()),
                skipped: 0,
            }))
        }

        fn read(
            &self,
            key: &FileKey,
            _offset: u64,
            _len: ReadLen,
        ) -> impl Future<Output = Result<Vec<u8>, StoreError>> + Send {
            ready(Err(StoreError::NotFound { key: *key }))
        }

        fn created_at(
            &self,
            file: &FileInfo,
        ) -> impl Future<Output = Result<CreatedAt, StoreError>> + Send {
            ready(Err(StoreError::NotFound { key: file.key }))
        }

        fn read_with_created_at(
            &self,
            file: &FileInfo,
            _len: ReadLen,
        ) -> impl Future<Output = Result<(Vec<u8>, CreatedAt), StoreError>> + Send {
            ready(Err(StoreError::NotFound { key: file.key }))
        }

        fn begin_sized_upload(
            &self,
            key: &FileKey,
            _created_at: Timestamp,
            _mode: WriteMode,
            _len: Option<u64>,
        ) -> impl Future<Output = Result<MemUpload, StoreError>> + Send {
            ready(Err(StoreError::NotFound { key: *key }))
        }

        fn delete(&self, _keys: &[FileKey]) -> impl Future<Output = Result<(), StoreError>> + Send {
            ready(Ok(()))
        }
    }

    /// A store holding level 9 files, `l0` level-0 files and one level-1 file starting far past them
    /// all, behind a store that runs `width` pages of a batch at once.
    fn listed_store(l9: u64, l0: u64, width: usize) -> crate::mem::wrapped::Wrapped {
        let store = MemStore::new();
        block_on(async {
            for n in 1..=l9 {
                put(&store, key(9, 1, n)).await;
            }
            for n in 1..=l0 {
                put(&store, key(0, n, n)).await;
            }
            put(&store, key(1, 9000, 9000)).await;
        });
        let mut wrapped = crate::mem::wrapped::Wrapped::new(store);
        wrapped.width = width;
        wrapped
    }

    #[test]
    fn a_round_lists_no_more_levels_than_the_store_runs_at_once() {
        let store = listed_store(3, 5, 3);
        for level in 2..=7 {
            block_on(put_into(&store, key(level, 1, 2)));
        }
        let inv = block_on(Inventory::load(&store)).unwrap();
        assert_eq!(inv.files().len(), 3 + 5 + 1 + 6);
        let batches = store.batches.lock().unwrap().clone();
        assert!(batches.iter().all(|&len| len <= 3), "{batches:?}");
        assert_eq!(batches.iter().sum::<usize>(), 10);
    }

    async fn put_into(store: &crate::mem::wrapped::Wrapped, k: FileKey) {
        let at = Timestamp::from_unix_millis(7);
        let mut up = store
            .begin_upload(&k, at, WriteMode::Replace)
            .await
            .unwrap();
        up.write(b"x").await.unwrap();
        up.commit().await.unwrap();
    }

    #[test]
    fn a_first_look_lists_level_nine_whole_and_one_page_of_every_other_level() {
        // Two pages of snapshots and of level 0.
        let store = listed_store(1500, 1500, 1);
        let mut listing = block_on(super::Listing::begin(&store)).unwrap();
        let held = listing.inventory().unwrap();
        assert_eq!(held.level(Level::SNAPSHOT).len(), 1500);
        let first_page = held.level(Level::ZERO).len();
        assert!(first_page > 0 && first_page < 1500, "{first_page}");
        assert_eq!(held.level(Level::new(1).unwrap()).len(), 1);
        assert!(!listing.is_complete());
        // Level 0 is listed to its first page: a chain ending at 10 needs nothing more of it, one
        // ending in the second page needs its next page.
        let beyond = Txid::new(u64::try_from(first_page).unwrap()).unwrap();
        assert!(listing.is_past(Txid::new(10).unwrap()));
        assert!(!listing.is_past(beyond));
        // Nothing is wanted past a chain that needs nothing: no request is made.
        let requests = || store.batches.lock().unwrap().iter().sum::<usize>();
        let asked = requests();
        block_on(listing.advance(&store, Scope::Past(Txid::new(10).unwrap()))).unwrap();
        assert_eq!(requests(), asked);
        // A chain in the second page lists it, and only level 0 (the one level behind).
        block_on(listing.advance(&store, Scope::Past(beyond))).unwrap();
        assert_eq!(requests(), asked + 1);
        assert_eq!(listing.inventory().unwrap().level(Level::ZERO).len(), 1500);
        assert!(listing.is_complete());
        assert!(listing.is_past(Txid::new(1500).unwrap()));
    }

    #[test]
    fn a_levels_end_is_read_from_its_own_files() {
        // Level 1 holds one file starting at 9000: it must not stand for level 0's last file.
        let store = listed_store(1, 1500, 1);
        let listing = block_on(super::Listing::begin(&store)).unwrap();
        assert!(!listing.is_past(Txid::new(1400).unwrap()));
    }

    #[test]
    fn a_complete_listing_is_past_every_chain() {
        let store = listed_store(2, 3, 1);
        let listing = block_on(super::Listing::begin(&store)).unwrap();
        assert!(listing.is_complete());
        assert!(listing.is_past(Txid::MAX));
    }

    #[test]
    fn a_cursor_that_does_not_advance_is_a_typed_give_up() {
        let got = block_on(Inventory::load(&Stuck));
        assert_eq!(
            got,
            Err(InventoryError::ListingStalled(ListingStalled {
                level: Level::ZERO,
                cursor: key(0, 1, 1).range(),
            }))
        );
    }
}
