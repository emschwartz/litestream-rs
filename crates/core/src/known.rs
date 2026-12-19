//! The files this process put, as the store acknowledged them, kept to notice another
//! writer's put over one of them.
//!
//! A file this engine put and still remembers, listed at another length, was replaced
//! (`docs/decisions/D321.md`). The memory is in process only, and holds the key and the
//! acknowledged length, never a time: ages come from the listing (`docs/decisions/D605.md`).

use std::collections::BTreeMap;

use lsr_ltx::Txid;

use crate::layout::{FileInfo, FileKey, Level};

/// The most level-0 files [`Known`] remembers, at about 64 bytes each (1 MiB in all):
/// four and a half hours of level-0 retention at one file a second. Past it the oldest
/// goes, and a replacement of it goes unseen.
pub(crate) const MAX_KNOWN: usize = 16_384;

/// The most files [`Known`] remembers at each level above 0: the snapshots a retention
/// period holds and a level's recent outputs. Past it the oldest goes.
pub(crate) const MAX_KNOWN_ABOVE: usize = 64;

/// The files a process put itself, each with the length the store acknowledged.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct Known {
    /// The newest files put at each level, by their last transaction.
    levels: BTreeMap<Level, BTreeMap<Txid, (FileKey, u64)>>,
}

impl Known {
    /// The most files remembered at `level`.
    const fn cap(level: Level) -> usize {
        if level.get() == 0 {
            MAX_KNOWN
        } else {
            MAX_KNOWN_ABOVE
        }
    }

    /// Remembers `info`, the store's answer to a put of this process.
    pub(crate) fn put(&mut self, info: FileInfo) {
        let cap = Self::cap(info.key.level());
        let files = self.levels.entry(info.key.level()).or_default();
        files.insert(info.key.range().max(), (info.key, info.size));
        while files.len() > cap {
            files.pop_first();
        }
    }

    /// The first of the listed `files` at level 0 to 8 that this process put under the same
    /// key at another length, with the length its put was acknowledged at: another writer put
    /// over it (`Fault::OwnFileReplaced`). A snapshot is not judged, since this engine replaces
    /// its own snapshots. The same length with other bytes passes: a listing carries no
    /// more, and reading every file back would cost a request per file Go does not make
    /// (`docs/decisions/D321.md`).
    pub(crate) fn replaced<'a>(
        &self,
        files: impl IntoIterator<Item = &'a FileInfo>,
    ) -> Option<(FileInfo, u64)> {
        files.into_iter().find_map(|info| {
            if info.key.level().is_snapshot() {
                return None;
            }
            let (key, size) = self
                .levels
                .get(&info.key.level())?
                .get(&info.key.range().max())?;
            (*key == info.key && *size != info.size).then_some((*info, *size))
        })
    }

    /// Forgets the files among `keys`: they were deleted from the replica.
    pub(crate) fn deleted(&mut self, keys: &[FileKey]) {
        for key in keys {
            if let Some(files) = self.levels.get_mut(&key.level()) {
                files.remove(&key.range().max());
            }
        }
    }

    /// Forgets `key`, which this process is about to put: an earlier put of it is gone from the
    /// replica (a bucket rolled back), and the length remembered from it would make this put,
    /// published with its answer lost, another writer's (`docs/decisions/D723.md`).
    pub(crate) fn put_again(&mut self, key: FileKey) {
        self.deleted(&[key]);
    }

    /// How many files are remembered.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.levels.values().map(BTreeMap::len).sum()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::layout::{CreatedAt, ListedTime};
    use lsr_ltx::{Timestamp, TxidRange};

    fn key(n: u64) -> FileKey {
        FileKey::staged(Txid::new(n).unwrap())
    }

    /// A file as a store's answer to a put names it, `size` bytes long.
    fn put_answer(key: FileKey, size: u64) -> FileInfo {
        FileInfo {
            key,
            size,
            listed: ListedTime::Created(CreatedAt::metadata(Timestamp::from_unix_millis(1))),
        }
    }

    /// What is remembered judges only the listed file it was put as: not another key that
    /// ends at the same transaction, and the same key at the same length is not replaced.
    #[test]
    fn a_remembered_put_is_replaced_only_at_another_length_under_its_key() {
        let mut known = Known::default();
        let two = put_answer(key(2), 10);
        known.put(two);
        assert_eq!(known.replaced([&two]), None);
        let longer = FileInfo { size: 11, ..two };
        assert_eq!(known.replaced([&longer]), Some((longer, 10)));
        let wider = FileKey::new(
            Level::ZERO,
            TxidRange::new(Txid::new(1).unwrap(), Txid::new(2).unwrap()).unwrap(),
        );
        assert_eq!(known.replaced([&put_answer(wider, 11)]), None);
        assert_eq!(known.replaced([&put_answer(key(3), 11)]), None);
    }

    /// A level above 0 keeps its newest files up to its cap; level 0 keeps every file until
    /// it is deleted, up to the cap, where the oldest goes.
    #[test]
    fn files_are_kept_until_deleted_and_each_level_has_a_cap() {
        let mut known = Known::default();
        let one = Level::new(1).unwrap();
        let level_one = |n: u64| FileKey::new(one, TxidRange::single(Txid::new(n).unwrap()));
        let judged = |known: &Known, key: FileKey| {
            let other = FileInfo {
                size: 2,
                ..put_answer(key, 1)
            };
            known.replaced([&other]).is_some()
        };
        known.put(put_answer(level_one(3), 1));
        known.put(put_answer(level_one(6), 1));
        for n in 1..=3 {
            known.put(put_answer(key(n), 1));
        }
        assert_eq!(known.len(), 5);
        // A delete forgets the files it names, and no other.
        known.deleted(&[key(1), key(2), level_one(3)]);
        assert!(!judged(&known, level_one(3)));
        assert!(!judged(&known, key(1)));
        assert!(!judged(&known, key(2)));
        assert!(judged(&known, key(3)));
        assert!(judged(&known, level_one(6)));
        let mut above = Known::default();
        let top = u64::try_from(MAX_KNOWN_ABOVE).unwrap();
        for n in 1..=top + 1 {
            above.put(put_answer(level_one(n), 1));
        }
        assert_eq!(above.len(), MAX_KNOWN_ABOVE);
        assert!(!judged(&above, level_one(1)));
        assert!(judged(&above, level_one(top + 1)));
        let mut full = Known::default();
        let cap = u64::try_from(MAX_KNOWN).unwrap();
        for n in 1..=cap {
            full.put(put_answer(key(n), 1));
        }
        assert_eq!(full.len(), MAX_KNOWN);
        assert!(judged(&full, key(1)));
        full.put(put_answer(key(cap + 1), 1));
        assert_eq!(full.len(), MAX_KNOWN);
        assert!(!judged(&full, key(1)));
        assert!(judged(&full, key(2)));
        assert!(judged(&full, key(cap + 1)));
    }
}
