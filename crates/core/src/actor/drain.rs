//! The drain report: what a drain cut by its deadline left unfinished, as a pure function over
//! typed facts, so a property test can check it against every world the facts allow.
//!
//! A read that failed counts high, never low. Each fact says what the engine knows, never what
//! it assumes: a file a failed stage may have left is a [`Stage`], not a guess at the call site, and
//! a count the engine could not take is [`Files::Unreadable`], not a zero. The one way to a lower
//! number than the truth is a fact the caller left out; the property in `tests` holds the function
//! to its inputs.

use lsr_ltx::Txid;
use lsr_wal::{CommittedEnd, Salts};

use crate::position::Position;

use super::Unfinished;

/// What a read of the staging directory came to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Files {
    /// Every staged file past the confirmed transaction, counted from the listing.
    Counted(u32),
    /// A listing failed: what it showed so far is part of an unfinished whole.
    Unreadable,
}

/// Whether a sync step's staging write may have left a file the engine has no record of: a commit
/// whose fsync failed after the file landed. The file would sit one past the newest recorded one.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Stage {
    /// No failed write stands.
    Settled,
    /// A write failed and nothing since has recorded or removed its file.
    MayHaveLanded,
}

/// What the engine records of staging, when it has booted.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Record {
    /// Not booted: nothing to count from.
    Unbooted,
    /// Booted: the newest staged transaction it knows of, and the stage write standing.
    Booted { staged: Option<Txid>, stage: Stage },
}

/// A place in the WAL: a generation and a byte offset in it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct WalAt {
    pub salts: Salts,
    pub offset: u64,
}

impl From<CommittedEnd> for WalAt {
    fn from(end: CommittedEnd) -> Self {
        Self {
            salts: end.salts(),
            offset: end.offset().get(),
        }
    }
}

/// What the WAL showed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Committed {
    /// The committed end.
    End(WalAt),
    /// The committed end could not be read; the file's length, when that could.
    Unread { len: Option<u64> },
}

/// The last synced position.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SyncedAt {
    pub txid: Txid,
    pub at: WalAt,
}

impl From<&Position> for SyncedAt {
    fn from(position: &Position) -> Self {
        Self {
            txid: position.txid(),
            at: WalAt {
                salts: position.cursor().salts(),
                offset: position.synced().offset().get(),
            },
        }
    }
}

/// Everything the report is made from.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Facts {
    pub confirmed: Option<Txid>,
    pub files: Files,
    /// The listing showed the file the synced position names.
    pub saw_synced: bool,
    pub record: Record,
    pub committed: Committed,
    pub synced: Option<SyncedAt>,
}

/// What a drain's tick knows of the work left, for whether the drain has finished.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Progress {
    /// The WAL's committed end is the synced position.
    pub wal_synced: bool,
    /// A step of the drain reached the committed end it read: everything committed when the
    /// drain began is staged, whatever has been committed since.
    pub stop_staged: bool,
    /// A snapshot is owed.
    pub snapshot_pending: bool,
    /// The last step stopped at the cap with more committed.
    pub more_wal: bool,
    /// Nothing staged waits to be sent.
    pub uploads_idle: bool,
    /// The staging write standing.
    pub stage: Stage,
}

/// Whether a drain has finished: everything committed when it began is staged, or the WAL has
/// nothing past the synced position; no snapshot is owed; and everything staged is on the
/// replica. A failed staging write that may have left a file is unfinished work too: the report
/// counts it (`report`).
pub(super) const fn finished(progress: Progress) -> bool {
    let Progress {
        wal_synced,
        stop_staged,
        snapshot_pending,
        more_wal,
        uploads_idle,
        stage,
    } = progress;
    let staged = match stage {
        Stage::Settled => true,
        Stage::MayHaveLanded => false,
    };
    (stop_staged || (wal_synced && !more_wal)) && !snapshot_pending && uploads_idle && staged
}

/// What is not on the replica.
pub(super) fn report(facts: Facts) -> Unfinished {
    let Facts {
        confirmed,
        files,
        saw_synced,
        record,
        committed,
        synced,
    } = facts;
    // The position holds only while its file does: the replica's, or one the listing shows. A
    // staged file can be gone (deleted from outside, or by a drop that failed part-way) while the
    // engine still has its position.
    let held = saw_synced || synced.is_none_or(|synced| Some(synced.txid) <= confirmed);
    let staged_not_uploaded = match (files, record) {
        (Files::Counted(files), _) => Some(files),
        (Files::Unreadable, Record::Unbooted) => None,
        (Files::Unreadable, Record::Booted { staged, stage }) => {
            let past = staged
                .map_or(0, Txid::get)
                .saturating_sub(confirmed.map_or(0, Txid::get))
                .saturating_add(u64::from(stage == Stage::MayHaveLanded));
            Some(u32::try_from(past).unwrap_or(u32::MAX))
        }
    };
    let unsynced_wal_bytes = match committed {
        Committed::End(end) => Some(bytes_past(synced.filter(|_| held), end)),
        Committed::Unread { len } => len,
    };
    Unfinished {
        unsynced_wal_bytes,
        staged_not_uploaded,
    }
}

/// Committed WAL bytes past the position: all of them when it is in another generation or absent.
pub(super) fn bytes_past(synced: Option<SyncedAt>, end: WalAt) -> u64 {
    match synced {
        Some(synced) if synced.at.salts == end.salts => end.offset.saturating_sub(synced.at.offset),
        Some(_) | None => end.offset,
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    fn txid(n: u64) -> Txid {
        Txid::new(n).expect("a positive id")
    }

    fn salts(n: u32) -> Salts {
        Salts { salt1: n, salt2: 0 }
    }

    /// One world the facts could come from, and the facts the engine would hold of it.
    #[derive(Clone, Debug)]
    struct World {
        confirmed: u64,
        /// Staged files past `confirmed` that are on disk: a subset of the recorded ones.
        on_disk: Vec<bool>,
        /// A failed write left a file one past the recorded newest.
        left: bool,
        /// A failed write stands in the engine's record, whether or not it left a file.
        stage: bool,
        listing_fails: bool,
        booted: bool,
        /// The synced position: its transaction, its generation, its offset.
        synced: Option<(u64, u32, u64)>,
        synced_file_on_disk: bool,
        end: (u32, u64),
        len_extra: Option<u64>,
        committed_unread: bool,
    }

    fn worlds() -> impl Strategy<Value = World> {
        (
            0_u64..6,
            prop::collection::vec(any::<bool>(), 0..6),
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
            any::<bool>(),
            prop::option::of((1_u64..12, 0_u32..2, 0_u64..4096)),
            any::<bool>(),
            (0_u32..2, 0_u64..4096),
            prop::option::of(0_u64..64),
            any::<bool>(),
        )
            .prop_map(
                |(
                    confirmed,
                    on_disk,
                    left,
                    stage,
                    listing_fails,
                    booted,
                    synced,
                    synced_file_on_disk,
                    end,
                    len_extra,
                    committed_unread,
                )| World {
                    confirmed,
                    on_disk,
                    // A file can only be left by a write that failed.
                    left: left && stage,
                    stage,
                    listing_fails,
                    booted,
                    synced,
                    synced_file_on_disk,
                    end,
                    len_extra,
                    committed_unread,
                },
            )
    }

    impl World {
        /// Staged files past the confirmed transaction that are really on disk.
        fn files_on_disk(&self) -> u32 {
            let recorded = self.on_disk.iter().filter(|here| **here).count();
            u32::try_from(recorded.saturating_add(usize::from(self.left))).expect("small")
        }

        /// The newest recorded staged transaction: every file on disk is at or below it, bar the
        /// one a failed write left.
        fn staged(&self) -> u64 {
            self.confirmed
                .saturating_add(u64::try_from(self.on_disk.len()).expect("small"))
        }

        /// Whether the synced position's file is really there: on the replica, or in staging.
        fn position_holds(&self) -> bool {
            self.synced
                .is_some_and(|(synced, ..)| synced <= self.confirmed || self.synced_file_on_disk)
        }

        /// The committed bytes past a position that really holds.
        fn true_unsynced(&self) -> u64 {
            match self.synced {
                Some((_, generation, offset))
                    if self.position_holds() && generation == self.end.0 =>
                {
                    self.end.1.saturating_sub(offset)
                }
                _ => self.end.1,
            }
        }

        fn facts(&self) -> Facts {
            let at = |generation, offset| WalAt {
                salts: salts(generation),
                offset,
            };
            let synced = self.synced.map(|(synced, generation, offset)| SyncedAt {
                txid: txid(synced),
                at: at(generation, offset),
            });
            let files = if self.listing_fails {
                Files::Unreadable
            } else {
                Files::Counted(self.files_on_disk())
            };
            // A listing that read everything saw the position's file iff it is there; one that
            // failed may have seen it before it failed.
            let saw_synced = self.synced_file_on_disk && (!self.listing_fails || self.stage);
            let len = self.len_extra.map(|extra| self.end.1.saturating_add(extra));
            Facts {
                confirmed: Txid::new(self.confirmed),
                files,
                saw_synced,
                record: if self.booted {
                    Record::Booted {
                        staged: Txid::new(self.staged()),
                        stage: if self.stage {
                            Stage::MayHaveLanded
                        } else {
                            Stage::Settled
                        },
                    }
                } else {
                    Record::Unbooted
                },
                committed: if self.committed_unread {
                    Committed::Unread { len }
                } else {
                    Committed::End(at(self.end.0, self.end.1))
                },
                synced,
            }
        }
    }

    proptest! {
        /// The report is never lower than the truth: a count of files that is not unknown is at
        /// least the files on disk past the confirmed transaction, and the bytes at least the
        /// committed bytes past a position that really holds.
        #[test]
        fn the_report_is_never_below_the_truth(world in worlds()) {
            let report = report(world.facts());
            if let Some(files) = report.staged_not_uploaded {
                prop_assert!(files >= world.files_on_disk(), "{report:?} for {world:?}");
            }
            if let Some(bytes) = report.unsynced_wal_bytes {
                prop_assert!(bytes >= world.true_unsynced(), "{report:?} for {world:?}");
            }
        }

        /// A drain that finishes leaves no staged file past the confirmed transaction, in any
        /// world its facts allow: nothing it recorded waits to be sent, and no failed write may
        /// have left one it has no record of.
        #[test]
        fn a_finished_drain_leaves_no_staged_file(
            world in worlds(),
            (wal_synced, stop_staged, snapshot_pending, more_wal) in any::<(bool, bool, bool, bool)>(),
        ) {
            let done = finished(Progress {
                wal_synced,
                stop_staged,
                snapshot_pending,
                more_wal,
                uploads_idle: world.on_disk.is_empty(),
                stage: if world.stage { Stage::MayHaveLanded } else { Stage::Settled },
            });
            if done {
                prop_assert_eq!(world.files_on_disk(), 0, "{:?}", world);
            }
        }

        /// A drain whose commits up to its start are staged and sent has finished, however far the
        /// WAL has moved since: an application that keeps committing cannot hold it.
        #[test]
        fn commits_made_during_a_drain_do_not_hold_it((wal_synced, more_wal) in any::<(bool, bool)>()) {
            let done = finished(Progress {
                wal_synced,
                stop_staged: true,
                snapshot_pending: false,
                more_wal,
                uploads_idle: true,
                stage: Stage::Settled,
            });
            prop_assert!(done);
        }

        /// A report that cannot count says so: without a boot and a listing there is no number.
        #[test]
        fn an_unreadable_staging_before_a_boot_is_unknown(world in worlds()) {
            let mut facts = world.facts();
            facts.files = Files::Unreadable;
            facts.record = Record::Unbooted;
            prop_assert_eq!(report(facts).staged_not_uploaded, None);
        }
    }
}
