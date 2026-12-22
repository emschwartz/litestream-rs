//! The other writer: a Go Litestream on the same bucket path, as a live actor.
//!
//! Its law is in [`crate::taint`]'s module doc, with its provenance. What it does each turn the
//! run gives it (`Runner::second_writer`):
//!
//! - **put**: a level-0 file under its own next transaction id, put without a condition, holding
//!   the pages that changed in the database since its last cut (the whole database at its first),
//!   with no WAL origin of this database. It numbers from the bucket's tip when it starts, so an
//!   id it puts may be one the engine already wrote: the overwrite of issue #346.
//! - **compact**: the level-0 files the bucket lists above its last level-1 file, merged into
//!   one level-1 file, taking its own copy of a file where it has one and the bucket's object
//!   otherwise: a level-1 file that mixes both writers' files.
//! - **same size**: rare. A file the engine put, put again with one byte of one page changed
//!   and the same length, which no listing can tell from the engine's own. The next turn is a
//!   put, so the engine has something it can tell apart.
//!
//! Its files are recorded in [`crate::taint::Taint`], never in the replica's recorder: the
//! recorder is what the engine did.

use std::collections::BTreeMap;
use std::rc::Rc;

use lsr_core::conformance::block_on;
use lsr_core::{FileKey, Level, ObjectStore, StoreError, WriteMode};
use lsr_ltx::{HeaderFields, PageNo, Timestamp, Txid, TxidRange};

use crate::model::PageImage;
use crate::store::RecorderEvent;
use crate::world::{World, decoded, encoded, read_all};

/// The other writer's own state.
#[derive(Debug, Default)]
pub struct GoWriter {
    next: Option<Txid>,
    pub(crate) page_size: Option<lsr_ltx::PageSize>,
    cut: Option<Rc<PageImage>>,
    pub(crate) level_one: Option<Txid>,
    own: BTreeMap<FileKey, Vec<u8>>,
    /// Puts over a key the engine had put.
    pub overwrote_own_id: u64,
    /// Level-1 files that merged a file of the engine's.
    pub compacted_mixed: u64,
    /// Puts over an engine's file at its length.
    pub same_size: u64,
}

impl GoWriter {
    /// Whether the replica's `key` was put by this writer and is listed at `size`, the
    /// length it put there.
    #[must_use]
    pub fn stands(&self, key: &FileKey, size: u64) -> bool {
        self.own
            .get(key)
            .is_some_and(|bytes| u64::try_from(bytes.len()).ok() == Some(size))
    }

    /// Whether this writer's last put of `key` is the object of [`crate::store::content_digest`]
    /// `digest`: told by its bytes, where [`Self::stands`] goes by length.
    #[must_use]
    pub fn holds(&self, key: &FileKey, digest: u64) -> bool {
        self.own
            .get(key)
            .is_some_and(|bytes| crate::store::content_digest(bytes) == digest)
    }

    /// The keys this writer put and their lengths.
    pub fn puts(&self) -> impl Iterator<Item = (FileKey, u64)> + '_ {
        self.own
            .iter()
            .map(|(key, bytes)| (*key, u64::try_from(bytes.len()).unwrap_or(u64::MAX)))
    }
}

impl World {
    /// The other writer starts: it numbers from the bucket's tip and compacts from its newest
    /// level-1 file.
    ///
    /// # Errors
    /// What the store said when it could not list.
    pub fn go_start(&mut self) -> Result<(), String> {
        let inventory =
            block_on(lsr_core::Inventory::load(&self.remote_raw)).map_err(|err| err.to_string())?;
        self.go.next = Some(inventory.newest().and_then(Txid::next).unwrap_or(Txid::MIN));
        // The page size the bucket's newest file holds. A database whose page size changed under
        // both writers is outside this writer's law: it puts nothing then (Go would write the
        // new size into the old chain, which a restore refuses).
        let newest = inventory
            .files()
            .iter()
            .max_by_key(|info| info.key.range().max());
        self.go.page_size = match newest {
            Some(info) => read_all(&self.remote_raw, &info.key)
                .ok()
                .and_then(|bytes| decoded(&bytes))
                .map(|file| file.fields.page_size),
            // An empty bucket gives no size to follow, and the engine's staged files may hold
            // another than the database has now: the writer puts nothing then.
            None => None,
        };
        self.go.cut = None;
        self.go.level_one = inventory
            .level(level_one())
            .last()
            .map(|info| info.key.range().max());
        Ok(())
    }

    /// One put of the pages changed since the last cut, under the next id; `None` when
    /// nothing changed since.
    ///
    /// # Errors
    /// The store's error when it cannot write.
    pub fn go_put(&mut self) -> Result<Option<FileKey>, StoreError> {
        let Some(txid) = self.go.next else {
            return Ok(None);
        };
        let image = self.model.newest_image();
        let page_size = image.page_size();
        if self.go.page_size != Some(page_size) {
            return Ok(None);
        }
        let pages: Vec<(PageNo, Vec<u8>)> = (1..=image.db_size())
            .filter_map(|n| {
                let page = image.page(n)?;
                let same = self
                    .go
                    .cut
                    .as_ref()
                    .and_then(|cut| cut.page(n))
                    .is_some_and(|was| was == page);
                (!same).then(|| Some((PageNo::new(n, page_size)?, page.to_vec())))?
            })
            .collect();
        if pages.is_empty() {
            return Ok(None);
        }
        let now = lsr_core::Clock::now(self.clock.as_ref());
        let fields = HeaderFields {
            tracked: false,
            page_size,
            commit: image.db_size(),
            txids: TxidRange::single(txid),
            timestamp: now,
            pre_apply: None,
            wal: None,
            node_id: 0,
        };
        let Some(bytes) = encoded(fields, &pages, None) else {
            return Ok(None);
        };
        let key = FileKey::staged(txid);
        self.go_commit(key, bytes, now)?;
        self.go.next = txid.next();
        self.go.cut = Some(image);
        Ok(Some(key))
    }

    /// Merges the level-0 files listed above its last level-1 file, while they chain, into one
    /// level-1 file; `false` when fewer than two do.
    ///
    /// # Errors
    /// The store's error when it cannot list, read or write.
    pub fn go_compact(&mut self) -> Result<bool, StoreError> {
        let above = self.go.level_one;
        let mut inputs = Vec::new();
        for info in self.remote_level_zero()? {
            if info.key.level() != Level::ZERO {
                continue;
            }
            let range = info.key.range();
            if above.is_some_and(|above| range.min() <= above) {
                continue;
            }
            let chains = inputs
                .last()
                .is_none_or(|(prev, _): &(lsr_core::FileInfo, bool)| {
                    prev.key.range().max().next() == Some(range.min())
                });
            if !chains {
                break;
            }
            inputs.push((info, self.go.own.contains_key(&info.key)));
        }
        let (Some((first, _)), Some((last, _))) =
            (inputs.first(), inputs.get(1).and(inputs.last()))
        else {
            return Ok(false);
        };
        let Some(range) = TxidRange::new(first.key.range().min(), last.key.range().max()) else {
            return Ok(false);
        };
        let mut merged: BTreeMap<u32, (PageNo, Vec<u8>)> = BTreeMap::new();
        let mut header = None;
        for (info, _) in &inputs {
            let bytes = match self.go.own.get(&info.key) {
                Some(own) => own.clone(),
                None => read_all(&self.remote_raw, &info.key)?,
            };
            let Some(file) = decoded(&bytes) else {
                return Ok(false);
            };
            // Its own copy may be older than the replica's file: a bucket rolled back and the
            // database's page size changed since. That is outside this writer's law (`go_start`).
            if Some(file.fields.page_size) != self.go.page_size {
                return Ok(false);
            }
            for (pgno, data) in file.pages {
                merged.insert(pgno.get(), (pgno, data));
            }
            header = Some(file.fields);
        }
        let Some(mut fields) = header else {
            return Ok(false);
        };
        merged.retain(|n, _| *n <= fields.commit);
        fields.txids = range;
        fields.wal = None;
        let pages: Vec<_> = merged.into_values().collect();
        let Some(bytes) = encoded(fields, &pages, None) else {
            return Ok(false);
        };
        // Go stores a file with the time in its own header, here the last input's as this writer
        // holds it, which is not the replica's when the engine put its own file over it.
        let at = fields.timestamp;
        if inputs.iter().any(|(_, own)| !own) {
            self.go.compacted_mixed = self.go.compacted_mixed.saturating_add(1);
        }
        let key = FileKey::new(level_one(), range);
        self.go_commit(key, bytes, at)?;
        self.go.level_one = Some(range.max());
        Ok(true)
    }

    /// Puts the newest level-0 file the engine put that this writer has not, with one byte of
    /// one page changed, when that leaves its length as it was; `false` otherwise.
    ///
    /// # Errors
    /// The store's error when it cannot list, read or write.
    pub fn go_same_size(&mut self) -> Result<bool, StoreError> {
        let engine = self.engine_level_zero();
        let Some(info) = self
            .remote_level_zero()?
            .into_iter()
            .rev()
            .find(|info| engine.contains(&info.key) && !self.go.own.contains_key(&info.key))
        else {
            return Ok(false);
        };
        let old = read_all(&self.remote_raw, &info.key)?;
        let Some(file) = decoded(&old) else {
            return Ok(false);
        };
        let Some(last) = file.pages.len().checked_sub(1) else {
            return Ok(false);
        };
        for at in [17_usize, 101, 257, 509, 1021] {
            let mut pages = file.pages.clone();
            let Some(byte) = pages.get_mut(last).and_then(|(_, data)| data.get_mut(at)) else {
                continue;
            };
            *byte ^= 0x5a;
            let Some(bytes) = encoded(file.fields, &pages, file.post_apply) else {
                continue;
            };
            if bytes.len() == old.len() && bytes != old {
                self.go_commit(info.key, bytes, file.fields.timestamp)?;
                self.go.same_size = self.go.same_size.saturating_add(1);
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The level-0 keys the engine put on the replica.
    fn engine_level_zero(&self) -> Vec<FileKey> {
        self.remote_recorder
            .events()
            .iter()
            .filter_map(|event| match event {
                RecorderEvent::Put { key, .. } if key.level() == Level::ZERO => Some(*key),
                RecorderEvent::Put { .. } | RecorderEvent::Delete { .. } => None,
            })
            .collect()
    }

    pub(crate) fn go_commit(
        &mut self,
        key: FileKey,
        bytes: Vec<u8>,
        at: Timestamp,
    ) -> Result<(), StoreError> {
        let mut up = block_on(self.remote_raw.begin_upload(&key, at, WriteMode::Replace))?;
        block_on(lsr_core::Upload::write(&mut up, &bytes))?;
        block_on(lsr_core::Upload::commit(up))?;
        if self.engine_level_zero().contains(&key)
            || (key.level() != Level::ZERO && self.engine_put(&key))
        {
            self.go.overwrote_own_id = self.go.overwrote_own_id.saturating_add(1);
        }
        self.taint.put(key.range());
        self.date_over(key, at);
        self.foreign.push((self.remote_recorder.len(), key));
        self.go.own.insert(key, bytes);
        Ok(())
    }

    fn engine_put(&self, key: &FileKey) -> bool {
        self.remote_recorder
            .events()
            .iter()
            .any(|event| matches!(event, RecorderEvent::Put { key: put, .. } if put == key))
    }
}
/// The first compaction level.
fn level_one() -> Level {
    Level::new(1).unwrap_or(Level::ZERO)
}
/// What the running engine was told it put, as its own record of its puts (`Known` in
/// `lsr-core`) holds it: the length of each acknowledged level 0 to 8 put since the process
/// started, up to 16,384 level-0 files and the newest 64 of each level above, let go when the
/// replica took a delete of the key or the store was asked to commit another put of it. Read from the engine's own events, never from the
/// recorder, which also sees puts whose answer the engine never got.
#[derive(Debug, Default)]
pub struct EngineKnown {
    puts: BTreeMap<FileKey, (u64, u64, usize)>,
    seq: u64,
}

/// What `Known` keeps at level 0.
const KNOWN_LEVEL_ZERO: usize = 16_384;
/// What `Known` keeps at each level above.
const KNOWN_ABOVE: usize = 64;

impl EngineKnown {
    /// The engine acknowledged a put of `info` while the replica's recorder held `at` events.
    pub fn put(&mut self, info: &lsr_core::FileInfo, at: usize) {
        if info.key.level().is_snapshot() {
            return;
        }
        self.seq = self.seq.saturating_add(1);
        self.puts.insert(info.key, (info.size, self.seq, at));
    }

    /// A new process: it remembers nothing.
    pub fn forget(&mut self) {
        self.puts.clear();
    }

    /// Whether the engine would hold `key` listed at `size` as another writer's: it remembers
    /// a put of the key at another length, and since then the replica took no delete of it and the
    /// store was not asked to commit another put of it.
    #[must_use]
    pub fn owes(&self, key: &FileKey, size: u64, recorder: &crate::store::RecorderLog) -> bool {
        let Some((put, seq, at)) = self.puts.get(key).copied() else {
            return false;
        };
        let deleted =
            recorder.events().iter().skip(at).any(
                |event| matches!(event, RecorderEvent::Delete { keys, .. } if keys.contains(key)),
            );
        let cap = if key.level() == Level::ZERO {
            KNOWN_LEVEL_ZERO
        } else {
            KNOWN_ABOVE
        };
        let newer = self
            .puts
            .iter()
            .filter(|(other, (_, later, _))| other.level() == key.level() && *later > seq)
            .count();
        // The engine forgets a key whose put again may have landed (docs/decisions/D723.md).
        let put_again = recorder.last_committed(key) >= Some(at);
        put != size && !deleted && !put_again && newer < cap
    }
}
