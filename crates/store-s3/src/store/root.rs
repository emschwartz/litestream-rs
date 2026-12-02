//! Where a bucket used whole keeps its replica.
//!
//! A replica with no path inside the bucket (`s3://bucket/`) has two layouts in the field. Every
//! Go release writes keys `/0000/<file>`; Go after upstream 617a15e, unreleased, writes
//! `0000/<file>` (the clean root) and keeps a bucket's `/0000/` or `./0000/` keys when it finds
//! them. A store that wrote `/0000/` into a bucket whose replica is under `0000/` would split the
//! history in two with no error, so the first request looks (D376):
//!
//! - a replica under one layout only: that layout, read and written where it is;
//! - a replica under both: [`CorruptCause::BothRoots`], on every request until a person removes
//!   one, because no write can be known to extend the right one;
//! - a folder too full of unrelated objects to read: [`CorruptCause::UndecidedRoot`], never
//!   "empty";
//! - neither: `/0000/`, as every Go release writes it;
//! - a layout the credentials may not list, or any other failed look: that error is the answer,
//!   whatever the other layout holds, because the replica may be under the one that cannot be
//!   listed. Unreleased Go carries on past a refused layout when it finds a replica under another
//!   one, or when only one layout can be listed; this fails the request instead, so credentials
//!   that cover one layout only must be allowed to list both. A failed look is not remembered;
//!   the next request looks again.
//!
//! A replica is a key that is an LTX file in a level folder (`<root>0000/<file>.ltx`), as Go's
//! `IsRootLTXKey` reads it, with the name read by the parser that reads listed keys. A stray name,
//! a directory marker (`0000/`) or a README under a level folder is not one.
//!
//! The look is one LIST of one key per layout (`<root>000`, which every level folder from
//! `0000` to `000f` starts with); when that key is an LTX file the layout holds a replica, and
//! when there is none it does not. Only when the key is a stray (`000-notes.txt` or `0000/` sorts
//! first) does the layout take a listing per level folder, as Go's probe does, stopping at the
//! first LTX file. Go reads a folder to its end; here a folder is read for `LOOK_PAGES` pages of a
//! thousand keys, and one fuller than that is undecided, an error. `./0000/`, which Go also
//! tries, is not a layout here: the URL type cannot name it (D181).
//!
//! Requests beyond Go's: released Go makes none and never looks, which is how it splits a replica
//! another version began under the other layout; Go's unreleased probe makes three one-key LISTs
//! (and the per-level scans) per client. This makes two, once per store, and in a bucket with a
//! stray at the front of a layout the same per-level scans for that layout: never more than Go in
//! the same scenario. It is the price of never writing into the wrong layout.

use std::sync::{Mutex, PoisonError};

use lsr_core::{CorruptCause, Level, PageLimit, StoreError, StoreOp, parse_file_name};

use super::{Inner, request_error};
use crate::classify::classify;
use crate::config::Prefix;
use crate::response::{ListPage, first_key, parse_list};
use crate::transport::Transport;

/// Pages of a level folder (a thousand keys each) a look reads before it gives up.
const LOOK_PAGES: usize = 4;

/// What reading a level folder found.
enum Folder {
    /// An LTX file.
    Holds,
    /// Every page read, none holds one.
    Empty,
    /// More pages than a look reads.
    Undecided,
}

/// What the store knows of where its keys start.
pub(crate) enum Root {
    /// A path was configured, or the bare bucket's layout has been settled.
    Settled(Prefix),
    /// The bare bucket, not yet looked at.
    Unsettled(Prefix),
}

impl Root {
    pub(crate) fn new(configured: Prefix) -> Self {
        if configured.is_bare() {
            Self::Unsettled(configured)
        } else {
            Self::Settled(configured)
        }
    }

    pub(crate) fn prefix(&self) -> &Prefix {
        match self {
            Self::Settled(prefix) | Self::Unsettled(prefix) => prefix,
        }
    }
}

impl<T: Transport> Inner<T> {
    /// Settles a bare bucket's layout before the first request is built; a no-op after.
    pub(crate) fn settle(&self, op: StoreOp) -> Result<(), StoreError> {
        let mut root = self.root.lock().unwrap_or_else(PoisonError::into_inner);
        if matches!(*root, Root::Unsettled(_)) {
            let found = self.find_root(op)?;
            self.signer.settle(found.clone());
            *root = Root::Settled(found);
        }
        Ok(())
    }

    /// The prefix keys are made under: settled by the request that came first.
    pub(crate) fn prefix(&self) -> Prefix {
        let root: &Mutex<Root> = &self.root;
        root.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .prefix()
            .clone()
    }

    fn find_root(&self, op: StoreOp) -> Result<Prefix, StoreError> {
        let slash = Prefix::default_root();
        let clean = Prefix::clean_root();
        match (
            self.holds_replica(op, &slash)?,
            self.holds_replica(op, &clean)?,
        ) {
            (true, true) => Err(StoreError::Corrupt {
                key: None,
                cause: CorruptCause::BothRoots,
            }),
            (false, true) => Ok(clean),
            (true, false) | (false, false) => Ok(slash),
        }
    }

    fn holds_replica(&self, op: StoreOp, root: &Prefix) -> Result<bool, StoreError> {
        let dir = root.dir();
        match self.first_key_under(op, &format!("{dir}000"))? {
            None => Ok(false),
            Some(key) if is_ltx_key(&key, &dir) => Ok(true),
            Some(_stray) => self.scan_levels(op, root),
        }
    }

    /// Go's per-level scan: the first level folder with an LTX file decides. Unlike Go, which
    /// reads a folder to its end, a folder is read for [`LOOK_PAGES`] pages; one fuller than
    /// that is undecided, which is an error and never "empty".
    fn scan_levels(&self, op: StoreOp, root: &Prefix) -> Result<bool, StoreError> {
        for level in Level::ALL {
            match self.read_folder(op, root, level)? {
                Folder::Holds => return Ok(true),
                Folder::Empty => {}
                Folder::Undecided => {
                    return Err(StoreError::Corrupt {
                        key: None,
                        cause: CorruptCause::UndecidedRoot,
                    });
                }
            }
        }
        Ok(false)
    }

    /// Reads one level folder's pages: `Empty` only when its last page said there is no more.
    fn read_folder(&self, op: StoreOp, root: &Prefix, level: Level) -> Result<Folder, StoreError> {
        let mut token: Option<String> = None;
        for _ in 0..LOOK_PAGES {
            let page = self.level_page(op, root, level, token.as_deref())?;
            if !page.files.is_empty() {
                return Ok(Folder::Holds);
            }
            match page.next_token {
                Some(next) => token = Some(next),
                None => return Ok(Folder::Empty),
            }
        }
        Ok(Folder::Undecided)
    }

    /// One page of a level folder under `root`, built without `settle`.
    fn level_page(
        &self,
        op: StoreOp,
        root: &Prefix,
        level: Level,
        token: Option<&str>,
    ) -> Result<ListPage, StoreError> {
        let now = self.now();
        let builder = self.signer.builder(op, now)?.with_prefix(root.clone());
        let request = match token {
            Some(token) => builder.list_continue(now, level, token, PageLimit::MAX),
            None => builder.list_page(now, level, None, PageLimit::MAX),
        }
        .map_err(|err| request_error(op, err))?;
        let response = self.send(op, request)?;
        classify(op, None, None, &response)?;
        parse_list(&response, root, level).map_err(|err| err.into_store(op, None))
    }

    /// One LIST of one key. It builds its request without `settle`, which is waiting on it.
    fn first_key_under(&self, op: StoreOp, prefix: &str) -> Result<Option<String>, StoreError> {
        let now = self.now();
        let builder = self.signer.builder(op, now)?;
        let request = builder
            .first_key(now, prefix)
            .map_err(|err| request_error(op, err))?;
        let response = self.send(op, request)?;
        classify(op, None, None, &response)?;
        first_key(&response).map_err(|err| err.into_store(op, None))
    }
}

/// Whether `key` is an LTX file in a level folder of the layout whose folders follow `dir`:
/// Go's `IsRootLTXKey`. The name is read by the parser that reads listed keys.
fn is_ltx_key(key: &str, dir: &str) -> bool {
    key.strip_prefix(dir)
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(level, file)| {
            Level::ALL
                .into_iter()
                .any(|known| format!("{:04x}", known.get()) == level)
                && parse_file_name(file).is_ok()
        })
}
