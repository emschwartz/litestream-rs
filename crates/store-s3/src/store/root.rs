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
//! - neither: `/0000/`, as every Go release writes it;
//! - a layout the credentials may not list (`Denied::Permission`, not a bad signature) is
//!   left out, as Go leaves it out: the other, when it can be listed, wins; with neither
//!   listable the denial is the answer. A failed look is not remembered; the next request looks again.
//!
//! The look is one LIST of one key per layout (`<root>000`, which every level directory from
//! `0000` to `000f` starts with). Only when that key is not inside a level directory (a stray name
//! such as `000-notes.txt` sorts first) does a layout take one LIST per level, as Go's probe does.
//! `./0000/`, which Go also tries, is not a layout here: the URL type cannot name it (D181).
//!
//! Requests beyond Go's: released Go makes none and never looks, which is how it splits a replica
//! another version began under the other layout; Go's unreleased probe makes three one-key LISTs
//! (and the per-level scans) per client. This makes two, once per store: the price of never
//! writing into the wrong layout. Each costs one LIST request with a one-key reply.

use std::sync::{Mutex, PoisonError};

use lsr_core::{CorruptCause, Denied, Level, StoreError, StoreOp};

use super::{Inner, request_error};
use crate::classify::classify;
use crate::config::Prefix;
use crate::request::level_prefix;
use crate::response::first_key;
use crate::transport::Transport;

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

/// What looking at one layout found.
enum Look {
    Empty,
    Replica,
    /// The credentials may not list it.
    Unlisted(StoreError),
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
        match (self.look(op, &slash)?, self.look(op, &clean)?) {
            (Look::Replica, Look::Replica) => Err(StoreError::Corrupt {
                key: None,
                cause: CorruptCause::BothRoots,
            }),
            (Look::Replica | Look::Empty, Look::Empty | Look::Unlisted(_)) => Ok(slash),
            (Look::Empty | Look::Unlisted(_), Look::Replica) | (Look::Unlisted(_), Look::Empty) => {
                Ok(clean)
            }
            (Look::Unlisted(denied), Look::Unlisted(_)) => Err(denied),
        }
    }

    fn look(&self, op: StoreOp, root: &Prefix) -> Result<Look, StoreError> {
        match self.holds_replica(op, root) {
            Ok(true) => Ok(Look::Replica),
            Ok(false) => Ok(Look::Empty),
            Err(
                denied @ StoreError::Denied {
                    why: Denied::Permission,
                    ..
                },
            ) => Ok(Look::Unlisted(denied)),
            Err(other) => Err(other),
        }
    }

    fn holds_replica(&self, op: StoreOp, root: &Prefix) -> Result<bool, StoreError> {
        let dir = root.dir();
        match self.first_key_under(op, &format!("{dir}000"))? {
            None => Ok(false),
            Some(key) if in_level_directory(&key, &dir) => Ok(true),
            Some(_stray) => {
                for level in Level::ALL {
                    if self
                        .first_key_under(op, &level_prefix(root, level))?
                        .is_some()
                    {
                        return Ok(true);
                    }
                }
                Ok(false)
            }
        }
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

/// Whether `key` is inside a level directory (`<dir>0000/` to `<dir>0009/`).
fn in_level_directory(key: &str, dir: &str) -> bool {
    key.strip_prefix(dir)
        .and_then(|rest| rest.split_once('/'))
        .is_some_and(|(level, _file)| {
            Level::ALL
                .into_iter()
                .any(|known| format!("{:04x}", known.get()) == level)
        })
}
