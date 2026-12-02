//! Where a bucket used whole keeps its replica.
//!
//! A replica with no path inside the bucket (`s3://bucket/`) has three layouts in the field
//! ([`RootLayout`]). Go releases write keys `/0000/<file>`, or `./0000/<file>` when the URL is
//! `s3://bucket` with no slash. Go after upstream 617a15e, unreleased, writes `0000/<file>` (the
//! clean root) and keeps a bucket's `/0000/` or `./0000/` keys when it finds them. A store that
//! wrote `/0000/` into a bucket whose replica is under another layout would split the history in
//! two with no error, so the first request looks (D376, D383):
//!
//! - a replica under `/0000/` only, or `0000/` only: that layout, read and written where it is;
//! - a replica under `./0000/`, or under more than one layout: [`StoreError::RootRefused`], which
//!   names the layouts, on every request until a person acts. The URL type drops a `.` segment
//!   (D181), so no object under `./0000/` can be requested; with more than one replica, no
//!   write can be known to extend the right one;
//! - a folder too full of unrelated objects to read: [`RootRefusal::Undecided`], never "empty";
//! - none: `/0000/`, as every Go release writes it;
//! - a layout the credentials may not list, or any other failed look: that error is the answer,
//!   whatever the other layouts hold, because the replica may be under the one that cannot be
//!   listed. Unreleased Go carries on past a refused layout when it finds a replica under another
//!   one, or when only one layout can be listed; this fails the request instead, so credentials
//!   that cover one layout only must be allowed to list all three. No refusal and no failed look
//!   is remembered; the next request looks again.
//!
//! One refused look is an answer: MinIO lists no prefix with a `.` segment (400
//! `XMinioInvalidResourceName`) and holds no key with one, so to the look at `./0000/` that exact
//! answer means no replica is there. Unreleased Go takes it for a failed probe and stops.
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
//! thousand keys, and one fuller than that is undecided, an error. The layout is named in the
//! query only, where a dot is sent as it is.
//!
//! Requests beyond released Go's: it makes none and never looks, which is how it splits a replica
//! another version began under another layout. Unreleased Go makes three one-key LISTs (and the
//! per-level scans) per client. This makes three, once per store, and in a bucket with a
//! stray at the front of a layout the same per-level scans for that layout: never more than
//! unreleased Go. It is the price of never starting a second replica beside the first.

use std::sync::{Mutex, PoisonError};

use lsr_core::{Level, PageLimit, RootLayout, RootRefusal, StoreError, StoreOp, parse_file_name};

use super::{Inner, request_error};
use crate::classify::{classify, refuses_dot_names};
use crate::config::Prefix;
use crate::response::{first_key, parse_list_lead};
use crate::transport::{HttpResponse, Transport};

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

    /// Three LISTs, where released Go makes none. They guard against its defect: it never looks,
    /// so it starts a second replica beside one kept under another layout (D383).
    fn find_root(&self, op: StoreOp) -> Result<Prefix, StoreError> {
        let slash = self.holds_replica(op, RootLayout::Slash)?;
        let clean = self.holds_replica(op, RootLayout::Clean)?;
        let dot = self.holds_replica(op, RootLayout::Dot)?;
        let why = match (slash, clean, dot) {
            (true | false, false, false) => return Ok(Prefix::default_root()),
            (false, true, false) => return Ok(Prefix::clean_root()),
            (false, false, true) => RootRefusal::Dot,
            (true, true, false) => RootRefusal::SlashAndClean,
            (true, false, true) => RootRefusal::SlashAndDot,
            (false, true, true) => RootRefusal::CleanAndDot,
            (true, true, true) => RootRefusal::All,
        };
        Err(StoreError::RootRefused { why })
    }

    fn holds_replica(&self, op: StoreOp, root: RootLayout) -> Result<bool, StoreError> {
        let dir = root.dir();
        match self.first_key_under(op, root)? {
            None => Ok(false),
            Some(key) if is_ltx_key(&key, dir) => Ok(true),
            Some(_stray) => self.scan_levels(op, root),
        }
    }

    /// Go's per-level scan: the first level folder with an LTX file decides. Unlike Go, which
    /// reads a folder to its end, a folder is read for [`LOOK_PAGES`] pages; one fuller than
    /// that is undecided, which is an error and never "empty".
    fn scan_levels(&self, op: StoreOp, root: RootLayout) -> Result<bool, StoreError> {
        for level in Level::ALL {
            match self.read_folder(op, root, level)? {
                Folder::Holds => return Ok(true),
                Folder::Empty => {}
                Folder::Undecided => {
                    return Err(StoreError::RootRefused {
                        why: RootRefusal::Undecided(root),
                    });
                }
            }
        }
        Ok(false)
    }

    /// Reads one level folder's pages: `Empty` only when its last page said there is no more.
    fn read_folder(
        &self,
        op: StoreOp,
        root: RootLayout,
        level: Level,
    ) -> Result<Folder, StoreError> {
        let lead = format!("{}{:04x}/", root.dir(), level.get());
        let mut token: Option<String> = None;
        for _ in 0..LOOK_PAGES {
            let response = self.look(op, &lead, token.as_deref(), PageLimit::MAX)?;
            classify(op, None, None, &response)?;
            let page =
                parse_list_lead(&response, &lead, level).map_err(|err| err.into_store(op, None))?;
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

    /// The first key in any level folder of `root`. A provider that takes no name with a `.`
    /// segment holds none under `./`; the same answer for another layout is an error.
    fn first_key_under(&self, op: StoreOp, root: RootLayout) -> Result<Option<String>, StoreError> {
        let lead = format!("{}000", root.dir());
        let response = self.look(op, &lead, None, PageLimit::ONE)?;
        if root == RootLayout::Dot && refuses_dot_names(&response) {
            return Ok(None);
        }
        classify(op, None, None, &response)?;
        first_key(&response).map_err(|err| err.into_store(op, None))
    }

    /// One LIST, its answer not yet judged, built without `settle`, which is waiting on it.
    fn look(
        &self,
        op: StoreOp,
        lead: &str,
        token: Option<&str>,
        limit: PageLimit,
    ) -> Result<HttpResponse, StoreError> {
        let now = self.now();
        let request = self
            .signer
            .builder(op, now)?
            .list_lead(now, lead, (None, token), limit)
            .map_err(|err| request_error(op, err))?;
        self.send(op, request)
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
