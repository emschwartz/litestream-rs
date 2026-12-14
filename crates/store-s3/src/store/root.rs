//! Where a bucket used whole keeps its replica.
//!
//! A replica with no path inside the bucket (`s3://bucket/`) has three layouts in the field
//! ([`RootLayout`]). Go before v0.5.19 writes `/0000/<file>`, or `./0000/<file>` when the URL is
//! `s3://bucket` with no slash. Go v0.5.19 and later (617a15e) writes `0000/<file>` (the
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
//! - none: `/0000/`, which every Go release reads;
//! - a layout the credentials may not list, or any other failed look: that error is the answer,
//!   whatever the other layouts hold, because the replica may be under the one that cannot be
//!   listed. Go v0.5.19 carries on past a refused layout when it finds a replica under another
//!   one, or when only one layout can be listed; this fails the request instead, so credentials
//!   that cover one layout only must be allowed to list all three. No failed look is remembered,
//!   and no refusal but the one below; the next request looks again.
//!
//! One refused look is an answer: MinIO lists no prefix with a `.` segment (400
//! `XMinioInvalidResourceName`) and holds no key with one, so to the look at `./0000/` that exact
//! answer means no replica is there. Go v0.5.19 takes it for a failed probe and stops.
//!
//! A replica is a key that is an LTX file in a level folder (`<root>0000/<file>.ltx`), as Go's
//! `IsRootLTXKey` reads it, with the name read by the parser that reads listed keys. A stray name,
//! a directory marker (`0000/`) or a README under a level folder is not one.
//!
//! The same answer in a bucket with no replica says the store cannot keep one under `/0000/`
//! either: MinIO saves `/0000/<file>` as `0000/<file>` and lists nothing under `/0000/`. That is
//! [`RootRefusal::DropsSlash`], before anything is written (D384). It alone is remembered: it is
//! about the server, not the bucket's files, and a listing of ten levels would look ten times.
//!
//! The look is one LIST of one key per layout (`<root>000`, which every level folder from
//! `0000` to `000f` starts with); when that key is an LTX file the layout holds a replica, and
//! when there is none it does not. Only when the key is a stray (`000-notes.txt` or `0000/` sorts
//! first) does the layout take a listing per level folder, as Go's probe does, stopping at the
//! first LTX file. Go reads a folder to its end; here a folder is read for `LOOK_PAGES` pages of a
//! thousand keys, and one fuller than that is undecided, an error. The layout is named in the
//! query only, where a dot is sent as it is.
//!
//! Requests beyond Go's before v0.5.19: it makes none and never looks, which is how it splits a replica
//! another version began under another layout. Go v0.5.19 makes three one-key LISTs (and the
//! per-level scans) per client. This makes three, once per store, and in a bucket with a
//! stray at the front of a layout the same per-level scans for that layout: never more than
//! Go v0.5.19. It is the price of never starting a second replica beside the first.

use std::sync::{Mutex, PoisonError};

use lsr_core::{Level, PageLimit, RootLayout, RootRefusal, StoreError, StoreOp, parse_file_name};

use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;

use super::Inner;
use crate::classify::refuses_dot_names;
use crate::config::Prefix;
use crate::list::{listed_key, page_of};
use crate::sdk::{Failure, judge};
use crate::transport::Transport;

const DROPS_SLASH: StoreError = StoreError::RootRefused {
    why: RootRefusal::DropsSlash,
};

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
    /// The bare bucket, empty, on a store that drops a leading slash: refused for good.
    DropsSlash(Prefix),
}

/// What a look at one layout found.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Held {
    Replica,
    Nothing,
    /// Nothing: the store takes no name with a `.` segment.
    NoDotNames,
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
            Self::Settled(prefix) | Self::Unsettled(prefix) | Self::DropsSlash(prefix) => prefix,
        }
    }
}

impl<T: Transport> Inner<T> {
    /// Settles a bare bucket's layout before the first request is built; a no-op after. One
    /// request looks at a time; the others wait for its answer.
    pub(crate) async fn settle(&self, op: StoreOp) -> Result<(), StoreError> {
        if self.settled()? {
            return Ok(());
        }
        let _looking = self.settling.lock().await;
        if self.settled()? {
            return Ok(());
        }
        let found = self.find_root(op).await;
        let mut root = self.root.lock().unwrap_or_else(PoisonError::into_inner);
        match found {
            Ok(found) => {
                *root = Root::Settled(found);
                Ok(())
            }
            Err(DROPS_SLASH) => {
                *root = Root::DropsSlash(Prefix::default_root());
                Err(DROPS_SLASH)
            }
            Err(err) => Err(err),
        }
    }

    /// Whether the layout is settled; the refusal that was remembered, if one was.
    fn settled(&self) -> Result<bool, StoreError> {
        match &*self.root.lock().unwrap_or_else(PoisonError::into_inner) {
            Root::Settled(_) => Ok(true),
            Root::DropsSlash(_) => Err(DROPS_SLASH),
            Root::Unsettled(_) => Ok(false),
        }
    }

    /// The prefix keys are made under: settled by the request that came first.
    pub(crate) fn prefix(&self) -> Prefix {
        let root: &Mutex<Root> = &self.root;
        root.lock()
            .unwrap_or_else(PoisonError::into_inner)
            .prefix()
            .clone()
    }

    /// Three LISTs, where Go before v0.5.19 makes none. They guard against its defect: it never looks,
    /// so it starts a second replica beside one kept under another layout (D383).
    async fn find_root(&self, op: StoreOp) -> Result<Prefix, StoreError> {
        let slash = self.look_under(op, RootLayout::Slash).await? == Held::Replica;
        let clean = self.look_under(op, RootLayout::Clean).await? == Held::Replica;
        let dot = self.look_under(op, RootLayout::Dot).await?;
        let why = match (slash, clean, dot == Held::Replica) {
            (false, false, false) if dot == Held::NoDotNames => return Err(DROPS_SLASH),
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

    /// Reads the first key in any level folder of `root`. A store that takes no name with a `.`
    /// segment holds none under `./`; the same answer for another layout is an error.
    async fn look_under(&self, op: StoreOp, root: RootLayout) -> Result<Held, StoreError> {
        let dir = root.dir();
        let out = match self
            .look(op, &format!("{dir}000"), None, PageLimit::ONE)
            .await
        {
            Ok(out) => out,
            Err(Failure::Answer(answer))
                if root == RootLayout::Dot && refuses_dot_names(&answer) =>
            {
                return Ok(Held::NoDotNames);
            }
            Err(failed) => return Err(judge(op, None, None, failed)),
        };
        let first = out
            .contents()
            .first()
            .map(|entry| listed_key(op, entry.key().unwrap_or_default()))
            .transpose()?;
        match first {
            None => Ok(Held::Nothing),
            Some(key) if is_ltx_key(&key, dir) => Ok(Held::Replica),
            Some(_stray) => self.scan_levels(op, root).await,
        }
    }

    /// Go's per-level scan: the first level folder with an LTX file decides. Unlike Go, which
    /// reads a folder to its end, a folder is read for [`LOOK_PAGES`] pages; one fuller than
    /// that is undecided, which is an error and never "empty".
    async fn scan_levels(&self, op: StoreOp, root: RootLayout) -> Result<Held, StoreError> {
        for level in Level::ALL {
            match self.read_folder(op, root, level).await? {
                Folder::Holds => return Ok(Held::Replica),
                Folder::Empty => {}
                Folder::Undecided => {
                    return Err(StoreError::RootRefused {
                        why: RootRefusal::Undecided(root),
                    });
                }
            }
        }
        Ok(Held::Nothing)
    }

    /// Reads one level folder's pages: `Empty` only when its last page said there is no more.
    async fn read_folder(
        &self,
        op: StoreOp,
        root: RootLayout,
        level: Level,
    ) -> Result<Folder, StoreError> {
        let lead = format!("{}{:04x}/", root.dir(), level.get());
        let mut token: Option<String> = None;
        for _ in 0..LOOK_PAGES {
            let out = self
                .look(op, &lead, token.as_deref(), PageLimit::MAX)
                .await
                .map_err(|failed| judge(op, None, None, failed))?;
            let page = page_of(op, &out, &lead, level)?;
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

    /// One LIST, its answer not yet judged, sent without `settle`, which is waiting on it.
    async fn look(
        &self,
        op: StoreOp,
        lead: &str,
        token: Option<&str>,
        limit: PageLimit,
    ) -> Result<ListObjectsV2Output, Failure> {
        self.signer.ready(op, self.now()).map_err(Failure::Store)?;
        self.list_objects(op, lead, (None, token), limit).await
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
