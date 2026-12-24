//! Listing a level: LIST pages only, never a HEAD (a HEAD per file would cost one request per
//! file). Several levels can be listed at once ([`Inner::list_many`]): each round sends the next
//! page of every listing still going as one batch.
//!
//! The cursor is sent as `start-after`, later pages as `continuation-token`.
//! Pages are gathered until `limit` files and one more key, which proves the
//! listing goes on, are in hand; the paging rules then belong to
//! [`build_listing`](lsr_core::build_listing), which this module feeds.
//!
//! Order. A page's keys may come in any order: Cloudflare R2 lists a name after the longer
//! names that extend it (`X.ltx.tmp`, `X.ltx`, `X`), and Go does not look at order at all. An
//! LTX file name has a fixed width and never extends another, so files list ascending on every
//! provider; the store sorts each page's files anyway, and requires each page's files to lie
//! above every file of the pages before it. A stray name is counted on the page whose last
//! file the provider listed it before, by where it was listed, so the next listing (which
//! starts after that file, in the provider's own order) finds the ones left. Every fault is
//! still an error: a page that does not parse, a truncated page without a token, keys outside
//! the prefix, a key listed twice, a file at or before one already passed or at or before the
//! cursor (a provider that ignored `start-after`), a repeated token,
//! or an entry with no readable `LastModified`. Never a shorter listing.
//!
//! A listed file carries its `LastModified`, which is not a created-at time. The stored
//! created-at time comes from [`Inner::created_at`](crate::store), one HEAD for the file a
//! reader's decision turns on, and the HEAD's rules (size check, fallback,
//! `BadCreatedAt`) live there with it.

use futures_util::FutureExt as _;
use std::collections::{BTreeMap, BTreeSet, VecDeque};

use aws_sdk_s3::operation::list_objects_v2::ListObjectsV2Output;
use aws_sdk_s3::types::EncodingType;
use futures_util::StreamExt as _;
use lsr_core::{
    BatchKind, FileInfo, FileKey, Level, ListAt, ListedTime, Listing, PageLimit, StoreError,
    StoreOp, build_listing, is_scratch_name, parse_file_name,
};
use lsr_ltx::{Timestamp, TxidRange};
use percent_encoding::percent_decode_str;

use crate::classify::invalid_data;
use crate::request::{level_prefix, start_after};
use crate::sdk::{Failure, failure, judge};
use crate::store::Inner;
use crate::transport::Transport;

const OP: StoreOp = StoreOp::List;

/// One listing's state.
struct Run<'a, T> {
    inner: &'a Inner<T>,
    level: Level,
    cursor: Option<TxidRange>,
    want: usize,
    page_size: PageLimit,
    pending: VecDeque<ListedFile>,
    /// Each unrecognized name with how many files the provider listed before it, over the
    /// whole listing. A name seen twice is refused, so each counts once.
    unrecognized: BTreeMap<String, usize>,
    files_seen: usize,
    /// The key every file of the next page must lie above: the cursor until a page is taken,
    /// then the last file of the pages so far. Seeding it from the cursor holds the first page
    /// to `start-after`, so a provider that ignores it is refused instead of listed short.
    last_file: Option<FileKey>,
    paging: Paging,
}

/// Where the listing stands: no page asked yet, one more page behind a token, or the last
/// page taken.
enum Paging {
    Start,
    Next(String),
    Done,
}

impl<'a, T: Transport> Run<'a, T> {
    fn new(inner: &'a Inner<T>, level: Level, after: Option<TxidRange>, want: usize) -> Self {
        // One key more than the page proves a next page; a bigger LIST only costs bytes.
        let page_size = u16::try_from(want.saturating_add(1))
            .ok()
            .and_then(PageLimit::new)
            .unwrap_or(PageLimit::MAX);
        Self {
            inner,
            level,
            cursor: after,
            want,
            page_size,
            pending: VecDeque::new(),
            unrecognized: BTreeMap::new(),
            files_seen: 0,
            last_file: after.map(|cursor| FileKey::new(level, cursor)),
            paging: Paging::Start,
        }
    }

    /// Whether the listing goes on and fewer than `want` files plus one are in hand.
    fn needs_page(&self) -> bool {
        !matches!(self.paging, Paging::Done) && self.pending.len() <= self.want
    }

    /// The next page of this listing: from the cursor (`start-after`), or from the previous
    /// page's token, which already holds the position.
    async fn page(&self) -> Result<ListObjectsV2Output, StoreError> {
        self.inner.ready(OP).await?;
        let prefix = self.inner.prefix();
        let lead = level_prefix(&prefix, self.level);
        let at = match &self.paging {
            Paging::Next(token) => (None, Some(token.as_str())),
            Paging::Start | Paging::Done => (
                self.cursor
                    .map(|cursor| start_after(&prefix, self.level, cursor)),
                None,
            ),
        };
        self.inner
            .list_objects(OP, &lead, at, self.page_size)
            .await
            .map_err(|failed| judge(OP, None, None, failed))
    }

    fn accept(&mut self, out: &ListObjectsV2Output) -> Result<(), StoreError> {
        let lead = level_prefix(&self.inner.prefix(), self.level);
        let page = page_of(OP, out, &lead, self.level)?;
        // The files of one level have fixed-width names, so they list ascending on every
        // provider and a page that starts at or before a file already passed (or, for the first
        // page, at or before the cursor sent as `start-after`) has gone back, repeated, or
        // ignored the seek: the pages cannot be trusted whole. Other names may come in any order.
        let first = page.files.first().map(|file| file.key);
        if first
            .zip(self.last_file)
            .is_some_and(|(first, last)| first <= last)
        {
            return Err(invalid_data(OP));
        }
        if matches!((&self.paging, &page.next_token), (Paging::Next(was), Some(next)) if was == next)
        {
            return Err(invalid_data(OP));
        }
        self.paging = page.next_token.map_or(Paging::Done, Paging::Next);
        for stray in page.unrecognized {
            let at = self.files_seen.saturating_add(stray.files_before);
            if self.unrecognized.insert(stray.name, at).is_some() {
                return Err(invalid_data(OP));
            }
        }
        self.files_seen = self.files_seen.saturating_add(page.files.len());
        self.last_file = page.files.last().map(|file| file.key).or(self.last_file);
        self.pending.extend(page.files);
        Ok(())
    }

    fn finish(self, after: Option<TxidRange>, limit: PageLimit) -> Listing {
        let files: Vec<FileInfo> = self
            .pending
            .into_iter()
            .take(self.want.saturating_add(1))
            .map(|listed| FileInfo {
                key: listed.key,
                size: listed.size,
                listed: ListedTime::LastModified(listed.last_modified),
            })
            .collect();
        // A name belongs to this page when the provider listed it before the page's last file
        // (or the listing ended); one listed after it is found by the listing that starts after
        // that file. Counting by where the provider listed a name, never by comparing bytes, is
        // what keeps a stray that R2 lists late from falling between two pages.
        let more = files.len() > self.want;
        let skipped = self
            .unrecognized
            .values()
            .filter(|&&listed_after| !more || listed_after < self.want)
            .count();
        Listing {
            skipped,
            ..build_listing(files, &[], after, limit)
        }
    }
}

impl<T: Transport> Inner<T> {
    pub(crate) async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        let start = self.now();
        let mut run = Run::new(self, level, after, limit.get());
        while run.needs_page() {
            self.within_budget(OP, start)?;
            let out = run.page().await?;
            run.accept(&out)?;
        }
        Ok(run.finish(after, limit))
    }

    /// Several listings at once, each page judged exactly as [`Self::list`] judges it. A
    /// failed listing stops; the rest go on.
    pub(crate) async fn list_many(
        &self,
        pages: &[ListAt],
        limit: PageLimit,
    ) -> Vec<Result<Listing, StoreError>> {
        let start = self.now();
        let mut runs: Vec<Result<Run<'_, T>, StoreError>> = pages
            .iter()
            .map(|at| Ok(Run::new(self, at.level, at.after, limit.get())))
            .collect();
        while self.list_round(&mut runs, start).await {}
        runs.into_iter()
            .zip(pages)
            .map(|(run, at)| run.map(|run| run.finish(at.after, limit)))
            .collect()
    }

    /// One batch round; returns whether any page was asked for.
    async fn list_round(
        &self,
        runs: &mut [Result<Run<'_, T>, StoreError>],
        start: Timestamp,
    ) -> bool {
        let active: Vec<usize> = (0..runs.len())
            .filter(|&at| matches!(runs.get(at), Some(Ok(run)) if run.needs_page()))
            .collect();
        if active.is_empty() {
            return false;
        }
        let budget = self.within_budget(OP, start);
        let pages: Vec<(usize, Result<ListObjectsV2Output, StoreError>)> =
            futures_util::stream::iter(active)
                .map(|at| {
                    let budget = budget.clone();
                    let run = runs.get(at);
                    async move {
                        let page = match (budget, run) {
                            (Err(err), _) => Err(err),
                            (Ok(()), Some(Ok(run))) => run.page().await,
                            (Ok(()), Some(Err(_)) | None) => Err(invalid_data(OP)),
                        };
                        (at, page)
                    }
                })
                .buffered(self.width(BatchKind::Lists).get())
                .collect()
                .await;
        for (at, page) in pages {
            let Some(slot) = runs.get_mut(at) else {
                continue;
            };
            let outcome = match (page, slot.as_mut()) {
                (Ok(out), Ok(run)) => run.accept(&out),
                (Err(err), _) => Err(err),
                (Ok(_), Err(err)) => Err(err.clone()),
            };
            if let Err(err) = outcome {
                *slot = Err(err);
            }
        }
        true
    }

    /// One ListObjectsV2 page of the keys that start with `lead`, a full key prefix, after
    /// `after` or from `token` when given, keys url-encoded. Not `ready`: the look at a bare
    /// bucket's layouts (`store/root.rs`) lists before the layout is settled.
    pub(crate) async fn list_objects(
        &self,
        op: StoreOp,
        lead: &str,
        (after, token): (Option<String>, Option<&str>),
        limit: PageLimit,
    ) -> Result<ListObjectsV2Output, Failure> {
        self.s3()
            .list_objects_v2()
            .bucket(self.bucket())
            .prefix(lead)
            .encoding_type(EncodingType::Url)
            .max_keys(i32::try_from(limit.get()).unwrap_or(i32::MAX))
            .set_start_after(after)
            .set_continuation_token(token.map(str::to_owned))
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err))
    }
}

/// One LTX file in a listing.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub struct ListedFile {
    /// The file's key.
    pub key: FileKey,
    /// Its size from the listing.
    pub size: u64,
    /// `LastModified`: what a listing lists for a file. It is never a created-at time.
    pub last_modified: Timestamp,
}

/// A name under a level that is not an LTX key, and where the provider listed it.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct Unrecognized {
    /// The name, without the level's prefix.
    pub name: String,
    /// How many of the page's files the provider listed before it. A provider that lists a
    /// name ahead of the names it extends (R2) puts such a stray after those files, and the
    /// next listing, which starts after a file, finds it there.
    pub files_before: usize,
}

/// One page of a level, split into LTX files and unrecognized names.
#[derive(Clone, PartialEq, Eq, Debug)]
pub struct ListPage {
    /// LTX files, ascending whatever order the provider listed them in.
    pub files: Vec<ListedFile>,
    /// Names under the level that are not LTX keys (scratch names excluded), in the order
    /// listed.
    pub unrecognized: Vec<Unrecognized>,
    /// The token for the next page when the listing is truncated.
    pub next_token: Option<String>,
}

/// A listed key as stored: the listing asked for url-encoded keys, which S3 form-encodes (a
/// space is `+`, a plus `%2B`).
pub(crate) fn listed_key(op: StoreOp, encoded: &str) -> Result<String, StoreError> {
    percent_decode_str(&encoded.replace('+', " "))
        .decode_utf8()
        .map(std::borrow::Cow::into_owned)
        .map_err(|_bad| invalid_data(op))
}

/// Reads a ListObjectsV2 page of the keys under `lead`, the folder of `level`. The keys may
/// come in any order (R2 lists a name after the longer names that extend it): the files are
/// returned ascending, and each unrecognized name says how many files the provider listed
/// before it.
///
/// # Errors
/// `Transient` `InvalidData` for a truncated page without a token, a key outside `lead`, a
/// key listed twice, or a file with no size or no `LastModified`.
pub(crate) fn page_of(
    op: StoreOp,
    out: &ListObjectsV2Output,
    lead: &str,
    level: Level,
) -> Result<ListPage, StoreError> {
    // Only a truncated page goes on, as for Go's paginator: a token beside `IsTruncated` false,
    // even an empty one, asks for nothing.
    let next_token = match out.is_truncated() {
        Some(true) => Some(
            out.next_continuation_token()
                .ok_or_else(|| invalid_data(op))?
                .to_owned(),
        ),
        Some(false) | None => None,
    };
    let mut page = ListPage {
        files: Vec::new(),
        unrecognized: Vec::new(),
        next_token,
    };
    let mut seen = BTreeSet::new();
    for entry in out.contents() {
        let key = listed_key(op, entry.key().unwrap_or_default())?;
        let name = key.strip_prefix(lead).ok_or_else(|| invalid_data(op))?;
        if !seen.insert(name.to_owned()) {
            return Err(invalid_data(op));
        }
        if is_scratch_name(name) {
            continue;
        }
        match parse_file_name(name) {
            Ok(range) => page.files.push(ListedFile {
                key: FileKey::new(level, range),
                size: entry
                    .size()
                    .and_then(|size| u64::try_from(size).ok())
                    .ok_or_else(|| invalid_data(op))?,
                last_modified: entry
                    .last_modified()
                    .and_then(|at| at.to_millis().ok())
                    .map(Timestamp::from_unix_millis)
                    .ok_or_else(|| invalid_data(op))?,
            }),
            Err(_unrecognized) => page.unrecognized.push(Unrecognized {
                name: name.to_owned(),
                files_before: page.files.len(),
            }),
        }
    }
    // Fixed-width names never extend one another, so a provider that reorders only names that
    // extend others lists the files ascending already; sorting costs nothing there and makes
    // the page correct for one that does not.
    page.files.sort_by_key(|file| file.key);
    Ok(page)
}
