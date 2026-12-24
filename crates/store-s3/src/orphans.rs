//! The bounded list of multipart uploads that were started and never finished.
//!
//! Dropping an upload does no I/O (the store contract), so a dropped or failed
//! multipart upload's id lands here and is aborted later: at the start of the
//! next `begin_upload`, or by `S3Store::abort_orphans`; a killed process's are found at the
//! next boot by listing the bucket's open uploads (`remove_scratch`). The list holds at most 64
//! ids; a 65th pushes the oldest off, and the bucket's `AbortIncompleteMultipartUpload` rule is
//! the backstop for what falls off. An id whose abort fails for a reason that may pass goes back,
//! so an outage costs one request per attempt and never grows the list. A refused one is
//! forgotten: under a bucket policy with no `s3:AbortMultipartUpload` it would be asked again
//! before every upload (`docs/s3-permissions.md`).

use futures_util::FutureExt as _;
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard, PoisonError};

use lsr_core::{
    Class, FileKey, Level, StoreError, StoreOp, classify as retry_class, parse_file_name,
};

use crate::classify::{S3Code, invalid_data};
use crate::config::{Prefix, Provider};
use crate::request::{UploadId, object_key};
use crate::sdk::{Failure, failure, judge};
use crate::store::Inner;
use crate::transport::Transport;

/// The most ids kept; the oldest is forgotten past this.
pub(crate) const MAX_ORPHANS: usize = 64;

/// The most ListMultipartUploads pages (1000 uploads each) one boot's sweep reads.
pub(crate) const SWEEP_PAGES: usize = 4;

/// Uploads to abort, oldest first.
#[derive(Default)]
pub(crate) struct Orphans(Mutex<VecDeque<(FileKey, UploadId)>>);

impl Orphans {
    fn list(&self) -> MutexGuard<'_, VecDeque<(FileKey, UploadId)>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    pub(crate) fn push(&self, key: FileKey, id: UploadId) {
        let mut list = self.list();
        list.push_back((key, id));
        while list.len() > MAX_ORPHANS {
            list.pop_front();
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.list().len()
    }

    pub(crate) fn take(&self) -> VecDeque<(FileKey, UploadId)> {
        std::mem::take(&mut *self.list())
    }

    /// Puts unaborted ids back ahead of any that arrived meanwhile.
    fn restore(&self, rest: VecDeque<(FileKey, UploadId)>) {
        let mut list = self.list();
        for item in rest.into_iter().rev() {
            list.push_front(item);
        }
        while list.len() > MAX_ORPHANS {
            list.pop_front();
        }
    }
}

impl<T: Transport> Inner<T> {
    /// One AbortMultipartUpload. An upload that is already gone is aborted.
    pub(crate) async fn abort_upload(
        &self,
        key: &FileKey,
        id: &UploadId,
    ) -> Result<(), StoreError> {
        let op = StoreOp::Upload;
        self.ready(op).await?;
        let aborted = self
            .s3()
            .abort_multipart_upload()
            .bucket(self.bucket())
            .key(self.object(key))
            .upload_id(id.as_str())
            .send()
            .boxed()
            .await
            .map_err(|err| failure(op, err));
        match aborted {
            Ok(_) => Ok(()),
            Err(Failure::Answer(answer))
                if answer.status() == 404
                    && S3Code::from_body(answer.body()) == Some(S3Code::NoSuchUpload) =>
            {
                Ok(())
            }
            Err(failed) => Err(judge(op, Some(key), None, failed)),
        }
    }

    /// One page of ListMultipartUploads under this store's prefix (`<prefix>/`), after
    /// `markers` (`key-marker`, `upload-id-marker`) when given. MinIO answers a prefix that is
    /// not a whole object key with no uploads, so it is asked for the bucket's uploads and the
    /// store keeps its own.
    async fn list_uploads(
        &self,
        op: StoreOp,
        markers: Option<&(String, String)>,
    ) -> Result<UploadPage, StoreError> {
        self.ready(op).await?;
        let prefix = self.prefix();
        let lead = (self.provider() != Provider::Minio).then(|| prefix.dir());
        let out = self
            .s3()
            .list_multipart_uploads()
            .bucket(self.bucket())
            .set_prefix(lead)
            .set_key_marker(markers.map(|(key, _)| key.clone()))
            .set_upload_id_marker(markers.map(|(_, id)| id.clone()))
            .send()
            .boxed()
            .await
            .map_err(|err| judge(op, None, None, failure(op, err)))?;
        let mut page = UploadPage::default();
        for upload in out.uploads() {
            let (Some(key), Some(id)) = (upload.key(), upload.upload_id()) else {
                return Err(invalid_data(op));
            };
            if let Some(file) = own_key(&prefix, key) {
                page.ours.push((file, UploadId::new(id.to_owned())));
            }
        }
        if out.is_truncated() == Some(true) {
            let (Some(key), Some(id)) = (out.next_key_marker(), out.next_upload_id_marker()) else {
                return Err(invalid_data(op));
            };
            page.next = Some((key.to_owned(), id.to_owned()));
        }
        Ok(page)
    }

    /// Aborts the multipart uploads of this store's own keys that a killed process left open,
    /// and the ones this process dropped; returns how many. The ids a process keeps die with
    /// it, so at boot the bucket's listing is the only record: every upload open under the
    /// prefix whose key is one of this store's object keys is ours. Only the replicating
    /// engine uploads there, and a second engine on one replica is already a stop condition;
    /// if one runs anyway, its upload's Complete finds no upload and fails, and is retried.
    /// At most [`SWEEP_PAGES`] listing pages per call bound a boot's work; the rest go at the
    /// next. The caller holds no upload of this store: the sweep waits for every part this
    /// process started to end before it lists, and would wait for ever on a part whose upload
    /// is alive and never collected.
    ///
    /// The listing (one `GET ?uploads` per boot, and an abort per upload it finds) is a
    /// request Go does not make. Go hands multipart uploads to the SDK's uploader
    /// (`s3/replica_client.go:513`, `manager.NewUploader`), which aborts only an upload that
    /// fails inside the process, and nothing in Go lists open uploads, so the parts of an
    /// upload a killed process left stay billed until a bucket lifecycle rule removes them.
    pub(crate) async fn remove_scratch(&self) -> Result<u64, StoreError> {
        let op = StoreOp::Upload;
        // An engine rebuilt over this store may have dropped an upload a moment ago: its
        // parts end first, so no upload listed below has a part of this process on the wire.
        self.parts_ended().await;
        let start = self.now();
        let dropped = self.abort_orphans().await?;
        let mut removed = u64::try_from(dropped).unwrap_or(u64::MAX);
        let mut markers: Option<(String, String)> = None;
        for _ in 0..SWEEP_PAGES {
            self.within_budget(op, start)?;
            let page = self.list_uploads(op, markers.as_ref()).await?;
            for (key, id) in &page.ours {
                self.within_budget(op, start)?;
                self.abort_upload(key, id).await?;
                removed = removed.saturating_add(1);
            }
            match page.next {
                Some(next) if Some(&next) != markers.as_ref() => markers = Some(next),
                Some(_) | None => break,
            }
        }
        Ok(removed)
    }

    /// Aborts every listed upload, oldest first, and returns how many are settled.
    /// The first failure stops the pass and keeps the rest listed, and that id with them when
    /// a later try may succeed.
    pub(crate) async fn abort_orphans(&self) -> Result<usize, StoreError> {
        let start = self.now();
        let mut queue = self.orphans.take();
        let mut settled = 0_usize;
        while let Some((key, id)) = queue.pop_front() {
            let outcome = match self.within_budget(StoreOp::Upload, start) {
                Ok(()) => self.abort_upload(&key, &id).await,
                Err(err) => Err(err),
            };
            if let Err(err) = outcome {
                match retry_class(&err) {
                    Class::Retry | Class::RetryAfter(_) => queue.push_front((key, id)),
                    Class::Missing | Class::Permanent => {}
                }
                self.orphans.restore(queue);
                return Err(err);
            }
            settled = settled.saturating_add(1);
        }
        Ok(settled)
    }
}
/// One page of ListMultipartUploads: the uploads this store began (a full key that is
/// `<prefix>/<level>/<file name>` for a level and a file name it parses), and where the
/// next page starts when the listing is truncated.
#[derive(Debug, Default, PartialEq, Eq)]
struct UploadPage {
    /// The uploads whose key is one of this store's object keys.
    ours: Vec<(FileKey, UploadId)>,
    /// `key-marker` and `upload-id-marker` for the next page.
    next: Option<(String, String)>,
}

/// The file key a full object key names, when it is exactly what [`object_key`] gives; a key
/// that is not one of this store's (another prefix, a stray name) is not its upload.
fn own_key(prefix: &Prefix, key: &str) -> Option<FileKey> {
    let rest = key.strip_prefix(prefix.dir().as_str())?;
    let (level, name) = rest.split_once('/')?;
    let level = Level::ALL
        .into_iter()
        .find(|l| format!("{:04x}", l.get()) == level)?;
    let file = FileKey::new(level, parse_file_name(name).ok()?);
    (object_key(prefix, &file) == key).then_some(file)
}
#[cfg(test)]
mod tests {
    use lsr_core::Level;
    use lsr_ltx::{Txid, TxidRange};

    use super::*;

    fn key(n: u64) -> FileKey {
        let id = Txid::new(n).unwrap();
        FileKey::new(Level::ZERO, TxidRange::new(id, id).unwrap())
    }

    #[test]
    fn the_list_keeps_the_newest_64() {
        let orphans = Orphans::default();
        for n in 1..=65 {
            orphans.push(key(n), UploadId::new(format!("id{n}")));
        }
        assert_eq!(orphans.len(), MAX_ORPHANS);
        let kept = orphans.take();
        assert_eq!(kept.front().map(|(k, _)| *k), Some(key(2)));
        assert_eq!(kept.back().map(|(k, _)| *k), Some(key(65)));
    }

    #[test]
    fn restored_ids_go_ahead_of_newer_ones_and_stay_bounded() {
        let orphans = Orphans::default();
        orphans.push(key(1), UploadId::new("a".to_owned()));
        let taken = orphans.take();
        orphans.push(key(2), UploadId::new("b".to_owned()));
        orphans.restore(taken);
        let order: Vec<FileKey> = orphans.take().iter().map(|(k, _)| *k).collect();
        assert_eq!(order, [key(1), key(2)]);
    }
}
