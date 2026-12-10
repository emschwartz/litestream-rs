//! A test store that returns one read of one object with a bit flipped: a read that came back
//! with other bytes than the store holds, once, while the stored bytes stay as written.

use std::sync::Mutex;

use lsr_ltx::{Timestamp, TxidRange};

use super::MemStore;
use crate::layout::{CreatedAt, FileInfo, FileKey, Level};
use crate::store::{Listing, ObjectStore, PageLimit, ReadLen, StoreError, WriteMode};

/// A store whose first read of `key` that covers object offset `at` returns that byte with
/// bit `bit` flipped.
#[derive(Debug, Default)]
pub(crate) struct FlipOnce {
    pub(crate) inner: MemStore,
    /// The object, offset and bit still to flip; taken by the read that flips it.
    pub(crate) flip: Mutex<Option<(FileKey, u64, u8)>>,
}

impl ObjectStore for FlipOnce {
    type Upload = <MemStore as ObjectStore>::Upload;

    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        self.inner.remove_scratch().await
    }

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.inner.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        let mut bytes = self.inner.read(key, offset, len).await?;
        let mut flip = self.flip.lock().unwrap();
        if let Some((wanted, at, bit)) = *flip
            && wanted == *key
            && let Some(byte) = at
                .checked_sub(offset)
                .and_then(|i| usize::try_from(i).ok())
                .and_then(|i| bytes.get_mut(i))
        {
            *byte ^= 1 << (bit % 8);
            *flip = None;
        }
        Ok(bytes)
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.inner.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.inner.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<Self::Upload, StoreError> {
        self.inner
            .begin_sized_upload(key, created_at, mode, len)
            .await
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.inner.delete(keys).await
    }
}
