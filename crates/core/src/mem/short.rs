//! Test stores whose commits lie: one acknowledges one byte fewer than was
//! written (a short write a store took as whole), one publishes and then says
//! the bytes are not the ones sent (a digest that does not match).

use lsr_ltx::{Timestamp, TxidRange};

use super::MemStore;
use crate::layout::{CreatedAt, FileInfo, FileKey, Level};
use crate::store::{Listing, ObjectStore, PageLimit, ReadLen, StoreError, Upload, WriteMode};

/// A store whose commits report a size other than the one written.
#[derive(Debug)]
pub(crate) struct SizeLiar(pub(crate) MemStore);

pub(crate) struct LyingUpload(<MemStore as ObjectStore>::Upload);

impl ObjectStore for SizeLiar {
    type Upload = LyingUpload;

    /// Leaves no scratch.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        Ok(0)
    }

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.0.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.0.read(key, offset, len).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.0.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.0.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<LyingUpload, StoreError> {
        Ok(LyingUpload(
            self.0
                .begin_sized_upload(key, created_at, mode, len)
                .await?,
        ))
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.0.delete(keys).await
    }
}

impl Upload for LyingUpload {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.0.write(chunk).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let mut info = self.0.commit().await?;
        info.size = info.size.saturating_sub(1);
        Ok(info)
    }

    async fn abort(self) -> Result<(), StoreError> {
        self.0.abort().await
    }
}

/// A store whose commits publish the object and then report that it holds other
/// bytes than were sent: a digest that does not match. A create-only commit of a taken key is
/// answered the same way and writes nothing, since S3 checks the body before it looks at the key.
#[derive(Debug)]
pub(crate) struct DigestLiar(pub(crate) MemStore);

pub(crate) struct RejectedUpload(<MemStore as ObjectStore>::Upload);

impl ObjectStore for DigestLiar {
    type Upload = RejectedUpload;

    /// Leaves no scratch.
    async fn remove_scratch(&self) -> Result<u64, StoreError> {
        Ok(0)
    }

    async fn list(
        &self,
        level: Level,
        after: Option<TxidRange>,
        limit: PageLimit,
    ) -> Result<Listing, StoreError> {
        self.0.list(level, after, limit).await
    }

    async fn read(&self, key: &FileKey, offset: u64, len: ReadLen) -> Result<Vec<u8>, StoreError> {
        self.0.read(key, offset, len).await
    }

    async fn created_at(&self, file: &FileInfo) -> Result<CreatedAt, StoreError> {
        self.0.created_at(file).await
    }

    async fn read_with_created_at(
        &self,
        file: &FileInfo,
        len: ReadLen,
    ) -> Result<(Vec<u8>, CreatedAt), StoreError> {
        self.0.read_with_created_at(file, len).await
    }

    async fn begin_sized_upload(
        &self,
        key: &FileKey,
        created_at: Timestamp,
        mode: WriteMode,
        len: Option<u64>,
    ) -> Result<RejectedUpload, StoreError> {
        Ok(RejectedUpload(
            self.0
                .begin_sized_upload(key, created_at, mode, len)
                .await?,
        ))
    }

    async fn delete(&self, keys: &[FileKey]) -> Result<(), StoreError> {
        self.0.delete(keys).await
    }
}

impl Upload for RejectedUpload {
    async fn write(&mut self, chunk: &[u8]) -> Result<(), StoreError> {
        self.0.write(chunk).await
    }

    async fn commit(self) -> Result<FileInfo, StoreError> {
        let key = match self.0.commit().await {
            Ok(info) => info.key,
            Err(StoreError::AlreadyExists { key }) => key,
            Err(err) => return Err(err),
        };
        Err(StoreError::Corrupt {
            key: Some(key),
            cause: crate::store::CorruptCause::ChecksumMismatch { part: None },
        })
    }

    async fn abort(self) -> Result<(), StoreError> {
        self.0.abort().await
    }
}
