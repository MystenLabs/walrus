// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! Keeping track of the status of blob IDs and on-chain `Blob` objects.

mod blob_info_v1;
mod blob_info_v2;
mod per_object_pooled_blob_info;
mod perm_blob_info;
mod storage_pool_info;

use std::{
    collections::{BTreeMap, HashMap, HashSet},
    fmt::Debug,
    num::NonZeroUsize,
    ops::Bound::{self, Unbounded},
    sync::{Arc, Mutex, MutexGuard, TryLockError},
};

use anyhow::Context as _;
use enum_dispatch::enum_dispatch;
use rocksdb::{MergeOperands, Options, Transaction};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sui_types::{base_types::ObjectID, event::EventID};
use tokio::time::Instant;
use tracing::Level;
use typed_store::{
    Map,
    TypedStoreError,
    rocks::{DBBatch, DBMap, ReadWriteOptions, RocksDB},
};
use walrus_core::{BlobId, EncodingType, Epoch};
use walrus_storage_node_client::api::BlobStatus;
use walrus_sui::types::{
    BlobCertified,
    BlobDeleted,
    BlobEvent,
    BlobRegistered,
    InvalidBlobId,
    PooledBlobCertified,
    PooledBlobDeleted,
    PooledBlobRegistered,
    StoragePoolEvent,
};
use walrus_utils::metrics::Registry;

#[cfg(test)]
pub(crate) use self::blob_info_v1::ValidBlobInfoV1;
pub(crate) use self::{
    blob_info_v1::BlobInfoV1,
    blob_info_v2::BlobInfoV2,
    per_object_blob_info::{PerObjectBlobInfo, PerObjectBlobInfoApi},
    per_object_pooled_blob_info::PerObjectPooledBlobInfo,
    perm_blob_info::PermanentBlobInfo,
    storage_pool_info::StoragePoolInfo,
};
use self::{
    per_object_blob_info::PerObjectBlobInfoMergeOperand,
    per_object_pooled_blob_info::PerObjectPooledBlobInfoMergeOperand,
    storage_pool_info::StoragePoolInfoMergeOperand,
};
use super::{
    DatabaseTableOptionsFactory,
    blob_info_snapshot::{
        self,
        InvalidBlobInfo,
        InvalidBlobInfoV1,
        SnapshotError,
        SnapshotFormat,
        SnapshotHeader,
        SnapshotStats,
    },
    constants,
    metrics::BlobUpdateLockMetrics,
};
use crate::{
    node::metrics::NodeMetricSet,
    utils::{self, process_items_in_batches},
};

pub type BlobInfoIterator<'a> = BlobInfoIter<
    BlobId,
    BlobInfo,
    dyn Iterator<Item = Result<(BlobId, BlobInfo), TypedStoreError>> + Send + 'a,
>;

pub type PerObjectBlobInfoIterator<'a> = BlobInfoIter<
    ObjectID,
    PerObjectBlobInfo,
    dyn Iterator<Item = Result<(ObjectID, PerObjectBlobInfo), TypedStoreError>> + Send + 'a,
>;

pub type PerObjectPooledBlobInfoIterator<'a> = BlobInfoIter<
    ObjectID,
    PerObjectPooledBlobInfo,
    dyn Iterator<Item = Result<(ObjectID, PerObjectPooledBlobInfo), TypedStoreError>> + Send + 'a,
>;

#[derive(Debug, Clone)]
pub(super) struct BlobInfoTable {
    aggregate_blob_info: DBMap<BlobId, BlobInfo>,
    per_object_blob_info: DBMap<ObjectID, PerObjectBlobInfo>,
    per_object_pooled_blob_info: DBMap<ObjectID, PerObjectPooledBlobInfo>,
    storage_pool_info: DBMap<ObjectID, StoragePoolInfo>,
    latest_handled_event_index: Arc<Mutex<DBMap<(), u64>>>,
    blob_update_locks: Arc<[Mutex<()>]>,
    blob_update_lock_metrics: BlobUpdateLockMetrics,
}

/// Returns the options for the aggregate blob info column family.
pub(crate) fn blob_info_cf_options(db_table_opts_factory: &DatabaseTableOptionsFactory) -> Options {
    let mut options = db_table_opts_factory.blob_info();
    options.set_merge_operator("merge blob info", merge_mergeable::<BlobInfo>, |_, _, _| {
        None
    });
    options
}

/// Returns the options for the per object blob info column family.
pub(crate) fn per_object_blob_info_cf_options(
    db_table_opts_factory: &DatabaseTableOptionsFactory,
) -> Options {
    let mut options = db_table_opts_factory.per_object_blob_info();
    options.set_merge_operator(
        "merge per object blob info",
        merge_mergeable::<PerObjectBlobInfo>,
        |_, _, _| None,
    );
    options
}

/// Returns the options for the per object pooled blob info column family.
pub(crate) fn per_object_pooled_blob_info_cf_options(
    db_table_opts_factory: &DatabaseTableOptionsFactory,
) -> Options {
    let mut options = db_table_opts_factory.per_object_pooled_blob_info();
    options.set_merge_operator(
        "merge per object pooled blob info",
        merge_mergeable::<PerObjectPooledBlobInfo>,
        |_, _, _| None,
    );
    options
}

/// Returns the options for the storage pool info column family.
pub(crate) fn storage_pool_info_cf_options(
    db_table_opts_factory: &DatabaseTableOptionsFactory,
) -> Options {
    let mut options = db_table_opts_factory.storage_pool_info();
    options.set_merge_operator(
        "merge storage pool info",
        merge_mergeable::<StoragePoolInfo>,
        |_, _, _| None,
    );
    options
}

impl BlobInfoTable {
    pub fn reopen(
        database: &Arc<RocksDB>,
        blob_update_lock_count: NonZeroUsize,
        registry: &Registry,
    ) -> Result<Self, TypedStoreError> {
        let aggregate_blob_info = DBMap::reopen(
            database,
            Some(constants::aggregate_blob_info_cf_name()),
            &ReadWriteOptions::default(),
            false,
        )?;
        let per_object_blob_info = DBMap::reopen(
            database,
            Some(constants::per_object_blob_info_cf_name()),
            &ReadWriteOptions::default(),
            false,
        )?;
        let per_object_pooled_blob_info = DBMap::reopen(
            database,
            Some(constants::per_object_pooled_blob_info_cf_name()),
            &ReadWriteOptions::default(),
            false,
        )?;
        let storage_pool_info = DBMap::reopen(
            database,
            Some(constants::storage_pool_info_cf_name()),
            &ReadWriteOptions::default(),
            false,
        )?;
        let latest_handled_event_index = Arc::new(Mutex::new(DBMap::reopen(
            database,
            Some(constants::event_index_cf_name()),
            &ReadWriteOptions::default(),
            false,
        )?));

        Ok(Self {
            aggregate_blob_info,
            per_object_blob_info,
            per_object_pooled_blob_info,
            storage_pool_info,
            latest_handled_event_index,
            blob_update_locks: (0..blob_update_lock_count.get())
                .map(|_| Mutex::new(()))
                .collect(),
            blob_update_lock_metrics: BlobUpdateLockMetrics::new(registry),
        })
    }

    pub fn clear(&self) -> Result<(), TypedStoreError> {
        self.aggregate_blob_info.schedule_delete_all()?;
        self.per_object_blob_info.schedule_delete_all()?;
        self.per_object_pooled_blob_info.schedule_delete_all()?;
        self.storage_pool_info.schedule_delete_all()?;
        self.latest_handled_event_index
            .lock()
            .expect("mutex should not be poisoned")
            .schedule_delete_all()?;

        Ok(())
    }

    pub fn options(
        db_table_opts_factory: &DatabaseTableOptionsFactory,
    ) -> Vec<(&'static str, Options)> {
        vec![
            (
                constants::aggregate_blob_info_cf_name(),
                blob_info_cf_options(db_table_opts_factory),
            ),
            (
                constants::per_object_blob_info_cf_name(),
                per_object_blob_info_cf_options(db_table_opts_factory),
            ),
            (
                constants::event_index_cf_name(),
                // Doesn't make sense to have special options for the table containing a single
                // value.
                db_table_opts_factory.standard(),
            ),
            (
                constants::per_object_pooled_blob_info_cf_name(),
                per_object_pooled_blob_info_cf_options(db_table_opts_factory),
            ),
            (
                constants::storage_pool_info_cf_name(),
                storage_pool_info_cf_options(db_table_opts_factory),
            ),
        ]
    }

    /// Blocks blob info updates from events for `blob_id` until the returned guard is dropped.
    ///
    /// Event updates take this lock for their whole write, before `latest_handled_event_index`, so
    /// a caller that holds it knows that no event write for `blob_id` is in flight. Blob IDs are
    /// spread across `blob_update_lock_count` locks, so holding one rarely blocks updates for
    /// other blob IDs. The lock is chosen by the last bytes of the blob ID, because GC visits blob
    /// IDs in sorted order: consecutive deletions share a prefix but not a suffix, so they take
    /// different locks.
    ///
    /// When the lock is held by another caller, the time spent waiting for it is recorded under
    /// `caller`, which is `"event"` for event updates and `"deletion"` for data deletion.
    pub(super) fn lock_blob_updates(
        &self,
        blob_id: &BlobId,
        caller: &'static str,
    ) -> MutexGuard<'_, ()> {
        let [.., second_to_last, last] = blob_id.0;
        let index =
            usize::from(u16::from_be_bytes([second_to_last, last])) % self.blob_update_locks.len();
        let lock = &self.blob_update_locks[index];
        match lock.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::WouldBlock) => {
                let start = Instant::now();
                let guard = lock.lock().expect("mutex should not be poisoned");
                walrus_utils::with_label!(
                    self.blob_update_lock_metrics.blob_update_lock_wait_seconds,
                    caller
                )
                .observe(start.elapsed().as_secs_f64());
                guard
            }
            Err(TryLockError::Poisoned(_)) => panic!("mutex should not be poisoned"),
        }
    }

    /// Updates the blob info for a blob based on the [`BlobEvent`].
    ///
    /// Only updates the info if the provided `event_index` hasn't been processed yet.
    #[tracing::instrument(skip(self))]
    pub fn update_blob_info(
        &self,
        event_index: u64,
        event: &BlobEvent,
    ) -> Result<(), TypedStoreError> {
        let _blob_updates = self.lock_blob_updates(&event.blob_id(), "event");
        let latest_handled_event_index = self
            .latest_handled_event_index
            .lock()
            .expect("mutex should not be poisoned");
        if Self::has_event_been_handled(latest_handled_event_index.get(&())?, event_index) {
            tracing::debug!("skip updating blob info for already handled event");
            return Ok(());
        }

        let operation = BlobInfoMergeOperand::from(event);
        tracing::debug!(?operation, "updating blob info");

        let mut batch = self.aggregate_blob_info.batch();

        batch.partial_merge_batch(
            &self.aggregate_blob_info,
            [(event.blob_id(), operation.to_bytes())],
        )?;
        match event {
            BlobEvent::Registered(event) => {
                self.record_blob_encoding(&mut batch, &event.blob_id, event.encoding_type)?;
            }
            BlobEvent::PooledBlobRegistered(event) => {
                self.record_blob_encoding(&mut batch, &event.blob_id, event.encoding_type)?;
            }
            _ => {}
        }
        self.update_per_object_blob_info(&mut batch, event)?;

        batch.insert_batch(&latest_handled_event_index, [(&(), event_index)])?;
        batch.write()
    }

    /// Records the encoding from a validated blob registration.
    fn record_blob_encoding(
        &self,
        batch: &mut DBBatch,
        blob_id: &BlobId,
        encoding_type: EncodingType,
    ) -> Result<(), TypedStoreError> {
        // Existing blob info already implies RS2. Only new encodings need an explicit value.
        // Before enabling one, include explicit encodings in blob-info snapshot recovery.
        if encoding_type != EncodingType::RS2 {
            let operand = BlobInfoMergeOperand::RecordEncoding(encoding_type);
            batch
                .partial_merge_batch(&self.aggregate_blob_info, [(blob_id, operand.to_bytes())])?;
        }
        Ok(())
    }

    fn update_per_object_blob_info(
        &self,
        batch: &mut DBBatch,
        event: &BlobEvent,
    ) -> Result<(), TypedStoreError> {
        match event {
            // Regular blob events update the per-object blob info table.
            BlobEvent::Registered(e) => {
                let operand = PerObjectBlobInfoMergeOperand::from(e);
                batch.partial_merge_batch(
                    &self.per_object_blob_info,
                    [(&e.object_id, operand.to_bytes())],
                )?;
            }
            BlobEvent::Certified(e) => {
                let operand = PerObjectBlobInfoMergeOperand::from(e);
                batch.partial_merge_batch(
                    &self.per_object_blob_info,
                    [(&e.object_id, operand.to_bytes())],
                )?;
            }
            BlobEvent::Deleted(BlobDeleted { object_id, .. }) => {
                batch.delete_batch(&self.per_object_blob_info, [(object_id)])?;
            }

            BlobEvent::PooledBlobRegistered(e) => {
                let operand = PerObjectPooledBlobInfoMergeOperand::from(e);
                batch.partial_merge_batch(
                    &self.per_object_pooled_blob_info,
                    [(&e.object_id, operand.to_bytes())],
                )?;
            }
            BlobEvent::PooledBlobCertified(e) => {
                let operand = PerObjectPooledBlobInfoMergeOperand::from(e);
                batch.partial_merge_batch(
                    &self.per_object_pooled_blob_info,
                    [(&e.object_id, operand.to_bytes())],
                )?;
            }
            BlobEvent::PooledBlobDeleted(e) => {
                batch.delete_batch(&self.per_object_pooled_blob_info, [(&e.object_id)])?;
            }

            BlobEvent::InvalidBlobID(_) | BlobEvent::DenyListBlobDeleted(_) => {}
        }
        Ok(())
    }

    /// Updates the blob info for a blob based on the [`BlobEvent`] when the node is in recovery
    /// with incomplete history.
    ///
    /// Only updates the info if the provided `event_index` hasn't been processed yet.
    #[tracing::instrument(skip(self))]
    pub fn update_blob_info_during_recovery_with_incomplete_history(
        &self,
        event_index: u64,
        event: &BlobEvent,
        epoch_at_start: Epoch,
    ) -> Result<(), TypedStoreError> {
        tracing::debug!("updating blob info during recovery with incomplete history");
        let extension_event = match event {
            BlobEvent::Registered(BlobRegistered { end_epoch, .. })
            | BlobEvent::Certified(BlobCertified { end_epoch, .. })
            | BlobEvent::Deleted(BlobDeleted { end_epoch, .. })
                if end_epoch <= &epoch_at_start =>
            {
                tracing::debug!(
                    "skip updating blob info for event with end epoch before epoch at start"
                );
                return Ok(());
            }
            BlobEvent::Registered(_)
            // The registration event related to this certification must have the same end epoch, so
            // it must also be included in our incomplete event history. This means we have already
            // processed the registration event and can process the certification event normally.
            | BlobEvent::Certified(BlobCertified {
                is_extension: false,
                ..
            })
            | BlobEvent::Deleted(_)
            | BlobEvent::InvalidBlobID(_)
            | BlobEvent::DenyListBlobDeleted(_)
            | BlobEvent::PooledBlobRegistered(_)
            | BlobEvent::PooledBlobCertified(_)
            | BlobEvent::PooledBlobDeleted(_) => {
                tracing::debug!("performing standard blob-info update for event");
                // TODO(WAL-1185): here we do not need to handle storage node recovery with
                // incomplete history for pooled blobs. Replaying history does not provide the full
                // list of blobs in a pool, and therefore, we need to develop a different approach
                // to recovery node.
                return self.update_blob_info(event_index, event);
            }
            BlobEvent::Certified(event) => {
                // Extensions need special handling.
                event.clone()
            }
        };

        debug_assert!(
            extension_event.end_epoch > epoch_at_start,
            "checked end epoch in match above"
        );
        debug_assert!(
            extension_event.is_extension,
            "checked is_extension in match above"
        );

        if let Some(per_object_blob_info) =
            self.per_object_blob_info.get(&extension_event.object_id)?
        {
            assert!(per_object_blob_info.is_registered(epoch_at_start));
            tracing::debug!(
                ?per_object_blob_info,
                "perform standard blob-info update for extension event of tracked blob"
            );
            return self.update_blob_info(event_index, event);
        }

        let _blob_updates = self.lock_blob_updates(&extension_event.blob_id, "event");
        let latest_handled_event_index = self
            .latest_handled_event_index
            .lock()
            .expect("mutex should not be poisoned");
        if Self::has_event_been_handled(latest_handled_event_index.get(&())?, event_index) {
            tracing::info!("skip updating blob info for already handled event");
            return Ok(());
        }

        tracing::info!(
            ?extension_event,
            "handling blob extension during recovery with incomplete history"
        );

        let mut batch = self.aggregate_blob_info.batch();
        let blob_id = extension_event.blob_id;
        let object_id = extension_event.object_id;
        let change_info = BlobStatusChangeInfo {
            blob_id,
            deletable: extension_event.deletable,
            epoch: extension_event.epoch,
            end_epoch: extension_event.end_epoch,
            status_event: extension_event.event_id,
        };
        let operations: Vec<_> = [
            BlobStatusChangeType::Register,
            BlobStatusChangeType::Certify,
        ]
        .into_iter()
        .map(|change_type| BlobInfoMergeOperand::ChangeStatus {
            change_type,
            change_info: change_info.clone(),
        })
        .collect();
        let aggregate_blob_operations = operations
            .iter()
            .map(|operation| (blob_id, operation.to_bytes()));
        let per_object_operations = operations.clone().into_iter().map(|operation| {
            (
                object_id,
                PerObjectBlobInfoMergeOperand::from_blob_info_merge_operand(operation)
                    .expect("we know this is a registered or certified event")
                    .to_bytes(),
            )
        });

        batch.partial_merge_batch(&self.aggregate_blob_info, aggregate_blob_operations)?;
        batch.partial_merge_batch(&self.per_object_blob_info, per_object_operations)?;
        batch.insert_batch(&latest_handled_event_index, [(&(), event_index)])?;
        batch.write()
    }

    fn has_event_been_handled(latest_handled_index: Option<u64>, event_index: u64) -> bool {
        latest_handled_index.is_some_and(|i| event_index <= i)
    }

    pub fn set_metadata_stored<'a>(
        &self,
        batch: &'a mut DBBatch,
        blob_id: &BlobId,
        metadata_stored: bool,
    ) -> Result<&'a mut DBBatch, TypedStoreError> {
        batch.partial_merge_batch(
            &self.aggregate_blob_info,
            [(
                blob_id,
                &BlobInfoMergeOperand::MarkMetadataStored(metadata_stored).to_bytes(),
            )],
        )
    }

    /// Serializes a blob info snapshot in `format` into `writer`: the three snapshotted column
    /// families and, for a format with an invalidated-blob section, the invalidated blob IDs from
    /// the aggregate table. See [`super::blob_info_snapshot`] for the format. Must be called
    /// directly after GC phase 1 at the epoch boundary, before processing any further events.
    ///
    /// All column families are read through a single RocksDB engine snapshot, so they are
    /// captured at one consistent sequence number. The aggregate table is only read for a format
    /// that includes it.
    pub fn write_snapshot<W: std::io::Write + std::io::Seek>(
        &self,
        header: &SnapshotHeader,
        format: SnapshotFormat,
        writer: W,
    ) -> Result<SnapshotStats, SnapshotError> {
        // The column families share one database instance, so one engine snapshot covers them
        // all.
        let engine_snapshot = self.per_object_blob_info.rocksdb.snapshot();
        blob_info_snapshot::write_snapshot(
            writer,
            header,
            format,
            self.per_object_blob_info
                .safe_iter_with_snapshot(&engine_snapshot)
                .map_err(SnapshotError::storage(
                    blob_info_snapshot::SECTION_TAG_PER_OBJECT,
                ))?,
            self.per_object_pooled_blob_info
                .safe_iter_with_snapshot(&engine_snapshot)
                .map_err(SnapshotError::storage(
                    blob_info_snapshot::SECTION_TAG_PER_OBJECT_POOLED,
                ))?,
            self.storage_pool_info
                .safe_iter_with_snapshot(&engine_snapshot)
                .map_err(SnapshotError::storage(
                    blob_info_snapshot::SECTION_TAG_STORAGE_POOL,
                ))?,
            || {
                let invalid_blobs = self
                    .aggregate_blob_info
                    .safe_iter_with_snapshot(&engine_snapshot)?
                    .filter_map(|entry| match entry {
                        Ok((blob_id, blob_info)) => {
                            blob_info.invalidation().map(|(epoch, event)| {
                                Ok((
                                    blob_id,
                                    InvalidBlobInfo::V1(InvalidBlobInfoV1 { epoch, event }),
                                ))
                            })
                        }
                        Err(error) => Some(Err(error)),
                    });
                Ok(invalid_blobs)
            },
        )
    }

    /// Adds to `batch` the writes that replace the blob info tables with the entries of a blob
    /// info snapshot taken at the boundary of `snapshot_epoch`.
    ///
    /// Every existing key of the four tables gets a point delete (a range delete would stay
    /// visible, as reads ignore range tombstones), the three snapshotted tables are filled from
    /// the snapshot, the aggregate table is rebuilt from them, from this node's record of the
    /// blobs it holds metadata for (the entries' metadata-stored flags, read before the
    /// deletion), and from the snapshot's invalidated blob IDs (see
    /// [`rebuild_aggregate_blob_info`]), and `latest_handled_event_index` is set to
    /// `boundary_event_index`. Nothing is written until the caller writes the batch.
    ///
    /// Returns the number of rebuilt aggregate entries.
    #[allow(clippy::too_many_arguments)]
    pub fn schedule_snapshot_load(
        &self,
        batch: &mut DBBatch,
        snapshot_epoch: Epoch,
        boundary_event_index: u64,
        per_object: &[(ObjectID, PerObjectBlobInfo)],
        per_object_pooled: &[(ObjectID, PerObjectPooledBlobInfo)],
        storage_pools: &[(ObjectID, StoragePoolInfo)],
        invalid_blobs: &[(BlobId, InvalidBlobInfo)],
    ) -> Result<usize, TypedStoreError> {
        let stored_metadata = self.stored_metadata_blob_ids()?;
        delete_all_keys(batch, &self.aggregate_blob_info)?;
        delete_all_keys(batch, &self.per_object_blob_info)?;
        delete_all_keys(batch, &self.per_object_pooled_blob_info)?;
        delete_all_keys(batch, &self.storage_pool_info)?;

        batch.insert_batch(
            &self.per_object_blob_info,
            per_object.iter().map(|(key, value)| (key, value)),
        )?;
        batch.insert_batch(
            &self.per_object_pooled_blob_info,
            per_object_pooled.iter().map(|(key, value)| (key, value)),
        )?;
        batch.insert_batch(
            &self.storage_pool_info,
            storage_pools.iter().map(|(key, value)| (key, value)),
        )?;

        let aggregate = rebuild_aggregate_blob_info(
            snapshot_epoch,
            per_object,
            per_object_pooled,
            invalid_blobs,
            &stored_metadata,
        )?;
        batch.insert_batch(&self.aggregate_blob_info, aggregate.iter())?;

        let latest_handled_event_index = self
            .latest_handled_event_index
            .lock()
            .expect("mutex should not be poisoned");
        batch.insert_batch(&latest_handled_event_index, [(&(), boundary_event_index)])?;

        Ok(aggregate.len())
    }

    /// Adds to `batch` the merges that mark the blobs of `invalidations` as invalid, the update
    /// that processing an `InvalidBlobID` event applies to the aggregate table. The merge keeps
    /// an existing mark.
    pub fn schedule_invalid_marks<'a>(
        &self,
        batch: &mut DBBatch,
        invalidations: impl IntoIterator<Item = (&'a BlobId, &'a InvalidBlobInfoV1)>,
    ) -> Result<(), TypedStoreError> {
        batch.partial_merge_batch(
            &self.aggregate_blob_info,
            invalidations.into_iter().map(|(blob_id, invalidation)| {
                (
                    blob_id,
                    BlobInfoMergeOperand::MarkInvalid {
                        epoch: invalidation.epoch,
                        status_event: invalidation.event,
                    }
                    .to_bytes(),
                )
            }),
        )?;
        Ok(())
    }

    /// Adds to `batch` the deletion of the aggregate entries of `blob_ids`.
    pub fn schedule_aggregate_deletions<'a>(
        &self,
        batch: &mut DBBatch,
        blob_ids: impl IntoIterator<Item = &'a BlobId>,
    ) -> Result<(), TypedStoreError> {
        batch.delete_batch(&self.aggregate_blob_info, blob_ids)?;
        Ok(())
    }

    /// Returns the IDs of the blobs whose aggregate entry says their metadata is stored: this
    /// node's own record of the blobs it holds data for, which storing metadata maintains.
    pub fn stored_metadata_blob_ids(&self) -> Result<HashSet<BlobId>, TypedStoreError> {
        self.aggregate_blob_info
            .safe_iter()?
            .filter_map(|entry| match entry {
                Ok((blob_id, blob_info)) => blob_info.is_metadata_stored().then_some(Ok(blob_id)),
                Err(error) => Some(Err(error)),
            })
            .collect()
    }

    /// Reduces the aggregate table to this node's record of the blobs it holds data for: every
    /// entry whose metadata is stored becomes the entry of an untracked blob with metadata
    /// stored, and every other entry is deleted, in writes of `batch_size` entries.
    ///
    /// The result is a valid table for whatever rebuilds the blob info next. A snapshot load
    /// takes the entries as its record of the stored blobs, and an event replay from the first
    /// event merges registrations onto them, as it does onto the entry that storing metadata
    /// creates for an unknown blob. Either way, garbage collection deletes the data and the entry
    /// of a blob that ends up without objects.
    ///
    /// Returns the number of entries kept and deleted.
    pub fn reduce_to_stored_metadata(
        &self,
        batch_size: usize,
    ) -> Result<(usize, usize), TypedStoreError> {
        let (mut kept, mut deleted, mut batched) = (0, 0, 0);
        let mut batch = self.aggregate_blob_info.batch();
        for entry in self.aggregate_blob_info.safe_iter()? {
            let (blob_id, blob_info) = entry?;
            if blob_info.is_metadata_stored() {
                batch.insert_batch(
                    &self.aggregate_blob_info,
                    [(&blob_id, &untracked_blob_info_with_metadata())],
                )?;
                kept += 1;
            } else {
                batch.delete_batch(&self.aggregate_blob_info, [&blob_id])?;
                deleted += 1;
            }
            batched += 1;
            if batched >= batch_size {
                batch.write()?;
                batch = self.aggregate_blob_info.batch();
                batched = 0;
            }
        }
        batch.write()?;
        Ok((kept, deleted))
    }

    /// Returns an iterator over all entries in the aggregate blob info table within the given
    /// range.
    pub fn aggregate_blob_info_range_iter(
        &self,
        start_blob_id_bound: Bound<BlobId>,
        end_blob_id_bound: Bound<BlobId>,
    ) -> Result<impl Iterator<Item = Result<(BlobId, BlobInfo), TypedStoreError>>, TypedStoreError>
    {
        self.aggregate_blob_info
            .safe_range_iter((start_blob_id_bound, end_blob_id_bound))
    }

    /// Returns the column family handle for the aggregate blob info table.
    pub fn aggregate_cf(&self) -> Arc<rocksdb::BoundColumnFamily<'_>> {
        self.aggregate_blob_info
            .cf()
            .expect("we know that this CF exists")
    }

    pub fn get_for_update_in_transaction(
        &self,
        transaction: &Transaction<'_, rocksdb::OptimisticTransactionDB>,
        blob_id: &BlobId,
    ) -> Result<Option<BlobInfo>, rocksdb::Error> {
        // The value of the `exclusive` parameter does not matter for optimistic transactions.
        Ok(transaction
            .get_for_update_cf_opt(
                &self.aggregate_cf(),
                blob_id,
                false,
                &self.aggregate_blob_info.opts.readopts(),
            )?
            .and_then(|data| deserialize_from_db(&data)))
    }

    pub fn delete_in_transaction(
        &self,
        transaction: &Transaction<'_, rocksdb::OptimisticTransactionDB>,
        blob_id: &BlobId,
    ) -> Result<(), rocksdb::Error> {
        transaction.delete_cf(&self.aggregate_cf(), blob_id)
    }

    /// Returns an iterator over all blobs that were certified before the specified epoch in the
    /// blob info table starting with the `starting_blob_id` bound.
    #[tracing::instrument(skip_all)]
    pub fn certified_blob_info_iter_before_epoch(
        &self,
        before_epoch: Epoch,
        starting_blob_id_bound: Bound<BlobId>,
    ) -> BlobInfoIterator<'_> {
        BlobInfoIter::new(
            Box::new(
                self.aggregate_blob_info
                    .safe_range_iter((starting_blob_id_bound, Unbounded))
                    .expect("aggregate_blob_info cf must always exist in storage node"),
            ),
            before_epoch,
        )
    }

    /// Returns an iterator over all blob objects that were certified before the specified epoch in
    /// the per-object blob info table starting with the `starting_object_id` bound.
    #[tracing::instrument(skip_all)]
    pub fn certified_per_object_blob_info_iter_before_epoch(
        &self,
        before_epoch: Epoch,
        starting_object_id_bound: Bound<ObjectID>,
    ) -> PerObjectBlobInfoIterator<'_> {
        BlobInfoIter::new(
            Box::new(
                self.per_object_blob_info
                    .safe_range_iter((starting_object_id_bound, Unbounded))
                    .expect("per_object_blob_info cf must always exist in storage node"),
            ),
            before_epoch,
        )
    }

    /// Returns an iterator over all pooled blob objects that were certified before the specified
    /// epoch in the per-object pooled blob info table starting with the `starting_object_id` bound.
    #[tracing::instrument(skip_all)]
    pub fn certified_per_object_pooled_blob_info_iter_before_epoch(
        &self,
        before_epoch: Epoch,
        starting_object_id_bound: Bound<ObjectID>,
    ) -> PerObjectPooledBlobInfoIterator<'_> {
        BlobInfoIter::new(
            Box::new(
                self.per_object_pooled_blob_info
                    .safe_range_iter((starting_object_id_bound, Unbounded))
                    .expect("per_object_pooled_blob_info cf must always exist in storage node"),
            ),
            before_epoch,
        )
    }

    /// Returns the blob info for `blob_id`.
    pub fn get(&self, blob_id: &BlobId) -> Result<Option<BlobInfo>, TypedStoreError> {
        self.aggregate_blob_info.get(blob_id)
    }

    /// Returns the per-object blob info for `object_id`.
    pub fn get_per_object_info(
        &self,
        object_id: &ObjectID,
    ) -> Result<Option<PerObjectBlobInfo>, TypedStoreError> {
        self.per_object_blob_info.get(object_id)
    }

    /// Returns the per-object pooled blob info for `object_id`.
    pub fn get_per_object_pooled_info(
        &self,
        object_id: &ObjectID,
    ) -> Result<Option<PerObjectPooledBlobInfo>, TypedStoreError> {
        self.per_object_pooled_blob_info.get(object_id)
    }

    /// Updates the storage pool info based on a [`StoragePoolEvent`].
    ///
    /// The storage pool info update and the `latest_handled_event_index` are written atomically
    /// in a single batch, ensuring crash-restart safety.
    pub fn update_storage_pool_info(
        &self,
        event_index: u64,
        event: &StoragePoolEvent,
    ) -> Result<(), TypedStoreError> {
        let latest_handled_event_index = self
            .latest_handled_event_index
            .lock()
            .expect("mutex should not be poisoned");
        if Self::has_event_been_handled(latest_handled_event_index.get(&())?, event_index) {
            tracing::debug!("skip updating storage pool info for already handled event");
            return Ok(());
        }

        let (storage_pool_id, operand) = match event {
            StoragePoolEvent::StoragePoolCreated(created) => (
                &created.storage_pool_id,
                StoragePoolInfoMergeOperand::Create {
                    start_epoch: created.start_epoch,
                    end_epoch: created.end_epoch,
                },
            ),
            StoragePoolEvent::StoragePoolExtended(extended) => (
                &extended.storage_pool_id,
                StoragePoolInfoMergeOperand::Extend {
                    end_epoch: extended.new_end_epoch,
                },
            ),
        };

        let table = &self.storage_pool_info;
        let mut batch = table.batch();
        batch.partial_merge_batch(table, [(storage_pool_id, operand.to_bytes())])?;
        batch.insert_batch(&latest_handled_event_index, [(&(), event_index)])?;
        batch.write()?;
        Ok(())
    }

    /// Returns the latest event index that has been handled by the node.
    pub(crate) fn get_latest_handled_event_index(&self) -> Result<u64, TypedStoreError> {
        Ok(self
            .latest_handled_event_index
            .lock()
            .expect("acquire latest_handled_event_index lock should not fail")
            .get(&())?
            .unwrap_or(0))
    }

    /// Removes storage pool info entries whose end epoch has passed.
    ///
    /// This is expected to be called before
    /// [`process_expired_blob_objects`][Self::process_expired_blob_objects] during garbage
    /// collection.
    ///
    /// Processing is done in batches using `spawn_blocking` to avoid blocking the async runtime
    /// and make it possible to abort the task if the node is shutting down.
    #[tracing::instrument(skip_all, fields(walrus.epoch = %current_epoch))]
    pub(crate) async fn process_expired_storage_pools(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        tracing::info!("starting to garbage collect expired storage pool info");
        let start_time = Instant::now();

        let this = self.clone();
        let node_metrics_clone = node_metrics.clone();
        let deleted_count = process_items_in_batches(move |last_processed_pool_id| {
            this.process_expired_storage_pool_batch(
                last_processed_pool_id,
                batch_size,
                current_epoch,
                &node_metrics_clone,
            )
        })
        .await?;

        let duration = start_time.elapsed();
        node_metrics
            .garbage_collection_storage_pools_duration_seconds
            .set(duration.as_secs_f64());

        tracing::info!(
            deleted_count,
            duration = ?duration,
            "finished garbage collecting storage pool info",
        );
        Ok(())
    }

    /// Garbage collects expired storage pool info entries in batches.
    ///
    /// This is intended to be driven by [`utils::process_items_in_batches`].
    fn process_expired_storage_pool_batch(
        &self,
        last_processed_pool_id: Option<ObjectID>,
        batch_size: usize,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<utils::BatchProcessingResult<ObjectID>> {
        let table = &self.storage_pool_info;

        let mut modified_count = 0;
        let mut total_count = 0;
        let mut last_processed_pool_id = last_processed_pool_id;
        let mut batch = table.batch();

        let start_bound = last_processed_pool_id.map_or(Unbounded, Bound::Excluded);

        for result in table
            .safe_range_iter((start_bound, Unbounded))?
            .take(batch_size)
        {
            total_count += 1;
            let (pool_id, info) = result.context("error iterating over storage pool info")?;
            last_processed_pool_id = Some(pool_id);

            if info.end_epoch() <= current_epoch {
                tracing::debug!(
                    %pool_id,
                    end_epoch = info.end_epoch(),
                    "deleting expired storage pool info"
                );
                batch.delete_batch(table, [pool_id])?;
                modified_count += 1;
                node_metrics
                    .garbage_collection_expired_storage_pools_deleted_total
                    .inc();
            }
        }
        batch.write()?;

        Ok(utils::BatchProcessingResult {
            total_count,
            modified_count,
            last_processed_item: last_processed_pool_id,
        })
    }

    /// Processes blobs that have expired in the given epoch.
    #[tracing::instrument(skip_all, fields(walrus.epoch = %current_epoch))]
    pub(crate) async fn process_expired_blob_objects(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        self.process_expired_regular_blob_objects(current_epoch, node_metrics, batch_size)
            .await?;
        self.process_expired_pooled_blob_objects(current_epoch, node_metrics, batch_size)
            .await?;
        Ok(())
    }

    /// Processes regular (non-pooled) blobs that have expired in the given epoch.
    ///
    /// This function iterates over the per-object blob info table, deleting any entries that have
    /// an end epoch equal to or less than the current epoch, and updating the aggregate blob info
    /// table in case of deletable blobs to reflect the new status of the blob objects.
    ///
    /// Processing is done in batches using `spawn_blocking` to avoid blocking the async runtime
    /// and make it possible to abort the task if the node is shutting down.
    #[tracing::instrument(skip_all, fields(walrus.epoch = %current_epoch))]
    async fn process_expired_regular_blob_objects(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        tracing::info!("starting to process expired blob objects");
        let start_time = Instant::now();

        let this = self.clone();
        let node_metrics_clone = node_metrics.clone();

        let cleaned_up_objects_count = process_items_in_batches(move |last_processed_object_id| {
            this.process_expired_regular_blob_objects_batch(
                last_processed_object_id,
                batch_size,
                current_epoch,
                &node_metrics_clone,
            )
        })
        .await?;

        let duration = start_time.elapsed();
        node_metrics
            .garbage_collection_regular_blob_objects_duration_seconds
            .set(duration.as_secs_f64());

        tracing::info!(
            cleaned_up_objects_count,
            duration = ?duration,
            "finished processing expired regular blob objects",
        );
        Ok(())
    }

    /// Processes expired regular blob objects in batches.
    ///
    /// This is intended to be driven by [`utils::process_items_in_batches`].
    fn process_expired_regular_blob_objects_batch(
        &self,
        last_processed_object_id: Option<ObjectID>,
        batch_size: usize,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<utils::BatchProcessingResult<ObjectID>> {
        let mut modified_count = 0;
        let mut total_count = 0;
        let mut last_processed_object_id = last_processed_object_id;

        let start_bound = last_processed_object_id.map_or(Bound::Unbounded, Bound::Excluded);

        for result in self
            .per_object_blob_info
            .safe_range_iter((start_bound, Bound::Unbounded))?
            .take(batch_size)
        {
            #[cfg(msim)]
            sui_macros::fail_point!("gc_process_expired_blob_objects");

            total_count += 1;
            let (object_id, per_object_blob_info) = match result {
                Ok(values) => values,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        "error encountered while iterating over per-object blob info"
                    );
                    continue;
                }
            };
            last_processed_object_id = Some(object_id);

            if self.process_maybe_expired_blob_object(
                object_id,
                per_object_blob_info,
                current_epoch,
                node_metrics,
            )? {
                modified_count += 1;
            }
        }

        Ok(utils::BatchProcessingResult {
            total_count,
            modified_count,
            last_processed_item: last_processed_object_id,
        })
    }

    /// Cleans up a single expired blob object and updates the aggregate blob info if needed.
    fn process_maybe_expired_blob_object(
        &self,
        object_id: ObjectID,
        per_object_blob_info: PerObjectBlobInfo,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<bool> {
        if per_object_blob_info.is_registered(current_epoch) {
            tracing::trace!(
                %object_id,
                ?per_object_blob_info,
                "skipping blob-info update for blob that is still active"
            );
            return Ok(false);
        }

        let blob_id = per_object_blob_info.blob_id();
        let was_certified = per_object_blob_info.initial_certified_epoch().is_some();
        let deletable = per_object_blob_info.is_deletable();
        let mut batch = self.per_object_blob_info.batch();
        // Clean up all expired objects.
        batch.delete_batch(&self.per_object_blob_info, [object_id])?;

        // Only update the aggregate blob info if the blob is not already deleted (in which case
        // it was already updated).
        if !per_object_blob_info.is_deleted() {
            tracing::debug!(
                %object_id,
                %blob_id,
                %was_certified,
                %deletable,
                "updating blob info for expired blob object"
            );
            let operand = if deletable {
                BlobInfoMergeOperand::DeletableExpired { was_certified }
            } else {
                BlobInfoMergeOperand::PermanentExpired { was_certified }
            };
            batch
                .partial_merge_batch(&self.aggregate_blob_info, [(blob_id, &operand.to_bytes())])?;
        } else {
            tracing::debug!(
                %object_id,
                %blob_id,
                "deleting per-object blob info for expired permanent blob"
            );
        }
        batch.write()?;

        // Record the number of deleted objects in a metric.
        node_metrics
            .garbage_collection_expired_blob_objects_deleted_total
            .inc();

        Ok(true)
    }

    /// Garbage collects expired per-object pooled blob info entries.
    ///
    /// A pooled blob object is considered expired if:
    /// 1. Its storage pool no longer exists in the storage pool info table (already GC'd), or
    /// 2. Its storage pool's end epoch is at most the current epoch.
    ///
    /// For each expired entry, the aggregate blob info is updated via a `PoolExpired` merge operand
    /// and the per-object pooled blob info entry is deleted.
    #[tracing::instrument(skip_all, fields(walrus.epoch = %current_epoch))]
    async fn process_expired_pooled_blob_objects(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        tracing::info!("starting to garbage collect expired pooled blob objects");
        let start_time = Instant::now();

        let this = self.clone();
        let node_metrics_clone = node_metrics.clone();
        let pool_expired_cache = Mutex::new(HashMap::new());
        let deleted_count = process_items_in_batches(move |last_processed_object_id| {
            this.process_expired_pooled_blob_objects_batch(
                last_processed_object_id,
                batch_size,
                current_epoch,
                &node_metrics_clone,
                &mut pool_expired_cache
                    .lock()
                    .expect("pool_expired_cache lock poisoned"),
            )
        })
        .await?;

        let duration = start_time.elapsed();
        node_metrics
            .garbage_collection_pooled_blob_objects_duration_seconds
            .set(duration.as_secs_f64());

        tracing::info!(
            deleted_count,
            duration = ?duration,
            "finished garbage collecting expired pooled blob objects",
        );
        Ok(())
    }

    /// Processes expired pooled blob objects in batches.
    ///
    /// This is intended to be driven by [`utils::process_items_in_batches`].
    fn process_expired_pooled_blob_objects_batch(
        &self,
        last_processed_object_id: Option<ObjectID>,
        batch_size: usize,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        pool_expired_cache: &mut HashMap<ObjectID, bool>,
    ) -> anyhow::Result<utils::BatchProcessingResult<ObjectID>> {
        let pooled_table = &self.per_object_pooled_blob_info;
        let pool_info_table = &self.storage_pool_info;

        let mut modified_count = 0;
        let mut total_count = 0;
        let mut last_processed_object_id = last_processed_object_id;

        let start_bound = last_processed_object_id.map_or(Unbounded, Bound::Excluded);

        let mut batch = pooled_table.batch();

        for result in pooled_table
            .safe_range_iter((start_bound, Unbounded))?
            .take(batch_size)
        {
            total_count += 1;
            let (object_id, pooled_info) = match result {
                Ok(values) => values,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        "error encountered while iterating over per-object pooled blob info"
                    );
                    continue;
                }
            };
            last_processed_object_id = Some(object_id);

            if self.process_maybe_expired_pooled_blob_object(
                object_id,
                &pooled_info,
                current_epoch,
                pool_info_table,
                pool_expired_cache,
                &mut batch,
                pooled_table,
            )? {
                modified_count += 1;
            }
        }

        batch.write()?;

        node_metrics
            .garbage_collection_expired_pooled_blob_objects_deleted_total
            .inc_by(u64::try_from(modified_count).expect("modified_count is not u64"));

        Ok(utils::BatchProcessingResult {
            total_count,
            modified_count,
            last_processed_item: last_processed_object_id,
        })
    }

    /// Checks if a single pooled blob object has expired and if so, adds its cleanup operations
    /// to the batch.
    ///
    /// Returns `true` if the entry was expired and added to the batch.
    #[allow(clippy::too_many_arguments)]
    fn process_maybe_expired_pooled_blob_object(
        &self,
        object_id: ObjectID,
        pooled_info: &PerObjectPooledBlobInfo,
        current_epoch: Epoch,
        pool_info_table: &DBMap<ObjectID, StoragePoolInfo>,
        pool_expired_cache: &mut HashMap<ObjectID, bool>,
        batch: &mut DBBatch,
        pooled_table: &DBMap<ObjectID, PerObjectPooledBlobInfo>,
    ) -> anyhow::Result<bool> {
        let PerObjectPooledBlobInfo::V1(v1) = pooled_info;

        // Check if the pool has expired, using a cache to avoid repeated lookups
        // for the same pool across entries.
        let is_expired = if let Some(&cached) = pool_expired_cache.get(&v1.storage_pool_id) {
            cached
        } else {
            let pool_info = pool_info_table.get(&v1.storage_pool_id)?;
            let expired = match &pool_info {
                None => true,
                Some(info) => info.end_epoch() <= current_epoch,
            };
            pool_expired_cache.insert(v1.storage_pool_id, expired);
            expired
        };

        if !is_expired {
            return Ok(false);
        }

        let was_certified = v1.certified_epoch.is_some();
        tracing::debug!(
            %object_id,
            blob_id = %v1.blob_id,
            storage_pool_id = %v1.storage_pool_id,
            %was_certified,
            "deleting expired pooled blob object"
        );

        batch.delete_batch(pooled_table, [object_id])?;
        let operand = BlobInfoMergeOperand::PoolExpired {
            storage_pool_id: v1.storage_pool_id,
            was_certified,
        };
        batch.partial_merge_batch(
            &self.aggregate_blob_info,
            [(v1.blob_id, &operand.to_bytes())],
        )?;

        Ok(true)
    }

    /// Checks some internal invariants of the blob info table.
    ///
    /// The checks are not exhaustive yet.
    pub fn check_invariants(&self) -> Result<(), anyhow::Error> {
        let snapshot = self.aggregate_blob_info.rocksdb.snapshot();

        let mut per_object_table_blob_ids = HashSet::new();

        for result in self
            .per_object_blob_info
            .safe_iter_with_snapshot(&snapshot)
            .context("failed to create per-object blob info snapshot iterator")?
        {
            let Ok((object_id, PerObjectBlobInfo::V1(per_object_blob_info))) = result else {
                return Err(anyhow::anyhow!(
                    "error encountered while iterating over per-object blob info: {result:?}"
                ));
            };
            let blob_id = per_object_blob_info.blob_id();
            per_object_table_blob_ids.insert(blob_id);
            let Some(blob_info) = self
                .aggregate_blob_info
                .get_with_snapshot(&snapshot, &blob_id)?
            else {
                return Err(anyhow::anyhow!(
                    "blob info not found for blob ID {blob_id}, even though a corresponding \
                    per-object blob info entry exists (object ID: {object_id})"
                ));
            };

            // Extract deletable counts for cross-checking (works for both V1 and V2).
            let (
                v1_blob,
                count_deletable_total,
                count_deletable_certified,
                latest_seen_deletable_registered_end_epoch,
                latest_seen_deletable_certified_end_epoch,
            ) = match &blob_info {
                BlobInfo::V1(BlobInfoV1::Valid(v)) => (
                    true,
                    v.count_deletable_total,
                    v.count_deletable_certified,
                    v.latest_seen_deletable_registered_end_epoch,
                    v.latest_seen_deletable_certified_end_epoch,
                ),
                BlobInfo::V2(BlobInfoV2::Valid(v))
                | BlobInfo::V3(BlobInfoV3 {
                    status: BlobInfoV2::Valid(v),
                    ..
                }) => {
                    (
                        false,
                        v.count_deletable_total,
                        v.count_deletable_certified,
                        // V2 doesn't track end epochs; skip epoch-based assertions.
                        None,
                        None,
                    )
                }
                _ => continue,
            };

            // Below checks the invariants of last seen epochs on deletable blobs, which is only
            // relevant for V1 per-object entries.
            if v1_blob && per_object_blob_info.is_deletable() {
                let per_object_end_epoch = per_object_blob_info.end_epoch;
                anyhow::ensure!(
                    count_deletable_total > 0,
                    "count_deletable_total is 0 for blob ID {blob_id}, even though a deletable \
                    blob object exists (object ID: {object_id})"
                );
                anyhow::ensure!(
                    latest_seen_deletable_registered_end_epoch
                        .is_some_and(|e| e >= per_object_end_epoch),
                    "latest_seen_deletable_registered_end_epoch for blob ID {blob_id} is \
                    {latest_seen_deletable_registered_end_epoch:?}, which is inconsistent with the \
                    end epoch of a deletable blob object: {per_object_end_epoch} (object ID: \
                    {object_id})"
                );
                if per_object_blob_info.certified_epoch.is_some() {
                    anyhow::ensure!(
                        count_deletable_certified > 0,
                        "count_deletable_certified is 0 for blob ID {blob_id}, even though a \
                        deletable certified blob object exists (object ID: {object_id})"
                    );
                    anyhow::ensure!(
                        latest_seen_deletable_certified_end_epoch
                            .is_some_and(|e| e >= per_object_end_epoch),
                        "latest_seen_deletable_certified_end_epoch for blob ID {blob_id} is \
                        {latest_seen_deletable_certified_end_epoch:?}, which is inconsistent with \
                        the end epoch of a deletable certified blob object: {per_object_end_epoch} \
                        (object ID: {object_id})"
                    );
                }
            }
        }

        // Also collect blob IDs from the pooled table, tracking per-blob-id counts.
        let mut pooled_counts: HashMap<BlobId, (u32, u32)> = HashMap::new();
        {
            for result in self
                .per_object_pooled_blob_info
                .safe_iter_with_snapshot(&snapshot)
                .context("failed to create per-object pooled blob info snapshot iterator")?
            {
                let Ok((object_id, PerObjectPooledBlobInfo::V1(pooled_info))) = result else {
                    return Err(anyhow::anyhow!(
                        "error encountered while iterating over per-object pooled blob info: \
                        {result:?}"
                    ));
                };
                let blob_id = pooled_info.blob_id;
                per_object_table_blob_ids.insert(blob_id);
                let Some(blob_info) = self
                    .aggregate_blob_info
                    .get_with_snapshot(&snapshot, &blob_id)?
                else {
                    return Err(anyhow::anyhow!(
                        "blob info not found for blob ID {blob_id}, even though a corresponding \
                        per-object pooled blob info entry exists (object ID: {object_id})"
                    ));
                };

                // V2 and V3 both track pooled blobs.
                anyhow::ensure!(
                    matches!(blob_info, BlobInfo::V2(_) | BlobInfo::V3(_)),
                    "per-object pooled blob info exists for blob ID {blob_id} (object ID: \
                    {object_id}), but aggregate blob info is V1"
                );

                let (total, certified) = pooled_counts.entry(blob_id).or_insert((0, 0));
                *total = total.checked_add(1).expect("pooled ref total overflow");
                if pooled_info.certified_epoch.is_some() {
                    *certified = certified
                        .checked_add(1)
                        .expect("pooled ref certified overflow");
                }
            }
        }

        for result in self
            .aggregate_blob_info
            .safe_iter_with_snapshot(&snapshot)
            .context("failed to create aggregate blob info snapshot iterator")?
        {
            let Ok((blob_id, blob_info)) = result else {
                return Err(anyhow::anyhow!(
                    "error encountered while iterating over aggregate blob info: {result:?}"
                ));
            };
            match &blob_info {
                BlobInfo::V1(BlobInfoV1::Valid(v1_info)) => {
                    if !v1_info.has_no_objects() && !per_object_table_blob_ids.contains(&blob_id) {
                        return Err(anyhow::anyhow!(
                            "per-object blob info not found for blob ID {blob_id}, even though a \
                            valid V1 aggregate blob info entry referencing objects exists: \
                            {v1_info:?}"
                        ));
                    }
                    v1_info.check_invariants().context(format!(
                        "aggregate blob info invariants violated for blob ID {blob_id}"
                    ))?;
                }
                BlobInfo::V2(BlobInfoV2::Valid(v2_info))
                | BlobInfo::V3(BlobInfoV3 {
                    status: BlobInfoV2::Valid(v2_info),
                    ..
                }) => {
                    if !v2_info.has_no_objects() && !per_object_table_blob_ids.contains(&blob_id) {
                        return Err(anyhow::anyhow!(
                            "per-object blob info not found for blob ID {blob_id}, even though a \
                            valid V2 aggregate blob info entry referencing objects exists: \
                            {v2_info:?}"
                        ));
                    }
                    v2_info.check_invariants().context(format!(
                        "aggregate blob info V2 invariants violated for blob ID {blob_id}"
                    ))?;

                    // Cross-check pooled ref counters against per-object pooled table.
                    let (expected_total, expected_certified) =
                        pooled_counts.get(&blob_id).copied().unwrap_or((0, 0));
                    anyhow::ensure!(
                        v2_info.count_pooled_refs_total == expected_total,
                        "count_pooled_refs_total mismatch for blob ID {blob_id}: aggregate has \
                        {}, but per-object pooled table has {expected_total} entries; \
                        aggregate info: {v2_info:?}",
                        v2_info.count_pooled_refs_total,
                    );
                    anyhow::ensure!(
                        v2_info.count_pooled_refs_certified == expected_certified,
                        "count_pooled_refs_certified mismatch for blob ID {blob_id}: aggregate \
                        has {}, but per-object pooled table has {expected_certified} certified \
                        entries; aggregate info: {v2_info:?}",
                        v2_info.count_pooled_refs_certified,
                    );
                }
                // Invalid blob info.
                _ => continue,
            }
        }
        Ok(())
    }
}

/// Adds a point delete for every key of `table` to `batch`.
fn delete_all_keys<K, V>(batch: &mut DBBatch, table: &DBMap<K, V>) -> Result<(), TypedStoreError>
where
    K: Serialize + DeserializeOwned,
    V: Serialize + DeserializeOwned,
{
    let keys = table
        .safe_iter()?
        .map(|entry| entry.map(|(key, _)| key))
        .collect::<Result<Vec<_>, _>>()?;
    batch.delete_batch(table, keys)?;
    Ok(())
}

/// The aggregate entry of a blob this node holds metadata for but knows no object of: what
/// marking metadata stored creates for an untracked blob (`BlobInfoV1::merge_new`), built
/// directly so that its per-blob log line is not repeated.
fn untracked_blob_info_with_metadata() -> BlobInfo {
    BlobInfo::V1(
        blob_info_v1::ValidBlobInfoV1 {
            is_metadata_stored: true,
            ..Default::default()
        }
        .into(),
    )
}

/// Rebuilds the aggregate blob info entries from the per-object tables of a blob info snapshot
/// taken at the boundary of `snapshot_epoch`.
///
/// Replays through the regular merge logic a registration, and a certification if certified, for
/// every object registered at `snapshot_epoch` and every pooled blob (certifications in epoch
/// order, after all registrations). The counters and the V1 permanent end epochs match event
/// replay. Fields that remember objects no longer in the tables are best knowledge:
/// `initial_certified_epoch` becomes the earliest certification among the remaining objects, the
/// `latest_seen_deletable_*` end epochs the latest remaining ones, and a blob whose pooled
/// references are all gone stays V1. Status events are the objects' latest events, as a
/// per-object entry keeps no earlier one.
///
/// `stored_metadata` is this node's record of the blobs it holds metadata for. A rebuilt entry
/// among them gets its metadata marked stored. A blob among them without objects, whose data
/// garbage collection has not deleted yet while the snapshot lists no object for it, gets the
/// entry that marking metadata stored creates for an untracked blob, so that the next data
/// deletion removes its data together with the entry, as on a replayed node. Any other blob
/// without objects gets no entry.
///
/// The snapshot's invalidated blob IDs are then applied through `MarkInvalid`, as their
/// `InvalidBlobID` events were, onto whatever the steps above built or onto no entry, so they
/// hold the same epoch and event as on a replayed node.
fn rebuild_aggregate_blob_info(
    snapshot_epoch: Epoch,
    per_object: &[(ObjectID, PerObjectBlobInfo)],
    per_object_pooled: &[(ObjectID, PerObjectPooledBlobInfo)],
    invalid_blobs: &[(BlobId, InvalidBlobInfo)],
    stored_metadata: &HashSet<BlobId>,
) -> Result<BTreeMap<BlobId, BlobInfo>, TypedStoreError> {
    let mut registrations = Vec::new();
    let mut certifications = Vec::new();

    for (_, PerObjectBlobInfo::V1(object)) in per_object {
        if !object.is_registered(snapshot_epoch) {
            continue;
        }
        let change_info = BlobStatusChangeInfo {
            blob_id: object.blob_id,
            deletable: object.deletable,
            epoch: object.registered_epoch,
            end_epoch: object.end_epoch,
            status_event: object.event,
        };
        if let Some(certified_epoch) = object.certified_epoch {
            certifications.push((
                certified_epoch,
                object.blob_id,
                BlobInfoMergeOperand::ChangeStatus {
                    change_type: BlobStatusChangeType::Certify,
                    change_info: BlobStatusChangeInfo {
                        epoch: certified_epoch,
                        ..change_info.clone()
                    },
                },
            ));
        }
        registrations.push((
            object.blob_id,
            BlobInfoMergeOperand::ChangeStatus {
                change_type: BlobStatusChangeType::Register,
                change_info,
            },
        ));
    }

    for (_, PerObjectPooledBlobInfo::V1(object)) in per_object_pooled {
        let change_info = PooledBlobChangeInfo {
            blob_id: object.blob_id,
            epoch: object.registered_epoch,
            storage_pool_id: object.storage_pool_id,
            status_event: object.event,
        };
        if let Some(certified_epoch) = object.certified_epoch {
            certifications.push((
                certified_epoch,
                object.blob_id,
                BlobInfoMergeOperand::PooledBlobChangeStatus {
                    change_type: BlobStatusChangeType::Certify,
                    change_info: PooledBlobChangeInfo {
                        epoch: certified_epoch,
                        ..change_info.clone()
                    },
                },
            ));
        }
        registrations.push((
            object.blob_id,
            BlobInfoMergeOperand::PooledBlobChangeStatus {
                change_type: BlobStatusChangeType::Register,
                change_info,
            },
        ));
    }

    certifications.sort_by_key(|(certified_epoch, _, _)| *certified_epoch);

    let mut aggregate: BTreeMap<BlobId, BlobInfo> = BTreeMap::new();
    let operands = registrations.into_iter().chain(
        certifications
            .into_iter()
            .map(|(_, blob_id, operand)| (blob_id, operand)),
    );
    for (blob_id, operand) in operands {
        if let Some(merged) = BlobInfo::merge(aggregate.remove(&blob_id), operand) {
            aggregate.insert(blob_id, merged);
        }
    }

    for blob_id in stored_metadata {
        let blob_info = match aggregate.remove(blob_id) {
            Some(blob_info) => blob_info.merge_with(BlobInfoMergeOperand::MarkMetadataStored(true)),
            None => untracked_blob_info_with_metadata(),
        };
        aggregate.insert(*blob_id, blob_info);
    }

    for (blob_id, InvalidBlobInfo::V1(invalidation)) in invalid_blobs {
        let operand = BlobInfoMergeOperand::MarkInvalid {
            epoch: invalidation.epoch,
            status_event: invalidation.event,
        };
        if let Some(merged) = BlobInfo::merge(aggregate.remove(blob_id), operand) {
            aggregate.insert(*blob_id, merged);
        }
    }

    Ok(aggregate)
}

// TODO(#900): Rewrite other tests without relying on blob-info internals.
#[cfg(test)]
impl BlobInfoTable {
    pub fn batch(&self) -> DBBatch {
        self.aggregate_blob_info.batch()
    }

    pub fn merge_blob_info(
        &self,
        blob_id: &BlobId,
        operand: &BlobInfoMergeOperand,
    ) -> Result<(), TypedStoreError> {
        let mut batch = self.batch();
        batch.partial_merge_batch(&self.aggregate_blob_info, [(blob_id, operand.to_bytes())])?;
        batch.write()
    }

    pub fn insert(&self, blob_id: &BlobId, blob_info: &BlobInfo) -> Result<(), TypedStoreError> {
        self.aggregate_blob_info.insert(blob_id, blob_info)
    }

    pub fn remove(&self, blob_id: &BlobId) -> Result<(), TypedStoreError> {
        self.aggregate_blob_info.remove(blob_id)
    }

    pub fn keys(&self) -> Result<Vec<BlobId>, TypedStoreError> {
        self.aggregate_blob_info
            .safe_iter()
            .expect("aggregate_blob_info cf must always exist in storage node")
            .map(|r| r.map(|(k, _)| k))
            .collect()
    }

    pub fn insert_batch<'a>(
        &self,
        batch: &mut DBBatch,
        new_vals: impl IntoIterator<Item = (&'a BlobId, &'a BlobInfo)>,
    ) -> Result<(), TypedStoreError> {
        batch.insert_batch(&self.aggregate_blob_info, new_vals)?;
        Ok(())
    }

    pub fn insert_per_object_batch<'a>(
        &self,
        batch: &mut DBBatch,
        new_vals: impl IntoIterator<Item = (&'a ObjectID, &'a PerObjectBlobInfo)>,
    ) -> Result<(), TypedStoreError> {
        batch.insert_batch(&self.per_object_blob_info, new_vals)?;
        Ok(())
    }

    /// Returns the storage pool info for the given storage pool ID.
    #[cfg(test)]
    pub fn get_storage_pool_info(
        &self,
        storage_pool_id: &ObjectID,
    ) -> Result<Option<StoragePoolInfo>, TypedStoreError> {
        self.storage_pool_info.get(storage_pool_id)
    }
}

/// An iterator over the blob info table.
pub(crate) struct BlobInfoIter<B, T: CertifiedBlobInfoApi, I: ?Sized>
where
    I: Iterator<Item = Result<(B, T), TypedStoreError>> + Send,
{
    iter: Box<I>,
    before_epoch: Epoch,
}

impl<B, T: CertifiedBlobInfoApi, I: ?Sized> BlobInfoIter<B, T, I>
where
    I: Iterator<Item = Result<(B, T), TypedStoreError>> + Send,
{
    pub fn new(iter: Box<I>, before_epoch: Epoch) -> Self {
        Self { iter, before_epoch }
    }
}

impl<B, T: CertifiedBlobInfoApi, I: ?Sized> Debug for BlobInfoIter<B, T, I>
where
    I: Iterator<Item = Result<(B, T), TypedStoreError>> + Send,
{
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BlobInfoIter")
            .field("before_epoch", &self.before_epoch)
            .finish()
    }
}

impl<B, T: CertifiedBlobInfoApi, I: ?Sized> Iterator for BlobInfoIter<B, T, I>
where
    I: Iterator<Item = Result<(B, T), TypedStoreError>> + Send,
{
    type Item = Result<(B, T), TypedStoreError>;

    fn next(&mut self) -> Option<Self::Item> {
        for item in self.iter.by_ref() {
            let Ok((_, blob_info)) = &item else {
                return Some(item);
            };

            // The iterator should return blobs that are certified before `before_epoch` and
            // are valid and remain certified at `before_epoch`.
            //
            // It is important to only return certified blobs certified before `before_epoch`
            // because we don't want to fetch blobs that are just certified at `before_epoch`.
            if matches!(
                blob_info.initial_certified_epoch(),
                Some(initial_certified_epoch) if initial_certified_epoch < self.before_epoch
            ) && blob_info.is_certified(self.before_epoch)
            {
                return Some(item);
            }
        }
        None
    }
}

pub(super) trait ToBytes: Serialize + Sized {
    /// Converts the value to a `Vec<u8>`.
    ///
    /// Uses BCS encoding (which is assumed to succeed) by default.
    fn to_bytes(&self) -> Vec<u8> {
        bcs::to_bytes(self).expect("value must be BCS-serializable")
    }
}
trait Mergeable: ToBytes + Debug + DeserializeOwned + Serialize + Sized {
    type MergeOperand: Debug + DeserializeOwned + ToBytes;
    type Key: Debug + DeserializeOwned + std::fmt::Display;

    /// Updates the existing blob info with the provided merge operand and returns the result.
    ///
    /// Returns the preexisting value if the merge fails. An error is logged in this case.
    #[must_use]
    fn merge_with(self, operand: Self::MergeOperand) -> Self;

    /// Creates a new object of `Self` applying the merge operand without preexisting value.
    ///
    /// Returns `None` if the merge fails. An error is logged in this case.
    #[must_use]
    fn merge_new(operand: Self::MergeOperand) -> Option<Self>;

    /// Updates the (optionally) existing blob info with the provided merge operand and returns the
    /// result.
    ///
    /// Returns the preexisting value if the merge fails. An error is logged in this case.
    #[must_use]
    fn merge(existing_val: Option<Self>, operand: Self::MergeOperand) -> Option<Self> {
        match existing_val {
            Some(existing_val) => Some(existing_val.merge_with(operand)),
            None => Self::merge_new(operand),
        }
    }
}

/// Trait defining methods for retrieving information about a certified blob.
#[enum_dispatch]
pub(crate) trait CertifiedBlobInfoApi {
    /// Returns true iff there exists at least one non-expired and certified deletable or permanent
    /// `Blob` object.
    fn is_certified(&self, current_epoch: Epoch) -> bool;

    /// Returns the epoch at which this blob was first certified.
    ///
    /// Returns `None` if it isn't certified.
    fn initial_certified_epoch(&self) -> Option<Epoch>;
}

/// Trait defining methods for retrieving information about a blob.
// NB: Before adding functions to this trait, think twice if you really need it as it needs to be
// implementable by future internal representations of the blob status as well.
#[enum_dispatch]
pub(crate) trait BlobInfoApi: CertifiedBlobInfoApi {
    /// Returns a boolean indicating whether the metadata of the blob is stored.
    fn is_metadata_stored(&self) -> bool;

    /// Returns true iff there exists at least one non-expired deletable or permanent `Blob` object.
    fn is_registered(&self, current_epoch: Epoch) -> bool;

    /// Returns true iff the data of the blob can be deleted at the given epoch. The default
    /// implementation simply checks if the blob is registered in that epoch.
    fn can_data_be_deleted(&self, current_epoch: Epoch) -> bool {
        !self.is_registered(current_epoch)
    }

    /// Returns true iff the *blob info* can be deleted at the given epoch. This is a stronger
    /// condition than whether the data can be deleted as it also checks that no deletable blob
    /// objects exist in the per-object blob info table.
    fn can_blob_info_be_deleted(&self, current_epoch: Epoch) -> bool;

    /// Returns the epoch and the event through which this blob was marked invalid.
    ///
    /// Returns `None` if it isn't invalid.
    fn invalidation(&self) -> Option<(Epoch, EventID)>;

    /// Returns the event through which this blob was marked invalid.
    ///
    /// Returns `None` if it isn't invalid.
    fn invalidation_event(&self) -> Option<EventID> {
        self.invalidation().map(|(_, event)| event)
    }

    /// Converts the blob information to a `BlobStatus` object.
    fn to_blob_status(&self, current_epoch: Epoch) -> BlobStatus;
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
pub(super) struct BlobStatusChangeInfo {
    pub(super) blob_id: BlobId,
    pub(super) deletable: bool,
    pub(super) epoch: Epoch,
    pub(super) end_epoch: Epoch,
    pub(super) status_event: EventID,
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
pub(super) enum BlobStatusChangeType {
    Register,
    Certify,
    // INV: Can only be applied to a certified blob.
    Extend,
    Delete { was_certified: bool },
}

/// Change info for storage pool blob events.
///
/// Unlike `BlobStatusChangeInfo`, this does not carry `end_epoch` because the lifetime of pool
/// blobs is determined by the pool's end_epoch (tracked in `storage_pool_end_epochs`), not by
/// the individual blob's end_epoch at registration time.
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
pub(super) struct PooledBlobChangeInfo {
    pub(super) blob_id: BlobId,
    pub(super) epoch: Epoch,
    pub(super) storage_pool_id: ObjectID,
    pub(super) status_event: EventID,
}

trait ChangeTypeAndInfo {
    fn change_type(&self) -> BlobStatusChangeType;
    fn change_info(&self) -> BlobStatusChangeInfo;

    fn to_blob_info_merge_operand(&self) -> BlobInfoMergeOperand {
        BlobInfoMergeOperand::ChangeStatus {
            change_type: self.change_type(),
            change_info: self.change_info(),
        }
    }
}

impl ChangeTypeAndInfo for BlobRegistered {
    fn change_type(&self) -> BlobStatusChangeType {
        BlobStatusChangeType::Register
    }

    fn change_info(&self) -> BlobStatusChangeInfo {
        BlobStatusChangeInfo {
            blob_id: self.blob_id,
            deletable: self.deletable,
            epoch: self.epoch,
            end_epoch: self.end_epoch,
            status_event: self.event_id,
        }
    }
}

impl ChangeTypeAndInfo for BlobCertified {
    fn change_type(&self) -> BlobStatusChangeType {
        if self.is_extension {
            BlobStatusChangeType::Extend
        } else {
            BlobStatusChangeType::Certify
        }
    }

    fn change_info(&self) -> BlobStatusChangeInfo {
        BlobStatusChangeInfo {
            blob_id: self.blob_id,
            deletable: self.deletable,
            epoch: self.epoch,
            end_epoch: self.end_epoch,
            status_event: self.event_id,
        }
    }
}

impl ChangeTypeAndInfo for BlobDeleted {
    fn change_type(&self) -> BlobStatusChangeType {
        BlobStatusChangeType::Delete {
            was_certified: self.was_certified,
        }
    }

    fn change_info(&self) -> BlobStatusChangeInfo {
        BlobStatusChangeInfo {
            blob_id: self.blob_id,
            deletable: true,
            epoch: self.epoch,
            end_epoch: self.end_epoch,
            status_event: self.event_id,
        }
    }
}

pub(super) trait PooledChangeTypeAndInfo {
    fn change_type(&self) -> BlobStatusChangeType;
    fn change_info(&self) -> PooledBlobChangeInfo;

    fn to_blob_info_merge_operand(&self) -> BlobInfoMergeOperand {
        BlobInfoMergeOperand::PooledBlobChangeStatus {
            change_type: self.change_type(),
            change_info: self.change_info(),
        }
    }
}

impl PooledChangeTypeAndInfo for PooledBlobRegistered {
    fn change_type(&self) -> BlobStatusChangeType {
        BlobStatusChangeType::Register
    }

    fn change_info(&self) -> PooledBlobChangeInfo {
        PooledBlobChangeInfo {
            blob_id: self.blob_id,
            epoch: self.epoch,
            storage_pool_id: self.storage_pool_id,
            status_event: self.event_id,
        }
    }
}

impl PooledChangeTypeAndInfo for PooledBlobCertified {
    fn change_type(&self) -> BlobStatusChangeType {
        BlobStatusChangeType::Certify
    }

    fn change_info(&self) -> PooledBlobChangeInfo {
        PooledBlobChangeInfo {
            blob_id: self.blob_id,
            epoch: self.epoch,
            storage_pool_id: self.storage_pool_id,
            status_event: self.event_id,
        }
    }
}

impl PooledChangeTypeAndInfo for PooledBlobDeleted {
    fn change_type(&self) -> BlobStatusChangeType {
        BlobStatusChangeType::Delete {
            was_certified: self.was_certified,
        }
    }

    fn change_info(&self) -> PooledBlobChangeInfo {
        PooledBlobChangeInfo {
            blob_id: self.blob_id,
            epoch: self.epoch,
            storage_pool_id: self.storage_pool_id,
            status_event: self.event_id,
        }
    }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
pub(super) enum BlobInfoMergeOperand {
    MarkMetadataStored(bool),
    MarkInvalid {
        epoch: Epoch,
        status_event: EventID,
    },
    ChangeStatus {
        change_type: BlobStatusChangeType,
        change_info: BlobStatusChangeInfo,
    },
    // Adding a new variant should be fine as it does not affect the serialization of existing
    // variants.
    DeletableExpired {
        was_certified: bool,
    },
    PermanentExpired {
        was_certified: bool,
    },
    /// A status change for a blob in a storage pool.
    PooledBlobChangeStatus {
        change_type: BlobStatusChangeType,
        change_info: PooledBlobChangeInfo,
    },
    /// A blob in a storage pool has expired (pool lifetime ended).
    PoolExpired {
        storage_pool_id: ObjectID,
        was_certified: bool,
    },
    /// Records the encoding committed by the blob ID after applying its registration.
    RecordEncoding(EncodingType),
}

impl ToBytes for BlobInfoMergeOperand {}

impl BlobInfoMergeOperand {
    #[cfg(test)]
    pub fn new_change_for_testing(
        change_type: BlobStatusChangeType,
        deletable: bool,
        epoch: Epoch,
        end_epoch: Epoch,
        status_event: EventID,
    ) -> Self {
        Self::ChangeStatus {
            change_type,
            change_info: BlobStatusChangeInfo {
                blob_id: walrus_core::test_utils::blob_id_from_u64(42),
                deletable,
                epoch,
                end_epoch,
                status_event,
            },
        }
    }
}

impl From<&InvalidBlobId> for BlobInfoMergeOperand {
    fn from(value: &InvalidBlobId) -> Self {
        let InvalidBlobId {
            epoch,
            event_id,
            blob_id: _,
        } = value;
        Self::MarkInvalid {
            epoch: *epoch,
            status_event: *event_id,
        }
    }
}

impl From<&BlobEvent> for BlobInfoMergeOperand {
    fn from(value: &BlobEvent) -> Self {
        match value {
            BlobEvent::Registered(event) => event.to_blob_info_merge_operand(),
            BlobEvent::Certified(event) => event.to_blob_info_merge_operand(),
            BlobEvent::Deleted(event) => event.to_blob_info_merge_operand(),
            BlobEvent::InvalidBlobID(event) => event.into(),
            BlobEvent::DenyListBlobDeleted(_) => {
                // TODO (WAL-424): Implement DenyListBlobDeleted event handling.
                // Note: It's fine to panic here with a todo!, because in order to trigger this
                // event, we need f+1 signatures and until the Rust integration is implemented no
                // such event should be emitted.
                todo!("DenyListBlobDeleted event handling is not yet implemented");
            }
            BlobEvent::PooledBlobRegistered(event) => event.to_blob_info_merge_operand(),
            BlobEvent::PooledBlobCertified(event) => event.to_blob_info_merge_operand(),
            BlobEvent::PooledBlobDeleted(event) => event.to_blob_info_merge_operand(),
        }
    }
}

/// Represents the status of a blob.
///
/// Currently only used for testing.
#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
#[repr(u8)]
#[cfg(test)]
pub(super) enum BlobCertificationStatus {
    Registered,
    Certified,
    Invalid,
}

#[cfg(test)]
impl PartialOrd for BlobCertificationStatus {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

#[cfg(test)]
impl Ord for BlobCertificationStatus {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        use std::cmp::Ordering::*;

        use BlobCertificationStatus::*;

        match (self, other) {
            (Registered, Certified) | (Registered, Invalid) | (Certified, Invalid) => Less,
            (left, right) if left == right => Equal,
            _ => Greater,
        }
    }
}

/// Internal representation of the aggregate blob information for use in the database etc. Use
/// [`walrus_storage_node_client::api::BlobStatus`] for anything public facing (e.g., communication
/// to the client).
#[enum_dispatch(CertifiedBlobInfoApi)]
#[enum_dispatch(BlobInfoApi)]
#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
pub(crate) enum BlobInfo {
    V1(BlobInfoV1),
    V2(BlobInfoV2),
    V3(BlobInfoV3),
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
pub(crate) struct BlobInfoV3 {
    encoding_type: EncodingType,
    status: BlobInfoV2,
}

impl CertifiedBlobInfoApi for BlobInfoV3 {
    fn is_certified(&self, current_epoch: Epoch) -> bool {
        self.status.is_certified(current_epoch)
    }

    fn initial_certified_epoch(&self) -> Option<Epoch> {
        self.status.initial_certified_epoch()
    }
}

impl BlobInfoApi for BlobInfoV3 {
    fn is_metadata_stored(&self) -> bool {
        self.status.is_metadata_stored()
    }

    fn is_registered(&self, current_epoch: Epoch) -> bool {
        self.status.is_registered(current_epoch)
    }

    fn can_blob_info_be_deleted(&self, current_epoch: Epoch) -> bool {
        self.status.can_blob_info_be_deleted(current_epoch)
    }

    fn invalidation(&self) -> Option<(Epoch, EventID)> {
        self.status.invalidation()
    }

    fn to_blob_status(&self, current_epoch: Epoch) -> BlobStatus {
        self.status.to_blob_status(current_epoch)
    }
}

impl BlobInfo {
    /// Returns the encoding recorded by registration. Legacy records imply RS2.
    pub(super) fn explicit_encoding_type(&self) -> Option<EncodingType> {
        match self {
            Self::V1(_) | Self::V2(_) => None,
            Self::V3(info) => Some(info.encoding_type),
        }
    }

    fn with_encoding(self, encoding_type: EncodingType) -> Self {
        let status = match self {
            Self::V1(status) => BlobInfoV2::from(status),
            Self::V2(status) => status,
            Self::V3(info) => {
                debug_assert_eq!(info.encoding_type, encoding_type);
                return Self::V3(info);
            }
        };
        Self::V3(BlobInfoV3 {
            encoding_type,
            status,
        })
    }

    /// Creates a new (permanent) blob for testing purposes.
    #[cfg(test)]
    pub(super) fn new_for_testing(
        end_epoch: Epoch,
        status: BlobCertificationStatus,
        current_status_event: EventID,
        _registered_epoch: Option<Epoch>,
        certified_epoch: Option<Epoch>,
        invalidated_epoch: Option<Epoch>,
    ) -> Self {
        let blob_info = match status {
            BlobCertificationStatus::Invalid => BlobInfoV1::Invalid {
                epoch: invalidated_epoch
                    .expect("invalidated_epoch must be provided for Invalid status"),
                event: current_status_event,
            },

            BlobCertificationStatus::Registered | BlobCertificationStatus::Certified => {
                let permanent_total = PermanentBlobInfo::new_first(end_epoch, current_status_event);
                let permanent_certified = matches!(status, BlobCertificationStatus::Certified)
                    .then(|| permanent_total.clone());
                ValidBlobInfoV1 {
                    permanent_total: Some(permanent_total),
                    permanent_certified,
                    initial_certified_epoch: certified_epoch,
                    ..Default::default()
                }
                .into()
            }
        };
        Self::V1(blob_info)
    }
}

impl ToBytes for BlobInfo {}

impl Mergeable for BlobInfo {
    type MergeOperand = BlobInfoMergeOperand;
    type Key = BlobId;

    fn merge_with(self, operand: Self::MergeOperand) -> Self {
        if let BlobInfoMergeOperand::RecordEncoding(encoding_type) = operand {
            return self.with_encoding(encoding_type);
        }
        match self {
            Self::V1(v1)
                if matches!(
                    operand,
                    BlobInfoMergeOperand::PooledBlobChangeStatus { .. }
                        | BlobInfoMergeOperand::PoolExpired { .. }
                ) =>
            {
                Self::V2(BlobInfoV2::from(v1).merge_with(operand))
            }
            Self::V1(v1) => Self::V1(v1.merge_with(operand)),
            Self::V2(v2) => Self::V2(v2.merge_with(operand)),
            Self::V3(mut info) => {
                info.status = info.status.merge_with(operand);
                Self::V3(info)
            }
        }
    }

    fn merge_new(operand: Self::MergeOperand) -> Option<Self> {
        match &operand {
            // First event for a blob_id is a pool event → create V2.
            BlobInfoMergeOperand::PooledBlobChangeStatus { .. } => {
                BlobInfoV2::merge_new(operand).map(Self::V2)
            }
            // Pool expired is not a valid first event for a blob_id. Adding a branch here to
            // account for possible race condition where pool expire event comes after an explicit
            // blob delete event.
            BlobInfoMergeOperand::PoolExpired { .. } | BlobInfoMergeOperand::RecordEncoding(_) => {
                None
            }
            // First event is a regular event → create V1 (as before).
            BlobInfoMergeOperand::MarkMetadataStored(_)
            | BlobInfoMergeOperand::MarkInvalid { .. }
            | BlobInfoMergeOperand::ChangeStatus { .. }
            | BlobInfoMergeOperand::DeletableExpired { .. }
            | BlobInfoMergeOperand::PermanentExpired { .. } => {
                BlobInfoV1::merge_new(operand).map(Self::V1)
            }
        }
    }
}

mod per_object_blob_info {
    use super::*;

    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
    pub(crate) struct PerObjectBlobInfoMergeOperand {
        pub change_type: BlobStatusChangeType,
        pub change_info: BlobStatusChangeInfo,
    }

    impl ToBytes for PerObjectBlobInfoMergeOperand {}

    impl PerObjectBlobInfoMergeOperand {
        pub fn from_blob_info_merge_operand(
            blob_info_merge_operand: BlobInfoMergeOperand,
        ) -> Option<Self> {
            let BlobInfoMergeOperand::ChangeStatus {
                change_type,
                change_info,
            } = blob_info_merge_operand
            else {
                return None;
            };
            Some(Self {
                change_type,
                change_info,
            })
        }
    }

    impl<T: ChangeTypeAndInfo> From<&T> for PerObjectBlobInfoMergeOperand {
        fn from(value: &T) -> Self {
            Self {
                change_type: value.change_type(),
                change_info: value.change_info(),
            }
        }
    }

    /// Trait defining methods for retrieving information about a blob object.
    // NB: Before adding functions to this trait, think twice if you really need it as it needs to
    // be implementable by future internal representations of the per-object blob status as well.
    #[enum_dispatch]
    #[allow(dead_code)]
    pub(crate) trait PerObjectBlobInfoApi: CertifiedBlobInfoApi {
        /// Returns the blob ID associated with this object.
        fn blob_id(&self) -> BlobId;
        /// Returns true iff the object is deletable.
        fn is_deletable(&self) -> bool;
        /// Returns true iff the object is not expired and not deleted.
        fn is_registered(&self, current_epoch: Epoch) -> bool;
        /// Returns true iff the object is already deleted.
        fn is_deleted(&self) -> bool;
    }

    #[enum_dispatch(CertifiedBlobInfoApi)]
    #[enum_dispatch(PerObjectBlobInfoApi)]
    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
    pub(crate) enum PerObjectBlobInfo {
        V1(PerObjectBlobInfoV1),
    }

    impl PerObjectBlobInfo {
        #[cfg(test)]
        pub(crate) fn new_for_testing(
            blob_id: BlobId,
            registered_epoch: Epoch,
            certified_epoch: Option<Epoch>,
            end_epoch: Epoch,
            deletable: bool,
            event: EventID,
            deleted: bool,
        ) -> Self {
            Self::V1(PerObjectBlobInfoV1 {
                blob_id,
                registered_epoch,
                certified_epoch,
                end_epoch,
                deletable,
                event,
                deleted,
            })
        }
    }

    impl ToBytes for PerObjectBlobInfo {}

    impl Mergeable for PerObjectBlobInfo {
        type MergeOperand = PerObjectBlobInfoMergeOperand;
        type Key = ObjectID;

        fn merge_with(self, operand: Self::MergeOperand) -> Self {
            match self {
                Self::V1(value) => Self::V1(value.merge_with(operand)),
            }
        }

        fn merge_new(operand: Self::MergeOperand) -> Option<Self> {
            PerObjectBlobInfoV1::merge_new(operand).map(Self::from)
        }
    }

    #[derive(Debug, Deserialize, Serialize, PartialEq, Eq, Clone)]
    pub(crate) struct PerObjectBlobInfoV1 {
        /// The blob ID.
        pub blob_id: BlobId,
        /// The epoch in which the blob has been registered.
        pub registered_epoch: Epoch,
        /// The epoch in which the blob was first certified, `None` if the blob is uncertified.
        pub certified_epoch: Option<Epoch>,
        /// The epoch in which the blob expires.
        pub end_epoch: Epoch,
        /// Whether the blob is deletable.
        pub deletable: bool,
        /// The ID of the last blob event related to this object.
        pub event: EventID,
        /// Whether the blob has been deleted.
        pub deleted: bool,
    }

    impl CertifiedBlobInfoApi for PerObjectBlobInfoV1 {
        fn is_certified(&self, current_epoch: Epoch) -> bool {
            self.is_registered(current_epoch)
                && self
                    .certified_epoch
                    .is_some_and(|epoch| epoch <= current_epoch)
        }

        fn initial_certified_epoch(&self) -> Option<Epoch> {
            self.certified_epoch
        }
    }

    impl PerObjectBlobInfoApi for PerObjectBlobInfoV1 {
        fn blob_id(&self) -> BlobId {
            self.blob_id
        }

        fn is_deletable(&self) -> bool {
            self.deletable
        }

        fn is_registered(&self, current_epoch: Epoch) -> bool {
            self.end_epoch > current_epoch && !self.deleted
        }

        fn is_deleted(&self) -> bool {
            self.deleted
        }
    }

    impl ToBytes for PerObjectBlobInfoV1 {}

    impl Mergeable for PerObjectBlobInfoV1 {
        type MergeOperand = PerObjectBlobInfoMergeOperand;
        type Key = ObjectID;

        fn merge_with(
            mut self,
            PerObjectBlobInfoMergeOperand {
                change_type,
                change_info,
            }: PerObjectBlobInfoMergeOperand,
        ) -> Self {
            assert_eq!(
                self.blob_id, change_info.blob_id,
                "blob ID mismatch in merge operand"
            );
            assert_eq!(
                self.deletable, change_info.deletable,
                "deletable mismatch in merge operand"
            );
            assert!(
                !self.deleted,
                "attempt to update an already deleted blob {}",
                self.blob_id
            );
            self.event = change_info.status_event;
            match change_type {
                // We ensure that the blob info is only updated a single time for each event. So if
                // we see a duplicated registered or certified event for the some object, this is a
                // serious bug somewhere.
                BlobStatusChangeType::Register => {
                    panic!(
                        "cannot register an already registered blob {}",
                        self.blob_id
                    );
                }
                BlobStatusChangeType::Certify => {
                    assert!(
                        self.certified_epoch.is_none(),
                        "cannot certify an already certified blob {}",
                        self.blob_id
                    );
                    self.certified_epoch = Some(change_info.epoch);
                }
                BlobStatusChangeType::Extend => {
                    assert!(
                        self.certified_epoch.is_some(),
                        "cannot extend an uncertified blob {}",
                        self.blob_id
                    );
                    self.end_epoch = change_info.end_epoch;
                }
                BlobStatusChangeType::Delete { was_certified } => {
                    assert_eq!(self.certified_epoch.is_some(), was_certified);
                    self.deleted = true;
                }
            }
            self
        }

        fn merge_new(operand: Self::MergeOperand) -> Option<Self> {
            let PerObjectBlobInfoMergeOperand {
                change_type: BlobStatusChangeType::Register,
                change_info:
                    BlobStatusChangeInfo {
                        blob_id,
                        deletable,
                        epoch,
                        end_epoch,
                        status_event,
                    },
            } = operand
            else {
                tracing::error!(
                    ?operand,
                    "encountered an update other than 'register' for an untracked blob object"
                );
                debug_assert!(
                    false,
                    "encountered an update other than 'register' for an untracked blob object: \
                    {operand:?}"
                );
                return None;
            };
            Some(Self {
                blob_id,
                registered_epoch: epoch,
                certified_epoch: None,
                end_epoch,
                deletable,
                event: status_event,
                deleted: false,
            })
        }
    }
}

fn deserialize_from_db<'de, T>(data: &'de [u8]) -> Option<T>
where
    T: Deserialize<'de>,
{
    bcs::from_bytes(data)
        .inspect_err(|error| {
            tracing::error!(
                ?error,
                ?data,
                "failed to deserialize value stored in database"
            )
        })
        .ok()
}

#[tracing::instrument(
    level = Level::DEBUG,
    skip_all,
    fields(existing_val = existing_val.is_some(), key = tracing::field::Empty)
)]
fn merge_mergeable<T: Mergeable>(
    key: &[u8],
    existing_val: Option<&[u8]>,
    operands: &MergeOperands,
) -> Option<Vec<u8>> {
    let mut current_val: Option<T> = existing_val.and_then(deserialize_from_db);
    let key_str = if cfg!(debug_assertions) {
        // In debug mode, we deserialize the key for more readable logging.
        bcs::from_bytes::<T::Key>(key)
            .expect("key must be valid")
            .to_string()
    } else {
        format!("{key:?}")
    };
    tracing::Span::current().record("key", &key_str);
    tracing::debug!(operands_count = operands.len(), "merging blob info");

    for operand_bytes in operands {
        let Some(operand) = deserialize_from_db::<T::MergeOperand>(operand_bytes) else {
            continue;
        };
        tracing::trace!(?current_val, ?operand, "applying operand");

        current_val = T::merge(current_val, operand);
    }
    tracing::debug!(final_val = ?current_val, "finished merging blob info");

    current_val.as_ref().map(|value| value.to_bytes())
}
