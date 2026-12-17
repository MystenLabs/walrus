// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

use core::fmt::{self, Display};
use std::{
    collections::HashMap,
    fmt::Debug,
    ops::Bound::{self, Excluded, Included},
    path::Path,
    sync::Arc,
    time::Instant,
};

use anyhow::Context;
use futures::FutureExt as _;
use itertools::Itertools;
use rocksdb::{Options, Transaction};
use serde::{Deserialize, Serialize};
use sui_sdk::types::event::EventID;
use sui_types::base_types::ObjectID;
use tokio::sync::{OwnedRwLockWriteGuard, RwLock};
use typed_store::{
    Map,
    TypedStoreError,
    rocks::{self, DBBatch, DBMap, MetricConf, OptimisticHandle, ReadWriteOptions, RocksDB},
};
use walrus_core::{
    BlobId,
    EncodingType,
    Epoch,
    ShardIndex,
    messages::{SyncShardRequest, SyncShardResponse},
    metadata::{BlobMetadata, VerifiedBlobMetadataWithId},
};
use walrus_sui::types::{BlobEvent, GENESIS_EPOCH, StoragePoolEvent};
use walrus_utils::metrics::Registry;

use self::{
    blob_info::{
        BlobInfo,
        BlobInfoApi,
        BlobInfoIterator,
        BlobInfoTable,
        PerObjectBlobInfo,
        PerObjectBlobInfoIterator,
        PerObjectPooledBlobInfo,
        PerObjectPooledBlobInfoIterator,
    },
    blob_info_snapshot::{
        DecodedSnapshot,
        InvalidBlobInfo,
        SnapshotError,
        SnapshotFormat,
        SnapshotHeader,
        SnapshotStats,
    },
    constants::{
        garbage_collector_last_completed_epoch_key,
        garbage_collector_last_started_epoch_key,
        garbage_collector_table_cf_name,
        metadata_cf_name,
        node_status_cf_name,
        pending_recover_slivers_column_family_name,
        primary_slivers_column_family_name,
        secondary_slivers_column_family_name,
        shard_status_column_family_name,
        shard_sync_progress_column_family_name,
    },
    event_cursor_table::{EventCursorTable, EventIdWithProgress},
    metrics::{CommonDatabaseMetrics, Labels, OperationType},
};
use super::{
    errors::{ShardNotAssigned, SyncShardServiceError},
    metrics::{NodeMetricSet, STATUS_FAILURE, STATUS_SUCCESS},
};
use crate::utils::{self, BatchProcessingResult};

pub(crate) mod blob_info;
pub(crate) mod blob_info_snapshot;
pub(crate) mod constants;

mod database_config;
pub use database_config::{DatabaseConfig, DatabaseTableOptionsFactory};

mod event_cursor_table;
pub(super) use event_cursor_table::EventProgress;
pub(crate) use event_cursor_table::event_cursor_cf_options;

mod event_sequencer;
mod metrics;
mod pending_recover_blobs;
pub(crate) use pending_recover_blobs::PendingRecoverBlob;
use pending_recover_blobs::PendingRecoverBlobsTable;
mod blob_info_snapshot_publication;
pub(crate) use blob_info_snapshot_publication::SnapshotPublication;
use blob_info_snapshot_publication::SnapshotPublicationTable;

mod shard;
mod sliver_store;

pub(crate) use shard::{ShardStatus, ShardStorage};
use sliver_store::SliverStore;
pub(crate) use sliver_store::{PrimarySliverData, SecondarySliverData};

/// The status of the node.
///
/// ```text
///    RecoveryCatchUpWithIncompleteHistory
///       ^                             |
///      /                              |
///     v                               v
/// Standby <--> RecoveryCatchUp --> RecoveryInProgress
///      \          /        ^       /
///       v        v          \     v
///      RecoverMetadata  --> Active
/// ```
// Important: this enum is committed to database. Do not modify the existing fields. Only add new
// fields at the end.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub enum NodeStatus {
    /// The node is up-to-date with events but not a committee member.
    Standby,
    /// The node is a committee member and up-to-date with events.
    Active,
    /// The node is in recovery mode and syncing metadata.
    RecoverMetadata,
    /// The node is in recovery mode and catching up with the chain.
    RecoveryCatchUp,
    /// The node is in recovery mode and recovering missing slivers. The included epoch is the
    /// epoch in which the node started recovering.
    RecoveryInProgress(Epoch),
    /// The node is in recovery mode and catching up with the chain, but the history is incomplete
    /// due to expired event blobs.
    RecoveryCatchUpWithIncompleteHistory {
        /// The first epoch for which all events are available and relevant. When processing events,
        /// we will discard all events issued before this epoch.
        first_complete_epoch: Epoch,
        /// The epoch at which the node started recovering. When processing events, we will include
        /// events for all blobs that expire after this epoch.
        epoch_at_start: Epoch,
    },
}

impl NodeStatus {
    /// Used to convert `NodeStatus` to `i64` for metrics.
    pub fn to_i64(&self) -> i64 {
        match self {
            NodeStatus::Standby => 0,
            NodeStatus::Active => 1,
            NodeStatus::RecoverMetadata => 2,
            NodeStatus::RecoveryCatchUp => 3,
            NodeStatus::RecoveryInProgress(_) => 4,
            NodeStatus::RecoveryCatchUpWithIncompleteHistory { .. } => 5,
        }
    }

    /// Returns `true` if the node is active.
    pub fn is_active(&self) -> bool {
        matches!(self, NodeStatus::Active)
    }

    /// Returns `true` if the node is recovering missing slivers for its shards.
    pub fn is_recovering(&self) -> bool {
        matches!(self, NodeStatus::RecoveryInProgress(_))
    }

    /// Returns `true` if the node is catching up.
    pub fn is_catching_up(&self) -> bool {
        matches!(
            self,
            NodeStatus::RecoveryCatchUp | NodeStatus::RecoveryCatchUpWithIncompleteHistory { .. }
        )
    }

    /// Returns `true` if the node is catching up with incomplete history.
    pub fn is_catching_up_with_incomplete_history(&self) -> bool {
        matches!(
            self,
            NodeStatus::RecoveryCatchUpWithIncompleteHistory { .. }
        )
    }

    /// Returns `true` if a transition from `self` to `new` is a legal node-status transition.
    ///
    /// This is the single source of truth for the node-status state machine. The legal
    /// transitions, besides writing the same variant again (which includes advancing the
    /// [`RecoveryInProgress`][Self::RecoveryInProgress] target epoch), are listed below;
    /// `RecoveryCatchUp*` stands for both `RecoveryCatchUp` and
    /// `RecoveryCatchUpWithIncompleteHistory`. The incomplete-history variant is only entered
    /// from `Standby`, by a fresh node whose earliest event blobs have expired.
    ///
    /// | From                 | To                   | Trigger                                |
    /// |----------------------|----------------------|----------------------------------------|
    /// | `Standby`            | `RecoverMetadata`    | joined the committee                   |
    /// | `Standby`            | `RecoveryCatchUp*`   | lag detected or expired event history  |
    /// | `Active`             | `Standby`            | dropped out of the committee           |
    /// | `Active`             | `RecoveryCatchUp`    | lag detected                           |
    /// | `RecoverMetadata`    | `Active`             | metadata recovery finished             |
    /// | `RecoverMetadata`    | `Standby`            | dropped out of the committee           |
    /// | `RecoverMetadata`    | `RecoveryCatchUp`    | lag detected                           |
    /// | `RecoveryCatchUp*`   | `Standby`            | caught up; not a committee member      |
    /// | `RecoveryCatchUp*`   | `RecoverMetadata`    | caught up; new committee member        |
    /// | `RecoveryCatchUp*`   | `RecoveryInProgress` | caught up; continuing committee member |
    /// | `RecoveryInProgress` | `Active`             | node recovery completed                |
    /// | `RecoveryInProgress` | `Standby`            | dropped out of the committee           |
    /// | `RecoveryInProgress` | `RecoveryCatchUp`    | lag detected                           |
    pub fn can_transition_to(&self, new: &NodeStatus) -> bool {
        use NodeStatus::*;

        // Writing the same variant again is always legal: status writes are idempotent under
        // event replay, and the epoch-change path advances the `RecoveryInProgress` target by
        // rewriting the variant with a newer epoch.
        if std::mem::discriminant(self) == std::mem::discriminant(new) {
            return true;
        }

        matches!(
            (self, new),
            (
                Standby,
                RecoverMetadata | RecoveryCatchUp | RecoveryCatchUpWithIncompleteHistory { .. }
            ) | (Active, Standby | RecoveryCatchUp)
                | (RecoverMetadata, Active | Standby | RecoveryCatchUp)
                | (
                    RecoveryCatchUp | RecoveryCatchUpWithIncompleteHistory { .. },
                    Standby | RecoverMetadata | RecoveryInProgress(_)
                )
                | (RecoveryInProgress(_), Active | Standby | RecoveryCatchUp)
        )
    }
}

#[cfg(test)]
mod node_status_transition_tests {
    use super::*;

    /// All variants, with representative payloads.
    fn all_statuses() -> Vec<NodeStatus> {
        vec![
            NodeStatus::Standby,
            NodeStatus::Active,
            NodeStatus::RecoverMetadata,
            NodeStatus::RecoveryCatchUp,
            NodeStatus::RecoveryInProgress(5),
            NodeStatus::RecoveryCatchUpWithIncompleteHistory {
                first_complete_epoch: 3,
                epoch_at_start: 7,
            },
        ]
    }

    #[test]
    fn same_variant_transitions_are_always_legal() {
        for status in all_statuses() {
            assert!(
                status.can_transition_to(&status),
                "rewriting {status} must be legal"
            );
        }
        // Advancing the recovery target rewrites the variant with a different payload.
        assert!(
            NodeStatus::RecoveryInProgress(5).can_transition_to(&NodeStatus::RecoveryInProgress(8))
        );
    }

    #[test]
    fn transition_table_matches_documentation() {
        use NodeStatus::*;

        let incomplete_history = || RecoveryCatchUpWithIncompleteHistory {
            first_complete_epoch: 3,
            epoch_at_start: 7,
        };
        // (from, to) pairs that are legal besides the same-variant rewrites.
        let legal: Vec<(NodeStatus, NodeStatus)> = vec![
            (Standby, RecoverMetadata),
            (Standby, RecoveryCatchUp),
            (Standby, incomplete_history()),
            (Active, Standby),
            (Active, RecoveryCatchUp),
            (RecoverMetadata, Active),
            (RecoverMetadata, Standby),
            (RecoverMetadata, RecoveryCatchUp),
            (RecoveryCatchUp, Standby),
            (RecoveryCatchUp, RecoverMetadata),
            (RecoveryCatchUp, RecoveryInProgress(5)),
            (incomplete_history(), Standby),
            (incomplete_history(), RecoverMetadata),
            (incomplete_history(), RecoveryInProgress(5)),
            (RecoveryInProgress(5), Active),
            (RecoveryInProgress(5), Standby),
            (RecoveryInProgress(5), RecoveryCatchUp),
        ];

        for from in all_statuses() {
            for to in all_statuses() {
                if std::mem::discriminant(&from) == std::mem::discriminant(&to) {
                    continue;
                }
                let expected = legal.iter().any(|(legal_from, legal_to)| {
                    std::mem::discriminant(legal_from) == std::mem::discriminant(&from)
                        && std::mem::discriminant(legal_to) == std::mem::discriminant(&to)
                });
                assert_eq!(
                    from.can_transition_to(&to),
                    expected,
                    "transition {from} -> {to} should be {}",
                    if expected { "legal" } else { "illegal" },
                );
            }
        }
    }

    #[test]
    fn key_illegal_transitions_are_rejected() {
        use NodeStatus::*;

        // A catching-up node must never jump straight to Active: it exits catch-up only through
        // Standby, RecoverMetadata, or a full recovery.
        assert!(!RecoveryCatchUp.can_transition_to(&Active));
        // Only a catching-up node may start a full recovery.
        assert!(!Active.can_transition_to(&RecoveryInProgress(5)));
        assert!(!Standby.can_transition_to(&RecoveryInProgress(5)));
        // Only a node coming from Standby (joining the committee) recovers metadata mid-epoch.
        assert!(!Active.can_transition_to(&RecoverMetadata));
        // Standby means "up to date but not a member"; becoming Active requires going through
        // metadata recovery.
        assert!(!Standby.can_transition_to(&Active));
    }
}

impl Display for NodeStatus {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            NodeStatus::Standby => write!(f, "Standby"),
            NodeStatus::Active => write!(f, "Active"),
            NodeStatus::RecoverMetadata => write!(f, "RecoverMetadata"),
            NodeStatus::RecoveryCatchUp => write!(f, "RecoveryCatchUp"),
            NodeStatus::RecoveryInProgress(epoch) => write!(f, "RecoveryInProgress ({epoch})"),
            NodeStatus::RecoveryCatchUpWithIncompleteHistory {
                first_complete_epoch: first_epoch,
                epoch_at_start,
            } => write!(
                f,
                "RecoveryCatchUpWithIncompleteHistory \
                (first complete epoch: {first_epoch}, epoch at start: {epoch_at_start})"
            ),
        }
    }
}

/// What repairing a node's invalidated blob IDs from a certified snapshot changed; see
/// [`Storage::repair_invalid_blobs_from_certified_snapshot`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) struct InvalidBlobRepair {
    /// The blobs the certified snapshot marks that the node did not.
    pub added: usize,
    /// The blobs the node marked with another epoch or event than the certified snapshot.
    pub replaced: usize,
    /// The blobs the node marks that the certified snapshot does not; they are left as they are.
    pub extra: usize,
}

/// Storage backing a [`StorageNode`][crate::node::StorageNode].
///
/// Enables storing blob metadata, which is shared across all shards. The method
/// [`shard_storage()`][Self::shard_storage] can be used to retrieve shard-specific storage.
#[derive(Debug, Clone)]
pub struct Storage {
    database: Arc<RocksDB>,
    sliver_store: SliverStore,
    node_status: DBMap<(), NodeStatus>,
    metadata: DBMap<BlobId, BlobMetadata>,
    blob_info: BlobInfoTable,
    event_cursor: EventCursorTable,
    pending_recover_blobs: PendingRecoverBlobsTable,
    snapshot_publication: SnapshotPublicationTable,
    garbage_collector_table: DBMap<String, Epoch>,
    shards: Arc<RwLock<HashMap<ShardIndex, Arc<ShardStorage>>>>,
    db_table_opts_factory: DatabaseTableOptionsFactory,
    metrics: Arc<CommonDatabaseMetrics>,
    metrics_registry: Registry,
}

/// An opaque lock object that can be required to later access the shards map.
pub(crate) struct StorageShardLock {
    // The shards that are currently present in the storage.
    existing_shards: Vec<ShardIndex>,
    // The guard to the shards map.
    shards_guard: OwnedRwLockWriteGuard<HashMap<ShardIndex, Arc<ShardStorage>>>,
}

impl StorageShardLock {
    /// Returns the shards that are currently present in the storage.
    pub fn existing_shards(&self) -> &[ShardIndex] {
        &self.existing_shards
    }

    /// Returns the subset of `new_shards` that are not already present in the locked map.
    pub(crate) fn missing_shards(&self, new_shards: &[ShardIndex]) -> Vec<ShardIndex> {
        new_shards
            .iter()
            .copied()
            .filter(|i| !self.shards_guard.contains_key(i))
            .collect()
    }

    /// Inserts shard storages into the locked map, skipping any indices already present.
    pub(crate) fn insert_shards(&mut self, shard_storages: Vec<(ShardIndex, Arc<ShardStorage>)>) {
        for (shard_index, shard_storage) in shard_storages {
            self.shards_guard
                .entry(shard_index)
                .or_insert(shard_storage);
        }
    }
}

impl Storage {
    /// Opens the storage database located at the specified path, creating the database if absent.
    pub fn open(
        path: &Path,
        db_config: DatabaseConfig,
        metrics_config: MetricConf,
        metrics_registry: Registry,
    ) -> Result<Self, anyhow::Error> {
        let mut db_opts = Options::from(&db_config.global);
        db_opts.create_missing_column_families(true);
        db_opts.create_if_missing(true);

        let db_table_opts_factory = DatabaseTableOptionsFactory::new(db_config.clone(), true);

        let existing_shards_ids = ShardStorage::existing_cf_shards_ids(path, &db_opts);
        tracing::info!(
            "open storage for existing shards IDs: {}",
            existing_shards_ids
                .iter()
                .map(ToString::to_string)
                .join(", ")
        );
        let mut shard_column_families = existing_shards_ids
            .iter()
            .copied()
            .flat_map(|id| {
                [
                    (
                        primary_slivers_column_family_name(id),
                        db_table_opts_factory.shard(),
                    ),
                    (
                        secondary_slivers_column_family_name(id),
                        db_table_opts_factory.shard(),
                    ),
                    (
                        shard_status_column_family_name(id),
                        db_table_opts_factory.shard_status(),
                    ),
                    (
                        shard_sync_progress_column_family_name(id),
                        db_table_opts_factory.shard_sync_progress(),
                    ),
                    (
                        pending_recover_slivers_column_family_name(id),
                        db_table_opts_factory.pending_recover_slivers(),
                    ),
                ]
            })
            .collect::<Vec<_>>();

        let node_status_cf_name = node_status_cf_name();
        let node_status_options = db_table_opts_factory.node_status();
        let metadata_options = db_table_opts_factory.metadata();
        let metadata_cf_name = metadata_cf_name();
        let blob_info_column_families = BlobInfoTable::options(&db_table_opts_factory);
        let (event_cursor_cf_name, event_cursor_options) =
            EventCursorTable::options(&db_table_opts_factory);
        let (pending_recover_blobs_cf_name, pending_recover_blobs_options) =
            PendingRecoverBlobsTable::options(&db_table_opts_factory);
        let (snapshot_publication_cf_name, snapshot_publication_options) =
            SnapshotPublicationTable::options(&db_table_opts_factory);
        let garbage_collector_table_cf_name = garbage_collector_table_cf_name();
        let garbage_collector_table_options = db_table_opts_factory.garbage_collector();

        let expected_column_families: Vec<_> = shard_column_families
            .iter_mut()
            .map(|(name, opts)| (name.as_str(), std::mem::take(opts)))
            .chain([
                (node_status_cf_name, node_status_options),
                (metadata_cf_name, metadata_options),
                (event_cursor_cf_name, event_cursor_options),
                (pending_recover_blobs_cf_name, pending_recover_blobs_options),
                (snapshot_publication_cf_name, snapshot_publication_options),
                (
                    garbage_collector_table_cf_name,
                    garbage_collector_table_options,
                ),
            ])
            .chain(blob_info_column_families)
            .collect::<Vec<_>>();

        let database = if db_config.use_optimistic_transaction_db() {
            rocks::open_cf_opts_optimistic(
                path,
                Some(db_opts),
                metrics_config,
                &expected_column_families,
            )?
        } else {
            rocks::open_cf_opts(
                path,
                Some(db_opts),
                metrics_config,
                &expected_column_families,
            )?
        };

        let sliver_store =
            SliverStore::new_rocksdb(Arc::clone(&database), db_table_opts_factory.clone());

        let node_status = DBMap::reopen(
            &database,
            Some(node_status_cf_name),
            &ReadWriteOptions::default(),
            false,
        )?;
        if node_status.get(&())?.is_none() {
            node_status.insert(&(), &NodeStatus::Standby)?;
        }

        let garbage_collector_table = DBMap::reopen(
            &database,
            Some(garbage_collector_table_cf_name),
            &ReadWriteOptions::default(),
            false,
        )?;
        if garbage_collector_table
            .get(&garbage_collector_last_started_epoch_key())?
            .is_none()
        {
            garbage_collector_table
                .insert(&garbage_collector_last_started_epoch_key(), &GENESIS_EPOCH)?;
        }
        if garbage_collector_table
            .get(&garbage_collector_last_completed_epoch_key())?
            .is_none()
        {
            garbage_collector_table.insert(
                &garbage_collector_last_completed_epoch_key(),
                &GENESIS_EPOCH,
            )?;
        }

        let metadata = DBMap::reopen(
            &database,
            Some(metadata_cf_name),
            &ReadWriteOptions::default(),
            false,
        )?;

        let event_cursor = EventCursorTable::reopen(&database)?;
        let pending_recover_blobs = PendingRecoverBlobsTable::reopen(&database)?;
        let snapshot_publication = SnapshotPublicationTable::reopen(&database)?;
        let blob_info = BlobInfoTable::reopen(
            &database,
            db_config.global.blob_update_lock_count,
            &metrics_registry,
        )?;
        let shards = Arc::new(RwLock::new(
            existing_shards_ids
                .into_iter()
                .map(|id| {
                    ShardStorage::create_or_reopen(
                        id,
                        &database,
                        &sliver_store,
                        &db_table_opts_factory,
                        None,
                        &metrics_registry,
                    )
                    .map(|shard| (id, Arc::new(shard)))
                })
                .collect::<Result<_, _>>()?,
        ));

        let metrics = Arc::new(CommonDatabaseMetrics::new_with_id(
            &metrics_registry,
            "storage".to_owned(),
        ));

        let storage = Self {
            database,
            sliver_store,
            node_status,
            metadata,
            blob_info,
            event_cursor,
            pending_recover_blobs,
            snapshot_publication,
            garbage_collector_table,
            shards,
            db_table_opts_factory,
            metrics,
            metrics_registry,
        };

        // TODO(WAL-1111): Check if this is actually needed.
        storage.enable_auto_compactions(true)?;

        Ok(storage)
    }

    /// Returns a reference to the database.
    pub(crate) fn get_db(&self) -> Arc<RocksDB> {
        self.database.clone()
    }

    pub(crate) fn node_status(&self) -> Result<NodeStatus, TypedStoreError> {
        self.node_status
            .get(&())
            .map(|value| value.expect("node status should always be set"))
    }

    pub(super) fn set_node_status(&self, status: NodeStatus) -> Result<(), TypedStoreError> {
        self.node_status.insert(&(), &status)
    }

    /// Returns the last epochs for which garbage collection was started and completed.
    pub(crate) fn garbage_collector_last_started_and_completed_epochs(
        &self,
    ) -> anyhow::Result<(Epoch, Epoch)> {
        let &[last_started_epoch, last_completed_epoch] =
            &self.garbage_collector_table.multi_get(&[
                garbage_collector_last_started_epoch_key(),
                garbage_collector_last_completed_epoch_key(),
            ])?[..]
        else {
            anyhow::bail!("garbage collector last started and completed epochs not found");
        };
        Ok((
            last_started_epoch.unwrap_or(GENESIS_EPOCH),
            last_completed_epoch.unwrap_or(GENESIS_EPOCH),
        ))
    }

    /// Returns the last epoch for which garbage collection was started.
    #[allow(unused)]
    pub(crate) fn garbage_collector_last_started_epoch(&self) -> Result<Epoch, TypedStoreError> {
        Ok(self
            .garbage_collector_table
            .get(&garbage_collector_last_started_epoch_key())?
            .unwrap_or(GENESIS_EPOCH))
    }

    /// Sets the last epoch for which garbage collection was started.
    pub(crate) fn set_garbage_collector_last_started_epoch(
        &self,
        epoch: Epoch,
    ) -> Result<(), TypedStoreError> {
        self.garbage_collector_table
            .insert(&garbage_collector_last_started_epoch_key(), &epoch)
    }

    /// Returns the highest epoch for which garbage collection was completed.
    pub(crate) fn garbage_collector_last_completed_epoch(&self) -> Result<Epoch, TypedStoreError> {
        Ok(self
            .garbage_collector_table
            .get(&garbage_collector_last_completed_epoch_key())?
            .unwrap_or(GENESIS_EPOCH))
    }

    /// Sets the highest epoch for which garbage collection was completed.
    pub(crate) fn set_garbage_collector_last_completed_epoch(
        &self,
        epoch: Epoch,
    ) -> Result<(), TypedStoreError> {
        #[cfg(msim)]
        sui_macros::fail_point!("gc_set_last_completed_epoch");

        self.garbage_collector_table
            .insert(&garbage_collector_last_completed_epoch_key(), &epoch)
    }

    pub(crate) fn clear_blob_info_table(&self) -> Result<(), TypedStoreError> {
        self.blob_info.clear()
    }

    /// Serializes the snapshotted blob info column families in `format` into `writer`, returning
    /// statistics. Must be called at the post-GC-phase-1 epoch boundary while event processing is
    /// blocked.
    pub(crate) fn write_blob_info_snapshot<W: std::io::Write + std::io::Seek>(
        &self,
        header: &SnapshotHeader,
        format: SnapshotFormat,
        writer: W,
    ) -> Result<SnapshotStats, SnapshotError> {
        self.blob_info.write_snapshot(header, format, writer)
    }

    /// Replaces the blob info tables with the contents of a blob info snapshot, deletes the data
    /// of the blobs it marks invalid, repositions the event cursor, sets the garbage collector's
    /// progress to the snapshot's epoch, and sets the node status to `RecoveryCatchUp`, all in
    /// one atomic write.
    ///
    /// See also [`Self::repair_invalid_blobs_from_certified_snapshot`].
    ///
    /// Only while no component that reads or writes the blob info tables or processes events is
    /// running: offline, or while the node is being constructed. The cursor is placed on the
    /// snapshot's boundary `EpochChangeStart` event rather than after it, so the node processes
    /// that event once more; for a snapshot of the current epoch this lets the node leave catch-up
    /// right away instead of at the next epoch change.
    ///
    /// A blob the snapshot marks invalid loses its metadata, its slivers on every shard of this
    /// node, and its pending-recovery record, as processing its `InvalidBlobID` event would. A
    /// snapshot in a format without invalidated blob IDs marks nothing, so a node loaded from one
    /// keeps the data of blobs invalidated before its boundary until it processes a later event
    /// for them.
    ///
    /// The other blob data stays, and so does the node's record of it: a blob whose aggregate
    /// entry says its metadata is stored keeps an entry, with that flag on the entry the snapshot
    /// rebuilds, or as an untracked blob with metadata stored when the snapshot lists no object
    /// for it, so that garbage collection deletes its data as on a replayed node (see
    /// [`BlobInfoTable::schedule_snapshot_load`]). The data of a blob without such an entry, in a
    /// database whose aggregate table was dropped instead of kept, stays out of reach.
    ///
    /// Returns the number of rebuilt aggregate blob info entries.
    pub(crate) fn load_blob_info_snapshot(
        &self,
        snapshot: &DecodedSnapshot,
    ) -> anyhow::Result<usize> {
        let header = &snapshot.header;
        let boundary_event_index = header
            .event_cursor
            .next_event_index()
            .checked_sub(1)
            .context("the snapshot cursor must be after the boundary event")?;
        // Nothing holds the shard map while no other component runs, which this function
        // requires; a held map therefore means the requirement is not met.
        let shards: Vec<Arc<ShardStorage>> = self
            .shards
            .try_read()
            .map_err(|_| {
                anyhow::anyhow!(
                    "the shard map is in use; a blob info snapshot can only be loaded while no \
                    other component runs"
                )
            })?
            .values()
            .cloned()
            .collect();

        let mut batch = self.node_status.batch();
        let aggregate_count = self.blob_info.schedule_snapshot_load(
            &mut batch,
            header.epoch,
            boundary_event_index,
            &snapshot.per_object,
            &snapshot.per_object_pooled,
            &snapshot.storage_pools,
            snapshot.invalid_blobs(),
        )?;
        for (blob_id, _) in snapshot.invalid_blobs() {
            self.delete_metadata(&mut batch, blob_id, false)?;
            for shard in &shards {
                shard.delete_sliver_pair(&mut batch, blob_id)?;
            }
        }
        self.pending_recover_blobs.schedule_delete(
            &mut batch,
            snapshot.invalid_blobs().iter().map(|(blob_id, _)| blob_id),
        )?;
        self.event_cursor.schedule_reposition_event_cursor(
            &mut batch,
            header.event_cursor.event_id(),
            boundary_event_index,
        )?;
        batch.insert_batch(&self.node_status, [(&(), &NodeStatus::RecoveryCatchUp)])?;
        // The garbage collector's progress belongs to the replaced state. The snapshot was
        // written after the blob info cleanup of its boundary, and a cleanup of a later epoch
        // that the startup check would otherwise rerun must not run on the loaded state before
        // the events in between are replayed.
        batch.insert_batch(
            &self.garbage_collector_table,
            [
                (&garbage_collector_last_started_epoch_key(), &header.epoch),
                (&garbage_collector_last_completed_epoch_key(), &header.epoch),
            ],
        )?;
        batch.write()?;

        // The batch updates neither the in-memory event sequencer nor the cached pending-recovery
        // count; bring both to the new state so that this storage can serve right away, as during
        // the startup bootstrap.
        self.event_cursor
            .reposition_event_cursor(header.event_cursor.event_id(), boundary_event_index)?;
        self.pending_recover_blobs.recount()?;

        Ok(aggregate_count)
    }

    /// Reduces the aggregate blob info table to this node's record of the blobs it holds data
    /// for, in writes of `batch_size` entries; see
    /// [`BlobInfoTable::reduce_to_stored_metadata`]. Only while no component that reads or
    /// writes the blob info tables or processes events is running.
    ///
    /// Returns the number of entries kept and deleted.
    pub(crate) fn reduce_aggregate_blob_info_to_stored_metadata(
        &self,
        batch_size: usize,
    ) -> Result<(usize, usize), TypedStoreError> {
        self.blob_info.reduce_to_stored_metadata(batch_size)
    }

    /// Brings the node's invalidated blob IDs in line with `certified`, the certified snapshot of
    /// the boundary at which the node wrote `own`, when the two differ only in them.
    ///
    /// A blob the certified snapshot marks and the node does not, or marks with another epoch or
    /// event, gets the certified mark (a different mark is replaced), and its metadata, slivers,
    /// and pending-recovery record are deleted, as in a load. Marks the node holds that the
    /// certified snapshot lacks are left alone and counted. Fails without changing anything if
    /// the snapshots are not both in a format with invalidated blob IDs, or differ in the header
    /// or in the object and pool sections: such a node diverges for another reason and is not
    /// touched here.
    ///
    /// Only while no component that reads or writes the blob info tables or processes events is
    /// running, like [`Self::load_blob_info_snapshot`].
    pub(crate) fn repair_invalid_blobs_from_certified_snapshot(
        &self,
        own: &DecodedSnapshot,
        certified: &DecodedSnapshot,
    ) -> anyhow::Result<InvalidBlobRepair> {
        let (Some(own_marks), Some(certified_marks)) =
            (&own.invalid_blobs, &certified.invalid_blobs)
        else {
            anyhow::bail!(
                "both snapshots must carry invalidated blob IDs: the own one is in format version \
                {}, the certified one in format version {}",
                own.format.version(),
                certified.format.version()
            );
        };
        anyhow::ensure!(
            own.header == certified.header,
            "the snapshots have different headers: own {:?}, certified {:?}",
            own.header,
            certified.header
        );
        anyhow::ensure!(
            own.per_object == certified.per_object
                && own.per_object_pooled == certified.per_object_pooled
                && own.storage_pools == certified.storage_pools,
            "the snapshots differ in their object or pool sections, not only in the invalidated \
            blob IDs"
        );
        let certified_ids: std::collections::HashSet<BlobId> = certified_marks
            .iter()
            .map(|(blob_id, _)| *blob_id)
            .collect();
        let extra = own_marks
            .iter()
            .filter(|(blob_id, _)| !certified_ids.contains(blob_id))
            .count();

        // The node's table may have moved on since it wrote `own`, so the marks to apply are
        // decided against the table, not against the file.
        let mut added = Vec::new();
        let mut replaced = Vec::new();
        for (blob_id, InvalidBlobInfo::V1(invalidation)) in certified_marks {
            match self
                .get_blob_info(blob_id)?
                .and_then(|blob_info| blob_info.invalidation())
            {
                Some((epoch, event))
                    if epoch == invalidation.epoch && event == invalidation.event => {}
                Some(_) => replaced.push((*blob_id, invalidation)),
                None => added.push((*blob_id, invalidation)),
            }
        }

        let shards: Vec<Arc<ShardStorage>> = self
            .shards
            .try_read()
            .map_err(|_| {
                anyhow::anyhow!(
                    "the shard map is in use; invalidated blob IDs can only be repaired while no \
                    other component runs"
                )
            })?
            .values()
            .cloned()
            .collect();
        let mut batch = self.node_status.batch();
        // A different mark is replaced by deleting the entry first, because the merge keeps an
        // existing mark; a write batch applies its operations in order.
        self.blob_info.schedule_aggregate_deletions(
            &mut batch,
            replaced.iter().map(|(blob_id, _)| blob_id),
        )?;
        self.blob_info.schedule_invalid_marks(
            &mut batch,
            added
                .iter()
                .chain(&replaced)
                .map(|(blob_id, invalidation)| (blob_id, *invalidation)),
        )?;
        for (blob_id, _) in added.iter().chain(&replaced) {
            self.delete_metadata(&mut batch, blob_id, false)?;
            for shard in &shards {
                shard.delete_sliver_pair(&mut batch, blob_id)?;
            }
        }
        self.pending_recover_blobs.schedule_delete(
            &mut batch,
            added.iter().chain(&replaced).map(|(blob_id, _)| blob_id),
        )?;
        batch.write()?;
        self.pending_recover_blobs.recount()?;

        Ok(InvalidBlobRepair {
            added: added.len(),
            replaced: replaced.len(),
            extra,
        })
    }

    /// Returns lock write access to the shards map, and returns the underlying shard map.
    pub(crate) async fn lock_shards(&self) -> StorageShardLock {
        let shards_guard = self.shards.clone().write_owned().await;
        let existing_shards = shards_guard.keys().cloned().collect::<Vec<_>>();
        StorageShardLock {
            existing_shards,
            shards_guard,
        }
    }

    /// Creates the storage for the specified shards, if it does not exist yet.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn create_storage_for_shards_for_testing(
        &self,
        new_shards: &[ShardIndex],
    ) -> Result<(), TypedStoreError> {
        let mut locked_map = self.lock_shards().await;
        let missing = locked_map.missing_shards(new_shards);
        locked_map.insert_shards(self.create_storage_for_shards(&missing)?);
        Ok(())
    }

    /// Creates shard storages for the given indices without touching the shards map. Safe to
    /// call from `spawn_blocking` while the caller retains the shard-map write guard.
    pub(crate) fn create_storage_for_shards(
        &self,
        new_shards: &[ShardIndex],
    ) -> Result<Vec<(ShardIndex, Arc<ShardStorage>)>, TypedStoreError> {
        let start = Instant::now();
        let labels = Labels {
            collection_name: "shards",
            operation_name: OperationType::Create,
            query_summary: "CREATE shards",
            ..Labels::default()
        };
        tracing::info!(count = new_shards.len(), "creating storage for shards");

        let mut shard_storages = Vec::with_capacity(new_shards.len());
        for &shard_index in new_shards {
            let shard_storage = ShardStorage::create_or_reopen(
                shard_index,
                &self.database,
                &self.sliver_store,
                &self.db_table_opts_factory,
                Some(ShardStatus::None),
                &self.metrics_registry,
            )
            .inspect_err(|error| {
                self.metrics
                    .observe_operation_duration(labels.with_error(error), start.elapsed());
            })?;
            tracing::info!(
                walrus.shard_index = %shard_index,
                "successfully created storage for shard"
            );
            shard_storages.push((shard_index, Arc::new(shard_storage)));
        }

        self.metrics
            .observe_operation_duration(labels.with_response(Ok(&())), start.elapsed());
        Ok(shard_storages)
    }

    #[tracing::instrument(skip_all)]
    pub(crate) async fn remove_storage_for_shards(
        &self,
        removed: &[ShardIndex],
    ) -> Result<(), TypedStoreError> {
        for shard_index in removed {
            tracing::info!(walrus.shard_index = %shard_index, "removing storage for shard");
            // Remove the shard from the map under the lock, then release the lock before
            // deleting column families. Do not hold the `shards` lock when deleting column
            // families, as that is a potentially long-running, blocking operation.
            let shard_storage = {
                let mut shard_map_lock = self.lock_shards().await;
                shard_map_lock.shards_guard.remove(shard_index)
            };
            if let Some(shard_storage) = shard_storage {
                shard_storage.delete_shard_storage()?;
            }
            tracing::info!(
                walrus.shard_index = %shard_index,
                "successfully removed storage for shard"
            );
        }
        Ok(())
    }

    /// Returns the indices of the shards managed by the storage.
    pub async fn existing_shards(&self) -> Vec<ShardIndex> {
        self.shards.read().await.keys().cloned().collect::<Vec<_>>()
    }

    /// Returns a vector of the shard storages managed by the storage.
    pub async fn existing_shard_storages(&self) -> Vec<Arc<ShardStorage>> {
        self.shards
            .read()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>()
    }

    async fn owned_shard_storages(&self) -> Result<Vec<Arc<ShardStorage>>, TypedStoreError> {
        let shards = futures::future::try_join_all(self.shards.read().await.values().map(
            |shard| async move {
                match shard.status().await {
                    Ok(status) => Ok(status.is_owned_by_node().then_some(shard.clone())),
                    Err(error) => Err(error),
                }
            },
        ))
        .await?
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
        Ok(shards)
    }

    /// Returns a handle over the storage for a single shard.
    pub async fn shard_storage(&self, shard: ShardIndex) -> Option<Arc<ShardStorage>> {
        self.shards.read().await.get(&shard).cloned()
    }

    /// Attempts to get the status of the stored shards.
    ///
    /// For each shard, the status is returned if it can be determined, otherwise, `None` is
    /// returned.
    pub async fn list_shard_status(&self) -> HashMap<ShardIndex, Option<ShardStatus>> {
        let shards = self.shards.read().await;
        futures::future::join_all(shards.iter().map(|(shard_id, shard_storage)| async move {
            let status = shard_storage
                .status()
                .await
                .ok()
                .filter(|s| s.is_owned_by_node());
            (*shard_id, status)
        }))
        .await
        .into_iter()
        .collect()
    }

    /// Store the verified metadata without updating blob info. This is only
    /// used during storing metadata for event blobs which are stored without getting registered
    /// first.
    #[tracing::instrument(skip_all)]
    pub fn put_verified_metadata_without_blob_info(
        &self,
        metadata: &VerifiedBlobMetadataWithId,
    ) -> Result<(), TypedStoreError> {
        self.metadata
            .insert(metadata.blob_id(), metadata.metadata())
    }

    /// Store the metadata without updating blob info. This is only used during storing metadata for
    /// event blobs which are stored without getting registered first.
    #[tracing::instrument(skip_all)]
    pub fn update_blob_info_with_metadata(&self, blob_id: &BlobId) -> Result<(), TypedStoreError> {
        let mut batch = self.metadata.batch();
        self.blob_info
            .set_metadata_stored(&mut batch, blob_id, true)?;
        batch.write()
    }

    /// Store the verified metadata.
    ///
    /// This must *not* be called for a blob that is not tracked in the blob-info table.
    #[tracing::instrument(skip_all)]
    pub async fn put_verified_metadata(
        &self,
        metadata: &VerifiedBlobMetadataWithId,
    ) -> Result<(), TypedStoreError> {
        self.put_metadata(metadata.blob_id(), metadata.metadata())
            .await
    }

    // Important: This must *not* be called for a blob that is not tracked in the blob-info table.
    async fn put_metadata(
        &self,
        blob_id: &BlobId,
        metadata: &BlobMetadata,
    ) -> Result<(), TypedStoreError> {
        let start = Instant::now();
        let labels = Labels {
            collection_name: metadata_cf_name(),
            operation_name: OperationType::Insert,
            query_summary: "INSERT metadata BY blob_id, UPDATE blob_info",
            ..Default::default()
        };

        let mut batch = self.metadata.batch();
        batch.insert_batch(&self.metadata, [(blob_id, metadata)])?;
        self.blob_info
            .set_metadata_stored(&mut batch, blob_id, true)?;

        let response = tokio::task::spawn_blocking(move || batch.write())
            .map(utils::unwrap_or_resume_unwind)
            .await;

        self.metrics
            .observe_operation_duration(labels.with_response(response.as_ref()), start.elapsed());
        response
    }

    /// Returns the blob info for `blob_id`.
    #[tracing::instrument(skip_all)]
    pub(crate) fn get_blob_info(
        &self,
        blob_id: &BlobId,
    ) -> Result<Option<BlobInfo>, TypedStoreError> {
        self.blob_info.get(blob_id)
    }

    /// Looks up the encoding stored for a blob ID.
    pub(super) fn get_blob_encoding(
        &self,
        blob_id: &BlobId,
    ) -> Result<Option<EncodingType>, TypedStoreError> {
        if let Some(info) = self.get_blob_info(blob_id)? {
            return Ok(Some(
                info.explicit_encoding_type().unwrap_or(EncodingType::RS2),
            ));
        }

        // Some system blobs store metadata before a registration is observed.
        Ok(self
            .get_metadata(blob_id)?
            .map(|metadata| metadata.metadata().encoding_type()))
    }

    /// Returns the per-object blob info for `object_id`.
    pub(crate) fn get_per_object_info(
        &self,
        object_id: &ObjectID,
    ) -> Result<Option<PerObjectBlobInfo>, TypedStoreError> {
        self.blob_info.get_per_object_info(object_id)
    }

    /// Returns the per-object pooled blob info for `object_id`.
    pub(crate) fn get_per_object_pooled_info(
        &self,
        object_id: &ObjectID,
    ) -> Result<Option<PerObjectPooledBlobInfo>, TypedStoreError> {
        self.blob_info.get_per_object_pooled_info(object_id)
    }

    /// Updates the storage pool info based on a [`StoragePoolEvent`].
    ///
    /// The update is written atomically with `latest_handled_event_index` for crash-restart safety.
    pub(crate) fn update_storage_pool_info(
        &self,
        event_index: u64,
        event: &StoragePoolEvent,
    ) -> Result<(), TypedStoreError> {
        self.blob_info.update_storage_pool_info(event_index, event)
    }

    /// Returns the current event cursor and the next event index.
    #[tracing::instrument(skip_all)]
    pub fn get_event_cursor_and_next_index(
        &self,
    ) -> Result<Option<EventIdWithProgress>, TypedStoreError> {
        self.event_cursor.get_event_cursor_and_next_index()
    }

    /// Updates the blob info for a blob based on the [`BlobEvent`].
    ///
    /// This must be called with monotonically increasing values of the `event_index`, and even
    /// across restarts the same `event_index` must be assigned to the an event. The function in
    /// turn ensures that the corresponding call is idempotent.
    #[tracing::instrument(skip_all)]
    pub fn update_blob_info(
        &self,
        event_index: u64,
        event: &BlobEvent,
    ) -> Result<(), TypedStoreError> {
        if let NodeStatus::RecoveryCatchUpWithIncompleteHistory { epoch_at_start, .. } =
            self.node_status()?
        {
            self.blob_info
                .update_blob_info_during_recovery_with_incomplete_history(
                    event_index,
                    event,
                    epoch_at_start,
                )
        } else {
            self.blob_info.update_blob_info(event_index, event)
        }
    }

    /// Removes expired storage pool info entries.
    pub(crate) async fn process_expired_storage_pools(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        self.blob_info
            .process_expired_storage_pools(current_epoch, node_metrics, batch_size)
            .await
    }

    /// Processes blobs that are expired in the given epoch.
    ///
    /// This function is called during epoch change to clean up the blob info for blob objects that
    /// are no longer valid.
    pub(crate) async fn process_expired_blob_objects(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<()> {
        self.blob_info
            .process_expired_blob_objects(current_epoch, node_metrics, batch_size)
            .await
    }

    /// Deletes the aggregate blob info, metadata, and slivers for blobs that are expired in the
    /// `current_epoch`.
    ///
    /// Processing is done in batches using `spawn_blocking` to avoid blocking the async runtime
    /// and make it possible to abort the task if the node is shutting down.
    ///
    /// Returns `true` if the processing was completed successfully, `false` otherwise.
    #[tracing::instrument(skip_all, fields(walrus.epoch = %current_epoch))]
    pub(crate) async fn delete_expired_blob_data(
        &self,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
        batch_size: usize,
    ) -> anyhow::Result<bool> {
        if self.database.as_optimistic().is_none() {
            tracing::warn!("data deletion is only possible when the DB supports transactions");
            return Ok(false);
        }

        match self.node_status()? {
            NodeStatus::Active => (),
            status => {
                tracing::info!(
                    %status,
                    "data deletion is only performed when the node is active, skipping"
                );
                return Ok(false);
            }
        };

        tracing::info!("starting to delete expired blob data");
        let start_time = Instant::now();
        let shards = Arc::new(
            self.owned_shard_storages()
                .await
                .context("error while collecting shards for data deletion")?,
        );

        let this = self.clone();
        let node_metrics_clone = node_metrics.clone();

        let cleaned_up_blob_id_count =
            utils::process_items_in_batches(move |last_processed_blob_id| {
                this.iterate_and_delete_expired_blob_data(
                    last_processed_blob_id,
                    batch_size,
                    current_epoch,
                    shards.as_ref(),
                    &node_metrics_clone,
                )
            })
            .await?;

        let duration = start_time.elapsed();
        node_metrics
            .garbage_collection_blob_data_deletion_duration_seconds
            .set(duration.as_secs_f64());

        tracing::info!(
            cleaned_up_blob_id_count,
            duration = ?duration,
            "finished deleting expired blob data",
        );

        Ok(true)
    }

    /// Processes a batch of blob info entries and attempts to delete expired blob data.
    ///
    /// Returns the number of blobs that were successfully cleaned up.
    ///
    /// # Errors
    ///
    /// Returns an error if the DB does not support transactions or a DB error occurs while
    /// attempting to create an iterator over the blob info.
    fn iterate_and_delete_expired_blob_data(
        &self,
        mut last_processed_blob_id: Option<BlobId>,
        batch_size: usize,
        current_epoch: Epoch,
        shards: &[Arc<ShardStorage>],
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<utils::BatchProcessingResult<BlobId>> {
        let optimistic_handle = self
            .database
            .as_optimistic()
            .context("blob data deletion is only possible when the DB supports transactions")?;
        let mut modified_count = 0;
        let mut total_count = 0;

        let start_blob_id_bound = last_processed_blob_id.map_or(Bound::Unbounded, Bound::Excluded);
        for result in self
            .blob_info
            .aggregate_blob_info_range_iter(start_blob_id_bound, Bound::Unbounded)?
            .take(batch_size)
        {
            #[cfg(msim)]
            sui_macros::fail_point!("gc_delete_expired_blob_data");

            total_count += 1;
            let (blob_id, blob_info) = match result {
                Ok(values) => values,
                Err(error) => {
                    tracing::warn!(
                        ?error,
                        "encountered a DB error while attempting to delete blob data"
                    );
                    continue;
                }
            };
            last_processed_blob_id = Some(blob_id);

            if !blob_info.can_data_be_deleted(current_epoch) {
                tracing::trace!(
                    %blob_id,
                    "skipping blob that cannot be deleted (still registered)",
                );
                continue;
            }

            // At this point we know that the blob is no longer registered, and we can attempt to
            // delete the related data.
            match self.attempt_to_delete_blob_data_inner(
                &optimistic_handle,
                &blob_id,
                current_epoch,
                shards,
                node_metrics,
            ) {
                Ok(true) => {
                    modified_count += 1;
                }
                Ok(false) => (),
                Err(error) => {
                    tracing::error!(
                        ?error,
                        %blob_id,
                        "encountered an error while attempting to delete blob data"
                    );
                }
            }
        }

        Ok(BatchProcessingResult {
            total_count,
            modified_count,
            last_processed_item: last_processed_blob_id,
        })
    }

    pub(crate) async fn attempt_to_delete_blob_data(
        &self,
        blob_id: &BlobId,
        current_epoch: Epoch,
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<bool> {
        let Some(optimistic_handle) = self.database.as_optimistic() else {
            tracing::warn!("data deletion is only possible when the DB supports transactions");
            return Ok(false);
        };
        let shards = self
            .owned_shard_storages()
            .await
            .context("error while collecting shards for data deletion")?;
        self.attempt_to_delete_blob_data_inner(
            &optimistic_handle,
            blob_id,
            current_epoch,
            &shards,
            node_metrics,
        )
    }

    /// Attempts to delete the blob data for the given blob ID.
    ///
    /// Returns true if the blob data was deleted, false otherwise.
    #[tracing::instrument(
        skip_all,
        fields(walrus.blob_id = %blob_id, walrus.current_epoch = %current_epoch),
    )]
    fn attempt_to_delete_blob_data_inner(
        &self,
        optimistic_handle: &OptimisticHandle<'_>,
        blob_id: &BlobId,
        current_epoch: Epoch,
        shards: &[Arc<ShardStorage>],
        node_metrics: &NodeMetricSet,
    ) -> anyhow::Result<bool> {
        // Event updates write the blob info with plain write batches. RocksDB's default optimistic
        // validation checks for conflicts before the transaction's write joins the write queue
        // (facebook/rocksdb#14168), so a batch that is in flight at the check, or starts right
        // after it, can be ordered before the deletion below and erased by it, while its event
        // counts as handled. Event updates hold this blob ID's lock for their whole write, so
        // holding it here keeps the two apart.
        let _blob_updates = self.blob_info.lock_blob_updates(blob_id, "deletion");
        let transaction = optimistic_handle.transaction();
        let Some(blob_info) = self
            .blob_info
            .get_for_update_in_transaction(&transaction, blob_id)?
        else {
            tracing::warn!("blob info not found when attempting to delete expired blob data");
            return Ok(false);
        };
        if !blob_info.can_data_be_deleted(current_epoch) {
            tracing::debug!(
                "attempting to delete expired blob data, but blob can no longer be deleted"
            );
            return Ok(false);
        }

        // The bytes of the blob info snapshot this node is publishing have no blob-info entry of
        // their own until the snapshot certifies, so an expired entry for the same blob ID (left
        // by a registration of the same content by someone else) must not take them down: the
        // boundary reconciliation owns them while the publication record names them. The record
        // is read inside the transaction, so a record written concurrently conflicts with this
        // deletion instead of racing it.
        if self
            .snapshot_publication
            .get_for_update_in_transaction(&transaction)?
            .is_some_and(|record| record.blob_id() == *blob_id)
        {
            tracing::info!("skipping the deletion of the blob data of a live snapshot publication");
            return Ok(false);
        }

        // At this point we are sure that the blob is no longer registered and can actually delete
        // the data. If the blob is reregistered outside this transaction, the transaction will
        // fail.
        if blob_info.can_blob_info_be_deleted(current_epoch) {
            // It is possible that there are still (expired) deletable blob objects for this blob
            // ID. In that case, we should not delete the aggregate blob info yet.
            tracing::debug!("deleting aggregate blob info");
            self.blob_info
                .delete_in_transaction(&transaction, blob_id)?;
        }
        tracing::debug!("deleting blob data");
        self.delete_blob_data_in_transaction(&transaction, blob_id, shards)?;

        if let Err(error) = transaction.commit() {
            if matches!(
                error.kind(),
                rocksdb::ErrorKind::Busy | rocksdb::ErrorKind::TryAgain
            ) {
                tracing::debug!(
                    %error,
                    "deleting blob data failed due to a conflict, skipping deletion"
                );
            } else {
                tracing::warn!(?error, "encountered an error while committing transaction");
            }

            // Record failed deletion in metrics.
            walrus_utils::with_label!(
                node_metrics.garbage_collection_blob_data_deletion_attempts_total,
                STATUS_FAILURE
            )
            .inc();

            // Returning successfully here because it doesn't matter if the deletion failed.
            // The data will simply be deleted in a future garbage-collection process.
            return Ok(false);
        }

        // Record successful deletion in metrics.
        walrus_utils::with_label!(
            node_metrics.garbage_collection_blob_data_deletion_attempts_total,
            STATUS_SUCCESS
        )
        .inc();
        Ok(true)
    }

    /// Repositions the event cursor to the specified event index.
    pub(crate) fn reposition_event_cursor(
        &self,
        event_index: u64,
        cursor: EventID,
    ) -> Result<(), TypedStoreError> {
        self.event_cursor
            .reposition_event_cursor(cursor, event_index)
    }

    /// Advances the event cursor to the most recent, sequential event observed.
    ///
    /// The `event_index` is a sequential index following the order in which cursors were observed
    /// from the chain starting with 0 for the very first event of the package.
    ///
    /// For calls to this function such as `(0, cursor0), (2, cursor2), (1, cursor1)`, the cursor
    /// will advance to `cursor0` after the first call since it is the first in next in the
    /// sequence; will remain at `cursor0` after the next call since `cursor2` is not the next in
    /// sequence; and will advance to cursor2 after the 3rd call, since `cursor1` fills the gap as
    /// identified by its sequence number.
    #[tracing::instrument(skip_all)]
    pub(crate) fn maybe_advance_event_cursor(
        &self,
        event_index: u64,
        cursor: &EventID,
    ) -> Result<EventProgress, TypedStoreError> {
        self.event_cursor
            .maybe_advance_event_cursor(event_index, cursor)
    }

    pub(crate) fn get_sequentially_processed_event_count(&self) -> Result<u64, TypedStoreError> {
        self.event_cursor.get_sequentially_processed_event_count()
    }

    /// Returns true if the metadata for the specified blob is stored.
    #[tracing::instrument(skip_all)]
    pub fn has_metadata(&self, blob_id: &BlobId) -> Result<bool, TypedStoreError> {
        Ok(self
            .get_blob_info(blob_id)?
            .as_ref()
            .map(BlobInfo::is_metadata_stored)
            .unwrap_or_default())
    }

    /// Gets the metadata for a given [`BlobId`] or None.
    #[tracing::instrument(skip_all)]
    pub fn get_metadata(
        &self,
        blob_id: &BlobId,
    ) -> Result<Option<VerifiedBlobMetadataWithId>, TypedStoreError> {
        let start = Instant::now();
        let labels = Labels {
            collection_name: metadata_cf_name(),
            operation_name: OperationType::Get,
            query_summary: "GET metadata BY blob_id",
            ..Labels::default()
        };

        let response = self.metadata.get(blob_id);

        self.metrics
            .observe_operation_duration(labels.with_response(response.as_ref()), start.elapsed());

        Ok(response?
            .map(|inner| VerifiedBlobMetadataWithId::new_verified_unchecked(*blob_id, inner)))
    }

    /// Deletes the metadata and slivers for the provided [`BlobId`] from the storage.
    ///
    /// This *does not* update the blob-info table in any way.
    ///
    /// **Important**: This does not prevent the blob info from being updated concurrently and thus
    /// must only be used if the blob cannot be reregistered, for example for invalid blobs.
    #[tracing::instrument(skip_all)]
    pub async fn delete_blob_data(&self, blob_id: &BlobId) -> Result<(), TypedStoreError> {
        let mut batch = self.metadata.batch();
        self.delete_metadata(&mut batch, blob_id, false)?;
        self.delete_slivers(&mut batch, blob_id).await?;
        batch.write()?;
        Ok(())
    }

    /// Deletes the metadata for the provided [`BlobId`].
    fn delete_metadata(
        &self,
        batch: &mut DBBatch,
        blob_id: &BlobId,
        update_blob_info: bool,
    ) -> Result<(), TypedStoreError> {
        batch.delete_batch(&self.metadata, [blob_id])?;
        if update_blob_info {
            self.blob_info.set_metadata_stored(batch, blob_id, false)?;
        }
        Ok(())
    }

    /// Deletes the slivers on all shards for the provided [`BlobId`].
    async fn delete_slivers(
        &self,
        batch: &mut DBBatch,
        blob_id: &BlobId,
    ) -> Result<(), TypedStoreError> {
        for shard in self.existing_shard_storages().await {
            shard.delete_sliver_pair(batch, blob_id)?;
        }
        Ok(())
    }

    /// Deletes the metadata and slivers for the provided [`BlobId`] from the storage within a DB
    /// transaction.
    ///
    /// This *does not* update the blob-info table in any way.
    fn delete_blob_data_in_transaction(
        &self,
        transaction: &Transaction<'_, rocksdb::OptimisticTransactionDB>,
        blob_id: &BlobId,
        shards: &[Arc<ShardStorage>],
    ) -> anyhow::Result<()> {
        transaction.delete_cf(
            &self.metadata.cf().expect("metadata CF must always exist"),
            blob_id,
        )?;
        for shard in shards {
            shard.delete_sliver_pair_in_transaction(transaction, blob_id)?;
        }
        Ok(())
    }

    /// Returns whether both sliver types are stored for `blob_id` in every required shard.
    ///
    /// The operation is delegated as one unit so storage backends that index a blob across shards
    /// can answer it without issuing one lookup per shard.
    pub(crate) async fn contains_sliver_pairs_in_all(
        &self,
        blob_id: &BlobId,
        required_shards: &[ShardIndex],
    ) -> Result<bool, TypedStoreError> {
        let shard_stores = {
            let shards = self.shards.read().await;
            let mut stores = Vec::with_capacity(required_shards.len());
            for shard in required_shards {
                let Some(storage) = shards.get(shard) else {
                    tracing::warn!(
                        %shard,
                        "failed to check if blob is stored at shard: shard does not exist"
                    );
                    return Ok(false);
                };
                stores.push((*shard, storage.sliver_store()));
            }
            stores
        };

        self.sliver_store
            .contains_sliver_pairs_in_all(*blob_id, shard_stores)
            .await
    }

    /// Synchronous coverage check for callers that already run on a blocking executor.
    #[cfg(msim)]
    pub(crate) fn contains_sliver_pairs_in_all_snapshot(
        &self,
        blob_id: &BlobId,
        shard_storages: &[Arc<ShardStorage>],
    ) -> Result<bool, TypedStoreError> {
        let stores = shard_storages
            .iter()
            .map(|storage| (storage.id(), storage.sliver_store()))
            .collect::<Vec<_>>();
        self.sliver_store
            .contains_sliver_pairs_in_all_sync(blob_id, &stores)
    }

    /// Returns true if the provided blob-id is stored at the specified shard.
    #[tracing::instrument(skip_all)]
    pub async fn is_stored_at_shard(
        &self,
        blob_id: &BlobId,
        shard: ShardIndex,
    ) -> anyhow::Result<bool> {
        let shard_storage = self
            .shard_storage(shard)
            .await
            .ok_or(anyhow::anyhow!("shard {shard} does not exist"))?;

        // In msim, the consistency check calls this via futures::executor::block_on
        // (inside an outer spawn_blocking), where nested spawn_blocking is not
        // supported. Fall back to a direct call there; the outer spawn_blocking
        // already keeps the work off the tokio runtime.
        #[cfg(msim)]
        {
            Ok(shard_storage.is_sliver_pair_stored(blob_id)?)
        }
        #[cfg(not(msim))]
        {
            let blob_id = *blob_id;
            Ok(
                tokio::task::spawn_blocking(move || shard_storage.is_sliver_pair_stored(&blob_id))
                    .map(utils::unwrap_or_resume_unwind)
                    .await?,
            )
        }
    }

    /// Returns a list of identifiers of the shards that store their
    /// respective sliver for the specified blob.
    pub async fn shards_with_sliver_pairs(
        &self,
        blob_id: &BlobId,
    ) -> Result<Vec<ShardIndex>, TypedStoreError> {
        let shard_map = self.shards.read().await;
        let mut shards_with_sliver_pairs = Vec::with_capacity(shard_map.len());

        for shard in shard_map.values() {
            if shard.is_sliver_pair_stored(blob_id)? {
                shards_with_sliver_pairs.push(shard.id());
            }
        }

        Ok(shards_with_sliver_pairs)
    }

    /// Returns the shards currently present in the storage.
    #[cfg(any(test, feature = "test-utils"))]
    pub(crate) async fn shards_present(&self) -> Vec<ShardIndex> {
        self.shards.read().await.keys().copied().collect()
    }

    /// Handles a sync shard request. The validity of the request should be checked before calling
    /// this function.
    ///
    /// Note: the blocking batch fetch runs inside `spawn_blocking`. If the parent future is
    /// dropped, the blocking task runs to completion — this is intentional to avoid partial
    /// iterator state.
    pub async fn handle_sync_shard_request(
        &self,
        request: &SyncShardRequest,
        current_epoch: Epoch,
        max_sliver_count: Option<usize>,
    ) -> Result<SyncShardResponse, SyncShardServiceError> {
        #[cfg(msim)]
        {
            let mut return_error = false;
            sui_macros::fail_point_if!("fail_point_sync_shard_return_error", || return_error =
                true);
            if return_error {
                return Err(SyncShardServiceError::Internal(anyhow::anyhow!(
                    "sync shard request failed"
                )));
            }
        }

        // Bound `sliver_count` before it sizes the `Vec::with_capacity` allocation below; it comes
        // from the request and is otherwise only limited on the requester side. `None` disables the
        // bound, which an operator can configure if it interferes with shard sync.
        let sliver_count = request.sliver_count();
        if let Some(limit) = max_sliver_count
            && sliver_count > limit
        {
            return Err(SyncShardServiceError::RequestedSliverCountExceedsLimit {
                requested: sliver_count,
                limit,
            });
        }

        let Some(shard) = self.shard_storage(request.shard_index()).await else {
            return Err(ShardNotAssigned(request.shard_index(), current_epoch).into());
        };

        let starting_blob_id = request.starting_blob_id();
        let sliver_type = request.sliver_type();
        let blob_info = self.blob_info.clone();

        let fetched_blobs = tokio::task::spawn_blocking(move || {
            let mut fetched_blobs = Vec::with_capacity(sliver_count);
            let mut last_fetched_blob_id = None;
            while fetched_blobs.len() < sliver_count {
                let remaining_count = sliver_count - fetched_blobs.len();

                // Set starting point - either the initial request start or after last fetched blob
                let starting_blob_id_bound =
                    last_fetched_blob_id.map_or(Included(starting_blob_id), Excluded);

                // Scan certified slivers to fetch.
                let blobs_to_fetch = blob_info
                    .certified_blob_info_iter_before_epoch(current_epoch, starting_blob_id_bound)
                    .take(remaining_count)
                    .map_ok(|(blob_id, _)| blob_id)
                    .collect::<Result<Vec<_>, TypedStoreError>>()?;

                if blobs_to_fetch.is_empty() {
                    // No more blobs to fetch.
                    break;
                }

                // Update last fetched ID for next iteration
                last_fetched_blob_id = blobs_to_fetch.last().cloned();

                let mut slivers = shard.fetch_slivers(sliver_type, &blobs_to_fetch)?;
                fetched_blobs.append(&mut slivers);
            }
            Ok::<_, TypedStoreError>(fetched_blobs)
        })
        .map(utils::unwrap_or_resume_unwind)
        .await?;

        Ok(fetched_blobs.into())
    }

    /// Returns an iterator over the certified blob info before the specified epoch.
    pub(crate) fn certified_blob_info_iter_before_epoch(
        &self,
        epoch: Epoch,
    ) -> BlobInfoIterator<'_> {
        self.blob_info
            .certified_blob_info_iter_before_epoch(epoch, std::ops::Bound::Unbounded)
    }

    /// Returns an iterator over the certified per-object blob info before the specified epoch.
    pub(crate) fn certified_per_object_blob_info_iter_before_epoch(
        &self,
        epoch: Epoch,
    ) -> PerObjectBlobInfoIterator<'_> {
        self.blob_info
            .certified_per_object_blob_info_iter_before_epoch(epoch, std::ops::Bound::Unbounded)
    }

    /// Returns an iterator over the certified per-object pooled blob info before the specified
    /// epoch.
    pub(crate) fn certified_per_object_pooled_blob_info_iter_before_epoch(
        &self,
        epoch: Epoch,
    ) -> PerObjectPooledBlobInfoIterator<'_> {
        self.blob_info
            .certified_per_object_pooled_blob_info_iter_before_epoch(
                epoch,
                std::ops::Bound::Unbounded,
            )
    }

    /// Checks internal invariants of the blob info table.
    pub(crate) fn blob_info_invariants_check(&self) {
        if let Err(error) = self.blob_info.check_invariants() {
            tracing::error!(?error, "blob info internal consistency check failed");
            debug_assert!(
                false,
                "blob info internal consistency check failed: {error:?}"
            );
        }
    }

    /// Returns the current event cursor.
    pub(crate) fn get_event_cursor_progress(&self) -> Result<EventProgress, TypedStoreError> {
        self.event_cursor.get_event_cursor_progress()
    }

    /// Returns the latest event index that has been handled by the node.
    pub(crate) fn get_latest_handled_event_index(&self) -> Result<u64, TypedStoreError> {
        self.blob_info.get_latest_handled_event_index()
    }

    /// Durably records that the blob needs to be recovered, overwriting any existing record, and
    /// returns the number of pending-recovery records.
    ///
    /// Must be called before the certify event is marked as complete: if the node crashes in
    /// between, the event is replayed and the record is written again.
    pub(crate) fn insert_pending_recover_blob(
        &self,
        blob_id: &BlobId,
        event_index: u64,
        certified_epoch: Epoch,
    ) -> Result<u64, TypedStoreError> {
        self.pending_recover_blobs.insert(
            blob_id,
            &PendingRecoverBlob::new(event_index, certified_epoch),
        )
    }

    /// Deletes the pending-recovery record for the blob, if any, and returns the number of
    /// remaining pending-recovery records.
    pub(crate) fn delete_pending_recover_blob(
        &self,
        blob_id: &BlobId,
    ) -> Result<u64, TypedStoreError> {
        self.pending_recover_blobs.delete(blob_id)
    }

    /// Returns all pending-recovery records.
    pub(crate) fn scan_pending_recover_blobs(
        &self,
    ) -> Result<Vec<(BlobId, PendingRecoverBlob)>, TypedStoreError> {
        self.pending_recover_blobs.scan_all()
    }

    /// Returns the current blob info snapshot publication record, if any.
    pub(crate) fn snapshot_publication(
        &self,
    ) -> Result<Option<SnapshotPublication>, TypedStoreError> {
        self.snapshot_publication.get()
    }

    /// Sets the current blob info snapshot publication record.
    pub(crate) fn set_snapshot_publication(
        &self,
        record: &SnapshotPublication,
    ) -> Result<(), TypedStoreError> {
        self.snapshot_publication.set(record)
    }

    /// Removes the current blob info snapshot publication record.
    pub(crate) fn clear_snapshot_publication(&self) -> Result<(), TypedStoreError> {
        self.snapshot_publication.clear()
    }

    /// Returns the number of pending-recovery records.
    pub(crate) fn pending_recover_blob_count(&self) -> u64 {
        self.pending_recover_blobs.count()
    }

    /// Clears the metadata in the storage for testing purposes.
    #[cfg(test)]
    pub fn clear_metadata_in_test(&self) -> Result<(), TypedStoreError> {
        tracing::info!("clear metadata in test");
        self.metadata.schedule_delete_all()?;
        self.metadata.flush()?;
        self.metadata
            .compact_range(&BlobId([0; 32]), &BlobId([255; 32]))?;
        Ok(())
    }

    /// Test utility to get the shards that are live on the node.
    #[cfg(any(test, feature = "test-utils"))]
    pub async fn existing_shards_live(&self) -> Vec<ShardIndex> {
        futures::future::join_all(self.shards.read().await.values().map(
            |shard_storage| async move {
                shard_storage
                    .status()
                    .await
                    .is_ok_and(|status| status.is_owned_by_node())
                    .then_some(shard_storage.id())
            },
        ))
        .await
        .into_iter()
        .flatten()
        .collect()
    }

    /// Enables or disables automatic compactions for all column families.
    fn enable_auto_compactions(&self, enable: bool) -> Result<(), anyhow::Error> {
        tracing::info!(
            "{} auto compactions for all column families",
            if enable { "enabling" } else { "disabling" },
        );
        let disable_value = if enable { "false" } else { "true" };
        self.database
            .set_options(&[("disable_auto_compactions", disable_value)])
            .context("failed to set auto compactions (enable: {enable})")?;
        Ok(())
    }

    /// Disables automatic compactions for all column families and returns a guard that re-enables
    /// them when dropped.
    ///
    /// This is useful during bulk operations to improve performance by disabling compactions,
    /// then re-enabling them afterward.
    pub fn temporarily_disable_auto_compactions<'a>(
        &'a self,
    ) -> Result<DisableAutoCompactionsGuard<'a>, anyhow::Error> {
        self.enable_auto_compactions(false)?;
        Ok(DisableAutoCompactionsGuard { storage: self })
    }

    /// Returns the storage pool info for the given storage pool ID.
    #[cfg(test)]
    pub(crate) fn get_storage_pool_info(
        &self,
        storage_pool_id: &ObjectID,
    ) -> Result<Option<blob_info::StoragePoolInfo>, TypedStoreError> {
        self.blob_info.get_storage_pool_info(storage_pool_id)
    }
}

#[derive(Debug)]
#[must_use = "auto compactions are automatically re-enabled when the guard is dropped"]
pub struct DisableAutoCompactionsGuard<'a> {
    storage: &'a Storage,
}

impl Drop for DisableAutoCompactionsGuard<'_> {
    fn drop(&mut self) {
        if let Err(error) = self.storage.enable_auto_compactions(true) {
            tracing::error!(?error, "failed to re-enable auto compactions");
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::ops::Bound::{Excluded, Unbounded};

    use blob_info::{
        BlobCertificationStatus,
        BlobInfoMergeOperand,
        BlobInfoV1,
        BlobStatusChangeType,
        CertifiedBlobInfoApi,
        PermanentBlobInfo,
        ValidBlobInfoV1,
    };
    use constants::{
        pending_recover_slivers_column_family_name,
        primary_slivers_column_family_name,
        secondary_slivers_column_family_name,
        shard_status_column_family_name,
        shard_sync_progress_column_family_name,
    };
    use tempfile::TempDir;
    use tokio::runtime::Runtime;
    use walrus_core::{
        Sliver,
        SliverIndex,
        SliverType,
        SuiObjectId,
        encoding::{EncodingAxis, SliverData},
    };
    use walrus_sui::{
        test_utils::{EventForTesting, event_id_for_testing},
        types::{
            BlobCertified,
            BlobEvent,
            BlobRegistered,
            InvalidBlobId,
            PooledBlobCertified,
            PooledBlobRegistered,
        },
    };
    use walrus_test_utils::{Result as TestResult, WithTempDir, async_param_test};

    use super::*;
    use crate::test_utils::empty_storage_with_shards;

    type StorageSpec<'a> = &'a [(ShardIndex, Vec<(BlobId, WhichSlivers)>)];

    pub(crate) enum WhichSlivers {
        Primary,
        Secondary,
        Both,
    }

    pub(crate) const BLOB_ID: BlobId = BlobId([7; 32]);
    pub(crate) const SHARD_INDEX: ShardIndex = ShardIndex(3);
    pub(crate) const OTHER_SHARD_INDEX: ShardIndex = ShardIndex(9);

    /// Returns an empty storage, with the column families for [`SHARD_INDEX`] already created.
    pub(crate) async fn empty_storage() -> WithTempDir<Storage> {
        typed_store::metrics::DBMetrics::init(&prometheus::Registry::default());
        empty_storage_with_shards(&[SHARD_INDEX]).await
    }

    pub(crate) fn get_typed_sliver<E: EncodingAxis>(seed: u8) -> SliverData<E> {
        SliverData::new(
            vec![seed; usize::from(seed) * 512],
            16.try_into().unwrap(),
            SliverIndex(0),
        )
    }

    pub(crate) fn get_sliver(sliver_type: SliverType, seed: u8) -> Sliver {
        match sliver_type {
            SliverType::Primary => Sliver::Primary(get_typed_sliver(seed)),
            SliverType::Secondary => Sliver::Secondary(get_typed_sliver(seed)),
        }
    }

    pub(crate) async fn populated_storage(
        spec: StorageSpec<'_>,
    ) -> TestResult<WithTempDir<Storage>> {
        let mut storage = empty_storage().await;

        let mut seed = 10u8;
        for (shard, sliver_list) in spec {
            // TODO: call create storage once with the list of storages.
            storage
                .as_mut()
                .create_storage_for_shards_for_testing(&[*shard])
                .await?;
            let shard_storage = storage
                .as_ref()
                .shard_storage(*shard)
                .await
                .expect("shard storage should be created");

            for (blob_id, which) in sliver_list.iter() {
                if matches!(*which, WhichSlivers::Primary | WhichSlivers::Both) {
                    shard_storage
                        .put_sliver(*blob_id, get_sliver(SliverType::Primary, seed))
                        .await?;
                    seed += 1;
                }
                if matches!(*which, WhichSlivers::Secondary | WhichSlivers::Both) {
                    shard_storage
                        .put_sliver(*blob_id, get_sliver(SliverType::Secondary, seed))
                        .await?;
                    seed += 1;
                }
            }
        }

        Ok(storage)
    }

    #[tokio::test]
    async fn can_write_then_read_metadata() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let metadata = walrus_core::test_utils::verified_blob_metadata();
        let blob_id = metadata.blob_id();
        let expected = VerifiedBlobMetadataWithId::new_verified_unchecked(
            *blob_id,
            metadata.metadata().clone(),
        );

        storage.update_blob_info(0, &BlobCertified::for_testing(*blob_id).into())?;

        storage
            .put_metadata(metadata.blob_id(), metadata.metadata())
            .await?;
        let retrieved = storage.get_metadata(blob_id)?;

        assert_eq!(retrieved, Some(expected));

        Ok(())
    }

    /// An invalidation, which only the aggregate table records, is written to a format-2 snapshot
    /// with the epoch and event of its `InvalidBlobID` event, and left out of a format-1 one; a
    /// blob that is not invalid adds no entry.
    #[tokio::test]
    async fn blob_info_snapshot_records_invalidated_blob_ids() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let valid_blob_id = BlobId([8; 32]);
        let (invalid_object_id, valid_object_id) = (ObjectID::random(), ObjectID::random());
        let invalidation = InvalidBlobId::for_testing(BLOB_ID);
        let events: [BlobEvent; 5] = [
            BlobRegistered::for_testing_with_object_id(BLOB_ID, invalid_object_id).into(),
            BlobCertified::for_testing_with_object_id(BLOB_ID, invalid_object_id).into(),
            BlobRegistered::for_testing_with_object_id(valid_blob_id, valid_object_id).into(),
            BlobCertified::for_testing_with_object_id(valid_blob_id, valid_object_id).into(),
            invalidation.clone().into(),
        ];
        for (event_index, event) in (0..).zip(&events) {
            storage.update_blob_info(event_index, event)?;
        }

        let snapshot = |format| -> TestResult<(SnapshotStats, Vec<u8>)> {
            let mut buffer = std::io::Cursor::new(Vec::new());
            let stats = storage.write_blob_info_snapshot(
                &SnapshotHeader::new(2, event_id_for_testing(), 5),
                format,
                &mut buffer,
            )?;
            Ok((stats, buffer.into_inner()))
        };

        let (stats, bytes) = snapshot(SnapshotFormat::V2)?;
        assert_eq!(stats.per_object_count, 2);
        assert_eq!(stats.invalid_blob_count, Some(1));
        // The invalid-blob section is the last one, so the file ends with its only entry.
        let key = bcs::to_bytes(&BLOB_ID)?;
        let value = bcs::to_bytes(&blob_info_snapshot::InvalidBlobInfo::V1(
            blob_info_snapshot::InvalidBlobInfoV1 {
                epoch: invalidation.epoch,
                event: invalidation.event_id,
            },
        ))?;
        let mut expected_entry = vec![u8::try_from(key.len())?];
        expected_entry.extend_from_slice(&key);
        expected_entry.push(u8::try_from(value.len())?);
        expected_entry.extend_from_slice(&value);
        assert!(bytes.ends_with(&expected_entry));

        let (stats, bytes) = snapshot(SnapshotFormat::V1)?;
        assert_eq!(stats.per_object_count, 2);
        assert_eq!(stats.invalid_blob_count, None);
        assert!(!bytes.ends_with(&expected_entry));
        Ok(())
    }

    #[tokio::test]
    async fn registered_encoding_is_available_without_metadata() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let blob_id = BLOB_ID;
        assert_eq!(storage.get_blob_encoding(&blob_id)?, None);

        storage.update_blob_info(0, &BlobRegistered::for_testing(blob_id).into())?;
        assert!(matches!(
            storage.get_blob_info(&blob_id)?,
            Some(BlobInfo::V1(_))
        ));
        assert_eq!(
            storage.get_blob_encoding(&blob_id)?,
            Some(EncodingType::RS2)
        );
        assert!(storage.get_metadata(&blob_id)?.is_none());

        // Exercise the explicit form with RS2 until a second encoding is available.
        storage.blob_info.merge_blob_info(
            &blob_id,
            &BlobInfoMergeOperand::RecordEncoding(EncodingType::RS2),
        )?;
        storage.update_blob_info(1, &BlobCertified::for_testing(blob_id).into())?;
        let info = storage
            .get_blob_info(&blob_id)?
            .expect("registered blob info");
        assert_eq!(info.explicit_encoding_type(), Some(EncodingType::RS2));
        assert!(info.initial_certified_epoch().is_some());
        assert_eq!(
            storage.get_blob_encoding(&blob_id)?,
            Some(EncodingType::RS2)
        );
        assert!(storage.get_metadata(&blob_id)?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn blob_encoding_can_be_read_from_metadata_for_untracked_blob() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let metadata = walrus_core::test_utils::verified_blob_metadata();
        storage.put_verified_metadata_without_blob_info(&metadata)?;

        assert!(storage.get_blob_info(metadata.blob_id())?.is_none());
        assert_eq!(
            storage.get_blob_encoding(metadata.blob_id())?,
            Some(EncodingType::RS2)
        );
        Ok(())
    }

    #[tokio::test]
    async fn stores_and_deletes_metadata() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let metadata = walrus_core::test_utils::verified_blob_metadata();
        let blob_id = metadata.blob_id();

        storage.update_blob_info(0, &BlobRegistered::for_testing(*blob_id).into())?;
        storage.update_blob_info(1, &BlobCertified::for_testing(*blob_id).into())?;

        storage
            .put_metadata(metadata.blob_id(), metadata.metadata())
            .await?;

        assert!(storage.has_metadata(blob_id)?);
        assert!(storage.get_metadata(blob_id)?.is_some());

        let mut batch = storage.metadata.batch();
        storage.delete_metadata(&mut batch, blob_id, true)?;
        batch.write()?;

        assert!(!storage.has_metadata(blob_id)?);
        assert!(storage.get_metadata(blob_id)?.is_none());
        Ok(())
    }

    /// Deleting expired blob data leaves the bytes of a live blob info snapshot publication in
    /// place, even when an expired blob-info entry names their blob ID (a registration of the
    /// same content by someone else); once the publication record is gone, they are deleted like
    /// any other expired data.
    #[tokio::test]
    async fn expired_data_deletion_skips_live_snapshot_publication() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        storage.set_node_status(NodeStatus::Active)?;
        let node_metrics = NodeMetricSet::new(&Registry::default());
        let metadata = walrus_core::test_utils::verified_blob_metadata();
        let blob_id = *metadata.blob_id();
        let shard_storage = storage
            .shard_storage(SHARD_INDEX)
            .await
            .expect("shard storage should exist");

        // An expired entry for the snapshot's blob ID, and the snapshot bytes stored the way the
        // publication stores them: without a blob-info entry of their own.
        let registered = BlobRegistered::for_testing(blob_id);
        let expired_epoch = registered.end_epoch + 1;
        storage.update_blob_info(0, &registered.into())?;
        storage.put_verified_metadata_without_blob_info(&metadata)?;
        shard_storage
            .put_sliver(blob_id, get_sliver(SliverType::Primary, 1))
            .await?;
        storage.set_snapshot_publication(&SnapshotPublication::new(expired_epoch, blob_id))?;

        storage
            .delete_expired_blob_data(expired_epoch, &node_metrics, 100)
            .await?;
        assert!(storage.get_metadata(&blob_id)?.is_some());
        assert!(shard_storage.is_sliver_stored::<walrus_core::encoding::Primary>(&blob_id)?);
        assert!(storage.get_blob_info(&blob_id)?.is_some());

        storage.clear_snapshot_publication()?;
        storage
            .delete_expired_blob_data(expired_epoch, &node_metrics, 100)
            .await?;
        assert!(storage.get_metadata(&blob_id)?.is_none());
        assert!(!shard_storage.is_sliver_stored::<walrus_core::encoding::Primary>(&blob_id)?);

        Ok(())
    }

    /// A registration of an expired blob ID that races the deletion of that blob ID's data is never
    /// lost: either the deletion sees it and keeps the entry, or the registration lands after the
    /// deletion and recreates it.
    #[tokio::test]
    async fn expired_data_deletion_does_not_lose_a_concurrent_registration() -> TestResult {
        const CALIBRATION_RUNS: u32 = 100;
        const RACES: u32 = 1_000;

        let storage = empty_storage().await;
        let storage = storage.as_ref().clone();
        storage.set_node_status(NodeStatus::Active)?;
        let node_metrics = NodeMetricSet::new(&Registry::default());
        let blob_id = |index: u32| {
            let mut bytes = [0; 32];
            bytes[..4].copy_from_slice(&index.to_be_bytes());
            BlobId(bytes)
        };

        let registered_epoch = 1;
        let expired_epoch = 3;
        let total = CALIBRATION_RUNS + RACES;
        for index in 0..total {
            let registered = BlobRegistered {
                epoch: registered_epoch,
                end_epoch: expired_epoch - 1,
                ..BlobRegistered::for_testing_with_object_id(blob_id(index), ObjectID::random())
            };
            storage.update_blob_info(u64::from(index), &registered.into())?;
        }
        // GC phase 1 releases the expired objects, so the deletion removes the aggregate entries.
        storage
            .process_expired_blob_objects(expired_epoch, &node_metrics, 1_000)
            .await?;
        let shards = storage.existing_shard_storages().await;

        // Time uncontended deletions, so the registrations below can be spread across the
        // deletion's whole duration.
        let optimistic_handle = storage
            .database
            .as_optimistic()
            .expect("the test database supports transactions");
        let mut durations = Vec::new();
        for index in 0..CALIBRATION_RUNS {
            let start = std::time::Instant::now();
            assert!(storage.attempt_to_delete_blob_data_inner(
                &optimistic_handle,
                &blob_id(index),
                expired_epoch,
                &shards,
                &node_metrics,
            )?);
            durations.push(start.elapsed());
            assert!(storage.get_blob_info(&blob_id(index))?.is_none());
        }
        durations.sort();
        let max_delay_nanos = u64::try_from(durations[durations.len() / 2].as_nanos() * 3 / 2)?;

        let barrier = Arc::new(std::sync::Barrier::new(2));
        let deleter = {
            let storage = storage.clone();
            let barrier = barrier.clone();
            std::thread::spawn(move || -> anyhow::Result<()> {
                let optimistic_handle = storage
                    .database
                    .as_optimistic()
                    .expect("the test database supports transactions");
                for index in CALIBRATION_RUNS..total {
                    barrier.wait();
                    storage.attempt_to_delete_blob_data_inner(
                        &optimistic_handle,
                        &blob_id(index),
                        expired_epoch,
                        &shards,
                        &node_metrics,
                    )?;
                    barrier.wait();
                }
                Ok(())
            })
        };
        let new_objects: Vec<_> = (CALIBRATION_RUNS..total)
            .map(|_| ObjectID::random())
            .collect();
        let registerer = {
            let storage = storage.clone();
            let barrier = barrier.clone();
            let new_objects = new_objects.clone();
            std::thread::spawn(move || -> anyhow::Result<()> {
                // A fixed-seed linear congruential generator keeps the delays reproducible.
                let mut state: u64 = 0x2545_f491_4f6c_dd1d;
                for (index, object_id) in (CALIBRATION_RUNS..total).zip(new_objects) {
                    state = state
                        .wrapping_mul(6_364_136_223_846_793_005)
                        .wrapping_add(1_442_695_040_888_963_407);
                    let delay =
                        std::time::Duration::from_nanos((state >> 33) % max_delay_nanos.max(1));
                    let registered = BlobRegistered {
                        epoch: expired_epoch,
                        end_epoch: expired_epoch + 5,
                        ..BlobRegistered::for_testing_with_object_id(blob_id(index), object_id)
                    };
                    barrier.wait();
                    let until = std::time::Instant::now() + delay;
                    while std::time::Instant::now() < until {
                        std::hint::spin_loop();
                    }
                    storage.update_blob_info(u64::from(total + index), &registered.into())?;
                    barrier.wait();
                }
                Ok(())
            })
        };
        deleter.join().expect("the deleter should not panic")?;
        registerer
            .join()
            .expect("the registerer should not panic")?;

        let mut lost = 0;
        for (index, object_id) in (CALIBRATION_RUNS..total).zip(new_objects) {
            assert!(storage.get_per_object_info(&object_id)?.is_some());
            if storage.get_blob_info(&blob_id(index))?.is_none() {
                lost += 1;
            }
        }
        assert_eq!(lost, 0, "registrations lost to the deletion out of {RACES}");
        Ok(())
    }

    /// A data deletion that holds a blob ID's update lock doesn't block event updates for blob IDs
    /// on other locks.
    #[tokio::test]
    async fn blob_update_lock_does_not_block_other_blob_ids() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref().clone();
        let locked_blob_id = BlobId([0; 32]);
        let mut other_bytes = [0; 32];
        other_bytes[31] = 1;
        let other_blob_id = BlobId(other_bytes);

        let _deletion = storage
            .blob_info
            .lock_blob_updates(&locked_blob_id, "deletion");
        let (sender, receiver) = std::sync::mpsc::channel();
        std::thread::spawn({
            let storage = storage.clone();
            move || {
                let registered =
                    BlobRegistered::for_testing_with_object_id(other_blob_id, ObjectID::random());
                let _ = sender.send(storage.update_blob_info(0, &registered.into()));
            }
        });
        receiver
            .recv_timeout(std::time::Duration::from_secs(10))
            .expect("the update should not wait for the other blob ID's lock")?;
        Ok(())
    }

    #[tokio::test]
    async fn delete_on_empty_metadata_does_not_error() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();

        let mut batch = storage.metadata.batch();
        storage
            .delete_metadata(&mut batch, &BLOB_ID, true)
            .expect("delete on empty metadata should not error");
        batch.write()?;
        Ok(())
    }

    async_param_test! {
        update_blob_info -> TestResult: [
            in_order: (false),
            skip_certify: (true),
        ]
    }
    async fn update_blob_info(skip_certify: bool) -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let blob_id = BLOB_ID;

        let registered_epoch = Some(1);
        let registered_event = event_id_for_testing();
        println!("registered event: {registered_event:?}");
        let state0 = BlobInfo::new_for_testing(
            42,
            BlobCertificationStatus::Registered,
            registered_event,
            Some(1),
            None,
            None,
        );
        storage.blob_info.merge_blob_info(
            &blob_id,
            &BlobInfoMergeOperand::new_change_for_testing(
                BlobStatusChangeType::Register,
                false,
                1,
                42,
                registered_event,
            ),
        )?;
        assert_eq!(storage.get_blob_info(&blob_id)?, Some(state0));

        let certified_epoch = if skip_certify { None } else { Some(2) };
        let certified_event = event_id_for_testing();
        println!("certified event: {certified_event:?}");
        if !skip_certify {
            let mut state1 = BlobInfo::new_for_testing(
                42,
                BlobCertificationStatus::Certified,
                certified_event,
                registered_epoch,
                certified_epoch,
                None,
            );

            // Set correct registered event.
            let BlobInfo::V1(BlobInfoV1::Valid(ValidBlobInfoV1 {
                permanent_total: Some(PermanentBlobInfo { event, .. }),
                ..
            })) = &mut state1
            else {
                panic!()
            };
            *event = registered_event;

            storage.blob_info.merge_blob_info(
                &blob_id,
                &BlobInfoMergeOperand::new_change_for_testing(
                    BlobStatusChangeType::Certify,
                    false,
                    2,
                    42,
                    certified_event,
                ),
            )?;
            assert_eq!(storage.get_blob_info(&blob_id)?, Some(state1));
        }

        let event = event_id_for_testing();
        let state2 = BlobInfo::new_for_testing(
            42,
            BlobCertificationStatus::Invalid,
            event,
            registered_epoch,
            certified_epoch,
            Some(3),
        );
        storage.blob_info.merge_blob_info(
            &blob_id,
            &BlobInfoMergeOperand::MarkInvalid {
                epoch: 3,
                status_event: event,
            },
        )?;
        assert_eq!(storage.get_blob_info(&blob_id)?, Some(state2));
        Ok(())
    }

    #[tokio::test]
    async fn update_blob_info_metadata_stored() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let blob_id = BLOB_ID;

        let event = event_id_for_testing();
        let state0 = BlobInfo::new_for_testing(
            42,
            BlobCertificationStatus::Registered,
            event,
            Some(1),
            None,
            None,
        );

        storage.blob_info.merge_blob_info(
            &blob_id,
            &BlobInfoMergeOperand::new_change_for_testing(
                BlobStatusChangeType::Register,
                false,
                1,
                42,
                event,
            ),
        )?;
        assert_eq!(storage.get_blob_info(&blob_id)?, Some(state0.clone()));

        let mut state1 = state0.clone();
        let BlobInfo::V1(BlobInfoV1::Valid(ValidBlobInfoV1 {
            is_metadata_stored, ..
        })) = &mut state1
        else {
            panic!()
        };
        *is_metadata_stored = true;

        storage
            .blob_info
            .merge_blob_info(&blob_id, &BlobInfoMergeOperand::MarkMetadataStored(true))?;
        assert_eq!(storage.get_blob_info(&blob_id)?, Some(state1));

        Ok(())
    }

    async_param_test! {
        maybe_advance_event_cursor_order -> TestResult: [
            in_order: (&[0, 1, 2], &[0, 1, 2]),
            out_of_order: (&[0, 3, 2, 1], &[0, 0, 0, 3]),
        ]
    }
    async fn maybe_advance_event_cursor_order(
        sequence_ids: &[u64],
        expected_sequence: &[u64],
    ) -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();

        let cursors: Vec<_> = sequence_ids
            .iter()
            .map(|&seq_id| (seq_id, event_id_for_testing()))
            .collect();
        let cursor_lookup: HashMap<_, _> = cursors.clone().into_iter().collect();

        for ((seq_id, cursor), expected_observed) in cursors.iter().zip(expected_sequence) {
            storage.maybe_advance_event_cursor(*seq_id, cursor)?;

            assert_eq!(
                storage
                    .get_event_cursor_and_next_index()?
                    .map(|e| e.event_id()),
                Some(cursor_lookup[expected_observed])
            );
        }

        Ok(())
    }

    #[tokio::test]
    async fn maybe_advance_event_cursor_missed_zero() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();

        storage.maybe_advance_event_cursor(1, &event_id_for_testing())?;
        assert_eq!(storage.get_event_cursor_and_next_index()?, None);

        Ok(())
    }

    mod shards_with_sliver_pairs {
        use walrus_test_utils::async_param_test;

        use super::*;

        async_param_test! {
            returns_shard_if_it_stores_both -> TestResult: [
                both: (WhichSlivers::Both, true),
                only_primary: (WhichSlivers::Primary, false),
                only_secondary: (WhichSlivers::Secondary, false),
            ]
        }
        async fn returns_shard_if_it_stores_both(
            which: WhichSlivers,
            is_retrieved: bool,
        ) -> TestResult {
            let storage = populated_storage(&[(SHARD_INDEX, vec![(BLOB_ID, which)])]).await?;

            let result: Vec<_> = storage.as_ref().shards_with_sliver_pairs(&BLOB_ID).await?;

            if is_retrieved {
                assert_eq!(result, &[SHARD_INDEX]);
            } else {
                assert!(result.is_empty());
            }

            Ok(())
        }

        #[tokio::test]
        async fn identifies_all_shards_storing_sliver_pairs() -> TestResult {
            let storage = populated_storage(&[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ])
            .await?;

            let mut result: Vec<_> = storage.as_ref().shards_with_sliver_pairs(&BLOB_ID).await?;

            result.sort();

            assert_eq!(result, [SHARD_INDEX, OTHER_SHARD_INDEX]);

            Ok(())
        }

        #[tokio::test]
        async fn ignores_shards_without_both_sliver_pairs() -> TestResult {
            let storage = populated_storage(&[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Primary)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ])
            .await?;

            let result: Vec<_> = storage.as_ref().shards_with_sliver_pairs(&BLOB_ID).await?;

            assert_eq!(result, [OTHER_SHARD_INDEX]);

            Ok(())
        }

        #[tokio::test]
        async fn checks_sliver_pair_coverage_as_one_storage_operation() -> TestResult {
            let storage = populated_storage(&[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ])
            .await?;

            assert!(
                storage
                    .as_ref()
                    .contains_sliver_pairs_in_all(&BLOB_ID, &[SHARD_INDEX, OTHER_SHARD_INDEX])
                    .await?
            );
            assert!(
                storage
                    .as_ref()
                    .contains_sliver_pairs_in_all(&BLOB_ID, &[])
                    .await?
            );

            Ok(())
        }

        #[tokio::test]
        async fn coverage_is_false_for_an_incomplete_or_missing_shard() -> TestResult {
            let storage = populated_storage(&[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Primary)]),
            ])
            .await?;

            assert!(
                !storage
                    .as_ref()
                    .contains_sliver_pairs_in_all(&BLOB_ID, &[SHARD_INDEX, OTHER_SHARD_INDEX])
                    .await?
            );
            assert!(
                !storage
                    .as_ref()
                    .contains_sliver_pairs_in_all(&BLOB_ID, &[ShardIndex(u16::MAX)])
                    .await?
            );

            Ok(())
        }
    }

    /// Open and populate the storage, optionally lock a shard, then close the storage.
    ///
    /// Runs in its own runtime to ensure that all tasked spawned by typed_store
    /// are dropped to free the storage lock.
    #[tokio::main(flavor = "current_thread")]
    async fn populate_storage_then_close(
        spec: StorageSpec,
        lock_shard: Option<ShardIndex>,
    ) -> TestResult<TempDir> {
        let storage = populated_storage(spec).await?;
        if let Some(shard) = lock_shard {
            storage
                .inner
                .shard_storage(shard)
                .await
                .expect("shard should be created")
                .lock_shard_for_epoch_change()
                .await
                .expect("shard should be sealed");
        }
        Ok(storage.temp_dir)
    }

    #[test]
    #[cfg_attr(msim, ignore)]
    fn can_reopen_storage_with_shards_and_access_data() -> TestResult {
        let directory = populate_storage_then_close(
            &[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ],
            None,
        )?;

        Runtime::new()?.block_on(async move {
            let storage = Storage::open(
                directory.path(),
                DatabaseConfig::default(),
                MetricConf::default(),
                Registry::default(),
            )?;

            for shard_id in [SHARD_INDEX, OTHER_SHARD_INDEX] {
                let Some(shard) = storage.shard_storage(shard_id).await else {
                    panic!("shard {shard_id} should exist");
                };

                for sliver_type in [SliverType::Primary, SliverType::Secondary] {
                    let _ = shard
                        .get_sliver(&BLOB_ID, sliver_type)
                        .expect("sliver lookup should not err")
                        .expect("sliver should be present");
                }
            }

            Result::<(), anyhow::Error>::Ok(())
        })?;

        Ok(())
    }

    // Tests that shard status can be restored upon restart.
    #[test]
    #[cfg_attr(msim, ignore)]
    fn can_reopen_storage_with_shards_status() -> TestResult {
        let directory = populate_storage_then_close(
            &[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ],
            Some(SHARD_INDEX), // Lock SHARD_INDEX
        )?;

        Runtime::new()?.block_on(async move {
            let storage = Storage::open(
                directory.path(),
                DatabaseConfig::default(),
                MetricConf::default(),
                Registry::default(),
            )?;

            // Check that the shard status is restored correctly.
            assert_eq!(
                storage
                    .shard_storage(SHARD_INDEX)
                    .await
                    .expect("shard should exist")
                    .status()
                    .await
                    .expect("status should be present"),
                ShardStatus::LockedToMove
            );

            assert_eq!(
                storage
                    .shard_storage(OTHER_SHARD_INDEX)
                    .await
                    .expect("shard should exist")
                    .status()
                    .await
                    .expect("status should be present"),
                ShardStatus::None
            );

            Result::<(), anyhow::Error>::Ok(())
        })?;

        Ok(())
    }

    #[tokio::test]
    async fn reopen_partially_created_sliver_column_family() -> TestResult {
        let test_shard_index = ShardIndex(123);
        let storage = empty_storage().await;

        let db_table_opts_factory =
            DatabaseTableOptionsFactory::new(DatabaseConfig::default(), true);

        let primary_cfs_name = primary_slivers_column_family_name(test_shard_index);
        let primary_cfs_options = db_table_opts_factory.shard();

        let secondary_cfs_name = secondary_slivers_column_family_name(test_shard_index);
        let secondary_cfs_options = db_table_opts_factory.shard();

        let status_cfs_name = shard_status_column_family_name(test_shard_index);
        let status_cfs = db_table_opts_factory.shard_status();

        let sync_progress_cfs_name = shard_sync_progress_column_family_name(test_shard_index);
        let sync_progress_cfs = db_table_opts_factory.shard_sync_progress();

        let pending_recover_cfs_name = pending_recover_slivers_column_family_name(test_shard_index);
        let pending_recover_cfs = db_table_opts_factory.pending_recover_slivers();

        // Create all but secondary sliver column family. When restarting the storage, the
        // shard should not be detected as existing.
        storage
            .inner
            .database
            .create_cf(&primary_cfs_name, &primary_cfs_options)?;
        storage
            .inner
            .database
            .create_cf(&status_cfs_name, &status_cfs)?;
        storage
            .inner
            .database
            .create_cf(&sync_progress_cfs_name, &sync_progress_cfs)?;
        storage
            .inner
            .database
            .create_cf(&pending_recover_cfs_name, &pending_recover_cfs)?;
        assert!(
            !ShardStorage::existing_cf_shards_ids(storage.temp_dir.path(), &Options::default())
                .contains(&test_shard_index)
        );

        // Create the column family for the secondary sliver. When restarting the storage, the shard
        // should now be detected as existing.
        storage
            .inner
            .database
            .create_cf(&secondary_cfs_name, &secondary_cfs_options)?;
        assert!(
            ShardStorage::existing_cf_shards_ids(storage.temp_dir.path(), &Options::default())
                .contains(&test_shard_index)
        );

        Ok(())
    }

    fn check_cf_existence(db: Arc<RocksDB>, exists: bool) {
        for cf in [
            &primary_slivers_column_family_name(SHARD_INDEX),
            &secondary_slivers_column_family_name(SHARD_INDEX),
            &shard_status_column_family_name(SHARD_INDEX),
            &shard_sync_progress_column_family_name(SHARD_INDEX),
            &pending_recover_slivers_column_family_name(SHARD_INDEX),
        ] {
            if exists {
                assert!(db.cf_handle(cf).is_some());
            } else {
                assert!(db.cf_handle(cf).is_none());
            }
        }
    }

    #[test]
    #[cfg_attr(msim, ignore)]
    fn test_remove_shard_cf() -> TestResult {
        let directory = populate_storage_then_close(
            &[
                (SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
                (OTHER_SHARD_INDEX, vec![(BLOB_ID, WhichSlivers::Both)]),
            ],
            None,
        )?;

        let path_clone = directory.path().to_path_buf();

        Runtime::new()?.block_on(async move {
            let storage = Storage::open(
                path_clone.as_path(),
                DatabaseConfig::default(),
                MetricConf::default(),
                Registry::default(),
            )?;

            // Check shard files exist.
            check_cf_existence(storage.database.clone(), true);

            storage.remove_storage_for_shards(&[SHARD_INDEX]).await?;

            // Check shard file does not exist.
            check_cf_existence(storage.database.clone(), false);

            Result::<(), anyhow::Error>::Ok(())
        })?;

        Runtime::new()?.block_on(async move {
            let storage = Storage::open(
                directory.path(),
                DatabaseConfig::default(),
                MetricConf::default(),
                Registry::default(),
            )?;

            // Reload storage and the shard should not exist.
            check_cf_existence(storage.database.clone(), false);

            // Remove it again should not encounter any error.
            storage.remove_storage_for_shards(&[SHARD_INDEX]).await?;

            Result::<(), anyhow::Error>::Ok(())
        })?;

        Ok(())
    }

    async_param_test! {
        handle_sync_shard_request_behave_expected -> TestResult: [
            scan_first: (SliverType::Primary, ShardIndex(3), 1, 1, &[1]),
            scan_all: (SliverType::Primary, ShardIndex(5), 1, 10, &[1, 2, 3, 8, 9, 10]),
            scan_tail: (SliverType::Primary, ShardIndex(3), 3, 10, &[3, 8, 9, 10]),
            scan_head: (SliverType::Primary, ShardIndex(5), 0, 2, &[1, 2]),
            scan_middle_single: (SliverType::Secondary, ShardIndex(5), 3, 1, &[3]),
            scan_middle_range: (SliverType::Secondary, ShardIndex(3), 2, 2, &[2, 3]),
            scan_end_over: (SliverType::Secondary, ShardIndex(5), 3, 20, &[3, 8, 9, 10]),
            scan_all_wide_range:
                (SliverType::Secondary, ShardIndex(3), 0, 100, &[1, 2, 3, 8, 9, 10]),
            scan_out_of_range: (SliverType::Secondary, ShardIndex(5), 11, 2, &[]),

            scan_containing_non_certified: (SliverType::Secondary, ShardIndex(3), 3, 2, &[3, 8]),
            scan_start_at_non_certified: (SliverType::Secondary, ShardIndex(3), 4, 2, &[8, 9]),
        ]
    }
    async fn handle_sync_shard_request_behave_expected(
        sliver_type: SliverType,
        shard_index: ShardIndex,
        start_blob_index: u8,
        count: u64,
        expected_blob_index_in_response: &[u8],
    ) -> TestResult {
        let mut storage = empty_storage().await;

        // All tests use the same setup:
        // - 2 shards: 3 and 5
        // - 10 blobs: blob 4 and 5 are expired, and blob 6 and 7 do not have slivers stored.
        // - 2 slivers per blob: primary and secondary

        // Create test data structure to track expected slivers
        let mut data: HashMap<ShardIndex, HashMap<BlobId, HashMap<SliverType, Sliver>>> =
            HashMap::new();
        let mut seed = 10u8;

        // Create test blob IDs
        let blob_ids: Vec<_> = (1..=10).map(|i| BlobId([i; 32])).collect();

        // Initialize storage with two shards
        let shards = [ShardIndex(3), ShardIndex(5)];
        storage
            .as_mut()
            .create_storage_for_shards_for_testing(&shards)
            .await?;

        // Populate shards with slivers
        for shard in shards {
            let shard_storage = storage
                .as_ref()
                .shard_storage(shard)
                .await
                .expect("shard should exist");
            data.insert(shard, HashMap::new());

            for (index, blob_id) in blob_ids.iter().enumerate() {
                data.get_mut(&shard)
                    .unwrap()
                    .insert(*blob_id, HashMap::new());

                // Create and store both primary and secondary slivers
                for sliver_type in [SliverType::Primary, SliverType::Secondary] {
                    let sliver_data = get_sliver(sliver_type, seed);
                    seed += 1;

                    data.get_mut(&shard)
                        .unwrap()
                        .get_mut(blob_id)
                        .unwrap()
                        .insert(sliver_type, sliver_data.clone());

                    // Only store slivers for certain indices. This tests that
                    // handle_sync_shard_request should return the count of number of slivers
                    // corresponding to the request. If some blobs are certified, but the slivers
                    // are not stored, handle_sync_shard_request should continue getting following
                    // slivers until the count is reached.
                    if !(5..=6).contains(&index) {
                        shard_storage.put_sliver(*blob_id, sliver_data).await?;
                    }
                }
            }
        }

        // Register and certify blobs with appropriate epochs
        for (index, blob_id) in blob_ids.iter().enumerate() {
            let end_epoch = if !(3..=4).contains(&index) { 3 } else { 1 };

            // Register blob
            storage.as_mut().blob_info.merge_blob_info(
                blob_id,
                &BlobInfoMergeOperand::new_change_for_testing(
                    BlobStatusChangeType::Register,
                    false,
                    0,
                    end_epoch,
                    event_id_for_testing(),
                ),
            )?;

            // Certify blob
            storage.as_mut().blob_info.merge_blob_info(
                blob_id,
                &BlobInfoMergeOperand::new_change_for_testing(
                    BlobStatusChangeType::Certify,
                    false,
                    0,
                    end_epoch,
                    event_id_for_testing(),
                ),
            )?;
        }

        // Create and execute sync request
        let request = SyncShardRequest::new(
            shard_index,
            sliver_type,
            BlobId([start_blob_index; 32]),
            count,
            2,
        );
        let SyncShardResponse::V1(slivers) = storage
            .as_ref()
            .handle_sync_shard_request(&request, 2, None)
            .await?;

        // Verify response matches expected
        let expected_response = expected_blob_index_in_response
            .iter()
            .map(|blob_index| {
                (
                    BlobId([*blob_index; 32]),
                    data[&shard_index][&BlobId([*blob_index; 32])][&sliver_type].clone(),
                )
            })
            .collect::<Vec<_>>();

        assert_eq!(slivers, expected_response);
        Ok(())
    }

    /// Tests that the storage returns correct error when trying to sync a shard that does not
    /// exist.
    #[tokio::test]
    async fn handle_sync_shard_request_shard_not_found() -> TestResult {
        let storage = empty_storage().await;

        let request =
            SyncShardRequest::new(ShardIndex(123), SliverType::Primary, BlobId([1; 32]), 1, 1);
        let response = storage
            .as_ref()
            .handle_sync_shard_request(&request, 0, None)
            .await
            .unwrap_err();

        assert!(matches!(
            response,
            SyncShardServiceError::ShardNotAssigned(..)
        ));

        Ok(())
    }

    fn registered_blob_info(epoch: Epoch) -> BlobInfo {
        BlobInfo::new_for_testing(
            100,
            BlobCertificationStatus::Registered,
            event_id_for_testing(),
            Some(epoch),
            None,
            None,
        )
    }

    fn certified_blob_info(epoch: Epoch) -> BlobInfo {
        BlobInfo::new_for_testing(
            100,
            BlobCertificationStatus::Certified,
            event_id_for_testing(),
            Some(epoch),
            Some(epoch),
            None,
        )
    }

    fn invalid_blob_info(epoch: Epoch) -> BlobInfo {
        BlobInfo::new_for_testing(
            100,
            BlobCertificationStatus::Invalid,
            event_id_for_testing(),
            Some(epoch),
            Some(epoch),
            Some(epoch),
        )
    }

    fn registered_per_object_blob_info(blob_id: BlobId, epoch: Epoch) -> PerObjectBlobInfo {
        PerObjectBlobInfo::new_for_testing(
            blob_id,
            epoch,
            None,
            100,
            true,
            event_id_for_testing(),
            false,
        )
    }

    fn certified_per_object_blob_info(
        blob_id: BlobId,
        certified_epoch: Epoch,
        end_epoch: Epoch,
        deleted: bool,
    ) -> PerObjectBlobInfo {
        PerObjectBlobInfo::new_for_testing(
            blob_id,
            1,
            Some(certified_epoch),
            end_epoch,
            true,
            event_id_for_testing(),
            deleted,
        )
    }

    fn all_certified_blob_ids(
        storage: &WithTempDir<Storage>,
        after_blob: Option<BlobId>,
        new_epoch: Epoch,
    ) -> Result<Vec<BlobId>, TypedStoreError> {
        storage
            .inner
            .blob_info
            .certified_blob_info_iter_before_epoch(
                new_epoch,
                after_blob.map_or(Unbounded, Excluded),
            )
            .map(|result| result.map(|(id, _info)| id))
            .collect::<Result<Vec<_>, _>>()
    }

    fn all_certified_blob_object_ids(
        storage: &WithTempDir<Storage>,
        new_epoch: Epoch,
    ) -> Result<Vec<ObjectID>, TypedStoreError> {
        storage
            .inner
            .blob_info
            .certified_per_object_blob_info_iter_before_epoch(new_epoch, Unbounded)
            .map(|result| result.map(|(id, _info)| id))
            .collect::<Result<Vec<_>, _>>()
    }

    #[tokio::test]
    async fn test_certified_blob_info_iter_before_epoch() -> TestResult {
        let storage = empty_storage().await;
        let blob_info = storage.inner.blob_info.clone();
        let new_epoch = 3;

        let blob_ids = [
            BlobId([0; 32]), // Not certified.
            BlobId([1; 32]), // Not exist.
            BlobId([2; 32]), // Certified within epoch 2
            BlobId([3; 32]), // Certified after epoch 2
            BlobId([4; 32]), // Invalid
            BlobId([5; 32]), // Certified within epoch 2
            BlobId([6; 32]), // Not exist.
        ];

        let blob_info_map = HashMap::from([
            (blob_ids[0], registered_blob_info(1)),
            (blob_ids[2], certified_blob_info(2)),
            (blob_ids[3], certified_blob_info(3)),
            (blob_ids[4], invalid_blob_info(2)),
            (blob_ids[5], certified_blob_info(2)),
        ]);

        let mut batch = blob_info.batch();
        blob_info.insert_batch(&mut batch, blob_info_map.iter())?;
        batch.write()?;

        assert_eq!(
            all_certified_blob_ids(&storage, None, new_epoch)?,
            vec![blob_ids[2], blob_ids[5]]
        );

        for blob_id in blob_ids.iter().take(2) {
            assert_eq!(
                all_certified_blob_ids(&storage, Some(*blob_id), new_epoch)?,
                vec![blob_ids[2], blob_ids[5]]
            );
        }
        for blob_id in blob_ids.iter().take(5).skip(2) {
            assert_eq!(
                all_certified_blob_ids(&storage, Some(*blob_id), new_epoch)?,
                vec![blob_ids[5]]
            );
        }
        for blob_id in blob_ids.iter().take(6).skip(5) {
            assert!(all_certified_blob_ids(&storage, Some(*blob_id), new_epoch)?.is_empty());
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_certified_per_object_blob_info_iter_before_epoch() -> TestResult {
        let storage = empty_storage().await;
        let blob_info = storage.inner.blob_info.clone();

        let blob_ids = [BlobId([0; 32]), BlobId([1; 32])];

        let object_ids = [
            SuiObjectId([0; 32]), // blob 0, not certified
            SuiObjectId([1; 32]), // blob 0, certified within epoch 2
            SuiObjectId([2; 32]), // blob 0, certified after epoch 2
            SuiObjectId([3; 32]), // blob 0, certified within epoch 2
            SuiObjectId([4; 32]), // blob 0, deleted
            SuiObjectId([5; 32]), // blob 1, certified within epoch 2
        ]
        .into_iter()
        .map(ObjectID::from)
        .collect::<Vec<_>>();

        let blob_info_map = HashMap::from([
            (
                object_ids[0],
                registered_per_object_blob_info(blob_ids[0], 1),
            ),
            (
                object_ids[1],
                certified_per_object_blob_info(blob_ids[0], 2, 100, false),
            ),
            (
                object_ids[2],
                certified_per_object_blob_info(blob_ids[0], 3, 100, false),
            ),
            (
                object_ids[3],
                certified_per_object_blob_info(blob_ids[0], 2, 4, false),
            ),
            (
                object_ids[4],
                certified_per_object_blob_info(blob_ids[0], 2, 100, true),
            ),
            (
                object_ids[5],
                certified_per_object_blob_info(blob_ids[1], 2, 4, false),
            ),
        ]);

        let mut batch = blob_info.batch();
        blob_info.insert_per_object_batch(&mut batch, blob_info_map.iter())?;
        batch.write()?;

        assert_eq!(
            all_certified_blob_object_ids(&storage, 3)?,
            vec![object_ids[1], object_ids[3], object_ids[5]]
        );

        assert_eq!(
            all_certified_blob_object_ids(&storage, 4)?,
            vec![object_ids[1], object_ids[2]]
        );

        Ok(())
    }

    // A sanity check to ensure that after certified_blob_info_iter_before_epoch is created,
    // any update to the blob info table will not affect the iterator.
    #[tokio::test]
    async fn test_certified_blob_info_iter_before_epoch_is_isolated() -> TestResult {
        let storage = empty_storage().await;
        let blob_info = storage.inner.blob_info.clone();

        let blob_ids = [
            BlobId([0; 32]),
            BlobId([1; 32]),
            BlobId([2; 32]),
            BlobId([3; 32]),
            BlobId([4; 32]),
        ];

        let blob_info_map = HashMap::from([
            (blob_ids[0], certified_blob_info(2)),
            (blob_ids[1], certified_blob_info(5)),
            (blob_ids[2], certified_blob_info(2)),
            (blob_ids[3], certified_blob_info(2)),
        ]);

        let mut batch = blob_info.batch();
        blob_info.insert_batch(&mut batch, blob_info_map.iter())?;
        batch.write()?;

        // Create the iterator, which should take the snapshot of the blob info table at the
        // creation time.
        let certified_blob_iter = storage
            .inner
            .blob_info
            .certified_blob_info_iter_before_epoch(3, Unbounded);

        // Update blob info table, and these updates should not be visible to the iterator.
        blob_info.insert(&blob_ids[4], &certified_blob_info(2))?;
        blob_info.remove(&blob_ids[0])?;

        // Check that the certified blob list matches the state of the blob info table at the
        // creation time.
        assert_eq!(
            certified_blob_iter
                .map(|result| result.map(|(id, _info)| id))
                .collect::<Result<Vec<_>, _>>()?,
            vec![blob_ids[0], blob_ids[2], blob_ids[3]]
        );

        Ok(())
    }

    #[tokio::test]
    async fn storage_pool_garbage_collection() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let node_metrics = NodeMetricSet::new(&Registry::default());

        let pool_a = ObjectID::from_single_byte(1);
        let pool_b = ObjectID::from_single_byte(2);
        let pool_c = ObjectID::from_single_byte(3);

        // Create three pools with different end epochs.
        storage
            .update_storage_pool_info(0, &StoragePoolEvent::created_for_testing(pool_a, 1, 5))?;
        storage
            .update_storage_pool_info(1, &StoragePoolEvent::created_for_testing(pool_b, 2, 10))?;
        storage
            .update_storage_pool_info(2, &StoragePoolEvent::created_for_testing(pool_c, 3, 15))?;

        // GC at epoch 5: pool_a should be deleted (end_epoch <= current_epoch).
        storage
            .process_expired_storage_pools(5, &node_metrics, 100)
            .await?;

        assert_eq!(storage.get_storage_pool_info(&pool_a)?, None);
        assert!(storage.get_storage_pool_info(&pool_b)?.is_some());
        assert!(storage.get_storage_pool_info(&pool_c)?.is_some());

        // GC at epoch 10: pool_b should also be deleted.
        storage
            .process_expired_storage_pools(10, &node_metrics, 100)
            .await?;

        assert_eq!(storage.get_storage_pool_info(&pool_b)?, None);
        assert!(storage.get_storage_pool_info(&pool_c)?.is_some());

        // GC at epoch 15: pool_c should also be deleted.
        storage
            .process_expired_storage_pools(15, &node_metrics, 100)
            .await?;

        assert_eq!(storage.get_storage_pool_info(&pool_c)?, None);

        Ok(())
    }

    #[tokio::test]
    async fn storage_pool_extend_then_gc() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let node_metrics = NodeMetricSet::new(&Registry::default());

        let pool_id = ObjectID::from_single_byte(1);

        // Create a pool ending at epoch 5, then extend to epoch 15.
        storage
            .update_storage_pool_info(0, &StoragePoolEvent::created_for_testing(pool_id, 1, 5))?;
        storage
            .update_storage_pool_info(1, &StoragePoolEvent::extended_for_testing(pool_id, 15))?;

        // GC at epoch 5: pool should survive because it was extended.
        storage
            .process_expired_storage_pools(5, &node_metrics, 100)
            .await?;

        let info = storage
            .get_storage_pool_info(&pool_id)?
            .expect("pool should survive after extension");
        assert_eq!(info, blob_info::StoragePoolInfo::new(1, 15));

        // GC at epoch 15: pool should now be deleted.
        storage
            .process_expired_storage_pools(15, &node_metrics, 100)
            .await?;

        assert_eq!(storage.get_storage_pool_info(&pool_id)?, None);

        Ok(())
    }

    /// Tests that per-object pooled blob info entries are garbage collected when their storage
    /// pool expires or has already been GC'd.
    ///
    /// This is a fast unit test that directly exercises the blob info table GC logic without
    /// requiring a full cluster.
    #[tokio::test]
    async fn pooled_blob_object_garbage_collection() -> TestResult {
        let storage = empty_storage().await;
        let storage = storage.as_ref();
        let node_metrics = NodeMetricSet::new(&Registry::default());

        let pool_id = walrus_sui::test_utils::FIXED_STORAGE_POOL_ID;
        let blob_id_certified = walrus_core::test_utils::blob_id_from_u64(1);
        let blob_id_uncertified = walrus_core::test_utils::blob_id_from_u64(2);

        // Create a storage pool ending at epoch 5.
        storage
            .update_storage_pool_info(0, &StoragePoolEvent::created_for_testing(pool_id, 1, 5))?;

        // Register and certify a pooled blob.
        let registered = PooledBlobRegistered::for_testing(blob_id_certified);
        let certified_object_id = registered.object_id;
        storage.update_blob_info(1, &BlobEvent::PooledBlobRegistered(registered))?;
        storage.update_blob_info(
            2,
            &BlobEvent::PooledBlobCertified(PooledBlobCertified::for_testing(blob_id_certified)),
        )?;

        // Register a second pooled blob (uncertified).
        let registered =
            PooledBlobRegistered::for_testing_with_random_object_id(blob_id_uncertified);
        let uncertified_object_id = registered.object_id;
        storage.update_blob_info(3, &BlobEvent::PooledBlobRegistered(registered))?;

        // Verify both pooled blob info entries exist.
        assert!(
            storage
                .get_per_object_pooled_info(&certified_object_id)?
                .is_some()
        );
        assert!(
            storage
                .get_per_object_pooled_info(&uncertified_object_id)?
                .is_some()
        );

        // GC at epoch 3: pool is still alive, so neither pooled blob should be deleted.
        storage
            .process_expired_blob_objects(3, &node_metrics, 100)
            .await?;
        assert!(
            storage
                .get_per_object_pooled_info(&certified_object_id)?
                .is_some()
        );
        assert!(
            storage
                .get_per_object_pooled_info(&uncertified_object_id)?
                .is_some()
        );

        // GC storage pools at epoch 5: removes the pool info entry.
        storage
            .process_expired_storage_pools(5, &node_metrics, 100)
            .await?;
        assert_eq!(storage.get_storage_pool_info(&pool_id)?, None);

        // GC pooled blob objects at epoch 5: pool no longer exists, so both blobs should
        // be deleted.
        storage
            .process_expired_blob_objects(5, &node_metrics, 100)
            .await?;
        assert_eq!(
            storage.get_per_object_pooled_info(&certified_object_id)?,
            None
        );
        assert_eq!(
            storage.get_per_object_pooled_info(&uncertified_object_id)?,
            None
        );

        Ok(())
    }

    /// A node that loads the blob info snapshot of an epoch boundary and then processes the events
    /// after it must end up with the same blob info as a node that processed every event.
    mod blob_info_snapshot_load {
        use std::io::Cursor;

        use walrus_core::{DEFAULT_ENCODING, test_utils::blob_id_from_u64};
        use walrus_storage_node_client::api::BlobStatus;
        use walrus_sui::{
            test_utils::fixed_event_id_for_testing,
            types::{BlobDeleted, PooledBlobDeleted},
        };

        use super::*;
        use crate::node::storage::{blob_info::CertifiedBlobInfoApi, blob_info_snapshot};

        /// An event of a test scenario, applied the way the node applies it.
        #[derive(Clone)]
        enum Step {
            Blob(BlobEvent),
            Pool(StoragePoolEvent),
            /// The change to the given epoch, with its garbage-collection phase 1.
            EpochChange(Epoch),
        }

        fn object_id(object: u8) -> ObjectID {
            ObjectID::from_single_byte(object)
        }

        fn pool_id(pool: u8) -> ObjectID {
            ObjectID::from_single_byte(pool.wrapping_add(100))
        }

        fn epoch_change(epoch: Epoch) -> Step {
            Step::EpochChange(epoch)
        }

        fn register(
            epoch: Epoch,
            blob: u64,
            object: u8,
            end_epoch: Epoch,
            deletable: bool,
        ) -> Step {
            Step::Blob(BlobEvent::Registered(BlobRegistered {
                epoch,
                blob_id: blob_id_from_u64(blob),
                size: 1024,
                encoding_type: DEFAULT_ENCODING,
                end_epoch,
                deletable,
                object_id: object_id(object),
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        fn certify(epoch: Epoch, blob: u64, object: u8, end_epoch: Epoch, deletable: bool) -> Step {
            certified(epoch, blob, object, end_epoch, deletable, false)
        }

        fn extend(epoch: Epoch, blob: u64, object: u8, end_epoch: Epoch, deletable: bool) -> Step {
            certified(epoch, blob, object, end_epoch, deletable, true)
        }

        fn certified(
            epoch: Epoch,
            blob: u64,
            object: u8,
            end_epoch: Epoch,
            deletable: bool,
            is_extension: bool,
        ) -> Step {
            Step::Blob(BlobEvent::Certified(BlobCertified {
                epoch,
                blob_id: blob_id_from_u64(blob),
                end_epoch,
                deletable,
                object_id: object_id(object),
                is_extension,
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        fn delete(
            epoch: Epoch,
            blob: u64,
            object: u8,
            end_epoch: Epoch,
            was_certified: bool,
        ) -> Step {
            Step::Blob(BlobEvent::Deleted(BlobDeleted {
                epoch,
                blob_id: blob_id_from_u64(blob),
                end_epoch,
                object_id: object_id(object),
                was_certified,
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        fn invalidate(epoch: Epoch, blob: u64) -> Step {
            invalidate_with_event(epoch, blob, 0)
        }

        /// An `InvalidBlobID` event with a distinguishable event ID, so that a test can tell
        /// which of several invalidations of a blob a node holds.
        fn invalidate_with_event(epoch: Epoch, blob: u64, event: u64) -> Step {
            Step::Blob(BlobEvent::InvalidBlobID(InvalidBlobId {
                epoch,
                blob_id: blob_id_from_u64(blob),
                event_id: fixed_event_id_for_testing(event),
            }))
        }

        fn pool_create(pool: u8, start_epoch: Epoch, end_epoch: Epoch) -> Step {
            Step::Pool(StoragePoolEvent::created_for_testing(
                pool_id(pool),
                start_epoch,
                end_epoch,
            ))
        }

        fn pool_extend(pool: u8, end_epoch: Epoch) -> Step {
            Step::Pool(StoragePoolEvent::extended_for_testing(
                pool_id(pool),
                end_epoch,
            ))
        }

        fn pooled_register(epoch: Epoch, blob: u64, object: u8, pool: u8) -> Step {
            Step::Blob(BlobEvent::PooledBlobRegistered(PooledBlobRegistered {
                epoch,
                blob_id: blob_id_from_u64(blob),
                unencoded_size: 1024,
                encoding_type: DEFAULT_ENCODING,
                deletable: true,
                object_id: object_id(object),
                storage_pool_id: pool_id(pool),
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        fn pooled_certify(epoch: Epoch, blob: u64, object: u8, pool: u8) -> Step {
            Step::Blob(BlobEvent::PooledBlobCertified(PooledBlobCertified {
                epoch,
                blob_id: blob_id_from_u64(blob),
                deletable: true,
                object_id: object_id(object),
                storage_pool_id: pool_id(pool),
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        fn pooled_delete(
            epoch: Epoch,
            blob: u64,
            object: u8,
            pool: u8,
            was_certified: bool,
        ) -> Step {
            Step::Blob(BlobEvent::PooledBlobDeleted(PooledBlobDeleted {
                epoch,
                blob_id: blob_id_from_u64(blob),
                object_id: object_id(object),
                was_certified,
                storage_pool_id: pool_id(pool),
                event_id: fixed_event_id_for_testing(0),
            }))
        }

        /// Permanent and deletable objects, sharing blob IDs, extended, deleted, expiring at
        /// several boundaries, and certified after some of them.
        fn permanent_and_deletable() -> Vec<Step> {
            let mut steps = vec![
                epoch_change(1),
                register(1, 1, 1, 10, false),
                certify(1, 1, 1, 10, false),
                register(1, 2, 2, 6, true),
                certify(1, 2, 2, 6, true),
                register(1, 2, 3, 8, true),
                epoch_change(2),
                extend(2, 1, 1, 15, false),
                register(2, 3, 4, 4, true),
                certify(2, 3, 4, 4, true),
                delete(2, 2, 3, 8, false),
                register(2, 1, 5, 12, true),
                certify(2, 1, 5, 12, true),
                epoch_change(3),
                register(3, 4, 6, 9, false),
                epoch_change(4),
                epoch_change(5),
                certify(5, 4, 6, 9, false),
                epoch_change(6),
                delete(6, 1, 5, 12, true),
            ];
            steps.extend((7..=16).map(epoch_change));
            steps
        }

        /// The first certified object of a blob expires before the boundary while a later one
        /// stays, so the loaded node only knows the later certification epoch.
        fn expired_first_certification() -> Vec<Step> {
            let mut steps = vec![
                epoch_change(1),
                register(1, 1, 1, 4, false),
                certify(1, 1, 1, 4, false),
                register(1, 2, 3, 4, true),
                certify(1, 2, 3, 4, true),
                epoch_change(2),
                register(2, 1, 2, 10, false),
                register(2, 2, 4, 9, true),
                epoch_change(3),
                certify(3, 1, 2, 10, false),
                certify(3, 2, 4, 9, true),
            ];
            steps.extend((4..=11).map(epoch_change));
            steps
        }

        /// Pooled blobs alone and next to regular objects, a pool extended, pools expiring before
        /// and after the boundary, and a blob whose only pooled reference is deleted.
        fn pools() -> Vec<Step> {
            let mut steps = vec![
                pool_create(1, 1, 5),
                pool_create(2, 1, 10),
                pool_create(3, 1, 3),
                epoch_change(1),
                pooled_register(1, 1, 1, 1),
                pooled_certify(1, 1, 1, 1),
                pooled_register(1, 2, 2, 2),
                pooled_certify(1, 2, 2, 2),
                register(1, 2, 3, 8, false),
                certify(1, 2, 3, 8, false),
                register(1, 3, 5, 9, true),
                certify(1, 3, 5, 9, true),
                pooled_register(1, 3, 4, 2),
                pooled_register(1, 4, 6, 3),
                pooled_certify(1, 4, 6, 3),
                epoch_change(2),
                pooled_delete(2, 3, 4, 2, false),
                pool_extend(1, 6),
                epoch_change(3),
                pooled_register(3, 5, 7, 2),
                epoch_change(4),
                pooled_certify(4, 5, 7, 2),
            ];
            steps.extend((5..=11).map(epoch_change));
            steps
        }

        async fn apply(
            storage: &Storage,
            index: u64,
            step: &Step,
            metrics: &NodeMetricSet,
        ) -> TestResult {
            match step {
                Step::Blob(event) => storage.update_blob_info(index, event)?,
                Step::Pool(event) => storage.update_storage_pool_info(index, event)?,
                Step::EpochChange(epoch) => {
                    storage
                        .process_expired_storage_pools(*epoch, metrics, 100)
                        .await?;
                    storage
                        .process_expired_blob_objects(*epoch, metrics, 100)
                        .await?;
                }
            }
            Ok(())
        }

        /// The snapshot bytes in format version 2, so that they cover the invalidated blob IDs.
        fn snapshot_bytes(storage: &Storage, header: &SnapshotHeader) -> TestResult<Vec<u8>> {
            let mut buffer = Cursor::new(Vec::new());
            storage.write_blob_info_snapshot(header, SnapshotFormat::V2, &mut buffer)?;
            Ok(buffer.into_inner())
        }

        /// What the node reads from the aggregate entry of `blob_id` at `epoch`.
        ///
        /// A loaded node keeps two fields only as best knowledge, so they are normalized: the
        /// status event, and the first certification epoch, which the node only ever compares
        /// with the current epoch (both values are at most the snapshot epoch). An entry that
        /// only waits for removal counts as absent.
        fn observed(
            storage: &Storage,
            blob_id: &BlobId,
            epoch: Epoch,
        ) -> TestResult<(BlobStatus, bool, bool)> {
            let Some(blob_info) = storage
                .get_blob_info(blob_id)?
                .filter(|blob_info| !blob_info.can_blob_info_be_deleted(epoch))
            else {
                return Ok((BlobStatus::Nonexistent, false, false));
            };
            let certified_by =
                |first: Option<Epoch>| first.map(|first| Epoch::from(first <= epoch));
            let status = match blob_info.to_blob_status(epoch) {
                BlobStatus::Permanent {
                    end_epoch,
                    is_certified,
                    deletable_counts,
                    initial_certified_epoch,
                    ..
                } => BlobStatus::Permanent {
                    end_epoch,
                    is_certified,
                    status_event: fixed_event_id_for_testing(0),
                    deletable_counts,
                    initial_certified_epoch: certified_by(initial_certified_epoch),
                },
                BlobStatus::Deletable {
                    initial_certified_epoch,
                    deletable_counts,
                } => BlobStatus::Deletable {
                    initial_certified_epoch: certified_by(initial_certified_epoch),
                    deletable_counts,
                },
                status => status,
            };
            Ok((
                status,
                blob_info.is_certified(epoch),
                blob_info.is_registered(epoch),
            ))
        }

        fn certified_before(storage: &Storage, epoch: Epoch) -> TestResult<Vec<BlobId>> {
            Ok(storage
                .certified_blob_info_iter_before_epoch(epoch)
                .map(|entry| entry.map(|(blob_id, _)| blob_id))
                .collect::<Result<_, _>>()?)
        }

        fn assert_equivalent(replayed: &Storage, loaded: &Storage, epoch: Epoch) -> TestResult {
            let header = SnapshotHeader::new(epoch, fixed_event_id_for_testing(0), 0);
            assert!(
                snapshot_bytes(replayed, &header)? == snapshot_bytes(loaded, &header)?,
                "the per-object tables differ at epoch {epoch}"
            );
            for blob in 1..=10 {
                let blob_id = blob_id_from_u64(blob);
                assert_eq!(
                    observed(replayed, &blob_id, epoch)?,
                    observed(loaded, &blob_id, epoch)?,
                    "blob {blob_id} differs at epoch {epoch}"
                );
            }
            assert_eq!(
                certified_before(replayed, epoch)?,
                certified_before(loaded, epoch)?,
                "the certified blobs differ at epoch {epoch}"
            );
            Ok(())
        }

        /// Invalidations of a certified blob with live objects, of a blob that is only
        /// registered, of a blob with no objects at all, of a pooled blob, twice for one blob
        /// (the second event is ignored), and before a re-registration of the same blob ID
        /// (ignored too); the live objects of invalidated blobs expire at several boundaries.
        fn invalidations() -> Vec<Step> {
            let mut steps = vec![
                pool_create(1, 1, 10),
                epoch_change(1),
                register(1, 1, 1, 10, false),
                certify(1, 1, 1, 10, false),
                register(1, 2, 2, 4, true),
                register(1, 4, 3, 8, true),
                certify(1, 4, 3, 8, true),
                pooled_register(1, 5, 4, 1),
                pooled_certify(1, 5, 4, 1),
                invalidate(1, 1),
                invalidate(1, 2),
                invalidate(1, 3),
                epoch_change(2),
                invalidate_with_event(2, 4, 1),
                invalidate_with_event(2, 4, 2),
                invalidate(2, 5),
                register(2, 6, 5, 9, true),
                certify(2, 6, 5, 9, true),
                epoch_change(3),
                invalidate(3, 6),
                register(3, 6, 6, 12, false),
                certify(3, 6, 6, 12, false),
                register(3, 7, 7, 12, false),
                epoch_change(4),
                invalidate(4, 7),
            ];
            steps.extend((5..=13).map(epoch_change));
            steps
        }

        async_param_test! {
            snapshot_load_matches_replay -> TestResult: [
                permanent_and_deletable_at_2: (permanent_and_deletable(), 2),
                permanent_and_deletable_at_4: (permanent_and_deletable(), 4),
                permanent_and_deletable_at_6: (permanent_and_deletable(), 6),
                expired_first_certification_at_5: (expired_first_certification(), 5),
                pools_at_2: (pools(), 2),
                pools_at_4: (pools(), 4),
                pools_at_6: (pools(), 6),
                invalidations_at_2: (invalidations(), 2),
                invalidations_at_3: (invalidations(), 3),
                invalidations_at_5: (invalidations(), 5),
                invalidations_at_11: (invalidations(), 11),
            ]
        }
        async fn snapshot_load_matches_replay(
            steps: Vec<Step>,
            snapshot_epoch: Epoch,
        ) -> TestResult {
            let metrics = NodeMetricSet::new(&Registry::default());
            let replayed = empty_storage().await;
            let replayed = replayed.as_ref();
            let loaded = empty_storage().await;
            let loaded = loaded.as_ref();

            let boundary = steps
                .iter()
                .position(
                    |step| matches!(step, Step::EpochChange(epoch) if *epoch == snapshot_epoch),
                )
                .expect("the scenario contains the snapshot boundary");
            let boundary_index = u64::try_from(boundary)?;
            for (index, step) in steps[..=boundary].iter().enumerate() {
                apply(replayed, u64::try_from(index)?, step, &metrics).await?;
            }

            let header = SnapshotHeader::new(
                snapshot_epoch,
                fixed_event_id_for_testing(boundary_index),
                boundary_index + 1,
            );
            let bytes = snapshot_bytes(replayed, &header)?;
            let decoded = blob_info_snapshot::read_snapshot(&bytes)?;
            assert_eq!(decoded.header, header);
            assert_eq!(decoded.format, SnapshotFormat::V2);

            // The load must replace whatever the tables held before: here the scenario's final
            // state plus long-lived blobs (9 and 10) that the scenario never has, an invalidation
            // of blob 9 that the snapshot does not carry, and an invalidation of blob 1 with a
            // different event than any the snapshot may carry for it.
            let divergent = [
                register(1, 9, 90, 100, false),
                certify(1, 9, 90, 100, false),
                register(1, 10, 91, 100, true),
                certify(1, 10, 91, 100, true),
                pooled_register(1, 10, 92, 9),
                invalidate_with_event(1, 9, 99),
                invalidate_with_event(1, 1, 99),
            ];
            let prefill = std::iter::once(pool_create(9, 1, 100))
                .chain(steps.iter().map(Step::clone))
                .chain(divergent);
            for (index, step) in prefill.enumerate() {
                apply(loaded, u64::try_from(index)?, &step, &metrics).await?;
            }
            // The node holds metadata for every blob of the scenario, as one that stored them;
            // the entries of valid blobs record it, those of invalidated blobs do not.
            let metadata = walrus_core::test_utils::verified_blob_metadata();
            let mut stored_before = Vec::new();
            for blob in 1..=10 {
                let blob_id = blob_id_from_u64(blob);
                loaded.put_metadata(&blob_id, metadata.metadata()).await?;
                if loaded
                    .get_blob_info(&blob_id)?
                    .is_some_and(|blob_info| blob_info.is_metadata_stored())
                {
                    stored_before.push(blob_id);
                }
            }
            // Garbage collection started for a later epoch and did not complete.
            loaded.set_garbage_collector_last_started_epoch(snapshot_epoch + 1)?;
            loaded.set_garbage_collector_last_completed_epoch(snapshot_epoch)?;
            loaded.load_blob_info_snapshot(&decoded)?;

            assert_eq!(loaded.node_status()?, NodeStatus::RecoveryCatchUp);
            assert_eq!(
                loaded.garbage_collector_last_started_and_completed_epochs()?,
                (snapshot_epoch, snapshot_epoch)
            );
            for blob_id in &stored_before {
                assert!(
                    loaded
                        .get_blob_info(blob_id)?
                        .is_some_and(|blob_info| blob_info.is_metadata_stored()),
                    "blob {blob_id} lost its entry or its metadata-stored flag in the load"
                );
            }
            assert_eq!(
                loaded
                    .get_event_cursor_and_next_index()?
                    .map(|cursor| cursor.next_event_index()),
                Some(boundary_index)
            );

            // The loaded node processes the boundary event once more.
            apply(loaded, boundary_index, &steps[boundary], &metrics).await?;
            assert_equivalent(replayed, loaded, snapshot_epoch)?;

            let mut epoch = snapshot_epoch;
            for (index, step) in steps.iter().enumerate().skip(boundary + 1) {
                let index = u64::try_from(index)?;
                apply(replayed, index, step, &metrics).await?;
                apply(loaded, index, step, &metrics).await?;
                if let Step::EpochChange(new_epoch) = step {
                    epoch = *new_epoch;
                    assert_equivalent(replayed, loaded, epoch)?;
                }
            }
            assert_equivalent(replayed, loaded, epoch)
        }

        /// The repair applies the certified marks the node lacks or holds with a different pair,
        /// deletes the data of those blobs, leaves equal and extra marks alone, and refuses
        /// snapshots that differ anywhere else or carry no marks.
        #[tokio::test]
        async fn repair_applies_certified_invalidations_only() -> TestResult {
            let blob = blob_id_from_u64;
            let storage = populated_storage(&[(
                SHARD_INDEX,
                vec![(blob(1), WhichSlivers::Both), (blob(2), WhichSlivers::Both)],
            )])
            .await?;
            let storage = storage.as_ref();
            let metrics = NodeMetricSet::new(&Registry::default());
            let metadata = walrus_core::test_utils::verified_blob_metadata();
            for blob_id in [blob(1), blob(2)] {
                storage.put_metadata(&blob_id, metadata.metadata()).await?;
            }
            // Blob 1 is not marked locally; blob 2 is marked with another event than the
            // certified one; blob 3 is marked alike; blob 4 is marked only locally.
            let local_steps = [
                epoch_change(1),
                invalidate_with_event(1, 2, 9),
                invalidate(1, 3),
                invalidate(1, 4),
            ];
            for (index, step) in local_steps.iter().enumerate() {
                apply(storage, u64::try_from(index)?, step, &metrics).await?;
            }

            let invalidation = |blob_number| -> TestResult<Option<EventID>> {
                Ok(storage
                    .get_blob_info(&blob(blob_number))?
                    .and_then(|blob_info| blob_info.invalidation_event()))
            };
            let mark = |blob_number, event| {
                (
                    blob(blob_number),
                    InvalidBlobInfo::V1(blob_info_snapshot::InvalidBlobInfoV1 {
                        epoch: 1,
                        event: fixed_event_id_for_testing(event),
                    }),
                )
            };
            let own = DecodedSnapshot {
                format: SnapshotFormat::V2,
                header: SnapshotHeader::new(2, fixed_event_id_for_testing(4), 5),
                per_object: vec![],
                per_object_pooled: vec![],
                storage_pools: vec![],
                invalid_blobs: Some(vec![mark(2, 9), mark(3, 0), mark(4, 0)]),
            };
            let certified = DecodedSnapshot {
                invalid_blobs: Some(vec![mark(1, 0), mark(2, 2), mark(3, 0)]),
                ..own.clone()
            };

            // Snapshots that differ outside the marks, or without marks, are refused unchanged.
            let other_header = DecodedSnapshot {
                header: SnapshotHeader::new(3, fixed_event_id_for_testing(4), 5),
                ..certified.clone()
            };
            let format_1 = DecodedSnapshot {
                format: SnapshotFormat::V1,
                invalid_blobs: None,
                ..certified.clone()
            };
            for rejected in [&other_header, &format_1] {
                assert!(
                    storage
                        .repair_invalid_blobs_from_certified_snapshot(&own, rejected)
                        .is_err()
                );
            }
            // Storing the metadata gave blob 1 an aggregate entry without objects; it is not
            // marked.
            assert_eq!(invalidation(1)?, None);
            assert!(storage.get_metadata(&blob(1))?.is_some());

            let repair = storage.repair_invalid_blobs_from_certified_snapshot(&own, &certified)?;
            assert_eq!(
                repair,
                InvalidBlobRepair {
                    added: 1,
                    replaced: 1,
                    extra: 1,
                }
            );
            assert_eq!(invalidation(1)?, Some(fixed_event_id_for_testing(0)));
            assert_eq!(invalidation(2)?, Some(fixed_event_id_for_testing(2)));
            assert_eq!(invalidation(3)?, Some(fixed_event_id_for_testing(0)));
            assert_eq!(invalidation(4)?, Some(fixed_event_id_for_testing(0)));
            // The data of the newly marked blobs is gone.
            let shard = storage
                .shard_storage(SHARD_INDEX)
                .await
                .expect("the shard exists");
            for blob_id in [blob(1), blob(2)] {
                assert!(storage.get_metadata(&blob_id)?.is_none());
                assert!(shard.get_sliver(&blob_id, SliverType::Primary)?.is_none());
            }
            // A second run finds the table in line with the certified marks.
            assert_eq!(
                storage.repair_invalid_blobs_from_certified_snapshot(&own, &certified)?,
                InvalidBlobRepair {
                    added: 0,
                    replaced: 0,
                    extra: 1,
                }
            );
            Ok(())
        }

        /// Loading a snapshot deletes the metadata, the slivers, and the pending-recovery record
        /// of every blob it marks invalid, and nothing of the other blobs.
        #[tokio::test]
        async fn snapshot_load_deletes_data_of_invalidated_blobs() -> TestResult {
            let (invalid_blob, valid_blob) = (blob_id_from_u64(1), blob_id_from_u64(2));
            let storage = populated_storage(&[(
                SHARD_INDEX,
                vec![
                    (invalid_blob, WhichSlivers::Both),
                    (valid_blob, WhichSlivers::Both),
                ],
            )])
            .await?;
            let storage = storage.as_ref();
            let metadata = walrus_core::test_utils::verified_blob_metadata();
            for blob_id in [&invalid_blob, &valid_blob] {
                storage.put_metadata(blob_id, metadata.metadata()).await?;
                storage.insert_pending_recover_blob(blob_id, 0, 1)?;
            }
            assert_eq!(storage.pending_recover_blob_count(), 2);

            let invalidation_event = fixed_event_id_for_testing(3);
            let snapshot = blob_info_snapshot::DecodedSnapshot {
                format: SnapshotFormat::V2,
                header: SnapshotHeader::new(2, fixed_event_id_for_testing(5), 6),
                per_object: vec![],
                per_object_pooled: vec![],
                storage_pools: vec![],
                invalid_blobs: Some(vec![(
                    invalid_blob,
                    blob_info_snapshot::InvalidBlobInfo::V1(
                        blob_info_snapshot::InvalidBlobInfoV1 {
                            epoch: 1,
                            event: invalidation_event,
                        },
                    ),
                )]),
            };
            storage.load_blob_info_snapshot(&snapshot)?;

            assert!(storage.get_metadata(&invalid_blob)?.is_none());
            assert!(storage.get_metadata(&valid_blob)?.is_some());
            let shard = storage
                .shard_storage(SHARD_INDEX)
                .await
                .expect("the shard exists");
            for sliver_type in [SliverType::Primary, SliverType::Secondary] {
                assert!(shard.get_sliver(&invalid_blob, sliver_type)?.is_none());
                assert!(shard.get_sliver(&valid_blob, sliver_type)?.is_some());
            }
            assert_eq!(storage.pending_recover_blob_count(), 1);
            assert_eq!(
                storage
                    .scan_pending_recover_blobs()?
                    .into_iter()
                    .map(|(blob_id, _)| blob_id)
                    .collect::<Vec<_>>(),
                vec![valid_blob]
            );
            assert_eq!(
                storage
                    .get_blob_info(&invalid_blob)?
                    .map(|blob_info| blob_info.to_blob_status(2)),
                Some(BlobStatus::Invalid {
                    event: invalidation_event
                })
            );
            // The valid blob keeps its data and the entry that keeps it known to garbage
            // collection.
            let valid_info = storage
                .get_blob_info(&valid_blob)?
                .expect("the blob with stored metadata keeps an entry");
            assert!(valid_info.is_metadata_stored());
            assert!(valid_info.can_blob_info_be_deleted(2));
            Ok(())
        }

        /// A load keeps an entry for every blob whose metadata this node records as stored: as
        /// an untracked blob with metadata stored when the snapshot lists no object for it, so
        /// that data deletion removes its data together with the entry. Data stored without that
        /// record is left alone.
        #[tokio::test]
        async fn snapshot_load_keeps_stored_blobs_known_to_garbage_collection() -> TestResult {
            let (dead, unrecorded) = (blob_id_from_u64(1), blob_id_from_u64(2));
            let storage = populated_storage(&[(
                SHARD_INDEX,
                vec![(dead, WhichSlivers::Both), (unrecorded, WhichSlivers::Both)],
            )])
            .await?;
            let storage = storage.as_ref();
            let metadata = walrus_core::test_utils::verified_blob_metadata();
            storage.put_metadata(&dead, metadata.metadata()).await?;
            storage.put_verified_metadata_without_blob_info(
                &VerifiedBlobMetadataWithId::new_verified_unchecked(
                    unrecorded,
                    metadata.metadata().clone(),
                ),
            )?;
            let node_metrics = NodeMetricSet::new(&Registry::default());

            let snapshot = blob_info_snapshot::DecodedSnapshot {
                format: SnapshotFormat::V2,
                header: SnapshotHeader::new(2, fixed_event_id_for_testing(5), 6),
                per_object: vec![],
                per_object_pooled: vec![],
                storage_pools: vec![],
                invalid_blobs: Some(vec![]),
            };
            storage.load_blob_info_snapshot(&snapshot)?;

            let dead_info = storage
                .get_blob_info(&dead)?
                .expect("the recorded blob keeps an entry");
            assert!(dead_info.is_metadata_stored());
            assert!(dead_info.can_blob_info_be_deleted(2));
            assert!(storage.get_blob_info(&unrecorded)?.is_none());

            assert!(
                storage
                    .attempt_to_delete_blob_data(&dead, 2, &node_metrics)
                    .await?
            );
            assert!(storage.get_metadata(&dead)?.is_none());
            let shard = storage
                .shard_storage(SHARD_INDEX)
                .await
                .expect("the shard exists");
            for sliver_type in [SliverType::Primary, SliverType::Secondary] {
                assert!(shard.get_sliver(&dead, sliver_type)?.is_none());
                assert!(shard.get_sliver(&unrecorded, sliver_type)?.is_some());
            }
            assert!(storage.get_blob_info(&dead)?.is_none());
            assert!(storage.get_metadata(&unrecorded)?.is_some());
            Ok(())
        }
    }
}
