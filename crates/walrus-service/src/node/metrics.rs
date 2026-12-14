// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

use prometheus::{
    Gauge,
    GaugeVec,
    Histogram,
    HistogramVec,
    IntCounter,
    IntCounterVec,
    IntGauge,
    IntGaugeVec,
    core::{AtomicU64, GenericGauge, GenericGaugeVec},
};
use walrus_core::Epoch;
use walrus_sdk::error::ClientErrorKind;
use walrus_sui::types::{
    BlobCertified,
    BlobEvent,
    ContractEvent,
    DenyListEvent,
    EpochChangeEvent,
    PackageEvent,
    ProtocolEvent,
    StoragePoolEvent,
};

use crate::{
    common::telemetry::{CurrentEpochMetric, CurrentEpochStateMetric},
    event::events::{CheckpointEventPosition, EventStreamElement},
};

pub(crate) const STATUS_FAILURE: &str = "failure";
pub(crate) const STATUS_SUCCESS: &str = "success";
pub(crate) const STATUS_ABORTED: &str = "aborted";
pub(crate) const STATUS_CANCELLED: &str = "cancelled";
pub(crate) const STATUS_SKIPPED: &str = "skip";
pub(crate) const STATUS_INCONSISTENT: &str = "inconsistent";
pub(crate) const STATUS_QUEUED: &str = "queued";
pub(crate) const STATUS_PENDING: &str = "pending";
pub(crate) const STATUS_PERSISTED: &str = "persisted";
pub(crate) const STATUS_IN_PROGRESS: &str = "in-progress";
pub(crate) const STATUS_STARTED: &str = "started";
pub(crate) const STATUS_BLOB_INFO_CLEANUP_COMPLETED: &str = "blob_info_cleanup_completed";
pub(crate) const STATUS_DATA_DELETION_STARTED: &str = "data_deletion_started";
pub(crate) const STATUS_COMPLETED: &str = "completed";
pub(crate) const STATUS_HIGHEST_FINISHED: &str = "highest_finished";
pub(crate) const STATUS_RETIRED: &str = "retired";
pub(crate) const STATUS_ALREADY_STORED: &str = "already_stored";
pub(crate) const LIVE_UPLOAD_DEFERRAL_OUTCOME_AVOIDED_RECOVERY: &str = "avoided_recovery";
pub(crate) const LIVE_UPLOAD_DEFERRAL_OUTCOME_RECOVERY_NEEDED: &str = "recovery_needed";

type U64GaugeVec = GenericGaugeVec<AtomicU64>;
type U64Gauge = GenericGauge<AtomicU64>;

walrus_utils::metrics::define_metric_set! {
    #[namespace = "walrus"]
    /// Metrics exported by the storage node.
    pub(crate) struct NodeMetricSet {
        #[help = "The total number of metadata stored"]
        metadata_stored_total: IntCounter[],

        #[help = "The total number of metadata instances returned"]
        metadata_retrieved_total: IntCounter[],

        #[help = "The total number of storage confirmations issued"]
        storage_confirmations_issued_total: IntCounter[],

        #[help = "The number of shard sync per status"]
        shard_sync_total: IntCounterVec["status"],

        #[help = "Total number of slivers synced during shard sync"]
        sync_shard_sync_sliver_total: IntCounterVec["shard", "sliver_type"],

        #[help = "The progress of the shard sync."]
        sync_shard_sync_sliver_progress: IntGaugeVec["shard", "sliver_type"],

        #[help = "Total number of slivers pending recovery during shard sync"]
        sync_shard_recover_sliver_pending_total: IntGaugeVec["shard"],

        #[help = "Number of inflight sliver recovery tasks during shard sync"]
        sync_shard_recover_sliver_inflight: IntGaugeVec["shard"],

        #[help = "Total number of slivers started recovery during shard sync"]
        sync_shard_recover_sliver_total: IntCounterVec["shard", "sliver_type"],

        #[help = "Total number of slivers successfully recovered during shard sync"]
        sync_shard_recover_sliver_success_total: IntCounterVec["shard", "sliver_type"],

        #[help = "Total number of slivers failed to recover during shard sync"]
        sync_shard_recover_sliver_error_total: IntCounterVec["shard", "sliver_type"],

        #[help = "Total number of slivers skipped during shard sync"]
        sync_shard_recover_sliver_skip_total: IntCounterVec["shard", "sliver_type", "reason"],

        #[help = "Total number of fetched slivers that failed verification during shard sync"]
        sync_shard_sliver_verification_error_total: IntCounterVec["shard", "sliver_type"],

        #[help = "The total number of slivers stored"]
        slivers_stored_total: IntCounterVec["sliver_type"],

        #[help = "The number of blobs with an active recovery deferral"]
        recovery_deferrals_active: IntGauge[],

        #[help = "The number of recovery tasks currently waiting for deferrals to expire"]
        recovery_deferral_waiters: IntGauge[],

        #[help = "Total number of live-upload deferrals that were waited out, by whether recovery \
        was still needed afterward"]
        live_upload_deferral_outcome_total: IntCounterVec["outcome"],

        #[help = "Total number of sliver instances returned"]
        slivers_retrieved_total: IntCounterVec["sliver_type"],

        #[help = "Number of slivers buffered in the pending sliver cache"]
        pending_sliver_cache_slivers: IntGauge[],

        #[help = "Number of blobs currently represented in the pending sliver cache"]
        pending_sliver_cache_blobs: IntGauge[],

        #[help = "Total bytes buffered in the pending sliver cache"]
        pending_sliver_cache_bytes: IntGauge[],

        #[help = "Number of metadata records buffered prior to registration"]
        pending_metadata_cache_entries: IntGauge[],

        #[help = "The number of Walrus events processed"]
        event_cursor_progress: U64GaugeVec["state"],

        #[help = "Highest event index whose background blob-event processing has completed, or -1 \
        if none have completed yet"]
        event_highest_background_processed_index: IntGauge[],

        #[help = "The number of blob recoveries currently pending"]
        recover_blob_backlog: IntGaugeVec["state"],

        #[help = "The number of records in the pending-recovery table"]
        pending_recover_blob_count: U64Gauge[],

        #[help = "The event index of the oldest record in the pending-recovery table, or 0 if \
        the table is empty"]
        pending_recover_blob_oldest_event_index: U64Gauge[],

        #[help = "The number of pending-recovery records handled by the executor, by outcome"]
        pending_recovery_executor_total: IntCounterVec["outcome"],

        #[help = "Time (in seconds) spent processing events"]
        event_process_duration_seconds: HistogramVec["event_type"],

        #[help = "Time (in seconds) spent recovering blobs"]
        recover_blob_duration_seconds: HistogramVec {
            labels: ["status"],
            buckets: default_buckets_for_slow_operations(),
        },

        #[help = "Time (in seconds) spent recovering blobs (excluding deferral wait)"]
        recover_blob_active_duration_seconds: HistogramVec {
            labels: ["status"],
            buckets: default_buckets_for_slow_operations(),
        },

        #[help = "Time (in seconds) spent recovering metadata or slivers of blobs"]
        recover_blob_part_duration_seconds: HistogramVec {
            labels: ["part", "status"],
            buckets: default_buckets_for_slow_operations(),
        },

        #[help = "Unencoded size (in bytes) of the blob associated with uploaded metadata"]
        uploaded_metadata_unencoded_blob_bytes: Histogram {
            // Buckets from 2^18 (256 KiB) to 2^34 (16 GiB, inclusive), which covers the ~212 KiB to
            // 14 GiB unencoded blobs which are possible in a system with 1000 shards.
            buckets: (18..=34).map(|power| (1u64 << power) as f64).collect::<Vec<_>>()
        },

        #[help = "Indicates the current node status"]
        current_node_status: IntGauge[],

        #[help = "The number of published sync-and-recovery infos that invalidated the \
        node-recovery baseline, superseding any in-flight node-recovery run"]
        node_recovery_baseline_invalidations_total: IntCounter[],

        #[help = "The number of blob metadata synced"]
        sync_blob_metadata_count: IntCounter[],

        #[help = "The number of blob metadata skipped"]
        sync_blob_metadata_skipped: IntCounter[],

        #[help = "The progress of the blob metadata sync. It is represented by the first two bytes \
        of the blob ID since the sync job is sequential over blob IDs."]
        sync_blob_metadata_progress: IntGauge[],

        #[help = "For checking consistency of processed events. Each bucket maps to a recent \
        recording of event source. The event source is the combination of checkpoint sequence \
        number and counter."]
        periodic_event_source_for_deterministic_events: IntGaugeVec["bucket"],

        #[help = "The hash of the list of certified blobs at the beginning of the epoch. Note that \
        the label is epoch % EPOCH_BUCKET_COUNT (see consistency_check.rs)."]
        blob_info_consistency_check: IntGaugeVec["epoch"],

        #[help = "The number of errors occurred when checking the consistency of the blob info \
        table."]
        blob_info_consistency_check_error: IntCounter[],

        #[help = "The number of certified blobs scanned during the blob info consistency check."]
        blob_info_consistency_check_certified_scanned: IntCounterVec["epoch"],

        #[help = "The hash of the list of certified per-object blobs at the beginning of the \
        epoch. Note that the label is epoch % EPOCH_BUCKET_COUNT (see consistency_check.rs)."]
        per_object_blob_info_consistency_check: IntGaugeVec["epoch"],

        #[help = "The number of errors occurred when checking the consistency of the per-object \
        blob info table."]
        per_object_blob_info_consistency_check_error: IntCounter[],

        #[help = "The number of errors while creating blob info snapshots."]
        blob_info_snapshot_error_total: IntCounter[],

        #[help = "The duration of serializing the blob info snapshot in-process at the epoch \
        boundary, in seconds."]
        blob_info_snapshot_serialize_duration_seconds: Gauge[],

        #[help = "The size in bytes of the in-process blob info snapshot."]
        blob_info_snapshot_size_bytes: IntGauge[],

        #[help = "The xxhash64 digest of the in-process blob info snapshot, for cross-node \
        comparison. Note that the label is epoch % EPOCH_BUCKET_COUNT (see consistency_check.rs)."]
        per_object_blob_info_snapshot_digest: IntGaugeVec["epoch"],

        #[help = "The duration of encoding the blob info snapshot into a Walrus blob, in \
        seconds."]
        blob_info_snapshot_encode_duration_seconds: Gauge[],

        #[help = "The number of errors while encoding blob info snapshots."]
        blob_info_snapshot_encode_error_total: IntCounter[],

        #[help = "The first 8 bytes of the blob ID of the blob info snapshot, for cross-node \
        comparison and mismatch alerting. Only the latest snapshot is exported, and the label \
        is epoch % SNAPSHOT_EPOCH_BUCKET_COUNT (see blob_info_snapshot_writer.rs)."]
        blob_info_snapshot_blob_id: IntGaugeVec["epoch"],

        #[help = "The duration of the certify_snapshot_blob contract call, in seconds."]
        blob_info_snapshot_certify_duration_seconds: Gauge[],

        #[help = "The number of errors while certifying blob info snapshots."]
        blob_info_snapshot_certify_error_total: IntCounter[],

        #[help = "The number of blob info snapshot publications of this node found uncertified \
        at the next epoch boundary (no quorum, divergence, or a failed publication)."]
        blob_info_snapshot_uncertified_total: IntCounter[],

        #[help = "The epoch of the latest blob info snapshot certified on chain, as read by this \
        node at its last epoch boundary; 0 until a certification has been observed."]
        blob_info_snapshot_last_certified_epoch: IntGauge[],

        #[help = "The number of certified per-object blobs scanned during the per-object blob info \
        consistency check."]
        per_object_blob_info_consistency_check_certified_scanned: IntCounterVec["epoch"],

        #[help = "The hash of the list of certified per-object pooled blobs at the beginning of \
        the epoch. Note that the label is epoch % EPOCH_BUCKET_COUNT (see consistency_check.rs)."]
        per_object_pooled_blob_info_consistency_check: IntGaugeVec["epoch"],

        #[help = "The number of errors occurred when checking the consistency of the per-object \
        pooled blob info table."]
        per_object_pooled_blob_info_consistency_check_error: IntCounter[],

        #[help = "The number of certified per-object pooled blobs scanned during the per-object \
        pooled blob info consistency check."]
        per_object_pooled_blob_info_consistency_check_certified_scanned: IntCounterVec["epoch"],

        #[help = "The ratio of fully stored blobs during the blob info consistency check."]
        node_blob_data_fully_stored_ratio: GaugeVec["epoch"],

        #[help = "The number of errors occurred when checking the existence of the blobs during \
        the blob info consistency check."]
        node_blob_data_consistency_check_existence_error: IntCounterVec["epoch"],

        #[help = "Status metric indicating the node's ID"]
        node_id: IntGaugeVec["walrus_node_id"],

        #[help = "The progress of the node recovery. It is represented by the first two bytes \
        of the blob ID since the recovery job is sequential over blob IDs."]
        node_recovery_recover_blob_progress: IntGauge[],

        #[help = "The number of ongoing blob syncs during node recovery."]
        node_recovery_ongoing_blob_syncs: IntGauge[],

        #[help = "Seconds the current node recovery has spent waiting for the local storage of \
        shards it owns at the latest epoch to be created. 0 when not waiting; a large or growing \
        value means event processing is not creating the gained shard."]
        node_recovery_shard_wait_seconds: IntGauge[],

        #[help = "The number of shards the node owns at the latest epoch whose local storage has \
        not been created yet, while node recovery is waiting for event processing to create them. \
        0 once all owned shards exist."]
        node_recovery_missing_owned_shards: IntGauge[],

        #[help = "The number of blob events pending processing in the queue between the \
        BackgroundEventProcessor and BlobEventProcessor."]
        pending_processing_blob_event_in_queue: IntGaugeVec["worker_index"],

        #[help = "The number of blob events pending processing in the BlobEventProcessor."]
        pending_processing_blob_events_in_background_processors: IntGauge[],

        #[help = "The Sui checkpoint of the last Walrus event processed."]
        event_position_sui_checkpoint: U64GaugeVec["state"],

        #[help = "The index within Sui checkpoint of the last Walrus event processed."]
        event_position_sui_checkpoint_index: U64GaugeVec["state"],

        #[help = "The total number of expired blob objects deleted"]
        garbage_collection_expired_blob_objects_deleted_total: IntCounter[],

        #[help = "The total number of blob data deletion attempts"]
        garbage_collection_blob_data_deletion_attempts_total: IntCounterVec["status"],

        #[help = "The target start time of the data deletion phase (phase 2) as a UNIX timestamp"]
        garbage_collection_task_start_time: U64Gauge[],

        #[help = "The last epoch for which garbage collection was started or finished"]
        garbage_collection_last_epoch: U64GaugeVec["status"],

        #[help = "The total number of expired storage pool info entries deleted by GC"]
        garbage_collection_expired_storage_pools_deleted_total: IntCounter[],

        #[help = "The duration of storage pool GC in seconds"]
        garbage_collection_storage_pools_duration_seconds: Gauge[],

        #[help = "The total number of expired pooled blob objects deleted by GC"]
        garbage_collection_expired_pooled_blob_objects_deleted_total: IntCounter[],

        #[help = "The duration of regular blob object GC in seconds"]
        garbage_collection_regular_blob_objects_duration_seconds: Gauge[],

        #[help = "The duration of expired blob data deletion in seconds"]
        garbage_collection_blob_data_deletion_duration_seconds: Gauge[],

        #[help = "The duration of pooled blob object GC in seconds"]
        garbage_collection_pooled_blob_objects_duration_seconds: Gauge[],

        #[help = "The total duration of GC phase 1 (blob info cleanup) in seconds"]
        garbage_collection_phase1_duration_seconds: Gauge[],

        #[help = "The total duration of GC phase 2 (data deletion) in seconds"]
        garbage_collection_phase2_duration_seconds: Gauge[],

        #[help = "The number of blobs registered to be notified when the blob expires/gets \
        deleted/gets invalidated"]
        blob_retirement_notifier_registered_blobs: IntGauge[],

        #[help = "The current monitored WAL price in USD"]
        current_monitored_wal_price: GaugeVec["price_source"],

        #[help = "Total number of successful WAL price fetch requests"]
        wal_price_fetch_success_total: IntCounterVec["price_source"],

        #[help = "Total number of failed WAL price fetch requests"]
        wal_price_fetch_failure_total: IntCounterVec["price_source"],
    }
}

impl NodeMetricSet {
    pub fn set_highest_background_processed_event_index(&self, index: i64) {
        self.event_highest_background_processed_index.set(index);
    }

    pub fn reset_highest_background_processed_event_index(&self) {
        self.set_highest_background_processed_event_index(-1);
    }

    #[cfg(test)]
    pub(crate) fn highest_background_processed_event_index(&self) -> i64 {
        self.event_highest_background_processed_index.get()
    }

    pub fn started_processing_event(&self, position: CheckpointEventPosition) {
        self.set_event_position(position, STATUS_IN_PROGRESS);
    }

    pub fn completed_processing_event(&self, position: CheckpointEventPosition) {
        self.set_event_position(position, STATUS_COMPLETED);
    }

    fn set_event_position(&self, position: CheckpointEventPosition, label: &str) {
        walrus_utils::with_label!(self.event_position_sui_checkpoint, label)
            .set(position.checkpoint_sequence_number);
        walrus_utils::with_label!(self.event_position_sui_checkpoint_index, label)
            .set(position.counter);
    }

    /// Sets the last epoch for which garbage collection was started.
    pub fn set_garbage_collection_last_started_epoch(&self, epoch: Epoch) {
        walrus_utils::with_label!(self.garbage_collection_last_epoch, STATUS_STARTED)
            .set(epoch.into());
    }

    /// Sets the last epoch for which blob info cleanup (phase 1) was completed.
    pub fn set_garbage_collection_blob_info_cleanup_completed_epoch(&self, epoch: Epoch) {
        walrus_utils::with_label!(
            self.garbage_collection_last_epoch,
            STATUS_BLOB_INFO_CLEANUP_COMPLETED
        )
        .set(epoch.into());
    }

    /// Sets the last epoch for which data deletion (phase 2) was started.
    pub fn set_garbage_collection_data_deletion_started_epoch(&self, epoch: Epoch) {
        walrus_utils::with_label!(
            self.garbage_collection_last_epoch,
            STATUS_DATA_DELETION_STARTED
        )
        .set(epoch.into());
    }

    /// Sets the last epoch for which garbage collection was finished.
    pub fn set_garbage_collection_last_completed_epoch(&self, epoch: Epoch) {
        walrus_utils::with_label!(self.garbage_collection_last_epoch, STATUS_COMPLETED)
            .set(epoch.into());
    }
}

/// Returns 14 buckets from ~31 ms to 256 seconds (~4m 15s).
///
/// As prometheus includes a bucket to +Inf, values over 256 seconds are still counted.
/// The number of buckets was chosen to be consistent with the default number of buckets in
/// histograms created by Prometheus.
fn default_buckets_for_slow_operations() -> Vec<f64> {
    prometheus::exponential_buckets(0.03125, 2.0, 14).expect("count, start, and factor are valid")
}

fn with_zero_bucket(mut buckets: Vec<f64>) -> Vec<f64> {
    if let Some(&front) = buckets.first() {
        assert!(front > 0.0);
    }
    buckets.insert(0, 0.0);
    buckets
}

walrus_utils::metrics::define_metric_set! {
    #[namespace = "walrus"]
    /// Metrics exported by the default committee service.
    pub(crate) struct CommitteeServiceMetricSet {
        current_epoch: CurrentEpochMetric,
        current_epoch_state: CurrentEpochStateMetric,

        #[help = "The number shards currently owned by this node"]
        shards_owned: U64Gauge[],

        #[help = "The total number of times recovery futures entered exponential backoff."]
        recovery_future_backoff_total: IntCounter[],

        #[help = "The number of times a recovery futures entered exponential backoff before
        completing."]
        recovery_future_backoffs: Histogram {
            buckets: [0.0, 1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0, 10.0]
        },

        #[help = "The number of failed recovery symbol requests before completion"]
        recovery_future_failed_requests: Histogram {
            buckets: with_zero_bucket(
                prometheus::exponential_buckets(1.0, 2.0, 11).expect("valid static buckets")
            ),
        },

        #[help = "The number of recovery futures in a given recovery state."]
        recovery_future_state: IntGaugeVec["recovery_state", "tail_count"],
    }
}

pub(crate) trait TelemetryLabel {
    fn label(&self) -> &'static str;
}

impl TelemetryLabel for BlobEvent {
    fn label(&self) -> &'static str {
        match self {
            BlobEvent::Registered(_) => "registered",
            BlobEvent::Certified(event) => event.label(),
            BlobEvent::Deleted(_) => "deleted",
            BlobEvent::InvalidBlobID(_) => "invalid-blob",
            BlobEvent::DenyListBlobDeleted(_) => "deny-list-deleted",
            BlobEvent::PooledBlobRegistered(_) => "pooled-blob-registered",
            BlobEvent::PooledBlobCertified(_) => "pooled-blob-certified",
            BlobEvent::PooledBlobDeleted(_) => "pooled-blob-deleted",
        }
    }
}

impl TelemetryLabel for EpochChangeEvent {
    fn label(&self) -> &'static str {
        match self {
            EpochChangeEvent::EpochParametersSelected(_) => "epoch-parameters-selected",
            EpochChangeEvent::EpochChangeStart(_) => "epoch-change-start",
            EpochChangeEvent::EpochChangeDone(_) => "epoch-change-done",
            EpochChangeEvent::ShardsReceived(_) => "shards-received",
            EpochChangeEvent::ShardRecoveryStart(_) => "shard-recovery-start",
        }
    }
}

impl TelemetryLabel for PackageEvent {
    fn label(&self) -> &'static str {
        match self {
            PackageEvent::ContractUpgraded(_) => "contract-upgraded",
            PackageEvent::ContractUpgradeProposed(_) => "contract-upgrade-proposed",
            PackageEvent::ContractUpgradeQuorumReached(_) => "contract-upgrade-quorum-reached",
            _ => "unknown-package-event",
        }
    }
}

impl TelemetryLabel for DenyListEvent {
    fn label(&self) -> &'static str {
        match self {
            DenyListEvent::DenyListUpdate(_) => "deny-list-updated",
            DenyListEvent::RegisterDenyListUpdate(_) => "register-deny-list-update",
        }
    }
}

impl TelemetryLabel for ProtocolEvent {
    fn label(&self) -> &'static str {
        match self {
            ProtocolEvent::ProtocolVersionUpdated(_) => "protocol-version-updated",
            ProtocolEvent::PricesUpdated(_) => "prices-updated",
        }
    }
}

impl TelemetryLabel for StoragePoolEvent {
    fn label(&self) -> &'static str {
        match self {
            StoragePoolEvent::StoragePoolCreated(_) => "storage-pool-created",
            StoragePoolEvent::StoragePoolExtended(_) => "storage-pool-extended",
        }
    }
}

impl TelemetryLabel for ContractEvent {
    fn label(&self) -> &'static str {
        match self {
            ContractEvent::BlobEvent(event) => event.label(),
            ContractEvent::EpochChangeEvent(event) => event.label(),
            ContractEvent::PackageEvent(event) => event.label(),
            ContractEvent::DenyListEvent(event) => event.label(),
            ContractEvent::ProtocolEvent(event) => event.label(),
            ContractEvent::StoragePoolEvent(event) => event.label(),
        }
    }
}

impl TelemetryLabel for EventStreamElement {
    fn label(&self) -> &'static str {
        match self {
            EventStreamElement::ContractEvent(event) => event.label(),
            EventStreamElement::CheckpointBoundary => "end-of-checkpoint",
        }
    }
}

impl TelemetryLabel for BlobCertified {
    fn label(&self) -> &'static str {
        if self.is_extension {
            "extended"
        } else {
            "certified"
        }
    }
}

impl TelemetryLabel for ClientErrorKind {
    fn label(&self) -> &'static str {
        match self {
            ClientErrorKind::CertificationFailed(_) => "certification-failed",
            ClientErrorKind::NotEnoughConfirmations(_, _) => "not-enough-confirmations",
            ClientErrorKind::NotEnoughSlivers => "not-enough-slivers",
            ClientErrorKind::BlobIdDoesNotExist => "blob-id-does-not-exist",
            ClientErrorKind::InvalidBlob => "invalid-blob",
            ClientErrorKind::NoMetadataReceived => "no-metadata-received",
            ClientErrorKind::NoValidStatusReceived => "no-valid-status-received",
            ClientErrorKind::InvalidConfig => "invalid-config",
            ClientErrorKind::BlobIdBlocked(_) => "blob-id-blocked",
            ClientErrorKind::NoCompatiblePaymentCoin => "no-compatible-payment-coin",
            ClientErrorKind::NoCompatibleGasCoins(_) => "no-compatible-gas-coins",
            ClientErrorKind::AllConnectionsFailed(_) => "all-connections-failed",
            ClientErrorKind::BehindCurrentEpoch { .. } => "behind-current-epoch",
            ClientErrorKind::UnsupportedEncodingType(_) => "unsupported-encoding-type",
            ClientErrorKind::CommitteeChangeNotified => "committee-change-notified",
            ClientErrorKind::EmptyCommittee => "empty-committee",
            ClientErrorKind::StakeBelowThreshold(_) => "stake-below-threshold",
            ClientErrorKind::FailedToLoadCerts(_) => "failed-to-load-certs",
            ClientErrorKind::Other(_) => "unknown",
            ClientErrorKind::StoreBlobInternal(_) => "store-blob-internal",
            ClientErrorKind::StoragePoolExpired { .. } => "storage-pool-expired",
            ClientErrorKind::StoragePoolInsufficientLifetime { .. } => {
                "storage-pool-insufficient-lifetime"
            }
            ClientErrorKind::QuiltError(_) => "quilt-error",
            ClientErrorKind::PackedBlobError(_) => "packed-blob-error",
            ClientErrorKind::UploadRelayError(_) => "upload-relay-error",
            ClientErrorKind::BlobTooLarge(_) => "blob-too-large",
            ClientErrorKind::ByteRangeReadError(_) => "byte-range-read-error",
            ClientErrorKind::ClientInitializationError(_) => "client-initialization-error",
            ClientErrorKind::ByteRangeReadInputError(_) => "byte-range-read-input-error",
            ClientErrorKind::ReconstructSliverError(_) => "reconstruct-sliver-error",
        }
    }
}
