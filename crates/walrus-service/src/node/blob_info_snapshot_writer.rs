// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! Epoch-boundary in-process serialization of blob info snapshots.
//!
//! When enabled, this module serializes the three blob-info column families in-process at the
//! post-GC-phase-1 epoch boundary and removes the previous epoch's snapshot, keeping at most one.
//! The size and content digest are reported through metrics and a log line for cross-node
//! comparison. Once the node's shard ownership has moved to the new epoch, the snapshot is
//! encoded to report its blob ID and, when certification is enabled, stored and attested on chain
//! (see [`publish_snapshot_after_epoch_change`]).

#[cfg(msim)]
use std::{collections::HashMap, sync::Mutex};
use std::{
    fs,
    hash::Hasher as _,
    io::{BufWriter, Read as _, Write as _},
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result};
use futures::future::try_join_all;
use rand::Rng as _;
use serde::{Deserialize, Serialize};
#[cfg(msim)]
use sui_types::base_types::ObjectID;
use twox_hash::XxHash64;
#[cfg(msim)]
use walrus_core::BlobId;
use walrus_core::{
    DEFAULT_ENCODING,
    Epoch,
    Sliver,
    SliverPairIndex,
    encoding::{EncodingFactory as _, SliverPair},
    metadata::VerifiedBlobMetadataWithId,
};
use walrus_sui::client::{BlobObjectMetadata, SuiClientError};
use walrus_utils::backoff::{BackoffStrategy, ExponentialBackoff};

use super::{
    StorageNodeInner,
    errors::StoreSliverError,
    storage::{
        SnapshotPublication,
        blob_info::CertifiedBlobInfoApi as _,
        blob_info_snapshot::{SnapshotFormat, SnapshotHeader, SnapshotStats},
    },
};
use crate::event::events::EventStreamCursor;

/// Configuration for the blob info snapshot writer.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct BlobInfoSnapshotWriterConfig {
    /// Whether to serialize a blob info snapshot at each epoch boundary.
    /// Defaults to `true`; set it explicitly to `false` to disable.
    ///
    /// When enabled, the node serializes the three blob-info column families in-process at the
    /// post-GC-phase-1 boundary and reports the serialization duration, size, and digest, then
    /// encodes the snapshot to report its blob ID. Note that disabling this flag leaves the
    /// last snapshot file on disk until it is removed manually.
    pub enabled: bool,
    /// Whether to certify the serialized snapshot on chain.
    ///
    /// The default depends on the network: `true` on testnet, `false` elsewhere (see
    /// `StorageNodeConfig::default_testnet`). Set it explicitly to override the default.
    ///
    /// The snapshot is encoded at every epoch boundary regardless, to report its blob ID.
    /// When this is enabled (together with `enabled`), the node additionally stores its own
    /// shards' slivers once the epoch change has been applied locally, and then attests the
    /// snapshot blob through the system contract from a background task. Has no effect if
    /// `enabled` is false.
    pub certify: bool,
    /// Whether a brand-new node whose event replay is not covered by its local event store loads
    /// the latest certified snapshot at startup.
    ///
    /// Defaults to `true`. When disabled, such a node starts with incomplete event history
    /// instead, which misses pooled blobs registered before its first available event.
    pub bootstrap: bool,
    /// The first boundary epoch at which the snapshot carries the invalidated blob IDs (snapshot
    /// format version 2). Before it, and when unset, the snapshot is written in format version 1,
    /// without them.
    ///
    /// Every node of a network has to switch at the same boundary, because the snapshot bytes
    /// are compared across nodes. It is unset by default on every network. A node that sets it on
    /// its own writes snapshots whose bytes differ from the other nodes', so its snapshots are
    /// never certified; set it only as part of an activation that the whole network follows.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub include_invalid_blobs_from_epoch: Option<Epoch>,
}

impl Default for BlobInfoSnapshotWriterConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            certify: false,
            bootstrap: true,
            include_invalid_blobs_from_epoch: None,
        }
    }
}

impl BlobInfoSnapshotWriterConfig {
    /// Returns the format of the snapshot written at the boundary of `epoch`: version 2, with the
    /// invalidated blob IDs, from `include_invalid_blobs_from_epoch` on, and version 1 before it
    /// or when that epoch is unset.
    pub(crate) fn format_for_epoch(&self, epoch: Epoch) -> SnapshotFormat {
        match self.include_invalid_blobs_from_epoch {
            Some(activation_epoch) if epoch >= activation_epoch => SnapshotFormat::V2,
            _ => SnapshotFormat::V1,
        }
    }
}

/// Bound on the background chain read that reports the epoch of the latest certified snapshot.
/// The read is best-effort and runs off the epoch-change path; the bound keeps a stuck full node
/// from holding the task open indefinitely.
const CHAIN_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Number of epoch buckets used as the label of `blob_info_snapshot_blob_id`.
///
/// The label is `epoch % SNAPSHOT_EPOCH_BUCKET_COUNT`, which bounds the distinct series a node
/// ever creates. Bucketing per se is not safe: it is safe here only because the metric is reset
/// before each write, so a node exports exactly one bucket, the one of its latest snapshot.
///
/// Two nodes therefore share a bucket only when their epochs are congruent modulo this count,
/// which means either the same epoch, a correct comparison, or a divergence of exactly a
/// multiple of it, a false mismatch. That takes a node running for this many epochs without
/// writing a snapshot, and it heals as soon as the node writes one again.
///
/// Without the reset, a node would keep every bucket it has ever written, every shared bucket
/// would compare values from epochs a multiple apart, and recovering the node would not clear
/// them until it had run for a further `SNAPSHOT_EPOCH_BUCKET_COUNT` epochs. Do not export more
/// than the current bucket without raising this count accordingly.
const SNAPSHOT_EPOCH_BUCKET_COUNT: Epoch = 100;

/// Returns the directory under which the writer keeps its snapshots.
pub fn snapshot_base_dir(storage_path: &Path) -> PathBuf {
    storage_path.join("blob_info_snapshots")
}

fn snapshot_file_path(base_dir: &Path, epoch: Epoch) -> PathBuf {
    base_dir.join(format!("snapshot_epoch_{epoch}.bin"))
}

/// Parses the epoch out of a (possibly temporary) snapshot file name.
fn snapshot_file_epoch(file_name: &str) -> Option<Epoch> {
    file_name
        .strip_suffix(".tmp")
        .unwrap_or(file_name)
        .strip_prefix("snapshot_epoch_")?
        .strip_suffix(".bin")?
        .parse()
        .ok()
}

/// Reads the format version from the first bytes of a snapshot file.
fn snapshot_file_version(path: &Path) -> std::io::Result<u32> {
    // The file starts with the magic number and the version, 4 bytes each.
    let mut prefix = [0u8; 8];
    fs::File::open(path)?.read_exact(&mut prefix)?;
    let [_, _, _, _, version @ ..] = prefix;
    Ok(u32::from_be_bytes(version))
}

/// Returns the epoch and path of the newest complete snapshot file in `base_dir`, if any.
pub(super) fn latest_snapshot_file(base_dir: &Path) -> Option<(Epoch, PathBuf)> {
    fs::read_dir(base_dir)
        .ok()?
        .flatten()
        .filter_map(|entry| {
            let name = entry.file_name();
            let name = name.to_str()?;
            if name.ends_with(".tmp") {
                return None;
            }
            Some((snapshot_file_epoch(name)?, entry.path()))
        })
        .max_by_key(|(epoch, _)| *epoch)
}

fn saturating_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

/// Fsyncs a directory so that a preceding rename or create within it survives a crash.
fn sync_dir(dir: &Path) -> std::io::Result<()> {
    fs::File::open(dir)?.sync_all()
}

/// Computes the xxhash64 (seed 0) of a file's full contents, read in streaming chunks.
///
/// The digest is a separate pass over the finished file, not teed inline while writing. It is
/// observability only: logged and compared across nodes, not stored in the file.
fn hash_file(path: &Path) -> std::io::Result<u64> {
    let mut file = fs::File::open(path)?;
    // seed 0 is part of the digest contract: readers recompute the hash with it.
    let mut hasher = XxHash64::with_seed(0);
    let mut buffer = [0u8; 1 << 16];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.write(&buffer[..read]);
    }
    Ok(hasher.finish())
}

/// Serializes the three blob info column families in-process at the epoch boundary, reports the
/// duration, size, and digest, and removes older snapshot files.
///
/// Must be called at the post-GC-phase-1 point while event processing is blocked, and before
/// `execute_epoch_change` spawns the finisher that marks the event complete: the durable file
/// must exist before the boundary can stop being replayed, so a crash never skips a snapshot.
/// `event_cursor` is the position of the `EpochChangeStart` being processed. Everything derived
/// from the file (encoding, storing, attesting) happens in
/// [`publish_snapshot_after_epoch_change`].
pub(super) async fn serialize_snapshot_at_epoch_boundary(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    event_cursor: EventStreamCursor,
) -> Result<()> {
    let base_dir = node.blob_info_snapshot_dir.clone();
    fs::create_dir_all(&base_dir)?;

    let final_path = snapshot_file_path(&base_dir, epoch);
    if final_path.exists() {
        let format = node.blob_info_snapshot_config.format_for_epoch(epoch);
        let has_current_format = snapshot_file_version(&final_path).ok() == Some(format.version());
        // The publication record of this epoch names the blob ID of the existing file, and only
        // the record points to the data stored under it. Writing the file in another format
        // would replace the record with another blob ID and leave that data behind, so the file
        // is kept once its publication has started.
        let publication_started = node
            .storage()
            .snapshot_publication()
            .context("failed to read the snapshot publication record")?
            .is_some_and(|record| record.epoch() == epoch);
        if has_current_format || publication_started {
            // Already created, e.g., because the epoch change event is being reprocessed after
            // a restart. Still drop any older snapshots so that at most one remains.
            tracing::debug!(walrus.epoch = epoch, "blob info snapshot already exists");
            remove_snapshot_files_matching(&base_dir, |snapshot_epoch| snapshot_epoch != epoch);
            return Ok(());
        }
        // The file is in another format, e.g., written before a restart that activated the
        // current one, and nothing was published from it. The tables are still at the boundary,
        // so write it again.
        tracing::info!(
            walrus.epoch = epoch,
            format_version = format.version(),
            "replacing a blob info snapshot that was written in another format"
        );
    }
    write_snapshot_file(node, epoch, event_cursor, &base_dir, &final_path).await
}

/// Encodes the durable snapshot of `epoch` to report its blob ID and, when certification is
/// enabled, stores this node's slivers and starts the attestation in the background. Errors are
/// logged and counted and never fail the epoch change.
///
/// Must be called after `execute_epoch_change`: the contract tallies attestations by the new
/// committee and readers route by its shard assignment, so the slivers must be stored under it.
///
/// TODO(WAL-1252): resume a publication interrupted by a crash.
pub(super) async fn publish_snapshot_after_epoch_change(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
) {
    let final_path = snapshot_file_path(&node.blob_info_snapshot_dir, epoch);
    let Some((sliver_pairs, verified_metadata)) = encode_snapshot(node, epoch, &final_path).await
    else {
        return;
    };
    if node.blob_info_snapshot_config.certify {
        certify_snapshot(node, epoch, &sliver_pairs, &verified_metadata).await;
    }
}

/// Serializes the snapshot to `final_path` durably (write, fsync, rename, fsync dir), removes
/// older snapshot files, and reports the duration, size, and digest.
///
/// The duration is reported for a failed attempt too, and the error names the stage that failed,
/// so that a scan that fails slowly can be told from one that never ran.
async fn write_snapshot_file(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    event_cursor: EventStreamCursor,
    base_dir: &Path,
    final_path: &Path,
) -> Result<()> {
    let format = node.blob_info_snapshot_config.format_for_epoch(epoch);
    let start = Instant::now();
    let result =
        serialize_snapshot_durably(node, epoch, format, event_cursor, base_dir, final_path).await;
    let elapsed = start.elapsed();
    node.metrics
        .blob_info_snapshot_serialize_duration_seconds
        .set(elapsed.as_secs_f64());
    let (stats, digest, size_bytes) = result.with_context(|| {
        format!(
            "blob info snapshot of epoch {epoch} in format version {} failed after {elapsed:?}",
            format.version()
        )
    })?;
    // Only now that the new snapshot is durably in place, remove older epochs' snapshots so that
    // at most one remains. Deleting them after the rename (rather than before writing) means a
    // write or rename failure leaves the previous snapshot intact instead of dropping it
    // prematurely.
    remove_snapshot_files_matching(base_dir, |snapshot_epoch| snapshot_epoch != epoch);

    node.metrics
        .blob_info_snapshot_size_bytes
        .set(saturating_i64(size_bytes));
    // Expose the digest per epoch so an off-node observer can compare it across nodes; the label is
    // bucketed like the consistency-check hashes to keep Prometheus cardinality bounded.
    #[allow(clippy::cast_possible_wrap)] // reinterpreting the hash bits as i64 is fine
    walrus_utils::with_label!(
        node.metrics.per_object_blob_info_snapshot_digest,
        super::consistency_check::get_epoch_bucket(epoch)
    )
    .set(digest as i64);
    let digest_hex = format!("{digest:016x}");
    tracing::info!(
        walrus.epoch = epoch,
        ?elapsed,
        format_version = format.version(),
        size_bytes,
        per_object = stats.per_object_count,
        per_object_pooled = stats.per_object_pooled_count,
        storage_pool = stats.storage_pool_count,
        invalid_blob = ?stats.invalid_blob_count,
        digest = %digest_hex,
        path = %final_path.display(),
        "serialized blob info snapshot in-process"
    );

    // No-op outside of simtest.
    sui_macros::fail_point_arg!(
        "storage_node_blob_info_snapshot_digest",
        |digest_map: Arc<Mutex<HashMap<Epoch, HashMap<ObjectID, u64>>>>| {
            digest_map
                .lock()
                .expect("failed to lock the digest map")
                .entry(epoch)
                .or_default()
                .insert(node.node_capability, digest);
        }
    );
    Ok(())
}

/// Writes the snapshot of `epoch` in `format` to a temporary file next to `final_path`, fsyncs
/// it, renames it into place, and fsyncs the directory. Returns the statistics, the digest, and
/// the size of the written file.
async fn serialize_snapshot_durably(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    format: SnapshotFormat,
    event_cursor: EventStreamCursor,
    base_dir: &Path,
    final_path: &Path,
) -> Result<(SnapshotStats, u64, u64)> {
    let tmp_path = base_dir.join(format!("snapshot_epoch_{epoch}.bin.tmp"));
    if tmp_path.exists() {
        fs::remove_file(&tmp_path).context("failed to remove a stale temporary snapshot file")?;
    }

    let storage_node = node.clone();
    let serialize_tmp_path = tmp_path.clone();
    let (stats, digest, size_bytes) =
        tokio::task::spawn_blocking(move || -> Result<(SnapshotStats, u64, u64)> {
            // A snapshot is taken right after processing the `EpochChangeStart` event, which always
            // has an event id, so the cursor's event id is never the genesis `None`.
            let event_id = event_cursor.event_id.expect(
                "snapshot is taken after the EpochChangeStart event, which has an event id",
            );
            let header = SnapshotHeader::new(epoch, event_id, event_cursor.element_index);
            let file = fs::File::create(&serialize_tmp_path)
                .context("failed to create the temporary snapshot file")?;
            let mut buf_writer = BufWriter::with_capacity(1 << 20, file);
            let stats =
                storage_node
                    .storage
                    .write_blob_info_snapshot(&header, format, &mut buf_writer)?;
            buf_writer
                .flush()
                .context("failed to flush the snapshot file")?;
            buf_writer
                .into_inner()
                .context("failed to flush the snapshot file")?
                .sync_all()
                .context("failed to fsync the snapshot file")?;
            // Compute the digest as a separate pass over the finished file, decoupled from writing.
            let digest =
                hash_file(&serialize_tmp_path).context("failed to hash the snapshot file")?;
            let size_bytes = fs::metadata(&serialize_tmp_path)
                .context("failed to read the snapshot file size")?
                .len();
            Ok((stats, digest, size_bytes))
        })
        .await
        .context("snapshot serialization task panicked")??;
    fs::rename(&tmp_path, final_path).context("failed to rename the snapshot file into place")?;
    // Fsync the directory so the rename is durable: the `sync_all` above flushes the file
    // contents, but not the parent directory entry that the rename created.
    sync_dir(base_dir).context("failed to fsync the snapshot directory")?;
    Ok((stats, digest, size_bytes))
}

/// Minimum delay before the first retry of a `certify_snapshot_blob` transaction.
const CERTIFY_RETRY_MIN_BACKOFF: Duration = Duration::from_secs(1);
/// Maximum delay between retries of a `certify_snapshot_blob` transaction.
const CERTIFY_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(60);
/// Maximum number of retries of a `certify_snapshot_blob` transaction: enough for congestion on
/// the system object at the boundary and short RPC trouble.
const CERTIFY_RETRY_MAX_ATTEMPTS: u32 = 10;

/// Stores and attests the snapshot. Only the attestation is retried; a failed store skips this
/// epoch and is cleaned up by the next boundary's reconciliation.
async fn certify_snapshot(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    sliver_pairs: &[SliverPair],
    verified_metadata: &VerifiedBlobMetadataWithId,
) {
    if let Err(error) = try_certify_snapshot(node, epoch, sliver_pairs, verified_metadata).await {
        node.metrics.blob_info_snapshot_certify_error_total.inc();
        tracing::warn!(
            ?error,
            walrus.epoch = epoch,
            "failed to store the blob info snapshot for certification"
        );
    }
}

async fn try_certify_snapshot(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    sliver_pairs: &[SliverPair],
    verified_metadata: &VerifiedBlobMetadataWithId,
) -> Result<()> {
    // Only members of the committee of `epoch` can attest; the committee service already reports
    // that committee, since the epoch change has been applied.
    if !node
        .committee_service
        .active_committees()
        .current_committee()
        .contains(node.public_key())
    {
        tracing::debug!(
            walrus.epoch = epoch,
            "node is not in the committee; skipping blob info snapshot certification"
        );
        return Ok(());
    }

    // Record the publication before the first write: the stored bytes have no blob-info entry
    // yet, so only the record lets the next boundary's reconciliation and the garbage-collection
    // guard find them.
    let blob_id = *verified_metadata.blob_id();
    let record = SnapshotPublication::new(epoch, blob_id);
    node.storage()
        .set_snapshot_publication(&record)
        .context("failed to record the snapshot publication")?;

    let store_start = Instant::now();
    node.storage()
        .put_verified_metadata_without_blob_info(verified_metadata)
        .context("failed to store the snapshot blob metadata")?;
    store_own_slivers(node, verified_metadata, sliver_pairs).await?;
    let store_elapsed = store_start.elapsed();
    // No-op outside of simtest.
    sui_macros::fail_point_arg!(
        "storage_node_blob_info_snapshot_stored",
        |stored_map: Arc<Mutex<HashMap<Epoch, HashMap<ObjectID, BlobId>>>>| {
            stored_map
                .lock()
                .expect("failed to lock the stored map")
                .entry(epoch)
                .or_default()
                .insert(node.node_capability, blob_id);
        }
    );

    let blob_metadata: BlobObjectMetadata = verified_metadata
        .try_into()
        .context("failed to convert the snapshot blob metadata")?;
    spawn_snapshot_attestation(node.clone(), epoch, blob_metadata, store_elapsed);
    Ok(())
}

/// Returns whether a failed `certify_snapshot_blob` transaction is worth retrying: anything but
/// a contract abort, which cannot change within the epoch.
fn is_transient_certify_error(error: &SuiClientError) -> bool {
    !matches!(error, SuiClientError::TransactionExecutionError(_))
}

/// Attests the stored snapshot of `epoch` in a background task, retrying a transient failure
/// with a bounded backoff, so that the epoch-change handler never waits for the transaction.
fn spawn_snapshot_attestation(
    node: Arc<StorageNodeInner>,
    epoch: Epoch,
    blob_metadata: BlobObjectMetadata,
    store_elapsed: Duration,
) {
    tokio::spawn(async move {
        let blob_id = blob_metadata.blob_id;
        let mut backoff = ExponentialBackoff::new_with_seed(
            CERTIFY_RETRY_MIN_BACKOFF,
            CERTIFY_RETRY_MAX_BACKOFF,
            Some(CERTIFY_RETRY_MAX_ATTEMPTS),
            rand::thread_rng().r#gen(),
        );
        loop {
            let certify_start = Instant::now();
            let error = match node
                .contract_service
                .certify_snapshot_blob(blob_metadata.clone(), epoch, node.node_capability())
                .await
            {
                Ok(()) => {
                    let certify_elapsed = certify_start.elapsed();
                    node.metrics
                        .blob_info_snapshot_certify_duration_seconds
                        .set(certify_elapsed.as_secs_f64());
                    tracing::info!(
                        walrus.epoch = epoch,
                        walrus.blob_id = %blob_id,
                        ?store_elapsed,
                        ?certify_elapsed,
                        "attested blob info snapshot on chain"
                    );
                    return;
                }
                Err(error) => error,
            };
            if is_transient_certify_error(&error)
                && let Some(delay) = backoff.next_delay()
            {
                tracing::warn!(
                    ?error,
                    ?delay,
                    walrus.epoch = epoch,
                    walrus.blob_id = %blob_id,
                    "failed to attest the blob info snapshot; retrying"
                );
                tokio::time::sleep(delay).await;
                continue;
            }
            // TODO(WAL-1342): benign contract aborts (a late attestation, a committee change, a
            // replayed boundary) are counted as errors here; classify them as the event blob
            // writer does.
            node.metrics.blob_info_snapshot_certify_error_total.inc();
            tracing::warn!(
                ?error,
                walrus.epoch = epoch,
                walrus.blob_id = %blob_id,
                "failed to attest the blob info snapshot"
            );
            return;
        }
    });
}

/// Reports the epoch of the latest blob info snapshot certified on chain through the
/// `blob_info_snapshot_last_certified_epoch` gauge, so that an alert can detect a network that
/// stops certifying (the distance to the current epoch grows). Every node reports it, whether or
/// not it certifies, since it is a property of the network rather than of the node. A failed read
/// is logged and the gauge keeps its previous value; a contract that predates certification
/// reads as no certification. Runs in a background task at the epoch boundary, since only the
/// gauge depends on the result.
pub(super) async fn report_last_certified_snapshot_epoch(node: &Arc<StorageNodeInner>) {
    match tokio::time::timeout(
        CHAIN_READ_TIMEOUT,
        node.contract_service.last_certified_snapshot_blob(),
    )
    .await
    {
        Ok(Ok(Some(certified))) => node
            .metrics
            .blob_info_snapshot_last_certified_epoch
            .set(i64::from(certified.epoch)),
        Ok(Ok(None)) => {}
        Ok(Err(error)) => tracing::warn!(
            ?error,
            "failed to read the latest certified blob info snapshot"
        ),
        Err(_) => tracing::warn!(
            timeout = ?CHAIN_READ_TIMEOUT,
            "timed out reading the latest certified blob info snapshot"
        ),
    }
}

/// Reconciles the previous epoch's snapshot publication at the boundary of `current_epoch`:
/// stored data that no blob-info entry covers is deleted, since garbage collection would never
/// find it.
///
/// - The decision is local, from the blob-info entry of the published blob ID. A certified entry
///   only means garbage collection owns the bytes; it does not prove the contract certified the
///   snapshot (anyone can certify the same content as a regular blob). Read the on-chain history
///   for that.
/// - Storage errors fail the epoch change, and the boundary is replayed on restart, so this
///   function is idempotent.
pub(super) async fn reconcile_previous_publication(
    node: &Arc<StorageNodeInner>,
    current_epoch: Epoch,
) -> Result<()> {
    let Some(record) = node
        .storage()
        .snapshot_publication()
        .context("failed to read the snapshot publication record")?
    else {
        return Ok(());
    };
    let epoch = record.epoch();
    if epoch >= current_epoch {
        // The current epoch's publication (a replayed boundary) or, defensively, a newer one.
        return Ok(());
    }
    let blob_id = record.blob_id();
    // Lets a simtest crash the node here, where a storage error in the lookup below would stop
    // it, to exercise the replay of this boundary. No-op outside of simtest.
    sui_macros::fail_point_async!("storage_node_blob_info_snapshot_reconcile");
    let blob_info = node
        .storage()
        .get_blob_info(&blob_id)
        .context("failed to read the snapshot blob info")?;
    let certified = match blob_info {
        Some(blob_info) if blob_info.is_certified(node.current_committee_epoch()) => {
            // Certified: from here on the blob is ordinary certified data owned by garbage
            // collection. The metadata was stored before the blob had a blob-info entry, so
            // mark it stored now, as for event blobs, provided it is still there; the node's
            // own slivers were stored the same way and are found by the regular existence
            // checks.
            if node
                .storage()
                .get_metadata(&blob_id)
                .context("failed to read the snapshot blob metadata")?
                .is_some()
            {
                node.storage()
                    .update_blob_info_with_metadata(&blob_id)
                    .context("failed to mark the certified snapshot's metadata as stored")?;
            } else {
                // Rare: this node attested the snapshot but does not hold its metadata, so its
                // own store at the previous boundary was interrupted (a crash after the record
                // was written) or failed. Nothing is fetched here: the slivers are missing too
                // (they are stored after the metadata), so the certified event already started
                // a blob sync for this blob, which stores the metadata and sets the flag itself.
                tracing::warn!(
                    walrus.epoch = epoch,
                    walrus.blob_id = %blob_id,
                    "the certified blob info snapshot's metadata is not stored on this node; \
                    left to the blob sync"
                );
            }
            true
        }
        Some(_) => {
            // Never certified as a snapshot, but the same content was registered by someone
            // else: the regular lifecycle owns the bytes (garbage collection deletes them once
            // nothing registers the blob), so nothing is deleted here.
            false
        }
        None => {
            // Never certified as a snapshot and nothing references the blob ID: no blob-info
            // entry will ever cover the stored metadata and slivers, so garbage collection
            // would never find them. Delete them here.
            node.storage
                .delete_blob_data(&blob_id)
                .await
                .context("failed to delete the uncertified snapshot blob data")?;
            false
        }
    };
    if !certified {
        node.metrics.blob_info_snapshot_uncertified_total.inc();
        // TODO(WAL-1341): classify why the snapshot did not certify (no quorum, or a divergence
        // from the snapshot the network certified) from the on-chain history, and expose it
        // through metrics; acting on a divergence is part of the recovery milestone (WAL-1252).
        tracing::warn!(
            walrus.epoch = epoch,
            walrus.blob_id = %blob_id,
            "the blob info snapshot was not certified"
        );
    }
    node.storage()
        .clear_snapshot_publication()
        .context("failed to clear the snapshot publication record")?;
    // No-op outside of simtest.
    sui_macros::fail_point_arg!(
        "storage_node_blob_info_snapshot_reconciled",
        |reconciled_map: Arc<Mutex<HashMap<Epoch, HashMap<ObjectID, bool>>>>| {
            reconciled_map
                .lock()
                .expect("failed to lock the reconciled map")
                .entry(epoch)
                .or_default()
                .insert(node.node_capability, certified);
        }
    );
    Ok(())
}

/// Stores `sliver_pairs`, which are exactly the pairs of this node's shards (see
/// [`try_encode_snapshot`]), so no other shard is touched.
async fn store_own_slivers(
    node: &Arc<StorageNodeInner>,
    verified_metadata: &VerifiedBlobMetadataWithId,
    sliver_pairs: &[SliverPair],
) -> Result<()> {
    let metadata = Arc::new(verified_metadata.clone());
    store_slivers_of_type(node, &metadata, sliver_pairs, |pair| {
        Sliver::Primary(pair.primary.clone())
    })
    .await?;
    store_slivers_of_type(node, &metadata, sliver_pairs, |pair| {
        Sliver::Secondary(pair.secondary.clone())
    })
    .await
}

async fn store_slivers_of_type(
    node: &Arc<StorageNodeInner>,
    metadata: &Arc<VerifiedBlobMetadataWithId>,
    sliver_pairs: &[SliverPair],
    sliver_of_pair: impl Fn(&SliverPair) -> Sliver,
) -> Result<()> {
    try_join_all(sliver_pairs.iter().map(|sliver_pair| {
        let metadata = metadata.clone();
        let sliver = sliver_of_pair(sliver_pair);
        let index: SliverPairIndex = sliver_pair.index();
        async move {
            match node.store_sliver_unchecked(metadata, index, sliver).await {
                Err(StoreSliverError::ShardNotAssigned(_)) | Ok(_) => Ok(()),
                Err(error) => Err(error),
            }
        }
    }))
    .await
    .context("failed to store the snapshot blob slivers")?;
    Ok(())
}

/// Encodes the snapshot into a Walrus blob and reports its blob ID, logging errors and counting
/// them in metrics without failing the epoch change.
///
/// Returns `None` when the encoding failed, in which case certification cannot proceed either.
async fn encode_snapshot(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    snapshot_path: &Path,
) -> Option<(Vec<SliverPair>, VerifiedBlobMetadataWithId)> {
    match try_encode_snapshot(node, epoch, snapshot_path).await {
        Ok(encoded) => Some(encoded),
        Err(error) => {
            node.metrics.blob_info_snapshot_encode_error_total.inc();
            tracing::warn!(
                ?error,
                walrus.epoch = epoch,
                "failed to encode the blob info snapshot"
            );
            None
        }
    }
}

/// Encodes the snapshot file, reports its blob ID for cross-node comparison, and returns the
/// sliver pairs of this node's shards in the current committee, so that certification can store
/// and attest them. Only those pairs are encoded, so the full expansion of the snapshot (roughly
/// 4.5x its size) is never held in memory; the peak is that of computing the metadata.
async fn try_encode_snapshot(
    node: &Arc<StorageNodeInner>,
    epoch: Epoch,
    snapshot_path: &Path,
) -> Result<(Vec<SliverPair>, VerifiedBlobMetadataWithId)> {
    let encoding_config = node.encoding_config().get_for_type(DEFAULT_ENCODING);
    // Encoding is inherent to the protocol, so every valid system can encode. Committees of
    // fewer than four shards cannot: no shard may be faulty, so the encoding is left without
    // recovery symbols, and encoding panics.
    // TODO(WAL-1270): reject such committees where the system is defined, and drop this.
    debug_assert!(
        encoding_config.n_shards().get() >= 4,
        "the system must be able to encode"
    );

    let own_shards = node
        .committee_service
        .active_committees()
        .current_committee()
        .shards_for_node_public_key(node.public_key())
        .to_vec();
    let encode_start = Instant::now();
    let path = snapshot_path.to_path_buf();
    let (sliver_pairs, verified_metadata) = tokio::task::spawn_blocking(move || {
        let content = fs::read(path)?;
        // Lets a simtest make one node's snapshot blob differ from the other nodes', to exercise
        // the divergence detection, without changing the snapshot file on disk.
        #[cfg(msim)]
        let content = {
            let mut diverge = false;
            sui_macros::fail_point_if!("storage_node_blob_info_snapshot_diverge", || {
                diverge = true;
            });
            let mut content = content;
            if diverge {
                content.push(0);
            }
            content
        };
        encoding_config
            .compute_metadata_with_slivers_for_shards(&content, &own_shards)
            .map_err(anyhow::Error::from)
    })
    .await
    .context("snapshot encoding task panicked")?
    .context("failed to encode the blob info snapshot")?;
    let encode_elapsed = encode_start.elapsed();
    node.metrics
        .blob_info_snapshot_encode_duration_seconds
        .set(encode_elapsed.as_secs_f64());

    let blob_id = *verified_metadata.blob_id();
    let blob_id_prefix = u64::from_be_bytes(
        blob_id.as_ref()[..8]
            .try_into()
            .expect("blob id has at least 8 bytes"),
    );
    // Reset before setting, so that only the bucket of the latest snapshot is exported. The
    // bucket bound depends on this; see `SNAPSHOT_EPOCH_BUCKET_COUNT`.
    node.metrics.blob_info_snapshot_blob_id.reset();
    #[allow(clippy::cast_possible_wrap)] // reinterpreting the bits as i64 is fine
    walrus_utils::with_label!(
        node.metrics.blob_info_snapshot_blob_id,
        (epoch % SNAPSHOT_EPOCH_BUCKET_COUNT).to_string()
    )
    .set(blob_id_prefix as i64);
    tracing::info!(
        walrus.epoch = epoch,
        walrus.blob_id = %blob_id,
        ?encode_elapsed,
        "encoded blob info snapshot"
    );

    // No-op outside of simtest.
    sui_macros::fail_point_arg!(
        "storage_node_blob_info_snapshot_blob_id",
        |blob_id_map: Arc<Mutex<HashMap<Epoch, HashMap<ObjectID, BlobId>>>>| {
            blob_id_map
                .lock()
                .expect("failed to lock the blob id map")
                .entry(epoch)
                .or_default()
                .insert(node.node_capability, blob_id);
        }
    );
    Ok((sliver_pairs, verified_metadata))
}

/// Removes all snapshot files (including temporary ones) whose epoch matches `should_remove`.
fn remove_snapshot_files_matching(base_dir: &Path, should_remove: impl Fn(Epoch) -> bool) {
    let Ok(entries) = fs::read_dir(base_dir) else {
        return;
    };
    for entry in entries.flatten() {
        let Some(name) = entry.file_name().to_str().map(str::to_owned) else {
            continue;
        };
        if snapshot_file_epoch(&name).is_some_and(&should_remove)
            && let Err(error) = fs::remove_file(entry.path())
        {
            tracing::warn!(
                ?error,
                path = %entry.path().display(),
                "failed to remove blob info snapshot file"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::node::storage::blob_info_snapshot::SNAPSHOT_MAGIC;

    #[test]
    fn config_default_is_enabled() {
        // Default is enabled, and an omitted field falls back to it; certification is opt-in.
        assert!(BlobInfoSnapshotWriterConfig::default().enabled);
        assert!(!BlobInfoSnapshotWriterConfig::default().certify);
        let empty: BlobInfoSnapshotWriterConfig =
            serde_yaml::from_str("{}\n").expect("config should deserialize");
        assert!(empty.enabled);
        assert!(!empty.certify);
        assert_eq!(empty.include_invalid_blobs_from_epoch, None);
        // An explicit `enabled: false` still disables it.
        let disabled: BlobInfoSnapshotWriterConfig =
            serde_yaml::from_str("enabled: false\n").expect("config should deserialize");
        assert!(!disabled.enabled);
        assert!(!disabled.certify);
    }

    /// The invalidated-blob section is written from the activation epoch on, and never without
    /// one.
    #[test]
    fn snapshot_format_follows_the_activation_epoch() {
        let never = BlobInfoSnapshotWriterConfig::default();
        assert_eq!(never.format_for_epoch(0), SnapshotFormat::V1);
        assert_eq!(never.format_for_epoch(Epoch::MAX), SnapshotFormat::V1);

        let from_ten: BlobInfoSnapshotWriterConfig =
            serde_yaml::from_str("include_invalid_blobs_from_epoch: 10\n")
                .expect("config should deserialize");
        assert_eq!(from_ten.include_invalid_blobs_from_epoch, Some(10));
        assert_eq!(from_ten.format_for_epoch(9), SnapshotFormat::V1);
        assert_eq!(from_ten.format_for_epoch(10), SnapshotFormat::V2);
        assert_eq!(from_ten.format_for_epoch(11), SnapshotFormat::V2);
    }

    #[test]
    fn snapshot_file_epoch_parses_file_names() {
        assert_eq!(snapshot_file_epoch("snapshot_epoch_7.bin"), Some(7));
        assert_eq!(snapshot_file_epoch("snapshot_epoch_7.bin.tmp"), Some(7));
        assert_eq!(snapshot_file_epoch("unrelated"), None);
        assert_eq!(snapshot_file_epoch("snapshot_epoch_x.bin"), None);
    }

    #[test]
    fn snapshot_file_version_reads_the_header() -> Result<()> {
        let dir = tempdir()?;
        let path = snapshot_file_path(dir.path(), 1);
        let version = SnapshotFormat::V2.version();
        fs::write(
            &path,
            [SNAPSHOT_MAGIC.to_be_bytes(), version.to_be_bytes()].concat(),
        )?;
        assert_eq!(snapshot_file_version(&path)?, version);

        fs::write(&path, SNAPSHOT_MAGIC.to_be_bytes())?;
        assert!(snapshot_file_version(&path).is_err());
        Ok(())
    }

    #[test]
    fn keep_latest_removes_other_epochs() -> Result<()> {
        let dir = tempdir()?;
        let base = dir.path();
        fs::write(snapshot_file_path(base, 3), b"old")?;
        fs::write(snapshot_file_path(base, 4), b"keep")?;
        fs::write(base.join("snapshot_epoch_4.bin.tmp"), b"tmp")?;
        fs::write(base.join("unrelated.file"), b"keep me")?;

        remove_snapshot_files_matching(base, |epoch| epoch != 4);

        assert!(!snapshot_file_path(base, 3).exists());
        assert!(snapshot_file_path(base, 4).exists());
        // The temporary file for epoch 4 is kept by this filter; the serialization's atomic
        // rename replaces it otherwise.
        assert!(base.join("snapshot_epoch_4.bin.tmp").exists());
        assert!(base.join("unrelated.file").exists());
        Ok(())
    }
}
