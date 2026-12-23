// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! The errors for the storage client and the communication with storage nodes.

use sui_types::base_types::ObjectID;
use walrus_core::{
    BlobId,
    EncodingType,
    Epoch,
    SliverPairIndex,
    SliverType,
    encoding::{QuiltError, SliverRecoveryOrVerificationError},
};
use walrus_storage_node_client::error::{ClientBuildError, NodeError};
use walrus_sui::client::{MIN_STAKING_THRESHOLD, SuiClientError};

use crate::node_client::upload_relay_client::UploadRelayClientError;

/// Storing the metadata and the set of sliver pairs onto the storage node, and retrieving the
/// storage confirmation, failed.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// The metadata could not be stored on the node.
    #[error("the metadata could not be stored")]
    Metadata(NodeError),
    /// The target nodes belong to a different committee epoch than the current committees.
    #[error(
        "target nodes belong to epoch {target_epoch}, current committee epoch is {current_epoch}; \
        refresh committees before retrying targeted upload"
    )]
    TargetEpochMismatch {
        /// The epoch associated with the targeted nodes.
        target_epoch: Epoch,
        /// The epoch of the currently active committees.
        current_epoch: Epoch,
    },
    /// One or more slivers could not be stored on the node.
    #[error(transparent)]
    SliverStore(#[from] SliverStoreError),
    /// A valid storage confirmation could not retrieved from the node.
    #[error("the storage confirmation could not be retrieved")]
    Confirmation(NodeError),
}

/// The JWT secret could not be decoded from the provided string.
#[derive(Debug, thiserror::Error, PartialEq)]
#[error("the JWT secret could not be decoded from the provided string")]
pub struct JwtDecodeError;

/// The sliver could not be stored on the node.
#[derive(Debug, thiserror::Error)]
#[error("the sliver could not be stored")]
pub struct SliverStoreError {
    /// The sliver's pair index.
    pub pair_index: SliverPairIndex,
    /// The sliver's type.
    pub sliver_type: SliverType,
    /// The error raised by the node.
    pub error: NodeError,
}

/// A helper type for the client to handle errors.
pub type ClientResult<T> = Result<T, ClientError>;

/// Error raised by a client interacting with the storage system.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct ClientError {
    /// The inner kind of the error.
    // Wrapped in a `Box` to avoid the large memory overhead of this error.
    #[from]
    kind: Box<ClientErrorKind>,
}

impl ClientError {
    /// Returns the corresponding [`ClientErrorKind`] for this object.
    pub fn kind(&self) -> &ClientErrorKind {
        &self.kind
    }

    /// Converts an error to a [`ClientError`] with `kind` [`ClientErrorKind::Other`].
    pub fn other<E>(err: E) -> Self
    where
        E: std::error::Error + Send + Sync + 'static,
    {
        ClientError {
            kind: Box::new(ClientErrorKind::Other(err.into())),
        }
    }

    /// Constructs a [`ClientError`] with `kind` [`ClientErrorKind::StoreBlobInternal`].
    pub fn store_blob_internal(err: String) -> Self {
        ClientError {
            kind: Box::new(ClientErrorKind::StoreBlobInternal(err)),
        }
    }

    /// Whether the error is an out-of-gas error.
    pub fn is_out_of_coin_error(&self) -> bool {
        matches!(
            self.kind.as_ref(),
            ClientErrorKind::NoCompatiblePaymentCoin | ClientErrorKind::NoCompatibleGasCoins(_)
        )
    }

    /// Returns `true` if the error is a `NoValidStatusReceived` error.
    pub fn is_no_valid_status_received(&self) -> bool {
        matches!(self.kind.as_ref(), ClientErrorKind::NoValidStatusReceived)
    }

    /// Returns `true` if the error may have been caused by epoch change.
    pub fn may_be_caused_by_epoch_change(&self) -> bool {
        matches!(
            self.kind.as_ref(),
            // Cannot get confirmations.
            ClientErrorKind::NotEnoughConfirmations(_, _)
                // Cannot certify the blob on chain.
                | ClientErrorKind::CertificationFailed(_)
                // Cannot get the correct read epoch during epoch change.
                | ClientErrorKind::BehindCurrentEpoch { .. }
                // Cannot get metadata because we are behind by several epochs.
                | ClientErrorKind::NoMetadataReceived
                // Cannot get slivers because we are behind by several epochs.
                | ClientErrorKind::NotEnoughSlivers
                // The client was notified that the committee has changed.
                | ClientErrorKind::CommitteeChangeNotified
        ) || matches!(
            self.kind.as_ref(),
            ClientErrorKind::Other(error)
                if matches!(
                    error.downcast_ref::<StoreError>(),
                    Some(StoreError::TargetEpochMismatch { .. })
                )
        )
    }

    /// Returns `true` if the error indicates that a blob is not available to read.
    ///
    /// Reading a blob that is being uploaded or being expired can result in different errors,
    /// depending on the state of the blob.
    pub fn is_blob_not_available_to_read_error(&self) -> bool {
        matches!(
            self.kind.as_ref(),
            // Blob does not exist in the system.
            ClientErrorKind::BlobIdDoesNotExist
                // Blob may be exist, but we do not have enough slivers to reconstruct it.
                | ClientErrorKind::NotEnoughSlivers
                // Blob may be exist, but no metadata is uploaded yet
                | ClientErrorKind::NoMetadataReceived
                // Blob does not have a valid status in all storage nodes.
                | ClientErrorKind::NoValidStatusReceived
        )
    }
}

impl From<QuiltError> for ClientError {
    fn from(value: QuiltError) -> Self {
        ClientError {
            kind: ClientErrorKind::from(value).into(),
        }
    }
}

impl From<ClientErrorKind> for ClientError {
    fn from(kind: ClientErrorKind) -> Self {
        Box::new(kind).into()
    }
}

impl From<SuiClientError> for ClientError {
    fn from(value: SuiClientError) -> Self {
        let kind = match value {
            SuiClientError::NoCompatibleWalCoins => ClientErrorKind::NoCompatiblePaymentCoin,
            SuiClientError::NoCompatibleGasCoins(desired_amount) => {
                ClientErrorKind::NoCompatibleGasCoins(desired_amount)
            }
            SuiClientError::StakeBelowThreshold(amount) => {
                ClientErrorKind::StakeBelowThreshold(amount)
            }
            error => ClientErrorKind::Other(error.into()),
        };
        kind.into()
    }
}

impl From<ReconstructSliverError> for ClientError {
    fn from(value: ReconstructSliverError) -> Self {
        ClientError {
            kind: Box::new(ClientErrorKind::ReconstructSliverError(value)),
        }
    }
}

/// Inner error type, raised when the client operation fails.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub enum ClientErrorKind {
    /// The certification of the blob failed.
    #[error("blob certification failed: {0}")]
    CertificationFailed(SuiClientError),
    /// The client could not retrieve sufficient confirmations to certify the blob.
    #[error("could not retrieve enough confirmations to certify the blob: {0} / {1} required;")]
    NotEnoughConfirmations(usize, usize),
    /// The client could not retrieve enough slivers to reconstruct the blob.
    #[error("could not retrieve enough slivers to reconstruct the blob")]
    NotEnoughSlivers,
    /// The blob ID is not certified on Walrus.
    ///
    /// This is deduced because either:
    ///   - the client received enough "not found" messages to confirm that the blob ID does not
    ///     exist; or
    ///   - the client could not obtain the certification epoch of the blob by reading the events.
    #[error("the blob ID does not exist")]
    BlobIdDoesNotExist,
    /// The blob ID corresponds to an invalid blob.
    #[error("the blob ID corresponds to an invalid blob")]
    InvalidBlob,
    /// The client could not retrieve the metadata from the storage nodes.
    ///
    /// This error differs from the [`ClientErrorKind::BlobIdDoesNotExist`] version in the fact that
    /// other errors occurred, and the client cannot confirm that the blob does not exist.
    #[error("could not retrieve the metadata from the storage nodes")]
    NoMetadataReceived,
    /// The client not receive a valid blob status from the quorum of nodes.
    #[error("did not receive a valid blob status from the quorum of nodes")]
    NoValidStatusReceived,
    /// The config provided to the client was invalid.
    #[error("the client config provided was invalid")]
    InvalidConfig,
    /// The blob ID is blocked.
    #[error("the blob ID {0} is blocked")]
    BlobIdBlocked(BlobId),
    /// The WAL address balance does not cover the payment of the transaction.
    #[error(
        "the WAL address balance is insufficient for the transaction; WAL held in coin objects \
        is not spent and has to be moved to the address balance first (`walrus deposit-coins`)"
    )]
    NoCompatiblePaymentCoin,
    /// The SUI address balance does not cover the gas and SUI payments of the transaction.
    #[error(
        "the SUI address balance is insufficient [requested_amount={0:?}]; SUI held in coin \
        objects is not spent and has to be moved to the address balance first \
        (`walrus deposit-coins`)"
    )]
    NoCompatibleGasCoins(Option<u128>),
    /// The client was unable to open connections to any storage node.
    #[error("connecting to all storage nodes failed: {0}")]
    AllConnectionsFailed(ClientBuildError),
    /// The client seems to be behind the current epoch.
    #[error(
        "the client's current epoch is {client_epoch}, \
        but received a certification for epoch {certified_epoch}"
    )]
    BehindCurrentEpoch {
        /// The client's current epoch.
        client_epoch: Epoch,
        /// The epoch the blob was certified in.
        certified_epoch: Epoch,
    },
    /// The encoding type is not supported.
    #[error("unsupported encoding type: {0}")]
    UnsupportedEncodingType(EncodingType),
    /// The client was notified that the committee has changed.
    #[error("the client was notified that the committee has changed")]
    CommitteeChangeNotified,
    /// The target storage pool has already expired.
    #[error(
        "storage pool {storage_pool_object_id} expired at epoch {end_epoch}, current epoch is \
        {current_epoch}"
    )]
    StoragePoolExpired {
        /// The storage pool object ID.
        storage_pool_object_id: ObjectID,
        /// The current epoch.
        current_epoch: Epoch,
        /// The pool end epoch.
        end_epoch: Epoch,
    },
    /// The target storage pool does not satisfy the requested retention.
    #[error(
        "storage pool {storage_pool_object_id} ends at epoch {end_epoch}, but the store request \
        requires availability through epoch {requested_end_epoch}; extend the pool explicitly \
        before storing"
    )]
    StoragePoolInsufficientLifetime {
        /// The storage pool object ID.
        storage_pool_object_id: ObjectID,
        /// The current epoch.
        current_epoch: Epoch,
        /// The pool end epoch.
        end_epoch: Epoch,
        /// The requested end epoch for the write.
        requested_end_epoch: Epoch,
    },
    /// The committee has no members.
    #[error("the committee has no members; most likely, the system is in the genesis epoch")]
    EmptyCommittee,
    /// The amount of stake is below the threshold for staking.
    #[error(
        "the stake amount {0} FROST is below the minimum threshold of {MIN_STAKING_THRESHOLD} \
        FROST for staking"
    )]
    StakeBelowThreshold(u64),
    /// Unable to load trusted certificates from the OS.
    #[error("unable to load trusted certificates from the OS: {0:?}")]
    FailedToLoadCerts(Vec<rustls_native_certs::Error>),
    /// A failure internal to the node.
    #[error("client internal error: {0}")]
    Other(Box<dyn std::error::Error + Send + Sync + 'static>),
    /// An internal error occurred while storing a blob, usually indicating a bug.
    #[error("store blob internal error: {0}")]
    StoreBlobInternal(String),
    /// An error when storing/retrieving a quilt.
    #[error("quilt error: {0}")]
    QuiltError(#[from] QuiltError),
    /// An error when building or reading a packed blob.
    #[error("packed blob error: {0}")]
    PackedBlobError(String),
    /// An error occurred while uploading a blob to the upload relay.
    #[error("upload relay error: {0}")]
    UploadRelayError(#[from] UploadRelayClientError),
    /// The blob size exceeds the maximum allowed size.
    #[error("the blob size exceeds the maximum allowed size: {0}")]
    BlobTooLarge(u64),
    /// An error occurred while reading a byte range from a blob.
    #[error("byte range read error: {0}")]
    ByteRangeReadError(String),
    /// An error occurred while initializing the
    /// [`WalrusNodeClient`][crate::node_client::WalrusNodeClient] in the background task.
    #[error("error while initializing the Walrus client in the background task: {0}")]
    ClientInitializationError(String),
    /// An error occurred while validating the input for byte range read.
    #[error("byte range read input error: {0}")]
    ByteRangeReadInputError(String),
    /// An error occurred while reconstructing a sliver in the client.
    #[error("decode sliver error: {0}")]
    ReconstructSliverError(#[from] ReconstructSliverError),
}

/// An error occurred while reconstructing a sliver in the client.
#[derive(Debug, thiserror::Error)]
pub enum ReconstructSliverError {
    /// The client could not retrieve enough symbols to decode the sliver.
    #[error("could not retrieve enough symbols to decode the slivers: {0}")]
    NotEnoughSymbolsToDecodeSliver(String),
    /// The symbol type is not supported for decoding the sliver.
    #[error("wrong symbol type {0} to decode sliver type {1}")]
    WrongSymbolTypeToDecodeSliver(SliverType, SliverType),
    /// An error occurred while decoding a sliver.
    #[error("error while decoding a sliver: {0}")]
    DecodeSliverError(SliverRecoveryOrVerificationError),
    /// Too many unavailable slivers to recover.
    #[error("too many unavailable slivers to recover ({0}/{1}); unavailable slivers: {2}")]
    TooManyUnavailableSliversToRecover(usize, usize, String),
    /// An error occurred while fetching symbols from the storage nodes.
    #[error("error while fetching symbols: {0}")]
    FetchingSymbolsError(#[from] NodeError),
}
