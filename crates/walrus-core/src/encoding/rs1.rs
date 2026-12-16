// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! One-dimensional Reed–Solomon encoding with one authenticated symbol per shard.

use alloc::{vec, vec::Vec};
use core::num::NonZeroU16;

use serde::{Deserialize, Serialize};
use serde_with::{Bytes, serde_as};
use thiserror::Error;

use super::{
    DataTooLargeError,
    DecodeError,
    Decoder,
    DecodingSymbol,
    EncodeError,
    Primary,
    ReedSolomonDecoder,
    ReedSolomonEncoder,
    Symbols,
    source_symbols_for_n_shards,
    utils,
};
use crate::{
    ShardIndex,
    merkle::{MerkleAuth, MerkleProof, MerkleProofError, MerkleTree, Node, path_length},
};

const SYMBOL_ALIGNMENT: u16 = 2;

/// A one-dimensional Reed–Solomon encoder and decoder for a fixed shard count.
#[derive(Debug, Clone, Copy)]
pub struct Rs1 {
    n_shards: NonZeroU16,
    n_source_symbols: NonZeroU16,
}

impl Rs1 {
    /// Configures the codec with the number of honest shards guaranteed in a write quorum.
    pub fn new(n_shards: NonZeroU16) -> Self {
        let (n_source_symbols, _) = source_symbols_for_n_shards(n_shards);
        Self {
            n_shards,
            n_source_symbols,
        }
    }

    /// Returns the number of distinct slivers required to reconstruct a blob.
    pub fn n_source_symbols(&self) -> NonZeroU16 {
        self.n_source_symbols
    }

    /// Encodes a blob and commits to all of its symbols in shard-index order.
    pub fn encode(&self, blob: &[u8]) -> Result<Rs1EncodedBlob, Rs1Error> {
        let unencoded_length = u64::try_from(blob.len()).map_err(|_| DataTooLargeError)?;
        let symbol_size = self.symbol_size(unencoded_length)?;
        let padded_len = usize::from(self.n_source_symbols.get()) * usize::from(symbol_size.get());
        let mut padded = blob.to_vec();
        padded.resize(padded_len, 0);

        let symbols = if self.n_source_symbols == self.n_shards {
            Symbols::new(padded, symbol_size)
        } else {
            ReedSolomonEncoder::new(symbol_size, self.n_source_symbols, self.n_shards)?
                .encode_all(&padded)?
        };
        let tree = MerkleTree::build(
            symbols
                .as_ref()
                .chunks_exact(usize::from(symbol_size.get())),
        );
        Ok(Rs1EncodedBlob {
            unencoded_length,
            symbols,
            tree,
        })
    }

    /// Computes the root a sliver authenticates, given the configured shard count.
    ///
    /// The caller verifies this root and the sliver's original length against the blob ID.
    pub fn sliver_root(&self, sliver: &Rs1Sliver) -> Result<Node, Rs1Error> {
        let index = usize::from(sliver.shard_index);
        let n_shards = usize::from(self.n_shards.get());
        if index >= n_shards {
            return Err(MerkleProofError::LeafIndexOutOfBounds(index).into());
        }
        let expected_size = usize::from(self.symbol_size(sliver.unencoded_length)?.get());
        if sliver.symbol.len() != expected_size {
            return Err(Rs1Error::InvalidSymbolSize);
        }
        sliver.proof.check_path_length(path_length(n_shards))?;
        Ok(sliver.proof.compute_root(&sliver.symbol, index)?)
    }

    /// Reconstructs a blob from a trusted commitment and enough distinct authenticated slivers.
    ///
    /// Re-encoding the result checks that the committed symbols form a valid codeword.
    pub fn decode(
        &self,
        root: &Node,
        unencoded_length: u64,
        slivers: impl IntoIterator<Item = Rs1Sliver>,
    ) -> Result<Vec<u8>, Rs1Error> {
        let symbol_size = self.symbol_size(unencoded_length)?;
        let required = usize::from(self.n_source_symbols.get());
        let mut seen = vec![false; usize::from(self.n_shards.get())];
        let mut symbols = Vec::with_capacity(required);
        for sliver in slivers {
            if sliver.unencoded_length != unencoded_length || self.sliver_root(&sliver)? != *root {
                return Err(Rs1Error::CommitmentMismatch);
            }
            let index = usize::from(sliver.shard_index);
            if seen[index] {
                continue;
            }
            seen[index] = true;
            symbols.push(sliver);
            if symbols.len() == required {
                break;
            }
        }
        if symbols.len() != required {
            return Err(DecodeError::DecodingUnsuccessful.into());
        }

        let mut blob = if self.n_source_symbols == self.n_shards {
            symbols.sort_unstable_by_key(|sliver| sliver.shard_index);
            symbols
                .into_iter()
                .flat_map(|sliver| sliver.symbol)
                .collect()
        } else {
            let mut decoder =
                ReedSolomonDecoder::new(self.n_source_symbols, self.n_shards, symbol_size)?;
            decoder.decode(symbols.into_iter().map(|sliver| {
                DecodingSymbol::<Primary>::new(sliver.shard_index.0, sliver.symbol)
            }))?
        };
        blob.truncate(usize::try_from(unencoded_length).map_err(|_| DataTooLargeError)?);
        if self.encode(&blob)?.root() != *root {
            return Err(Rs1Error::CommitmentMismatch);
        }

        Ok(blob)
    }

    fn symbol_size(&self, unencoded_length: u64) -> Result<NonZeroU16, DataTooLargeError> {
        let max_blob_size = u64::from(self.n_source_symbols.get()) * u64::from(u16::MAX - 1);
        if unencoded_length > max_blob_size {
            return Err(DataTooLargeError);
        }
        let size = utils::compute_symbol_size(
            unencoded_length,
            self.n_source_symbols.into(),
            SYMBOL_ALIGNMENT,
        )?;
        if usize::from(size.get()) * usize::from(self.n_shards.get()) > isize::MAX as usize {
            return Err(DataTooLargeError);
        }
        Ok(size)
    }
}

/// An encoded blob with a Merkle tree over its symbols.
#[derive(Debug)]
pub struct Rs1EncodedBlob {
    unencoded_length: u64,
    symbols: Symbols,
    tree: MerkleTree,
}

impl Rs1EncodedBlob {
    /// Returns the Merkle commitment to the symbols.
    pub fn root(&self) -> Node {
        self.tree.root()
    }

    /// Returns the symbol and its Merkle proof for a shard.
    pub fn sliver(&self, shard_index: ShardIndex) -> Result<Rs1Sliver, MerkleProofError> {
        let index = usize::from(shard_index);
        let proof = self.tree.get_proof(index)?;
        let symbol = self.symbols[index].to_vec();
        Ok(Rs1Sliver {
            shard_index,
            unencoded_length: self.unencoded_length,
            symbol,
            proof,
        })
    }
}

/// A single shard's symbol and the information required to authenticate it.
#[serde_as]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Rs1Sliver {
    shard_index: ShardIndex,
    unencoded_length: u64,
    #[serde_as(as = "Bytes")]
    symbol: Vec<u8>,
    proof: MerkleProof,
}

impl Rs1Sliver {
    /// Returns the shard index committed to by the proof.
    pub fn shard_index(&self) -> ShardIndex {
        self.shard_index
    }

    /// Returns the original blob length carried with the sliver.
    pub fn unencoded_length(&self) -> u64 {
        self.unencoded_length
    }
}

/// An error computing, verifying, or reconstructing a one-dimensional encoding.
#[derive(Debug, Error, PartialEq)]
pub enum Rs1Error {
    /// The blob exceeds the size supported by the codec.
    #[error(transparent)]
    DataTooLarge(#[from] DataTooLargeError),
    /// The Reed–Solomon encoder rejected the input.
    #[error(transparent)]
    Encode(#[from] EncodeError),
    /// The Reed–Solomon decoder could not reconstruct the blob.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// The Merkle proof is invalid.
    #[error(transparent)]
    Proof(#[from] MerkleProofError),
    /// The symbol length disagrees with the length declared by the sliver.
    #[error("invalid one-dimensional symbol size")]
    InvalidSymbolSize,
    /// The sliver or reconstructed blob disagrees with the supplied commitment.
    #[error("one-dimensional blob commitment mismatch")]
    CommitmentMismatch,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reconstructs_from_parity_and_preserves_original_length() -> anyhow::Result<()> {
        let codec = Rs1::new(NonZeroU16::new(10).unwrap());
        assert_eq!(codec.n_source_symbols().get(), 4);
        let blob = b"one-dimensional Reed-Solomon with padding";
        let encoded = codec.encode(blob)?;

        let slivers: Vec<_> = ShardIndex::range(4..8)
            .map(|shard_index| encoded.sliver(shard_index))
            .collect::<Result<_, _>>()?;
        let first: Rs1Sliver = bcs::from_bytes(&bcs::to_bytes(&slivers[0])?)?;
        assert_eq!(first.shard_index(), ShardIndex(4));
        assert_eq!(first.unencoded_length(), blob.len() as u64);
        assert_eq!(codec.sliver_root(&first)?, encoded.root());
        let decoded = codec.decode(&encoded.root(), blob.len() as u64, slivers)?;
        assert_eq!(decoded, blob);

        Ok(())
    }

    #[test]
    fn rejects_duplicates_and_altered_symbols() -> anyhow::Result<()> {
        let codec = Rs1::new(NonZeroU16::new(10).unwrap());
        let blob = b"blob data";
        let encoded = codec.encode(blob)?;
        let length = blob.len() as u64;
        let first = encoded.sliver(ShardIndex(0))?;
        assert_eq!(
            codec.decode(&encoded.root(), length, vec![first.clone(); 4]),
            Err(Rs1Error::Decode(DecodeError::DecodingUnsuccessful))
        );

        let mut altered = first;
        altered.symbol[0] ^= 1;
        assert_eq!(
            codec.decode(&encoded.root(), length, [altered]),
            Err(Rs1Error::CommitmentMismatch)
        );
        assert_eq!(
            codec.decode(
                &encoded.root(),
                length - 1,
                [encoded.sliver(ShardIndex(0))?]
            ),
            Err(Rs1Error::CommitmentMismatch)
        );
        assert_eq!(
            codec.decode(&encoded.root(), u64::MAX, []),
            Err(Rs1Error::DataTooLarge(DataTooLargeError))
        );

        Ok(())
    }

    #[test]
    fn rejects_a_merkle_tree_over_an_inconsistent_codeword() -> anyhow::Result<()> {
        let codec = Rs1::new(NonZeroU16::new(10).unwrap());
        let blob = b"blob data";
        let mut encoded = codec.encode(blob)?;
        encoded.symbols[9][0] ^= 1;
        encoded.tree = MerkleTree::build(
            encoded
                .symbols
                .as_ref()
                .chunks_exact(usize::from(encoded.symbols.symbol_size().get())),
        );

        let slivers: Vec<_> = ShardIndex::range(0..4)
            .map(|shard_index| encoded.sliver(shard_index))
            .collect::<Result<_, _>>()?;
        assert_eq!(
            codec.decode(&encoded.root(), blob.len() as u64, slivers),
            Err(Rs1Error::CommitmentMismatch)
        );
        Ok(())
    }

    #[test]
    fn handles_empty_blobs_and_committees_without_parity() -> anyhow::Result<()> {
        let codec = Rs1::new(NonZeroU16::new(3).unwrap());
        let encoded = codec.encode(&[])?;
        let slivers = [
            encoded.sliver(ShardIndex(2))?,
            encoded.sliver(ShardIndex(1))?,
            encoded.sliver(ShardIndex(0))?,
        ];
        assert!(codec.decode(&encoded.root(), 0, slivers)?.is_empty());
        Ok(())
    }
}
