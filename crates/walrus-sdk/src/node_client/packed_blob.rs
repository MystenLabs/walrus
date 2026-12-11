// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! Store multiple items as one Walrus blob and read them individually by content hash.

use bytes::{Buf as _, BufMut as _};
use fastcrypto::hash::{Blake2b256, HashFunction as _};
use walrus_core::{BlobId, encoding::EncodingFactory as _};
use walrus_sui::client::{ReadClient, SuiContractClient};

use super::{
    StoreArgs,
    StoreBlobsApi as _,
    WalrusNodeClient,
    byte_range_read_client::ReadByteRangeResult,
    responses::BlobStoreResult,
};
use crate::error::{ClientError, ClientErrorKind, ClientResult};

// The pack contains a magic/version field, a u64 item count, the index entries, and the payloads.
// Each index entry contains a 32-byte hash, a u64 offset from the start of the pack, and a u64 size.
// All integers are little-endian. Items and index entries are written in input order.
const MAGIC: &[u8; 8] = b"WLSPACK\x01";
const HEADER_SIZE: usize = MAGIC.len() + 8;
const INDEX_ENTRY_SIZE: usize = 32 + 8 + 8;

/// The BLAKE2b-256 hash of an item's original bytes.
pub type PackedItemId = [u8; 32];

/// The location and content hash of an item within a pack.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PackedItem {
    /// The hash of the item's original bytes.
    pub item_id: PackedItemId,
    /// The byte offset from the start of the pack.
    pub offset: u64,
    /// The length of the original item in bytes.
    pub length: u64,
}

/// The outcome of storing a pack as one Walrus blob.
#[derive(Debug)]
pub struct PackedBlobStoreResult {
    /// The store result for the entire pack, including its Walrus blob ID.
    pub blob_store_result: BlobStoreResult,
    /// The items in input order. This is empty if storing the pack failed.
    pub items: Vec<PackedItem>,
}

impl WalrusNodeClient<SuiContractClient> {
    /// Stores the items as one blob, with one storage lifetime for the entire pack.
    pub async fn store_packed_blob(
        &self,
        items: Vec<Vec<u8>>,
        store_args: &StoreArgs,
    ) -> ClientResult<PackedBlobStoreResult> {
        let encoding_config = self
            .encoding_config()
            .get_for_type(store_args.encoding_type);
        let (data, mut items) = pack_items(items, encoding_config.max_blob_size())?;
        let mut results = self
            .reserve_and_store_blobs_retry_committees(vec![data], Vec::new(), store_args)
            .await?;
        let Some(blob_store_result) = results.pop() else {
            return Err(ClientError::store_blob_internal(
                "missing store result for packed blob".to_string(),
            ));
        };
        if blob_store_result.is_not_stored() {
            items.clear();
        }

        Ok(PackedBlobStoreResult {
            blob_store_result,
            items,
        })
    }
}

impl<T: ReadClient> WalrusNodeClient<T> {
    /// Looks up an item by content hash within the given pack and verifies the returned bytes.
    /// If identical items occur multiple times, this reads the first occurrence.
    pub async fn read_packed_item(
        &self,
        pack_blob_id: &BlobId,
        item_id: &PackedItemId,
    ) -> ClientResult<Vec<u8>> {
        let index = self.read_packed_index(pack_blob_id).await?;
        let item = find_item(&index.data, index.unencoded_blob_size, item_id)?;
        self.read_packed_item_at(pack_blob_id, &item).await
    }

    /// Lists the items in a pack in upload order using its verified index.
    pub async fn list_packed_items(&self, pack_blob_id: &BlobId) -> ClientResult<Vec<PackedItem>> {
        let index = self.read_packed_index(pack_blob_id).await?;
        let payload_start = (HEADER_SIZE + index.data.len()) as u64;
        let mut items = Vec::with_capacity(index.data.len() / INDEX_ENTRY_SIZE);
        for entry in index.data.chunks_exact(INDEX_ENTRY_SIZE) {
            let item = decode_index_entry(entry, payload_start, index.unencoded_blob_size)?;
            items.push(item);
        }
        Ok(items)
    }

    async fn read_packed_index(&self, pack_blob_id: &BlobId) -> ClientResult<ReadByteRangeResult> {
        let range_reader = self.byte_range_read_client();
        let header = range_reader
            .read_byte_range(pack_blob_id, 0, HEADER_SIZE as u64)
            .await?;
        let pack_size = header.unencoded_blob_size;
        let mut header_bytes = header.data.as_slice();
        if !header_bytes.starts_with(MAGIC) {
            return Err(ClientErrorKind::PackedBlobError(
                "unrecognized packed blob format".to_string(),
            )
            .into());
        }

        header_bytes.advance(MAGIC.len());
        let item_count = header_bytes.get_u64_le();
        if item_count == 0
            || item_count > (pack_size - HEADER_SIZE as u64) / INDEX_ENTRY_SIZE as u64
        {
            return Err(ClientErrorKind::PackedBlobError(
                "item index does not fit in the pack".to_string(),
            )
            .into());
        }

        let index_size = item_count * INDEX_ENTRY_SIZE as u64;
        self.check_read_data_size(index_size)?;
        range_reader
            .read_byte_range(pack_blob_id, HEADER_SIZE as u64, index_size)
            .await
    }

    /// Reads an item by a byte-range reference previously returned by the writer.
    /// Verifies the content hash and avoids reading the pack index.
    pub async fn read_packed_item_at(
        &self,
        pack_blob_id: &BlobId,
        item: &PackedItem,
    ) -> ClientResult<Vec<u8>> {
        if item.offset < (HEADER_SIZE + INDEX_ENTRY_SIZE) as u64 {
            return Err(ClientErrorKind::PackedBlobError(
                "item offset is before the pack payload".to_string(),
            )
            .into());
        }

        self.check_read_data_size(item.length)?;
        let range_reader = self.byte_range_read_client();
        let data = if item.length == 0 {
            // The byte-range reader requires a nonempty range. Verify that the empty item's
            // position exists by reading the preceding byte, which also works at end of file.
            range_reader
                .read_byte_range(pack_blob_id, item.offset - 1, 1)
                .await?;
            Vec::new()
        } else {
            let range = range_reader
                .read_byte_range(pack_blob_id, item.offset, item.length)
                .await?;
            range.data
        };

        let actual_hash = Blake2b256::digest(&data).digest;
        if actual_hash != item.item_id {
            return Err(ClientErrorKind::PackedBlobError(
                "item content does not match its hash".to_string(),
            )
            .into());
        }

        Ok(data)
    }
}

fn pack_items(items: Vec<Vec<u8>>, max_blob_size: u64) -> ClientResult<(Vec<u8>, Vec<PackedItem>)> {
    if items.is_empty() {
        return Err(ClientErrorKind::PackedBlobError("the pack has no items".to_string()).into());
    }

    let item_count = items.len() as u64;
    let header_size = HEADER_SIZE as u64;
    let entry_size = INDEX_ENTRY_SIZE as u64;
    if max_blob_size < header_size || item_count > (max_blob_size - header_size) / entry_size {
        return Err(ClientErrorKind::BlobTooLarge(max_blob_size).into());
    }

    let payload_start = header_size + item_count * entry_size;
    let mut pack_size = payload_start;
    for item in &items {
        let length = item.len() as u64;
        if length > max_blob_size - pack_size {
            return Err(ClientErrorKind::BlobTooLarge(max_blob_size).into());
        }
        pack_size += length;
    }

    let capacity = usize::try_from(pack_size).map_err(ClientError::other)?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(ClientError::other)?;
    data.extend_from_slice(MAGIC);
    data.put_u64_le(item_count);

    let mut references = Vec::with_capacity(items.len());
    let mut offset = payload_start;
    for item in &items {
        let item_id = Blake2b256::digest(item).digest;
        let length = item.len() as u64;
        data.extend_from_slice(&item_id);
        data.put_u64_le(offset);
        data.put_u64_le(length);
        references.push(PackedItem {
            item_id,
            offset,
            length,
        });
        offset += length;
    }

    for item in items {
        data.extend_from_slice(&item);
    }

    Ok((data, references))
}

fn find_item(index: &[u8], pack_size: u64, item_id: &PackedItemId) -> ClientResult<PackedItem> {
    let payload_start = (HEADER_SIZE + index.len()) as u64;
    for entry in index.chunks_exact(INDEX_ENTRY_SIZE) {
        if entry.starts_with(item_id) {
            return decode_index_entry(entry, payload_start, pack_size);
        }
    }

    Err(ClientErrorKind::PackedBlobError("item not found in pack".to_string()).into())
}

fn decode_index_entry(
    mut entry: &[u8],
    payload_start: u64,
    pack_size: u64,
) -> ClientResult<PackedItem> {
    let mut item_id = [0; 32];
    entry.copy_to_slice(&mut item_id);
    let offset = entry.get_u64_le();
    let length = entry.get_u64_le();
    if offset < payload_start || offset > pack_size || length > pack_size - offset {
        return Err(ClientErrorKind::PackedBlobError(
            "item points outside the pack payload".to_string(),
        )
        .into());
    }

    Ok(PackedItem {
        item_id,
        offset,
        length,
    })
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use walrus_core::{DEFAULT_ENCODING, encoding::EncodingConfig};

    use super::*;

    #[test]
    fn pack_preserves_item_bytes_and_hashes() -> anyhow::Result<()> {
        let items = [b"first".to_vec(), Vec::new(), b"first".to_vec()];
        let (pack, references) = pack_items(items.to_vec(), 1024)?;
        assert_eq!(references[0].item_id, references[2].item_id);

        let index_end = HEADER_SIZE + items.len() * INDEX_ENTRY_SIZE;
        let index = &pack[HEADER_SIZE..index_end];
        let entries = index.chunks_exact(INDEX_ENTRY_SIZE);
        for ((item, reference), entry) in items.iter().zip(&references).zip(entries) {
            let listed = decode_index_entry(entry, index_end as u64, pack.len() as u64)?;
            assert_eq!(listed, *reference);
            let start = usize::try_from(reference.offset)?;
            let length = usize::try_from(reference.length)?;
            assert_eq!(&pack[start..start + length], item);
        }
        let found = find_item(index, pack.len() as u64, &references[0].item_id)?;
        assert_eq!(found, references[0]);
        Ok(())
    }

    #[test]
    fn rejects_item_range_outside_pack() -> anyhow::Result<()> {
        let (mut pack, references) = pack_items(vec![b"payload".to_vec()], 1024)?;
        let index_end = HEADER_SIZE + INDEX_ENTRY_SIZE;
        pack[index_end - 8..index_end].copy_from_slice(&u64::MAX.to_le_bytes());

        let index = &pack[HEADER_SIZE..index_end];
        let error = find_item(index, pack.len() as u64, &references[0].item_id)
            .expect_err("item length exceeds the pack size");
        assert!(matches!(error.kind(), ClientErrorKind::PackedBlobError(_)));
        Ok(())
    }

    #[test]
    fn reads_item_across_encoded_slivers_in_large_pack() -> anyhow::Result<()> {
        let config = EncodingConfig::new(NonZeroU16::new(35).expect("nonzero shard count"));
        let encoding = config.get_for_type(DEFAULT_ENCODING);
        let mut items = Vec::new();
        for i in 0..10_000_u32 {
            let mut item = vec![0; 128];
            item[..4].copy_from_slice(&i.to_le_bytes());
            items.push(item);
        }

        let (pack, references) = pack_items(items, encoding.max_blob_size())?;
        let pack_size = pack.len() as u64;
        let index_end = HEADER_SIZE + references.len() * INDEX_ENTRY_SIZE;
        let index = &pack[HEADER_SIZE..index_end];
        let sliver_size =
            encoding.sliver_size_for_blob::<walrus_core::encoding::Primary>(pack_size)?;
        let sliver_size = u64::from(sliver_size.get());
        let crossing = references
            .iter()
            .find(|item| item.offset / sliver_size != (item.offset + item.length - 1) / sliver_size)
            .expect("an item crosses a primary sliver boundary");
        let item = find_item(index, pack_size, &crossing.item_id)?;
        assert_eq!(item, *crossing);

        let (pairs, metadata) = encoding.encode_with_metadata(pack)?;
        let first_index = usize::try_from(item.offset / sliver_size)?;
        let first_offset = usize::try_from(item.offset % sliver_size)?;
        let first = &pairs[first_index].primary;
        let second = &pairs[first_index + 1].primary;
        first.verify(&config, metadata.metadata())?;
        second.verify(&config, metadata.metadata())?;

        let mut bytes = first.symbols.data()[first_offset..].to_vec();
        let remaining = usize::try_from(item.length)? - bytes.len();
        bytes.extend_from_slice(&second.symbols.data()[..remaining]);
        assert_eq!(Blake2b256::digest(bytes).digest, item.item_id);
        Ok(())
    }
}
