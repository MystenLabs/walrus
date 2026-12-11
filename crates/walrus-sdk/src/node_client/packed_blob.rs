// Copyright (c) Walrus Foundation
// SPDX-License-Identifier: Apache-2.0

//! Store multiple items as one Walrus blob and read them individually by hash or identifier.

use std::collections::HashSet;

use bytes::{Buf as _, BufMut as _};
use fastcrypto::hash::{Blake2b256, HashFunction as _};
use walrus_core::{
    BlobId,
    encoding::{BLOB_TYPE_ATTRIBUTE_KEY, EncodingFactory as _},
};
use walrus_sui::{
    client::{ReadClient, SuiContractClient},
    types::move_structs::BlobAttribute,
};

use super::{StoreArgs, StoreBlobsApi as _, WalrusNodeClient, responses::BlobStoreResult};
use crate::error::{ClientError, ClientErrorKind, ClientResult};

// The header stores the format marker, a u64 item count, and a u64 index size in bytes.
// Each index entry stores a 32-byte hash, a u64 offset from the start of the pack, and a u32
// name length followed by the UTF-8 name. A zero name length marks an anonymous item.
// Item payloads follow the index. Each ends at the next offset or the end of the pack.
// All integers are little-endian.
const MAGIC: &[u8; 8] = b"WLSPACK\x01";
const HEADER_SIZE: usize = MAGIC.len() + 8 + 8;
const MIN_ENTRY_SIZE: usize = 32 + 8 + 4;

/// The BLAKE2b-256 hash of an item's original bytes.
pub type PackedItemId = [u8; 32];

/// Item bytes and an optional identifier to store in a packed blob.
#[derive(Debug)]
pub struct PackedBlobInput {
    /// The original item bytes.
    pub data: Vec<u8>,
    /// An optional nonempty name, unique within the pack.
    pub identifier: Option<String>,
}

/// The location and content hash of an item within a pack.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PackedItem {
    /// The hash of the item's original bytes.
    pub item_id: PackedItemId,
    /// The byte offset from the start of the pack.
    pub offset: u64,
    /// The length of the original item in bytes.
    pub length: u64,
    /// The item's name, if it was assigned one when stored.
    pub identifier: Option<String>,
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
        let items = items
            .into_iter()
            .map(|data| PackedBlobInput {
                data,
                identifier: None,
            })
            .collect();
        self.store_packed_blob_with_identifiers(items, store_args)
            .await
    }

    /// Stores a pack whose items can have distinct, optional identifiers.
    pub async fn store_packed_blob_with_identifiers(
        &self,
        items: Vec<PackedBlobInput>,
        store_args: &StoreArgs,
    ) -> ClientResult<PackedBlobStoreResult> {
        let encoding_config = self
            .encoding_config()
            .get_for_type(store_args.encoding_type);
        let (data, mut items) = pack_items(items, encoding_config.max_blob_size())?;
        let attributes = vec![BlobAttribute::from([(BLOB_TYPE_ATTRIBUTE_KEY, "packed")])];
        let mut results = self
            .reserve_and_store_blobs_retry_committees(vec![data], attributes, store_args)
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
        let items = self.list_packed_items(pack_blob_id).await?;
        let item = items.into_iter().find(|item| item.item_id == *item_id);
        let Some(item) = item else {
            return Err(
                ClientErrorKind::PackedBlobError("item not found in pack".to_string()).into(),
            );
        };
        self.read_packed_item_at(pack_blob_id, &item).await
    }

    /// Reads an item by name and returns its index entry and hash-verified bytes.
    pub async fn read_packed_item_by_identifier(
        &self,
        pack_blob_id: &BlobId,
        identifier: &str,
    ) -> ClientResult<(PackedItem, Vec<u8>)> {
        let items = self.list_packed_items(pack_blob_id).await?;
        let item = items
            .into_iter()
            .find(|item| item.identifier.as_deref() == Some(identifier));
        let Some(item) = item else {
            return Err(ClientErrorKind::PackedBlobError(format!(
                "identifier {identifier:?} not found in pack"
            ))
            .into());
        };
        let data = self.read_packed_item_at(pack_blob_id, &item).await?;
        Ok((item, data))
    }

    /// Lists the items in a pack in upload order using its verified index.
    pub async fn list_packed_items(&self, pack_blob_id: &BlobId) -> ClientResult<Vec<PackedItem>> {
        let range_reader = self.byte_range_read_client();
        let header = range_reader
            .read_byte_range(pack_blob_id, 0, HEADER_SIZE as u64)
            .await?;
        let pack_size = header.unencoded_blob_size;
        let header = PackHeader::decode(&header.data, pack_size)?;
        self.check_read_data_size(header.index_size)?;
        let index = range_reader
            .read_byte_range(pack_blob_id, HEADER_SIZE as u64, header.index_size)
            .await?;
        header.decode_items(&index.data, pack_size)
    }

    /// Reads an item by a byte-range reference previously returned by the writer.
    /// Verifies the content hash and avoids reading the pack index.
    pub async fn read_packed_item_at(
        &self,
        pack_blob_id: &BlobId,
        item: &PackedItem,
    ) -> ClientResult<Vec<u8>> {
        if item.offset < (HEADER_SIZE + MIN_ENTRY_SIZE) as u64 {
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

fn pack_items(
    items: Vec<PackedBlobInput>,
    max_blob_size: u64,
) -> ClientResult<(Vec<u8>, Vec<PackedItem>)> {
    if items.is_empty() {
        return Err(ClientErrorKind::PackedBlobError("the pack has no items".to_string()).into());
    }

    let header_size = HEADER_SIZE as u64;
    let entry_size = MIN_ENTRY_SIZE as u64;
    let item_count = items.len() as u64;
    if max_blob_size < header_size || item_count > (max_blob_size - header_size) / entry_size {
        return Err(ClientErrorKind::BlobTooLarge(max_blob_size).into());
    }

    let mut payload_start = header_size + item_count * entry_size;
    let mut pack_size = payload_start;
    let mut identifiers = HashSet::new();
    for item in &items {
        let name_length = if let Some(identifier) = &item.identifier {
            let length = identifier.len() as u64;
            if length == 0 || length > u64::from(u32::MAX) {
                return Err(ClientErrorKind::PackedBlobError(
                    "item identifier must be nonempty and fit in a u32 length".to_string(),
                )
                .into());
            }
            if !identifiers.insert(identifier.as_str()) {
                return Err(ClientErrorKind::PackedBlobError(format!(
                    "duplicate identifier {identifier:?}"
                ))
                .into());
            }
            length
        } else {
            0
        };
        let length = item.data.len() as u64;
        if name_length > max_blob_size - pack_size
            || length > max_blob_size - pack_size - name_length
        {
            return Err(ClientErrorKind::BlobTooLarge(max_blob_size).into());
        }
        payload_start += name_length;
        pack_size += name_length + length;
    }

    let capacity = usize::try_from(pack_size).map_err(ClientError::other)?;
    let mut data = Vec::new();
    data.try_reserve_exact(capacity)
        .map_err(ClientError::other)?;
    data.extend_from_slice(MAGIC);
    data.put_u64_le(item_count);
    data.put_u64_le(payload_start - header_size);

    let mut references = Vec::with_capacity(items.len());
    let mut offset = payload_start;
    for item in &items {
        let item_id = Blake2b256::digest(&item.data).digest;
        let length = item.data.len() as u64;
        data.extend_from_slice(&item_id);
        data.put_u64_le(offset);
        let identifier = item.identifier.as_deref().unwrap_or_default();
        let name_length = u32::try_from(identifier.len()).expect("identifier length was checked");
        data.put_u32_le(name_length);
        data.extend_from_slice(identifier.as_bytes());
        references.push(PackedItem {
            item_id,
            offset,
            length,
            identifier: item.identifier.clone(),
        });
        offset += length;
    }

    for item in items {
        data.extend_from_slice(&item.data);
    }

    Ok((data, references))
}

struct PackHeader {
    index_size: u64,
    item_count: usize,
}

impl PackHeader {
    fn decode(bytes: &[u8], pack_size: u64) -> ClientResult<Self> {
        if !bytes.starts_with(MAGIC) {
            return Err(ClientErrorKind::PackedBlobError(
                "unrecognized packed blob format".to_string(),
            )
            .into());
        }
        if bytes.len() < HEADER_SIZE || pack_size < HEADER_SIZE as u64 {
            return Err(
                ClientErrorKind::PackedBlobError("truncated pack header".to_string()).into(),
            );
        }

        let mut fields = &bytes[MAGIC.len()..HEADER_SIZE];
        let item_count = fields.get_u64_le();
        let index_size = fields.get_u64_le();
        let available = pack_size - HEADER_SIZE as u64;
        if item_count == 0
            || index_size > available
            || item_count > index_size / MIN_ENTRY_SIZE as u64
        {
            return Err(ClientErrorKind::PackedBlobError(
                "item index does not fit in the pack".to_string(),
            )
            .into());
        }
        let item_count = usize::try_from(item_count).map_err(ClientError::other)?;
        Ok(Self {
            index_size,
            item_count,
        })
    }

    fn decode_items(&self, mut index: &[u8], pack_size: u64) -> ClientResult<Vec<PackedItem>> {
        let payload_start = HEADER_SIZE as u64 + self.index_size;
        let mut items: Vec<PackedItem> = Vec::new();
        items
            .try_reserve_exact(self.item_count)
            .map_err(ClientError::other)?;
        let mut identifiers = HashSet::new();
        for _ in 0..self.item_count {
            if index.len() < MIN_ENTRY_SIZE {
                return Err(ClientErrorKind::PackedBlobError(
                    "truncated pack index entry".to_string(),
                )
                .into());
            }
            let mut item_id = [0; 32];
            index.copy_to_slice(&mut item_id);
            let offset = index.get_u64_le();
            if offset > pack_size {
                return Err(ClientErrorKind::PackedBlobError(
                    "item offset exceeds the pack size".to_string(),
                )
                .into());
            }
            if let Some(previous) = items.last_mut() {
                if offset < previous.offset {
                    return Err(ClientErrorKind::PackedBlobError(
                        "item offsets must be nondecreasing".to_string(),
                    )
                    .into());
                }
                previous.length = offset - previous.offset;
            } else if offset != payload_start {
                return Err(ClientErrorKind::PackedBlobError(
                    "first item offset does not match the start of the pack payload".to_string(),
                )
                .into());
            }

            let name_length = usize::try_from(index.get_u32_le()).map_err(ClientError::other)?;
            if name_length > index.len() {
                return Err(ClientErrorKind::PackedBlobError(
                    "truncated item identifier".to_string(),
                )
                .into());
            }
            let identifier = if name_length == 0 {
                None
            } else {
                let (name, remaining) = index.split_at(name_length);
                index = remaining;
                let name = std::str::from_utf8(name).map_err(|_| {
                    ClientErrorKind::PackedBlobError(
                        "item identifier is not valid UTF-8".to_string(),
                    )
                })?;
                if !identifiers.insert(name) {
                    return Err(ClientErrorKind::PackedBlobError(format!(
                        "duplicate identifier {name:?}"
                    ))
                    .into());
                }
                Some(name.to_string())
            };
            items.push(PackedItem {
                item_id,
                offset,
                // The last item ends at the pack boundary. The next entry updates this length.
                length: pack_size - offset,
                identifier,
            });
        }
        if !index.is_empty() {
            return Err(ClientErrorKind::PackedBlobError(
                "trailing bytes in pack index".to_string(),
            )
            .into());
        }
        Ok(items)
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use walrus_core::{DEFAULT_ENCODING, encoding::EncodingConfig};

    use super::*;

    fn decode_index(pack: &[u8]) -> ClientResult<Vec<PackedItem>> {
        let pack_size = pack.len() as u64;
        let header = PackHeader::decode(pack, pack_size)?;
        let index_size = usize::try_from(header.index_size).map_err(ClientError::other)?;
        let end = HEADER_SIZE + index_size;
        header.decode_items(&pack[HEADER_SIZE..end], pack_size)
    }

    #[test]
    fn pack_preserves_item_bytes_and_hashes() -> anyhow::Result<()> {
        let items = [
            Vec::new(),
            b"first".to_vec(),
            Vec::new(),
            b"first".to_vec(),
            Vec::new(),
        ];
        let inputs = items
            .iter()
            .map(|data| PackedBlobInput {
                data: data.clone(),
                identifier: None,
            })
            .collect();
        let (pack, references) = pack_items(inputs, 1024)?;
        assert!(pack.starts_with(MAGIC));
        assert_eq!(references[1].item_id, references[3].item_id);

        assert_eq!(decode_index(&pack)?, references);
        for (item, reference) in items.iter().zip(&references) {
            let start = usize::try_from(reference.offset)?;
            let length = usize::try_from(reference.length)?;
            assert_eq!(&pack[start..start + length], item);
        }
        Ok(())
    }

    #[test]
    fn rejects_invalid_item_offsets() -> anyhow::Result<()> {
        let inputs = (0..3)
            .map(|_| PackedBlobInput {
                data: b"payload".to_vec(),
                identifier: None,
            })
            .collect();
        let (pack, references) = pack_items(inputs, 1024)?;
        let cases = [
            (0, references[0].offset + 1, "first item offset"),
            (
                1,
                pack.len() as u64 + 1,
                "item offset exceeds the pack size",
            ),
            (
                2,
                references[1].offset - 1,
                "item offsets must be nondecreasing",
            ),
        ];
        for (item_index, offset, expected_error) in cases {
            let mut invalid_pack = pack.clone();
            let offset_position = HEADER_SIZE + item_index * MIN_ENTRY_SIZE + 32;
            invalid_pack[offset_position..offset_position + 8]
                .copy_from_slice(&offset.to_le_bytes());

            let error = decode_index(&invalid_pack).expect_err("item offset is invalid");
            assert!(error.to_string().contains(expected_error));
        }
        Ok(())
    }

    #[test]
    fn preserves_optional_identifiers_and_rejects_truncated_names() -> anyhow::Result<()> {
        let mut items = Vec::new();
        for identifier in [Some("résumé.pdf"), None, Some("copy.pdf")] {
            items.push(PackedBlobInput {
                data: b"same bytes".to_vec(),
                identifier: identifier.map(str::to_string),
            });
        }
        let (mut pack, references) = pack_items(items, 1024)?;
        assert!(pack.starts_with(MAGIC));
        let listed = decode_index(&pack)?;
        assert_eq!(listed, references);
        assert_eq!(listed[0].identifier.as_deref(), Some("résumé.pdf"));
        assert_eq!(listed[1].identifier, None);
        assert_eq!(listed[2].identifier.as_deref(), Some("copy.pdf"));
        assert_eq!(listed[0].item_id, listed[2].item_id);
        for item in listed {
            let start = usize::try_from(item.offset)?;
            let length = usize::try_from(item.length)?;
            assert_eq!(&pack[start..start + length], b"same bytes");
        }

        let name_length_offset = HEADER_SIZE + 32 + 8;
        pack[name_length_offset..name_length_offset + 4].copy_from_slice(&u32::MAX.to_le_bytes());
        let error = decode_index(&pack).expect_err("the identifier extends past the index");
        assert!(error.to_string().contains("truncated item identifier"));
        Ok(())
    }

    #[test]
    fn rejects_duplicate_identifiers() {
        let items = vec![
            PackedBlobInput {
                data: vec![1],
                identifier: Some("receipt.pdf".to_string()),
            },
            PackedBlobInput {
                data: vec![2],
                identifier: Some("receipt.pdf".to_string()),
            },
        ];
        let error = pack_items(items, 1024).expect_err("identifiers must be unique");
        assert!(error.to_string().contains("duplicate identifier"));
    }

    #[test]
    fn reads_item_across_encoded_slivers_in_large_pack() -> anyhow::Result<()> {
        let config = EncodingConfig::new(NonZeroU16::new(35).expect("nonzero shard count"));
        let encoding = config.get_for_type(DEFAULT_ENCODING);
        let mut items = Vec::new();
        for i in 0..10_000_u32 {
            let mut item = vec![0; 128];
            item[..4].copy_from_slice(&i.to_le_bytes());
            items.push(PackedBlobInput {
                data: item,
                identifier: None,
            });
        }

        let (pack, references) = pack_items(items, encoding.max_blob_size())?;
        let pack_size = pack.len() as u64;
        let sliver_size =
            encoding.sliver_size_for_blob::<walrus_core::encoding::Primary>(pack_size)?;
        let sliver_size = u64::from(sliver_size.get());
        let crossing = references
            .iter()
            .find(|item| item.offset / sliver_size != (item.offset + item.length - 1) / sliver_size)
            .expect("an item crosses a primary sliver boundary");
        let listed = decode_index(&pack)?;
        let item = listed
            .iter()
            .find(|item| item.item_id == crossing.item_id)
            .expect("item is in the index");
        assert_eq!(item, crossing);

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
