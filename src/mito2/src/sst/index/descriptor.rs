// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Per-blob type information for rebuilt and newly written SST indexes.

use std::collections::{BTreeMap, HashMap};

use datatypes::prelude::ConcreteDataType;
use index::target::IndexTarget;
use puffin::blob_metadata::BlobMetadata;
use puffin::file_metadata::FileMetadata;
use serde::{Deserialize, Serialize};

const DESCRIBED_PREFIX: &str = "greptime-described.";
const DESCRIPTOR_PROPERTY: &str = "greptime.index-descriptor";

/// The prefix distinguishes blobs with a type descriptor from legacy blobs.
/// The rest of the key still identifies the index kind, backend and optional target.
pub fn described_blob_key(legacy_key: &str) -> String {
    format!("{DESCRIBED_PREFIX}{legacy_key}")
}

/// Immutable description of the targets actually encoded in one Puffin blob.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct IndexDescriptor {
    targets: Vec<IndexedTarget>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct IndexedTarget {
    target: IndexTarget,
    data_type: ConcreteDataType,
}

impl IndexDescriptor {
    /// Creates a descriptor from the completed targets, in stable target order.
    pub fn new(targets: BTreeMap<IndexTarget, ConcreteDataType>) -> Self {
        Self {
            targets: targets
                .into_iter()
                .map(|(target, data_type)| IndexedTarget { target, data_type })
                .collect(),
        }
    }

    /// Adds the descriptor to the properties passed to put_blob or put_dir,
    /// preserving backend-specific properties.
    pub fn write_to(&self, properties: &mut HashMap<String, String>) -> serde_json::Result<()> {
        if self.targets.is_empty() {
            return Err(serde::ser::Error::custom("index descriptor has no targets"));
        }
        properties.insert(DESCRIPTOR_PROPERTY.into(), serde_json::to_string(self)?);
        Ok(())
    }

    /// Iterates the logical type actually encoded for each indexed target.
    pub fn targets(&self) -> impl Iterator<Item = (&IndexTarget, &ConcreteDataType)> {
        self.targets
            .iter()
            .map(|item| (&item.target, &item.data_type))
    }

    /// Returns the encoding type of a target in this blob.
    pub(crate) fn data_type(&self, target: &IndexTarget) -> Option<&ConcreteDataType> {
        let index = self
            .targets
            .binary_search_by(|entry| entry.target.cmp(target))
            .ok()?;
        Some(&self.targets[index].data_type)
    }

    /// Reads the descriptor after the caller has selected the described blob key.
    pub fn from_properties(properties: &HashMap<String, String>) -> Option<Self> {
        let mut descriptor: Self =
            serde_json::from_str(properties.get(DESCRIPTOR_PROPERTY)?).ok()?;
        descriptor
            .targets
            .sort_unstable_by(|a, b| a.target.cmp(&b.target));
        if descriptor.targets.is_empty()
            || descriptor
                .targets
                .windows(2)
                .any(|pair| pair[0].target == pair[1].target)
        {
            return None;
        }
        Some(descriptor)
    }
}

/// Lookup within one immutable Puffin footer. Duplicate keys are ambiguous.
#[derive(Default)]
pub(crate) struct IndexBlobs<'a> {
    legacy: HashMap<&'a str, Option<&'a BlobMetadata>>,
    described: HashMap<&'a str, Option<&'a BlobMetadata>>,
}

impl<'a> IndexBlobs<'a> {
    pub(crate) fn new(footer: &'a FileMetadata) -> Self {
        let mut blobs = Self::default();
        for blob in &footer.blobs {
            let (keys, key) = match blob.blob_type.strip_prefix(DESCRIBED_PREFIX) {
                Some(key) => (&mut blobs.described, key),
                None => (&mut blobs.legacy, blob.blob_type.as_str()),
            };
            keys.entry(key)
                .and_modify(|entry| *entry = None)
                .or_insert(Some(blob));
        }
        blobs
    }

    /// Prefer the described key even when its metadata is malformed.
    pub(crate) fn get(&self, legacy: &str) -> Option<&'a BlobMetadata> {
        self.described
            .get(legacy)
            .or_else(|| self.legacy.get(legacy))
            .copied()
            .flatten()
    }

    /// The caller has already checked compatibility when preparing the predicates.
    pub(crate) fn payload_key<'b>(&'b self, legacy: &'b str) -> &'b str {
        self.get(legacy)
            .map_or(legacy, |blob| blob.blob_type.as_str())
    }
}

#[cfg(test)]
mod tests {
    use puffin::blob_metadata::BlobMetadata;

    use super::*;

    const LEGACY_KEY: &str = super::super::inverted_index::INDEX_BLOB_TYPE;
    const FIXTURE: &str =
        include_str!("../../../../../tests/compatibility/puffin/index_descriptor/blob.json");

    #[test]
    fn test_puffin_index_descriptor_fixture() {
        let blob: BlobMetadata = serde_json::from_str(FIXTURE).unwrap();
        let targets = BTreeMap::from([
            (
                IndexTarget::ColumnId(1),
                ConcreteDataType::timestamp_microsecond_datatype(),
            ),
            (
                IndexTarget::new_json_path(7, vec!["a".into()]).unwrap(),
                ConcreteDataType::decimal128_datatype(18, 6),
            ),
            (
                IndexTarget::new_json_path(7, vec!["b".into(), "c".into()]).unwrap(),
                ConcreteDataType::timestamp_millisecond_datatype(),
            ),
        ]);
        let descriptor = IndexDescriptor::new(targets.clone());
        let mut properties = HashMap::from([("backend".into(), "fixture".into())]);
        descriptor.write_to(&mut properties).unwrap();
        assert_eq!(blob.blob_type, described_blob_key(LEGACY_KEY));
        assert_eq!(properties, blob.properties);
        let read = IndexDescriptor::from_properties(&blob.properties).unwrap();
        assert!(read.targets().eq(targets.iter()));
    }

    #[tokio::test]
    async fn test_puffin_index_descriptor_old_reader_fixture() {
        use puffin::file_format::reader::{AsyncReader, PuffinFileReader};

        let bytes = include_bytes!(
            "../../../../../tests/compatibility/puffin/index_descriptor/old-reader.puffin"
        );
        let metadata = PuffinFileReader::new(bytes.to_vec())
            .metadata()
            .await
            .unwrap();
        let [blob] = metadata.blobs.as_slice() else {
            panic!("expected exactly one described blob");
        };
        assert_eq!(blob.blob_type, described_blob_key(LEGACY_KEY));
        let descriptor = IndexDescriptor::new(BTreeMap::from([(
            IndexTarget::ColumnId(0),
            ConcreteDataType::int64_datatype(),
        )]));
        assert_eq!(
            IndexDescriptor::from_properties(&blob.properties),
            Some(descriptor)
        );
    }

    #[test]
    fn test_puffin_index_descriptor_missing_or_invalid() {
        let mut blob: BlobMetadata = serde_json::from_str(FIXTURE).unwrap();
        let json = blob.properties.remove(DESCRIPTOR_PROPERTY).unwrap();
        assert!(IndexDescriptor::from_properties(&blob.properties).is_none());
        for invalid in [
            "{".into(),
            r#"{"targets":[]}"#.into(),
            json.replace("\"path\":[\"b\",\"c\"]", "\"path\":[\"a\"]"),
        ] {
            blob.properties.insert(DESCRIPTOR_PROPERTY.into(), invalid);
            assert!(IndexDescriptor::from_properties(&blob.properties).is_none());
        }
    }
}
