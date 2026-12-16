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

//! Single-writer, unpartitioned Iceberg V2 export. Each COPY owns a fresh directory.
use std::fmt::Display;
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use clap::Parser;
use common_error::ext::BoxedError;
use common_telemetry::info;
use iceberg::arrow::arrow_schema_to_schema;
use iceberg::io::FileIO;
use iceberg::spec::{
    DataContentType, DataFile, DataFileBuilder, DataFileFormat, FormatVersion, ManifestList,
    ManifestListWriter, ManifestWriterBuilder, Operation, PartitionSpec, Schema, Snapshot,
    SortOrder, Struct, Summary, TableMetadata, TableMetadataBuilder,
};
use parquet::arrow::async_reader::AsyncFileReader;
use parquet::arrow::parquet_to_arrow_schema;
use snafu::ensure;
use uuid::Uuid;

use super::data::{CopyOptions, build_copy_target, execute_copy_database};
use super::error::{Error, IcebergSnafu, Result};
use super::manifest::{DataFormat, TimeRange};
use crate::Tool;
use crate::common::ObjectStoreConfig;
use crate::data::path::{data_dir_for_schema_chunk, encode_path_segment};
use crate::data::snapshot_storage::{OpenDalStorage, SnapshotStorage, validate_snapshot_uri};
use crate::database::DatabaseClient;

#[derive(Debug, Clone, Parser)]
pub struct IcebergCommand {
    /// GreptimeDB HTTP address.
    #[clap(long)]
    addr: String,
    /// Persistent warehouse URI, shared by the CLI and server.
    #[clap(long)]
    to: String,
    #[clap(long, default_value = "greptime")]
    catalog: String,
    #[clap(long, default_value = "public", value_delimiter = ',')]
    schemas: Vec<String>,
    #[clap(long)]
    start_time: String,
    #[clap(long)]
    end_time: String,
    #[clap(long)]
    auth_basic: Option<String>,
    #[clap(long, default_value = "1")]
    parallelism: usize,
    #[clap(flatten)]
    storage: ObjectStoreConfig,
}

#[async_trait]
impl Tool for IcebergCommand {
    async fn do_work(&self) -> std::result::Result<(), BoxedError> {
        self.run().await.map_err(BoxedError::new)
    }
}

impl IcebergCommand {
    async fn run(&self) -> Result<()> {
        validate_snapshot_uri(&self.to)?;
        let root = self.to.trim_end_matches('/');
        let time_range = TimeRange::parse(Some(&self.start_time), Some(&self.end_time))?;
        ensure!(
            time_range.start < time_range.end && self.parallelism > 0,
            IcebergSnafu {
                reason: "expected a nonempty time window and positive parallelism"
            }
        );
        let options = CopyOptions {
            format: DataFormat::Parquet,
            time_range,
            parallelism: self.parallelism,
            packed: false,
            iceberg: true,
        };
        let client = DatabaseClient::new(
            self.addr.clone(),
            self.catalog.clone(),
            self.auth_basic.clone(),
            Duration::from_secs(300),
            None,
            false,
        );
        let storage = OpenDalStorage::from_uri(root, &self.storage)?;
        let run = format!("runs/{}", Uuid::new_v4());
        let mut seen = std::collections::HashSet::new();
        for schema in &self.schemas {
            ensure!(
                !schema.is_empty() && seen.insert(schema),
                IcebergSnafu {
                    reason: format!("empty or repeated schema: {schema}")
                }
            );
        }
        for schema in &self.schemas {
            let prefix = format!("{run}/{}", data_dir_for_schema_chunk(schema, 0));
            storage.create_dir_all(&prefix).await?;
            let target = build_copy_target(&format!("{root}/{run}"), &self.storage, schema, 0)?;
            execute_copy_database(&client, &self.catalog, schema, &target, &options).await?;
            for path in storage.list_files_recursive(&prefix).await? {
                let Some(name) = path
                    .strip_prefix(&prefix)
                    .and_then(|s| s.strip_suffix(".parquet"))
                else {
                    continue;
                };
                ensure!(
                    !name.is_empty() && !name.contains('/'),
                    IcebergSnafu {
                        reason: format!("invalid COPY file {path}")
                    }
                );
                let table = format!(
                    "{}/{}",
                    encode_path_segment(schema),
                    encode_path_segment(name)
                );
                append(&storage, root, &table, &path).await?;
            }
        }
        Ok(())
    }
}

async fn append(storage: &OpenDalStorage, root: &str, table: &str, path: &str) -> Result<()> {
    let (schema, file) = read_data_file(storage, root, path).await?;
    let dir = format!("{table}/metadata");
    let hint = format!("{dir}/version-hint.text");
    let location = format!("{root}/{table}");
    let (metadata, previous, version) = match storage.read_file_if_exists(&hint).await? {
        Some(bytes) => {
            let n = std::str::from_utf8(&bytes)
                .map_err(failure)?
                .trim()
                .parse::<u64>()
                .map_err(failure)?;
            ensure!(
                n > 0 && n < u64::MAX,
                IcebergSnafu {
                    reason: format!("invalid version for {table}")
                }
            );
            let old = format!("{dir}/v{n}.metadata.json");
            let meta: TableMetadata =
                serde_json::from_slice(&storage.read_file(&old).await?).map_err(failure)?;
            (meta, Some(format!("{root}/{old}")), n + 1)
        }
        None => {
            ensure!(
                storage
                    .list_files_recursive(&format!("{dir}/"))
                    .await?
                    .is_empty(),
                IcebergSnafu {
                    reason: format!("missing version pointer for {table}")
                }
            );
            let meta = TableMetadataBuilder::new(
                schema.clone(),
                PartitionSpec::unpartition_spec(),
                SortOrder::unsorted_order(),
                location.clone(),
                FormatVersion::V2,
                Default::default(),
            )
            .map_err(failure)?
            .build()
            .map_err(failure)?
            .metadata;
            (meta, None, 1)
        }
    };
    ensure!(
        metadata.location() == location
            && metadata.format_version() == FormatVersion::V2
            && metadata.default_partition_spec().is_unpartitioned()
            && metadata.current_schema().as_struct() == schema.as_struct(),
        IcebergSnafu {
            reason: format!("incompatible table, schema or field IDs for {table}")
        }
    );
    let snapshot = write_manifests(storage, root, &dir, &metadata, file).await?;
    let id = snapshot.snapshot_id();
    let next = metadata
        .into_builder(previous)
        .set_branch_snapshot(snapshot, "main")
        .map_err(failure)?
        .build()
        .map_err(failure)?
        .metadata;
    let json = serde_json::to_vec(&next).map_err(failure)?;
    storage
        .write_file(&format!("{dir}/v{version}.metadata.json"), json)
        .await?;
    storage.publish_version(&hint, version).await?;
    info!("Published Iceberg table {table}, version {version}, snapshot {id}");
    Ok(())
}

/// Read only the physical Parquet footer. Embedded Arrow metadata must not hide missing field IDs.
async fn read_data_file(
    storage: &OpenDalStorage,
    root: &str,
    path: &str,
) -> Result<(Schema, DataFile)> {
    let metadata = storage
        .parquet_reader(path.to_string())
        .get_metadata(None)
        .await
        .map_err(failure)?;
    let footer = metadata.file_metadata();
    let arrow = parquet_to_arrow_schema(footer.schema_descr(), None).map_err(failure)?;
    for (index, field) in footer
        .schema_descr()
        .root_schema()
        .get_fields()
        .iter()
        .enumerate()
    {
        let info = field.get_basic_info();
        ensure!(
            info.has_id() && info.id() as usize == index + 1,
            IcebergSnafu {
                reason: format!("missing or invalid field ID for {path}: {}", info.name())
            }
        );
    }
    let schema = arrow_schema_to_schema(&arrow).map_err(failure)?;
    let size = storage
        .file_size(path)
        .await?
        .ok_or_else(|| failure(format!("missing COPY file {path}")))?;
    let file = DataFileBuilder::default()
        .content(DataContentType::Data)
        .file_format(DataFileFormat::Parquet)
        .file_path(format!("{root}/{path}"))
        .file_size_in_bytes(size)
        .record_count(u64::try_from(footer.num_rows()).map_err(failure)?)
        .partition_spec_id(0)
        .partition(Struct::empty())
        .build()
        .map_err(failure)?;
    Ok((schema, file))
}

async fn write_manifests(
    storage: &OpenDalStorage,
    root: &str,
    dir: &str,
    metadata: &TableMetadata,
    file: DataFile,
) -> Result<Snapshot> {
    let id = rand::random_range(1..i64::MAX);
    let parent = metadata.current_snapshot_id();
    let sequence = metadata.next_sequence_number();
    // Buffer only the two small Avro metadata files. All persistent I/O uses the
    // same rooted storage and credentials as COPY, including on remote backends.
    let io = FileIO::new_with_memory();
    let manifest = format!("{dir}/{id}.avro");
    let output = io
        .new_output(format!("{root}/{manifest}"))
        .map_err(failure)?;
    let mut writer = ManifestWriterBuilder::new(
        output,
        Some(id),
        metadata.current_schema().clone(),
        metadata.default_partition_spec().as_ref().clone(),
    )
    .build_v2_data();
    writer.add_file(file, sequence).map_err(failure)?;
    let entry = writer.write_manifest_file().await.map_err(failure)?;
    let list = format!("{dir}/snap-{id}.avro");
    let location = format!("{root}/{list}");
    let output = io.new_output(&location).map_err(failure)?;
    let mut writer = ManifestListWriter::v2(
        output.writer().await.map_err(failure)?,
        id,
        parent,
        sequence,
    );
    writer
        .add_manifests(std::iter::once(entry))
        .map_err(failure)?;
    if let Some(previous) = metadata.current_snapshot() {
        let prefix = format!("{root}/{dir}/");
        let name = previous
            .manifest_list()
            .strip_prefix(&prefix)
            .filter(|s| !s.contains('/'))
            .ok_or_else(|| failure("invalid previous manifest list path"))?;
        let bytes = storage.read_file(&format!("{dir}/{name}")).await?;
        let old = ManifestList::parse_with_version(&bytes, FormatVersion::V2).map_err(failure)?;
        writer
            .add_manifests(old.consume_entries().into_iter())
            .map_err(failure)?;
    }
    writer.close().await.map_err(failure)?;
    for path in [&manifest, &list] {
        let bytes = io
            .new_input(format!("{root}/{path}"))
            .map_err(failure)?
            .read()
            .await
            .map_err(failure)?;
        storage.write_file(path, bytes.to_vec()).await?;
    }
    Ok(Snapshot::builder()
        .with_snapshot_id(id)
        .with_parent_snapshot_id(parent)
        .with_sequence_number(sequence)
        .with_timestamp_ms(Utc::now().timestamp_millis())
        .with_manifest_list(location)
        .with_schema_id(metadata.current_schema_id())
        .with_summary(Summary {
            operation: Operation::Append,
            additional_properties: Default::default(),
        })
        .build())
}

fn failure(reason: impl Display) -> Error {
    IcebergSnafu {
        reason: reason.to_string(),
    }
    .build()
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datatypes::arrow::array::{Int32Array, RecordBatch};
    use datatypes::arrow::datatypes::{DataType, Field, Schema as ArrowSchema};
    use parquet::arrow::ArrowWriter;
    use url::Url;

    use super::*;

    fn parquet(field_id: i32) -> Vec<u8> {
        let field = Field::new("value", DataType::Int32, false)
            .with_metadata([("PARQUET:field_id".to_string(), field_id.to_string())].into());
        let schema = Arc::new(ArrowSchema::new(vec![field]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(Int32Array::from(vec![1, 2]))])
                .unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, None).unwrap();
        writer.write(&batch).unwrap();
        writer.into_inner().unwrap()
    }

    #[tokio::test]
    async fn append_reloads_table_and_reuses_previous_manifest() {
        let dir = tempfile::tempdir().unwrap();
        let url = Url::from_directory_path(dir.path()).unwrap();
        let root = url.as_str().trim_end_matches('/');
        let table = "public/cpu";
        let storage = OpenDalStorage::from_file_uri(root).unwrap();
        for day in 1..=2 {
            let file = format!("day{day}.parquet");
            storage.write_file(&file, parquet(1)).await.unwrap();
            append(&storage, root, table, &file).await.unwrap();
        }
        let read = |n| async move {
            let storage = OpenDalStorage::from_file_uri(root).unwrap();
            let path = format!("{table}/metadata/v{n}.metadata.json");
            serde_json::from_slice::<TableMetadata>(&storage.read_file(&path).await.unwrap())
                .unwrap()
        };
        let first = read(1).await;
        let second = read(2).await;
        assert_eq!(first.uuid(), second.uuid());
        assert_eq!(first.current_schema(), second.current_schema());
        assert_eq!(second.snapshots().len(), 2);
        assert_eq!(
            second.current_snapshot().unwrap().parent_snapshot_id(),
            first.current_snapshot_id()
        );
        let manifests = |meta: TableMetadata| async move {
            let storage = OpenDalStorage::from_file_uri(root).unwrap();
            let path = meta
                .current_snapshot()
                .unwrap()
                .manifest_list()
                .strip_prefix(root)
                .unwrap()
                .trim_start_matches('/');
            ManifestList::parse_with_version(
                &storage.read_file(path).await.unwrap(),
                FormatVersion::V2,
            )
            .unwrap()
        };
        let old = manifests(first).await;
        let new = manifests(second).await;
        assert_eq!(old.entries().len(), 1);
        assert_eq!(new.entries().len(), 2);
        assert_eq!(
            old.entries()[0].manifest_path,
            new.entries()[1].manifest_path
        );
        storage.write_file("bad.parquet", parquet(2)).await.unwrap();
        assert!(append(&storage, root, table, "bad.parquet").await.is_err());
        assert_eq!(
            storage
                .read_text("public/cpu/metadata/version-hint.text")
                .await
                .unwrap(),
            "2"
        );
    }
}
