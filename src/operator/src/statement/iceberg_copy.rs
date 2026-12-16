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

//! Lossless, flat Parquet projection for Iceberg V2 and V3.
use std::collections::HashMap;
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::compute::{CastOptions, cast_with_options};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};
use client::OutputData;
use common_datasource::file_format::Format;
use common_datasource::parquet_writer::ParquetFileWriter;
use common_query::Output;
use common_recordbatch::{
    SendableRecordBatchMapper, map_json_type_to_string, map_json_type_to_string_schema,
};
use common_telemetry::warn;
use datatypes::prelude::{ConcreteDataType as Type, DataType as _};
use datatypes::types::TimestampType;
use futures::StreamExt;
use object_store::ObjectStore;
use snafu::ResultExt;
use table::table_reference::TableReference;

use crate::error::{self, Result};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Version {
    V2,
    V3,
}

pub(super) fn validate_options(
    options: &HashMap<String, String>,
    format: &Format,
) -> Result<Option<Version>> {
    let key = "iceberg_compatible";
    let Some(value) = options.get(key) else {
        return Ok(None);
    };
    if value.eq_ignore_ascii_case("false") {
        return Ok(None);
    }
    if !matches!(format, Format::Parquet(_)) {
        return error::InvalidCopyParameterSnafu { key, value }.fail();
    }
    if value.eq_ignore_ascii_case("true") {
        Ok(Some(Version::V2))
    } else if value.eq_ignore_ascii_case("v3") {
        Ok(Some(Version::V3))
    } else {
        error::InvalidCopyParameterSnafu { key, value }.fail()
    }
}

pub(super) fn schema(
    version: Version,
    source: &datatypes::schema::Schema,
    table: &TableReference<'_>,
) -> Option<SchemaRef> {
    let mut fields = Vec::new();
    for (index, column) in source.column_schemas().iter().enumerate() {
        let Some(target) = target_type(&column.data_type, version) else {
            warn!(
                "Skipping Iceberg export of {table}: column={}, type={}, reason=unsupported Iceberg {version:?} type",
                column.name, column.data_type
            );
            return None;
        };
        let field =
            Field::new(&column.name, target, column.is_nullable()).with_metadata(HashMap::from([
                ("PARQUET:field_id".to_string(), (index + 1).to_string()),
            ]));
        fields.push(field);
    }
    Some(Arc::new(Schema::new(fields)))
}

pub(super) async fn write(
    output: Output,
    schema: SchemaRef,
    store: ObjectStore,
    path: &str,
    table: TableReference<'_>,
) -> Result<usize> {
    let output = output
        .map_dictionary_to_values()
        .context(error::BuildRecordBatchSnafu)?;
    let stream = match output.data {
        OutputData::Stream(stream) => stream,
        OutputData::RecordBatches(batches) => batches.as_stream(),
        _ => {
            return error::UnexpectedSnafu {
                violated: "COPY expected a record batch stream",
            }
            .fail();
        }
    };
    let mut stream = Box::pin(SendableRecordBatchMapper::new(
        stream,
        map_json_type_to_string,
        map_json_type_to_string_schema,
    ));
    let mut writer = ParquetFileWriter::open_iceberg(schema.clone(), store, path)
        .await
        .context(error::WriteStreamToFileSnafu { path })?;
    let result = async {
        let mut rows = 0;
        while let Some(batch) = stream.next().await {
            let batch = batch
                .context(error::BuildRecordBatchSnafu)?
                .into_df_record_batch();
            let batch = match convert(&batch, schema.clone()) {
                Ok(batch) => batch,
                Err((index, reason)) => {
                    let column = batch.schema();
                    let field = column.field(index);
                    warn!(
                        "Skipping Iceberg export of {table}: column={}, type={}, reason={reason}",
                        field.name(),
                        field.data_type()
                    );
                    return Ok(None);
                }
            };
            rows += batch.num_rows();
            writer
                .write(batch, None)
                .await
                .context(error::WriteStreamToFileSnafu { path })?;
        }
        writer
            .finish(None)
            .await
            .context(error::WriteStreamToFileSnafu { path })?;
        Ok(Some(rows))
    }
    .await;
    if let Ok(Some(rows)) = result {
        return Ok(rows);
    }
    writer
        .abort()
        .await
        .context(error::WriteStreamToFileSnafu { path })?;
    result.map(|_| 0)
}

fn target_type(source: &Type, version: Version) -> Option<DataType> {
    match source {
        Type::Boolean(_)
        | Type::Int32(_)
        | Type::Int64(_)
        | Type::Float32(_)
        | Type::Float64(_)
        | Type::Date(_) => Some(source.as_arrow_type()),
        Type::String(_) => Some(DataType::Utf8),
        Type::Binary(_) => Some(DataType::Binary),
        Type::Json(_) if !source.is_json2() => Some(DataType::Utf8),
        Type::Int8(_) | Type::Int16(_) | Type::UInt8(_) | Type::UInt16(_) => Some(DataType::Int32),
        Type::UInt32(_) => Some(DataType::Int64),
        Type::UInt64(_) => Some(DataType::Decimal128(20, 0)),
        Type::Timestamp(TimestampType::Nanosecond(_)) => {
            (version == Version::V3).then(|| source.as_arrow_type())
        }
        Type::Timestamp(_) => Some(DataType::Timestamp(TimeUnit::Microsecond, None)),
        _ => None,
    }
}

fn convert(
    batch: &RecordBatch,
    schema: SchemaRef,
) -> std::result::Result<RecordBatch, (usize, arrow::error::ArrowError)> {
    // Arrow safe=true would silently replace overflowing timestamps with NULL.
    let options = CastOptions {
        safe: false,
        ..Default::default()
    };
    let columns = batch
        .columns()
        .iter()
        .zip(schema.fields())
        .enumerate()
        .map(|(i, (array, field))| {
            if array.data_type() == field.data_type() {
                return Ok(array.clone());
            }
            cast_with_options(array, field.data_type(), &options).map_err(|e| (i, e))
        })
        .collect::<std::result::Result<Vec<_>, _>>()?;
    RecordBatch::try_new(schema, columns).map_err(|e| (0, e))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Decimal128Array, TimestampMillisecondArray, UInt64Array};

    #[test]
    fn compatibility_is_opt_in_and_parquet_only() {
        let format = Format::Parquet(Default::default());
        let mut options = HashMap::new();
        assert_eq!(validate_options(&options, &format).unwrap(), None);
        options.insert("iceberg_compatible".to_string(), "true".to_string());
        assert_eq!(
            validate_options(&options, &format).unwrap(),
            Some(Version::V2)
        );
        options.insert("iceberg_compatible".to_string(), "v3".to_string());
        assert_eq!(
            validate_options(&options, &format).unwrap(),
            Some(Version::V3)
        );
        assert!(validate_options(&options, &Format::Csv(Default::default())).is_err());
        options.insert("iceberg_compatible".to_string(), "yes".to_string());
        assert!(validate_options(&options, &format).is_err());
    }

    #[test]
    fn nanoseconds_require_v3() {
        let ns = Type::timestamp_nanosecond_datatype();
        assert!(target_type(&ns, Version::V2).is_none());
        assert_eq!(
            target_type(&ns, Version::V3),
            Some(DataType::Timestamp(TimeUnit::Nanosecond, None))
        );
    }

    #[tokio::test]
    async fn overflow_after_valid_batch_aborts_the_file() {
        use common_recordbatch::RecordBatches;
        use datatypes::schema::ColumnSchema;

        let dir = common_test_util::temp_dir::create_temp_dir("iceberg_overflow");
        let store = object_store::secure_fs::SecureFsRoot::open(dir.path())
            .unwrap()
            .build_operator();
        let table = TableReference::full("greptime", "public", "cpu");
        let source = Arc::new(datatypes::schema::Schema::new(vec![ColumnSchema::new(
            "ts",
            Type::timestamp_millisecond_datatype(),
            false,
        )]));
        let target = schema(Version::V2, &source, &table).unwrap();
        let batches = [1, i64::MAX]
            .into_iter()
            .map(|value| {
                let batch = RecordBatch::try_new(
                    source.arrow_schema().clone(),
                    vec![Arc::new(TimestampMillisecondArray::from(vec![value]))],
                )
                .unwrap();
                common_recordbatch::RecordBatch::from_df_record_batch(source.clone(), batch)
            })
            .collect();
        let output =
            Output::new_with_record_batches(RecordBatches::try_new(source, batches).unwrap());
        let rows = write(output, target, store, "cpu.parquet", table)
            .await
            .unwrap();
        assert_eq!(rows, 0);
        assert!(!dir.path().join("cpu.parquet").exists());
    }

    #[test]
    fn conversion_is_exact_or_fails() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("n", DataType::Decimal128(20, 0), false),
            Field::new(
                "ts",
                DataType::Timestamp(TimeUnit::Microsecond, None),
                false,
            ),
        ]));
        let input = |ts| {
            RecordBatch::try_from_iter(vec![
                (
                    "n",
                    Arc::new(UInt64Array::from(vec![u64::MAX])) as arrow::array::ArrayRef,
                ),
                (
                    "ts",
                    Arc::new(TimestampMillisecondArray::from(vec![ts])) as arrow::array::ArrayRef,
                ),
            ])
            .unwrap()
        };
        let result = convert(&input(123), schema.clone()).unwrap();
        assert_eq!(
            result
                .column(0)
                .as_any()
                .downcast_ref::<Decimal128Array>()
                .unwrap()
                .value(0),
            i128::from(u64::MAX)
        );
        assert_eq!(convert(&input(i64::MAX), schema).unwrap_err().0, 1);
    }
}
