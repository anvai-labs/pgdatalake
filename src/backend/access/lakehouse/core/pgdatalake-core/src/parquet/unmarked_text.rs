//! Strings that a file stores as plain byte arrays. The Iceberg schema says
//! that a column is a string, and some writers leave the annotation out that
//! says so in Parquet. The bytes of such a column are its text.
//!
//! The Parquet decoder can be told to hand out a byte array as a string, but
//! it then checks no value: it does so only where the file has the annotation
//! `STRING` or `UTF8`. So the column is decoded as it is stored and checked
//! here. `JSON` is such a case as well: the decoder takes it for a string and
//! does not check it.

use arrow::array::{ArrayRef, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use parquet::basic::{ConvertedType, Type as Physical};
use parquet::errors::ParquetError;
use parquet::file::metadata::{FileMetaData, ParquetMetaData, ParquetMetaDataBuilder};
use parquet::schema::types::{SchemaDescriptor, Type};
use std::sync::Arc;

/// Whether a column of this type holds the bytes of a string without the
/// annotation. Fixed-length bytes are another type, a uuid for example.
pub(super) fn holds(stored: &DataType) -> bool {
    *stored == DataType::Binary
}

/// The metadata with the annotation `JSON` taken from each top-level column,
/// so that the decoder gives its bytes and [`read`] can check them.
pub(super) fn unchecked_as_bytes(
    metadata: ParquetMetaData,
) -> Result<ParquetMetaData, ParquetError> {
    let file = metadata.file_metadata();
    let root = file.schema_descr().root_schema();
    let unchecked = |field: &Type| {
        field.is_primitive()
            && field.get_physical_type() == Physical::BYTE_ARRAY
            && field.get_basic_info().converted_type() == ConvertedType::JSON
    };
    let mut fields = root.get_fields().to_vec();
    if !fields.iter().any(|field| unchecked(field)) {
        return Ok(metadata);
    }
    for field in &mut fields {
        if unchecked(field) {
            let info = field.get_basic_info();
            let bytes = Type::primitive_type_builder(field.name(), Physical::BYTE_ARRAY)
                .with_repetition(info.repetition())
                .with_id(info.has_id().then(|| info.id()));
            *field = Arc::new(bytes.build()?);
        }
    }
    let root = Type::group_type_builder(root.name()).with_fields(fields);
    let file = FileMetaData::new(
        file.version(),
        file.num_rows(),
        file.created_by().map(str::to_owned),
        file.key_value_metadata().cloned(),
        Arc::new(SchemaDescriptor::new(Arc::new(root.build()?))),
        file.column_orders().cloned(),
    );
    let mut rest = metadata.into_builder();
    Ok(ParquetMetaDataBuilder::new(file)
        .set_row_groups(rest.take_row_groups())
        .set_page_index(rest.take_page_index())
        .build())
}

/// `batch` with these columns as text. The text shares the buffers of the
/// bytes. The error names the first column that is no text.
pub(super) fn read(batch: RecordBatch, columns: &[usize]) -> Result<RecordBatch, String> {
    let rows = batch.num_rows();
    let (schema, mut arrays, _) = batch.into_parts();
    let mut fields = schema.fields().to_vec();
    for &column in columns {
        let field: &Field = &fields[column];
        let text = text(&arrays[column]).ok_or_else(|| {
            format!(
                "field {:?} is an Iceberg String and holds bytes that are not valid UTF-8",
                field.name()
            )
        })?;
        fields[column] = Arc::new(field.clone().with_data_type(DataType::Utf8));
        arrays[column] = text;
    }
    let schema = Schema::new_with_metadata(fields, schema.metadata().clone());
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(Arc::new(schema), arrays, &options)
        .map_err(|error| error.to_string())
}

fn text(stored: &ArrayRef) -> Option<ArrayRef> {
    let bytes = stored.as_binary_opt::<i32>()?;
    let text = StringArray::try_from_binary(bytes.clone()).ok()?;
    Some(Arc::new(text))
}
