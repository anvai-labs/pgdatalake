//! Strings that a file stores as plain byte arrays. The Iceberg schema says
//! that a column is a string, and some writers leave the annotation out that
//! says so in Parquet. The bytes of such a column are its text.
//!
//! The Parquet decoder can be told to hand out a byte array as a string, but
//! it then checks no value: it does so only where the file has the annotation.
//! So the column is decoded as it is stored and checked here.

use arrow::array::{ArrayRef, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use std::sync::Arc;

/// Whether a column of this type holds the bytes of a string without the
/// annotation. Fixed-length bytes are another type, a uuid for example.
pub(super) fn holds(stored: &DataType) -> bool {
    *stored == DataType::Binary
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
