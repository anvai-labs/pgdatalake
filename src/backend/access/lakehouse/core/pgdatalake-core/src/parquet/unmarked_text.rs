//! Strings that a file stores as plain byte arrays. The Iceberg schema says
//! that a column is a string, and some writers leave the annotation out that
//! says so in Parquet. The bytes of such a column are its text.
//!
//! The Parquet decoder can be told to hand out a byte array as a string, but
//! it then checks no value: it does so only where the file has the annotation
//! `STRING` or `UTF8`. So the column is decoded as it is stored and checked
//! here, before anything takes it for a `&str`. Two more kinds of column go the
//! same way, since the decoder takes them for strings without a full check.
//! It does not check `JSON`. And it checks the values of a page in
//! `DELTA_LENGTH_BYTE_ARRAY` joined together, so that two of them can share
//! a character.

use super::{BufferPermit, IcebergFields, PhysicalProjection, StorageError};
use crate::catalog::metadata::IcebergType;
use arrow::array::{ArrayRef, AsArray, StringArray};
use arrow::datatypes::{DataType, Field, FieldRef, Schema, SchemaRef};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};
use parquet::basic::{ConvertedType, Encoding, LogicalType, Type as Physical};
use parquet::errors::ParquetError;
use parquet::file::metadata::{
    ColumnChunkMetaData, FileMetaData, ParquetMetaData, ParquetMetaDataBuilder,
};
use parquet::schema::types::{SchemaDescriptor, Type};
use std::sync::Arc;

/// Whether a column of this type holds the bytes of a string without the
/// annotation. Fixed-length bytes are another type, a uuid for example.
pub(super) fn holds(stored: &DataType) -> bool {
    *stored == DataType::Binary
}

/// What stands for the annotation in the metadata that a read goes by: its
/// number in the format, as one the library does not know.
const STRING: LogicalType = LogicalType::_Unknown { field_id: 1 };
const JSON: LogicalType = LogicalType::_Unknown { field_id: 12 };

/// The metadata with the annotation taken from each top-level column whose
/// text the library would not check, so that the decoder gives its bytes and
/// [`read`] can check them. They stay text for every read ([`is_marked`]), as
/// the file says so. The chunks keep the annotation for their bounds.
pub(super) fn unchecked_as_bytes(
    metadata: ParquetMetaData,
) -> Result<ParquetMetaData, ParquetError> {
    let file = metadata.file_metadata();
    let schema = file.schema_descr();
    let mut fields = schema.root_schema().get_fields().to_vec();
    let mut found = false;
    for leaf in 0..schema.num_columns() {
        let field = &mut fields[schema.get_column_root_idx(leaf)];
        if !field.is_primitive() || field.get_physical_type() != Physical::BYTE_ARRAY {
            continue;
        }
        let info = field.get_basic_info();
        // The values of such a page are checked joined together.
        let joined = |chunk: &ColumnChunkMetaData| {
            let encodings = chunk.encodings_mask();
            encodings.is_set(Encoding::DELTA_LENGTH_BYTE_ARRAY)
        };
        let mut groups = metadata.row_groups().iter();
        let mark = match info.converted_type() {
            ConvertedType::JSON => JSON,
            ConvertedType::UTF8 if groups.any(|group| joined(group.column(leaf))) => STRING,
            _ => continue,
        };
        let bytes = Type::primitive_type_builder(field.name(), Physical::BYTE_ARRAY)
            .with_repetition(info.repetition())
            .with_logical_type(Some(mark))
            .with_id(info.has_id().then(|| info.id()))
            .build()?;
        *field = Arc::new(bytes);
        found = true;
    }
    if !found {
        return Ok(metadata);
    }
    let root = Type::group_type_builder(schema.root_schema().name()).with_fields(fields);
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

/// Whether the file says that this column of bytes is text.
pub(super) fn is_marked(field: &Type) -> bool {
    let mark = field.get_basic_info().logical_type_ref();
    mark == Some(&STRING) || mark == Some(&JSON)
}

/// The type of a column as the file means it.
pub(super) fn meant<'a>(field: &Type, stored: &'a DataType) -> &'a DataType {
    if is_marked(field) {
        &DataType::Utf8
    } else {
        stored
    }
}

/// Whether these are the bytes of a column that the schema calls a string.
pub(super) fn is_string(name: &str, stored: &DataType, fields: &IcebergFields) -> bool {
    holds(stored) && matches!(fields.get(name), Some((_, IcebergType::String)))
}

/// The columns of a file that hold text in this way.
pub(super) struct Columns {
    /// Their place among the roots of the file, or in a decoded batch.
    pub(super) roots: Vec<usize>,
    _credit: BufferPermit,
}

impl Columns {
    /// `stored` with the type of text for each root of bytes that is `text`.
    pub(super) fn find(
        stored: &SchemaRef,
        text: impl Fn(usize) -> bool,
    ) -> Result<(SchemaRef, Option<Self>), StorageError> {
        let fields = stored.fields();
        let found = || (0..fields.len()).filter(|&i| holds(fields[i].data_type()) && text(i));
        let count = found().count();
        if count == 0 {
            return Ok((Arc::clone(stored), None));
        }
        let names: usize = found().map(|i| fields[i].name().len()).sum();
        let bytes = count * (size_of::<usize>() + size_of::<Field>())
            + fields.len() * size_of::<FieldRef>()
            + names;
        let credit = BufferPermit::exact(bytes as u64)?;
        let mut roots = Vec::with_capacity(count);
        roots.extend(found());
        let seen = as_text(stored, &roots);
        Ok((
            seen,
            Some(Self {
                roots,
                _credit: credit,
            }),
        ))
    }

    /// The same columns by their place in a batch of this projection.
    pub(super) fn in_batch(mut self, projection: &PhysicalProjection) -> Self {
        self.roots
            .retain(|root| projection.roots.binary_search(root).is_ok());
        for root in &mut self.roots {
            *root = projection.rank(*root);
        }
        self
    }
}

/// `schema` with the type of text for these fields.
pub(super) fn as_text(schema: &Schema, columns: &[usize]) -> SchemaRef {
    let mut fields = schema.fields().to_vec();
    for &column in columns {
        let field: &Field = &fields[column];
        fields[column] = Arc::new(field.clone().with_data_type(DataType::Utf8));
    }
    let metadata = schema.metadata().clone();
    Arc::new(Schema::new_with_metadata(fields, metadata))
}

/// `batch` with these columns as text, where they are not text yet. The text
/// shares the buffers of the bytes. The error names the first column that is
/// no text.
pub(super) fn read(batch: RecordBatch, columns: &[usize]) -> Result<RecordBatch, String> {
    let rows = batch.num_rows();
    let (schema, mut arrays, _) = batch.into_parts();
    for &column in columns {
        if !holds(arrays[column].data_type()) {
            continue;
        }
        arrays[column] = text(&arrays[column]).ok_or_else(|| {
            format!(
                "field {:?} is an Iceberg String and holds bytes that are not valid UTF-8",
                schema.field(column).name()
            )
        })?;
    }
    let options = RecordBatchOptions::new().with_row_count(Some(rows));
    RecordBatch::try_new_with_options(as_text(&schema, columns), arrays, &options)
        .map_err(|error| error.to_string())
}

fn text(stored: &ArrayRef) -> Option<ArrayRef> {
    let bytes = stored.as_binary_opt::<i32>()?;
    let text = StringArray::try_from_binary(bytes.clone()).ok()?;
    Some(Arc::new(text))
}

#[cfg(test)]
mod tests;
