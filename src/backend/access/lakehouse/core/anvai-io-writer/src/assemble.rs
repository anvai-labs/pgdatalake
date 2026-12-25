//! Reassemble fragmented groups without retaining source allocations.
//! Parquet makes page decisions per write. Present exactly one batch per
//! row group on every path, even for single-row transport batches.
use arrow::array::{
    make_builder, Array, ArrayBuilder, BinaryArray, BinaryBuilder, BooleanArray, BooleanBuilder,
    Date32Array, Date32Builder, Decimal128Array, Decimal128Builder, FixedSizeBinaryArray,
    FixedSizeBinaryBuilder, Float32Array, Float32Builder, Float64Array, Float64Builder, Int32Array,
    Int32Builder, Int64Array, Int64Builder, StringArray, StringBuilder, Time64MicrosecondArray,
    Time64MicrosecondBuilder, TimestampMicrosecondArray, TimestampMicrosecondBuilder,
};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;

#[derive(Default)]
pub(super) struct Fragments(Vec<Box<dyn ArrayBuilder>>);

impl Fragments {
    pub(super) fn append(&mut self, batch: &RecordBatch) -> Result<(), String> {
        if self.0.is_empty() {
            self.0 = batch
                .columns()
                .iter()
                .map(|col| make_builder(col.data_type(), batch.num_rows()))
                .collect();
        }
        for (builder, col) in self.0.iter_mut().zip(batch.columns()) {
            append(builder.as_mut(), col.as_ref())?;
        }
        Ok(())
    }

    pub(super) fn finish(&mut self, schema: SchemaRef) -> Result<RecordBatch, String> {
        let columns = self
            .0
            .drain(..)
            .map(|mut builder| builder.finish())
            .collect();
        RecordBatch::try_new(schema, columns).map_err(|e| e.to_string())
    }
}

fn append(builder: &mut dyn ArrayBuilder, col: &dyn Array) -> Result<(), String> {
    macro_rules! copy {
        ($builder:ty, $source:ty) => {{
            let dst = builder
                .as_any_mut()
                .downcast_mut::<$builder>()
                .ok_or("invalid group builder")?;
            let src = col
                .as_any()
                .downcast_ref::<$source>()
                .ok_or("invalid Arrow array")?;
            dst.append_array(src)
        }};
    }
    match col.data_type() {
        DataType::Int32 => copy!(Int32Builder, Int32Array),
        DataType::Int64 => copy!(Int64Builder, Int64Array),
        DataType::Float32 => copy!(Float32Builder, Float32Array),
        DataType::Float64 => copy!(Float64Builder, Float64Array),
        DataType::Boolean => copy!(BooleanBuilder, BooleanArray),
        DataType::Date32 => copy!(Date32Builder, Date32Array),
        DataType::Time64(_) => copy!(Time64MicrosecondBuilder, Time64MicrosecondArray),
        DataType::Timestamp(..) => copy!(TimestampMicrosecondBuilder, TimestampMicrosecondArray),
        DataType::Decimal128(..) => copy!(Decimal128Builder, Decimal128Array),
        DataType::Utf8 => copy!(StringBuilder, StringArray).map_err(|e| e.to_string())?,
        DataType::Binary => copy!(BinaryBuilder, BinaryArray).map_err(|e| e.to_string())?,
        DataType::FixedSizeBinary(_) => {
            copy!(FixedSizeBinaryBuilder, FixedSizeBinaryArray).map_err(|e| e.to_string())?;
        }
        _ => return Err("unsupported group array".into()),
    }
    Ok(())
}
