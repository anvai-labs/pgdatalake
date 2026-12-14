//! Iceberg primitive representation shared by Parquet decoding and emission.
use crate::catalog::metadata::IcebergType;
use arrow::datatypes::{DataType, TimeUnit};

pub(crate) fn arrow_type(ty: &IcebergType) -> Option<DataType> {
    use IcebergType as IT;
    Some(match ty {
        IT::Boolean => DataType::Boolean,
        IT::Int => DataType::Int32,
        IT::Long => DataType::Int64,
        IT::Float => DataType::Float32,
        IT::Double => DataType::Float64,
        IT::String => DataType::Utf8,
        IT::Binary => DataType::Binary,
        IT::Date => DataType::Date32,
        IT::Time => DataType::Time64(TimeUnit::Microsecond),
        IT::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, None),
        IT::Timestamptz => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
        IT::Decimal { precision, scale } => DataType::Decimal128(*precision as u8, *scale as i8),
        IT::Uuid => DataType::FixedSizeBinary(16),
        _ => return None,
    })
}
