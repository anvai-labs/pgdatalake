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
        // The low eight bits of each, whatever the metadata declares.
        IT::Decimal { precision, scale } => {
            let [precision, ..] = precision.to_le_bytes();
            let [scale, ..] = scale.to_le_bytes();
            DataType::Decimal128(precision, scale.cast_signed())
        }
        IT::Uuid => DataType::FixedSizeBinary(16),
        // For reads alone. The writer refuses such a field.
        IT::Fixed(length) => DataType::FixedSizeBinary(i32::try_from(*length).ok()?),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_fixed_length_past_what_arrow_holds_has_no_type() {
        let fixed = |length| arrow_type(&IcebergType::Fixed(length));
        assert_eq!(fixed(4), Some(DataType::FixedSizeBinary(4)));
        assert_eq!(fixed(1 << 31), None);
    }

    /// A decimal whose precision or scale is past what Arrow holds is not
    /// refused here: each number keeps its low eight bits.
    #[test]
    fn a_decimal_past_eight_bits_keeps_its_low_bits() {
        let decimal = |precision, scale| arrow_type(&IcebergType::Decimal { precision, scale });
        assert_eq!(decimal(38, 10), Some(DataType::Decimal128(38, 10)));
        assert_eq!(decimal(255, 127), Some(DataType::Decimal128(255, 127)));
        assert_eq!(decimal(300, 5), Some(DataType::Decimal128(44, 5)));
        assert_eq!(decimal(256, 0), Some(DataType::Decimal128(0, 0)));
        assert_eq!(decimal(38, 128), Some(DataType::Decimal128(38, -128)));
        assert_eq!(decimal(38, 200), Some(DataType::Decimal128(38, -56)));
        assert_eq!(decimal(38, 256), Some(DataType::Decimal128(38, 0)));
        assert_eq!(
            decimal(u32::MAX, u32::MAX),
            Some(DataType::Decimal128(255, -1))
        );
    }
}
