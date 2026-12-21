use super::*;
#[test]
fn float_bounds_order_signed_zero_inside_one_group() {
    use arrow::array::{ArrayRef, Float32Array, Float64Array};
    for pair in [[0.0_f32, -0.0], [-0.0, 0.0]] {
        let f: ArrayRef = Arc::new(Float32Array::from(vec![pair[0], f32::NAN, pair[1]]));
        let d: ArrayRef = Arc::new(Float64Array::from(vec![
            f64::from(pair[0]),
            f64::from(pair[1]),
        ]));
        assert_eq!(
            column_bounds(&DataType::Float32, &f),
            Some((
                (-0.0_f32).to_le_bytes().to_vec(),
                0.0_f32.to_le_bytes().to_vec()
            ))
        );
        assert_eq!(
            column_bounds(&DataType::Float64, &d),
            Some((
                (-0.0_f64).to_le_bytes().to_vec(),
                0.0_f64.to_le_bytes().to_vec()
            ))
        );
    }
}

#[test]
fn column_bounds_read_both_timestamp_zones() {
    use arrow::datatypes::TimeUnit;
    let aware: Arc<dyn arrow::array::Array> = Arc::new(
        arrow::array::TimestampMicrosecondArray::from(vec![Some(5i64), None, Some(-3)])
            .with_timezone_utc(),
    );
    let naive: Arc<dyn arrow::array::Array> =
        Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
            Some(9i64),
            Some(1),
        ]));
    let all_null: Arc<dyn arrow::array::Array> =
        Arc::new(arrow::array::TimestampMicrosecondArray::from(vec![
            None, None,
        ]));
    let le = |v: i64| v.to_le_bytes().to_vec();
    assert_eq!(
        column_bounds(
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            &aware
        ),
        Some((le(-3), le(5)))
    );
    assert_eq!(
        column_bounds(&DataType::Timestamp(TimeUnit::Microsecond, None), &naive),
        Some((le(1), le(9)))
    );
    // a tz-less array under a timestamptz type still bounds (the type
    // decides the encoding, the array only carries the values)
    assert_eq!(
        column_bounds(
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            &naive
        ),
        Some((le(1), le(9)))
    );
    assert_eq!(
        column_bounds(&DataType::Timestamp(TimeUnit::Microsecond, None), &all_null),
        None
    );
    assert_eq!(
        column_bounds(
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            &all_null
        ),
        None
    );
}
