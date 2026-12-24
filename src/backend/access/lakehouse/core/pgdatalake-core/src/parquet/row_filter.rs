//! Row conditions, evaluated on whole columns of an Arrow batch before
//! anything is converted for the host.
//!
//! A row is dropped only when a condition is false for its value. NULL, a type
//! without a rule here and a column outside the projection keep the row, and
//! the host checks its own condition again.
use crate::scan::ScanPredicate;
use anvai_io_contracts::predicate::{
    date_literal, decimal_literal, timestamp_literal, DecimalLiteral,
};
use arrow::array::{
    Array, BooleanArray, Date32Array, Datum, Decimal128Array, Int32Array, Int64Array,
    LargeStringArray, Scalar, StringArray, TimestampMicrosecondArray, TimestampMillisecondArray,
    TimestampNanosecondArray, TimestampSecondArray,
};
use arrow::buffer::BooleanBuffer;
use arrow::compute::kernels::cmp;
use arrow::datatypes::{DataType, Int64Type, TimeUnit};
use arrow::record_batch::RecordBatch;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Op {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Clone, Debug)]
enum Literal {
    Integer(i64),
    Boolean(bool),
    /// Days since 1970-01-01.
    Date(i32),
    /// Microseconds since 1970-01-01.
    Timestamp(i64),
    /// Its digits, the scale they count, and the scale the host declared.
    Decimal(DecimalLiteral),
    /// Compared by its UTF-8 bytes. The host sends one only under a collation
    /// that agrees with them.
    Text(String),
}

/// One comparison with a column, by its position in the projection.
#[derive(Clone, Debug)]
struct Condition {
    column: usize,
    op: Op,
    literal: Literal,
}

/// Conditions that must all hold.
#[derive(Clone, Debug, Default)]
pub(super) struct RowFilter {
    conditions: Vec<Condition>,
}

impl RowFilter {
    /// Conditions on fields outside the projection stay with the host.
    pub(super) fn compile(predicate: &ScanPredicate, projection: &[&str]) -> Self {
        let mut filter = Self::default();
        filter.add(predicate, projection);
        filter
    }

    pub(super) fn is_empty(&self) -> bool {
        self.conditions.is_empty()
    }

    fn add(&mut self, predicate: &ScanPredicate, projection: &[&str]) {
        use ScanPredicate as P;
        let (field, op, value) = match predicate {
            P::PruningOnly(_) | P::IntegerIn { .. } => return,
            P::And(parts) => {
                for part in parts {
                    self.add(part, projection);
                }
                return;
            }
            P::Eq { field, value } => (field, Op::Eq, value),
            P::Lt { field, value } => (field, Op::Lt, value),
            P::Le { field, value } => (field, Op::Le, value),
            P::Gt { field, value } => (field, Op::Gt, value),
            P::Ge { field, value } => (field, Op::Ge, value),
        };
        let literal = match value {
            serde_json::Value::Number(n) => n.as_i64().map(Literal::Integer),
            serde_json::Value::Bool(b) => Some(Literal::Boolean(*b)),
            serde_json::Value::String(s) => Some(Literal::Text(s.clone())),
            value => date_literal(value)
                .map(Literal::Date)
                .or_else(|| timestamp_literal(value).map(Literal::Timestamp))
                .or_else(|| decimal_literal(value).map(Literal::Decimal)),
        };
        let column = projection.iter().position(|name| name == field);
        if let (Some(column), Some(literal)) = (column, literal) {
            self.conditions.push(Condition {
                column,
                op,
                literal,
            });
        }
    }

    /// The rows no condition excludes, or `None` when none applies to this
    /// batch. `columns` maps a projected column to its place in the batch.
    pub(super) fn keeps(&self, batch: &RecordBatch, columns: &[usize]) -> Option<BooleanBuffer> {
        self.conditions
            .iter()
            .filter_map(|c| c.keeps(batch.column(columns[c.column])))
            .reduce(|a, b| &a & &b)
    }
}

impl Condition {
    fn keeps(&self, column: &dyn Array) -> Option<BooleanBuffer> {
        let holds = match (column.data_type(), &self.literal) {
            (DataType::Int32, Literal::Integer(n)) => {
                if let Ok(n) = i32::try_from(*n) {
                    self.compare(&column, &Int32Array::new_scalar(n))
                } else {
                    // Every value of the column lies on one side of it.
                    let all = match self.op {
                        Op::Eq => false,
                        Op::Lt | Op::Le => *n > 0,
                        Op::Gt | Op::Ge => *n < 0,
                    };
                    let values = BooleanBuffer::collect_bool(column.len(), |_| all);
                    Some(BooleanArray::new(values, column.nulls().cloned()))
                }
            }
            (DataType::Int64, Literal::Integer(n)) => {
                self.compare(&column, &Int64Array::new_scalar(*n))
            }
            (DataType::Date32, Literal::Date(day)) => {
                self.compare(&column, &Date32Array::new_scalar(*day))
            }
            (DataType::Timestamp(unit, _), Literal::Timestamp(micros)) => {
                // What the host makes of each value, in microseconds. It cuts
                // a nanosecond value toward zero.
                let as_micros = match unit {
                    TimeUnit::Second => {
                        let a = column.as_any().downcast_ref::<TimestampSecondArray>()?;
                        a.unary::<_, Int64Type>(|v| v.wrapping_mul(1_000_000))
                    }
                    TimeUnit::Millisecond => {
                        let a = column
                            .as_any()
                            .downcast_ref::<TimestampMillisecondArray>()?;
                        a.unary::<_, Int64Type>(|v| v.wrapping_mul(1_000))
                    }
                    TimeUnit::Microsecond => {
                        let a = column
                            .as_any()
                            .downcast_ref::<TimestampMicrosecondArray>()?;
                        a.unary::<_, Int64Type>(|v| v)
                    }
                    TimeUnit::Nanosecond => {
                        let a = column.as_any().downcast_ref::<TimestampNanosecondArray>()?;
                        a.unary::<_, Int64Type>(|v| v / 1_000)
                    }
                };
                self.compare(&as_micros, &Int64Array::new_scalar(*micros))
            }
            (DataType::Decimal128(precision, scale), Literal::Decimal(decimal)) => {
                let unscaled = decimal.on_scale(u32::try_from(*scale).ok()?)?;
                let one = Decimal128Array::from(vec![unscaled])
                    .with_precision_and_scale(*precision, *scale)
                    .ok()?;
                self.compare(&column, &Scalar::new(one))
            }
            (DataType::Boolean, Literal::Boolean(b)) => {
                self.compare(&column, &BooleanArray::new_scalar(*b))
            }
            (DataType::Utf8, Literal::Text(s)) => {
                self.compare(&column, &StringArray::new_scalar(s))
            }
            (DataType::LargeUtf8, Literal::Text(s)) => {
                self.compare(&column, &LargeStringArray::new_scalar(s))
            }
            _ => None,
        }?;
        let (values, nulls) = holds.into_parts();
        // The host decides what NULL means for its condition.
        Some(match nulls {
            Some(valid) => &values | &!valid.inner(),
            None => values,
        })
    }

    fn compare<T: Array>(&self, column: &dyn Datum, literal: &Scalar<T>) -> Option<BooleanArray> {
        let compare = match self.op {
            Op::Eq => cmp::eq,
            Op::Lt => cmp::lt,
            Op::Le => cmp::lt_eq,
            Op::Gt => cmp::gt,
            Op::Ge => cmp::gt_eq,
        };
        // A pair of types Arrow does not compare excludes nothing.
        compare(column, literal).ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{ArrayRef, Date32Array, Float64Array};
    use serde_json::{json, Value};
    use std::sync::Arc;

    fn leaf(op: Op, field: &str, value: Value) -> ScanPredicate {
        let field = field.to_owned();
        match op {
            Op::Eq => ScanPredicate::Eq { field, value },
            Op::Lt => ScanPredicate::Lt { field, value },
            Op::Le => ScanPredicate::Le { field, value },
            Op::Gt => ScanPredicate::Gt { field, value },
            Op::Ge => ScanPredicate::Ge { field, value },
        }
    }

    const OPS: [Op; 5] = [Op::Eq, Op::Lt, Op::Le, Op::Gt, Op::Ge];

    /// What the host makes of a stored timestamp, in microseconds.
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct Host(i64);

    /// A column, the values it stores, and what the host makes of each.
    type MomentColumn = (ArrayRef, Vec<Option<i64>>, fn(i64) -> i64);

    /// A decimal value as its unscaled digits on the scale of its column.
    #[derive(Clone, PartialEq, Eq, PartialOrd, Ord)]
    struct Unscaled(i128);

    fn holds<T: Ord>(op: Op, a: &T, b: &T) -> bool {
        match op {
            Op::Eq => a == b,
            Op::Lt => a < b,
            Op::Le => a <= b,
            Op::Gt => a > b,
            Op::Ge => a >= b,
        }
    }

    fn kept(column: ArrayRef, op: Op, literal: Value) -> Option<Vec<bool>> {
        let batch = RecordBatch::try_from_iter([("pad", column.clone()), ("c", column)]).unwrap();
        let filter = RowFilter::compile(&leaf(op, "c", literal), &["c"]);
        filter.keeps(&batch, &[1]).map(|mask| mask.iter().collect())
    }

    /// Every operator against every pair of values, NULL included, on the
    /// whole array and on a slice of it that starts inside a byte.
    fn check<T: Ord + Clone>(
        array: &ArrayRef,
        values: &[Option<T>],
        literals: &[T],
        json: impl Fn(&T) -> Value,
    ) {
        for op in OPS {
            for literal in literals {
                for from in [0, 3] {
                    let part = array.slice(from, values.len() - from);
                    let want: Vec<_> = values[from..]
                        .iter()
                        .map(|v| v.as_ref().is_none_or(|v| holds(op, v, literal)))
                        .collect();
                    let got = kept(part, op, json(literal));
                    assert_eq!(got, Some(want), "{op:?} {}", json(literal));
                }
            }
        }
    }

    #[test]
    fn a_mask_agrees_with_comparing_each_value() {
        let small = [
            Some(i32::MIN),
            Some(-1),
            None,
            Some(0),
            Some(7),
            None,
            Some(7),
            Some(i32::MAX),
            Some(8),
        ];
        let wide: Vec<_> = small.iter().map(|v| v.map(i64::from)).collect();
        // Literals outside the column's own type decide every row at once.
        let literals = [
            i64::MIN,
            i64::from(i32::MIN) - 1,
            i64::from(i32::MIN),
            -1,
            0,
            7,
            i64::from(i32::MAX),
            i64::from(i32::MAX) + 1,
            i64::MAX,
        ];
        check(
            &(Arc::new(Int32Array::from(small.to_vec())) as ArrayRef),
            &wide,
            &literals,
            |n| json!(n),
        );
        let big = [
            Some(i64::MIN),
            None,
            Some(1 << 53),
            Some((1 << 53) + 1),
            Some(-1),
            Some(i64::MAX),
        ];
        check(
            &(Arc::new(Int64Array::from(big.to_vec())) as ArrayRef),
            &big,
            &[1 << 53, (1 << 53) + 1, i64::MIN, i64::MAX],
            |n| json!(n),
        );
        let days = [
            Some(i32::MIN),
            Some(-1),
            None,
            Some(0),
            Some(10_957),
            Some(i32::MAX),
        ];
        check(
            &(Arc::new(Date32Array::from(days.to_vec())) as ArrayRef),
            &days,
            &[i32::MIN, -1, 0, 10_957, i32::MAX],
            |day| json!({ "date": day }),
        );
        // A timestamp column in each unit the host can meet. `Host` is what the
        // host makes of a stored value, in microseconds: it multiplies seconds
        // and milliseconds and cuts nanoseconds toward zero.
        let columns: Vec<MomentColumn> = vec![
            (
                Arc::new(TimestampSecondArray::from(vec![
                    Some(-1),
                    None,
                    Some(0),
                    Some(1),
                    Some(1_709_164_496),
                ])),
                vec![Some(-1), None, Some(0), Some(1), Some(1_709_164_496)],
                |v| v.wrapping_mul(1_000_000),
            ),
            (
                Arc::new(TimestampMillisecondArray::from(vec![
                    Some(-1_999),
                    Some(-1_000),
                    None,
                    Some(-999),
                    Some(0),
                    Some(1_000),
                    Some(1_709_164_496_789),
                ])),
                vec![
                    Some(-1_999),
                    Some(-1_000),
                    None,
                    Some(-999),
                    Some(0),
                    Some(1_000),
                    Some(1_709_164_496_789),
                ],
                |v| v.wrapping_mul(1_000),
            ),
            (
                Arc::new(TimestampMicrosecondArray::from(vec![
                    Some(i64::MIN),
                    Some(-1_000),
                    None,
                    Some(999),
                    Some(0),
                    Some(1_000),
                    Some(i64::MAX),
                ])),
                vec![
                    Some(i64::MIN),
                    Some(-1_000),
                    None,
                    Some(999),
                    Some(0),
                    Some(1_000),
                    Some(i64::MAX),
                ],
                |v| v,
            ),
            (
                Arc::new(TimestampNanosecondArray::from(vec![
                    Some(-9_223_372_036_854),
                    Some(-1_999),
                    Some(-1_001),
                    None,
                    Some(-999),
                    Some(1),
                    Some(9_223_372_036_854),
                ])),
                vec![
                    Some(-9_223_372_036_854),
                    Some(-1_999),
                    Some(-1_001),
                    None,
                    Some(-999),
                    Some(1),
                    Some(9_223_372_036_854),
                ],
                |v| v / 1_000,
            ),
            // The same cut, in a column that names a time zone.
            (
                Arc::new(
                    TimestampNanosecondArray::from(vec![Some(-1_999), None, Some(1)])
                        .with_timezone("+00:00"),
                ),
                vec![Some(-1_999), None, Some(1)],
                |v| v / 1_000,
            ),
        ];
        let literals = [
            i64::MIN,
            -2_000,
            -1_000,
            -999,
            -1,
            0,
            1,
            999,
            1_000,
            i64::MAX,
        ];
        for (column, stored, host) in columns {
            let hosts: Vec<Option<Host>> =
                stored.iter().map(|v| v.map(|v| Host(host(v)))).collect();
            check(
                &column,
                &hosts,
                &literals.map(Host),
                |moment: &Host| json!({ "timestamp": moment.0 }),
            );
        }
        let flags = [Some(true), None, Some(false), Some(true), Some(false), None];
        check(
            &(Arc::new(BooleanArray::from(flags.to_vec())) as ArrayRef),
            &flags,
            &[true, false],
            |b| json!(b),
        );
        // A decimal column counts hundredths. `Unscaled` is a value as unscaled
        // digits on that scale, and each constant is written on it.
        let stored = [
            Some(-9_999),
            None,
            Some(-100),
            Some(-1),
            Some(0),
            Some(1),
            Some(99),
            Some(9_999),
        ];
        let column = Arc::new(
            Decimal128Array::from(stored.to_vec())
                .with_precision_and_scale(9, 2)
                .unwrap(),
        ) as ArrayRef;
        let cents: Vec<Option<Unscaled>> = stored.iter().map(|v| v.map(Unscaled)).collect();
        let literals = [-10_000i128, -9_999, -100, -1, 0, 1, 99, 100, 9_999, 10_000];
        for declared in [None, Some(2)] {
            check(
                &column,
                &cents,
                &literals.map(Unscaled),
                |Unscaled(v): &Unscaled| {
                    let text = format!(
                        "{}{}.{:02}",
                        if *v < 0 { "-" } else { "" },
                        (v / 100).abs(),
                        (v % 100).abs()
                    );
                    match declared {
                        None => json!({ "decimal": text }),
                        Some(scale) => json!({ "decimal": text, "column_scale": scale }),
                    }
                },
            );
        }
        // A column its host declared another scale keeps every row.
        let filter = RowFilter::compile(
            &leaf(Op::Eq, "c", json!({ "decimal": "1.00", "column_scale": 4 })),
            &["c"],
        );
        let batch = RecordBatch::try_from_iter([("c", column.clone())]).unwrap();
        assert_eq!(filter.keeps(&batch, &[0]), None);
        // A blank at either end, the case, and a difference in the last of many
        // characters all decide.
        let long_a = "ab".repeat(40_000) + "a";
        let long_b = "ab".repeat(40_000) + "b";
        let words = [
            Some("ab "),
            Some(" ab"),
            Some("AB"),
            Some(&long_a),
            Some(&long_b),
            Some(""),
            Some("Z"),
            None,
            Some("a"),
            Some("é"),
            Some("a\0b"),
            Some("ab"),
            Some("\u{10ffff}"),
        ];
        let owned: Vec<_> = words.iter().map(|w| w.map(str::to_owned)).collect();
        let literals = ["", "a", "é", "zz", "ab", "ab ", " ab", "AB", &long_b]
            .map(std::borrow::ToOwned::to_owned)
            .to_vec();
        check(
            &(Arc::new(StringArray::from(words.to_vec())) as ArrayRef),
            &owned,
            &literals,
            |s| json!(s),
        );
        check(
            &(Arc::new(LargeStringArray::from(words.to_vec())) as ArrayRef),
            &owned,
            &literals,
            |s| json!(s),
        );
    }

    #[test]
    fn what_has_no_rule_excludes_nothing() {
        let dates = Arc::new(Date32Array::from(vec![1, 2])) as ArrayRef;
        assert_eq!(kept(dates, Op::Eq, json!(1)), None);
        for literal in [
            json!({"date": 1}),
            json!({"date": 1, "x": 1}),
            json!({"date": 1.5}),
        ] {
            let numbers = Arc::new(Int32Array::from(vec![1, 2])) as ArrayRef;
            assert_eq!(kept(numbers, Op::Eq, literal), None);
        }
        let floats = Arc::new(Float64Array::from(vec![1.0, f64::NAN])) as ArrayRef;
        assert_eq!(kept(floats, Op::Gt, json!(1)), None);
        // A moment against a column of another kind, and any other constant
        // against a moment.
        let stamps = Arc::new(TimestampMicrosecondArray::from(vec![1, 2])) as ArrayRef;
        for literal in [json!({ "date": 1 }), json!(1), json!(true)] {
            assert_eq!(kept(stamps.clone(), Op::Eq, literal), None);
        }
        let days = Arc::new(Date32Array::from(vec![1, 2])) as ArrayRef;
        let numbers = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        for column in [days, numbers] {
            assert_eq!(kept(column, Op::Eq, json!({ "timestamp": 1 })), None);
        }
        for literal in [
            json!({ "timestamp": 1.5 }),
            json!({ "timestamp": u64::MAX }),
            json!({ "timestamp": null }),
            json!({ "timestamp": 1, "zone": "x" }),
            json!({ "decimal": "1e2" }),
            json!({ "decimal": "NaN" }),
            json!({ "decimal": "1", "zone": 2 }),
            json!({ "decimal": 1 }),
        ] {
            assert!(RowFilter::compile(&leaf(Op::Eq, "c", literal), &["c"]).is_empty());
        }
        // A decimal against a column of another kind, and the other way round.
        let cents = Arc::new(
            Decimal128Array::from(vec![1, 2])
                .with_precision_and_scale(9, 2)
                .unwrap(),
        ) as ArrayRef;
        for literal in [json!(1), json!({ "date": 1 }), json!({ "timestamp": 1 })] {
            assert_eq!(kept(cents.clone(), Op::Eq, literal), None);
        }
        let days = Arc::new(Date32Array::from(vec![1, 2])) as ArrayRef;
        let numbers = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        for column in [days, numbers, stamps.clone()] {
            assert_eq!(kept(column, Op::Eq, json!({ "decimal": "1" })), None);
        }
        let numbers = Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef;
        for literal in [json!("1"), json!(true)] {
            assert_eq!(kept(numbers.clone(), Op::Eq, literal), None);
        }
        for literal in [
            json!(1.5),
            json!(9_007_199_254_740_992.0),
            json!(null),
            json!(u64::MAX),
        ] {
            assert!(RowFilter::compile(&leaf(Op::Eq, "c", literal), &["c"]).is_empty());
        }
        // A field is its whole name, in its own case.
        for other in ["other", "", "C", "c1", " c"] {
            assert!(RowFilter::compile(&leaf(Op::Eq, other, json!(1)), &["c"]).is_empty());
        }
        let filter = RowFilter::compile(&leaf(Op::Eq, "ab", json!(1)), &["abc", "a", "ab"]);
        assert_eq!(filter.conditions[0].column, 2);
        let hint = ScanPredicate::PruningOnly(Box::new(leaf(Op::Eq, "c", json!(1))));
        assert!(RowFilter::compile(&hint, &["c"]).is_empty());
    }

    #[test]
    fn all_conditions_must_hold() {
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int64Array::from(vec![Some(1), Some(5), None, Some(9)])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(StringArray::from(vec!["x", "x", "y", "x"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let both = ScanPredicate::And(vec![
            leaf(Op::Ge, "a", json!(5)),
            ScanPredicate::And(vec![
                leaf(Op::Eq, "b", json!("x")),
                leaf(Op::Lt, "a", json!(9)),
            ]),
        ]);
        let mask = RowFilter::compile(&both, &["b", "a"]).keeps(&batch, &[1, 0]);
        assert_eq!(mask.unwrap().set_indices().collect::<Vec<_>>(), [1]);
    }
}
