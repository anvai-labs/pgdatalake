//! Row conditions, evaluated on whole columns of an Arrow batch before
//! anything is converted for the host.
//!
//! A row is dropped only when a comparison is false for its value, or its
//! column is or is not NULL against a condition that asks. A comparison with
//! NULL, a type without a rule here and a column outside the projection keep
//! the row, and the host checks its own condition again.
use crate::late_coverage::KeyCutoff;
use crate::scan::ScanPredicate;
use anvai_io_contracts::predicate::{
    date_literal, decimal_literal, timestamp_literal, ComparisonOperator as Op, DecimalLiteral,
};
use anvai_io_plan::top_n::Cutoff;
use arrow::array::{
    Array, ArrayAccessor, ArrowPrimitiveType, BooleanArray, Date32Array, Datum, Decimal128Array,
    Int32Array, Int64Array, LargeStringArray, PrimitiveArray, Scalar, StringArray, StringViewArray,
    TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow::buffer::BooleanBuffer;
use arrow::compute::kernels::cmp;
use arrow::datatypes::{DataType, Int64Type, TimeUnit};
use arrow::record_batch::RecordBatch;
use std::collections::{BTreeSet, HashSet};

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

/// What a row has to meet, as far as the batch can tell.
#[derive(Clone, Debug)]
enum Rule {
    Compare(Condition),
    /// The column is NULL, or is not.
    Null {
        column: usize,
        wanted: bool,
    },
    /// The column equals one of these integers, in ascending order.
    Integers {
        column: usize,
        keys: Vec<i64>,
    },
    /// The column equals one of these texts. Each value is looked up once,
    /// however long the list is.
    Texts {
        column: usize,
        texts: HashSet<String>,
    },
    All(Vec<Rule>),
    Any(Vec<Rule>),
}

/// Rules that must all hold.
#[derive(Clone, Debug, Default)]
pub(super) struct RowFilter {
    rules: Vec<Rule>,
    decimal_coverage: Option<super::DecimalCoverage>,
}

impl RowFilter {
    /// Bound the UTF-8 contents copied before OR alternatives can be
    /// deduplicated or discarded. Include even a suffix the compiler may skip.
    #[cfg(feature = "host-integration")]
    pub(super) fn text_bytes(
        predicates: super::FilePredicates<'_>,
        projection: &[&str],
    ) -> Option<usize> {
        predicates
            .row_conditions()
            .try_fold(0, |size, part| Rule::add_text_bytes(size, part, projection))
    }

    /// Compile each root into the same flat conjunction as a nested AND.
    pub(super) fn compile_all(predicates: super::FilePredicates<'_>, projection: &[&str]) -> Self {
        Self {
            rules: Rule::all(predicates.row_conditions(), projection),
            decimal_coverage: None,
        }
    }

    /// Carry the file binding into every mask evaluation, including
    /// first demand, lookahead and the final full-width batch.
    pub(super) fn compile_decimal(
        predicate: &ScanPredicate,
        projection: &[&str],
        coverage: super::DecimalCoverage,
    ) -> Self {
        let roots = super::FilePredicates::new(Some(predicate), None);
        Self {
            decimal_coverage: Some(coverage),
            ..Self::compile_all(roots, projection)
        }
    }

    #[cfg(test)]
    pub(super) fn compile(predicate: &ScanPredicate, projection: &[&str]) -> Self {
        Self::compile_all(
            super::FilePredicates::new(Some(predicate), None),
            projection,
        )
    }

    /// The rows a top N can still take, by the values of `column`. `None`
    /// for a day that no date holds, and where the column is `stored` as
    /// another type than the key: the host has to see those values, as it may
    /// refuse them.
    pub(super) fn up_to(column: usize, stored: &DataType, top: &KeyCutoff) -> Option<Self> {
        let is_key = match stored {
            DataType::Date32 => top.is_date,
            DataType::Int32 | DataType::Int64 => !top.is_date,
            _ => false,
        };
        if !is_key {
            return None;
        }
        let null = |wanted| Rule::Null { column, wanted };
        let rules = match top.cutoff {
            Cutoff::Null => vec![null(true)],
            Cutoff::Key(key) => {
                let literal = if top.is_date {
                    Literal::Date(i32::try_from(key).ok()?)
                } else {
                    Literal::Integer(key)
                };
                let op = if top.order.descending { Op::Ge } else { Op::Le };
                let mut rules = vec![Rule::Compare(Condition {
                    column,
                    op,
                    literal,
                })];
                // A comparison keeps NULL. Behind n keys it has no place.
                if !top.order.nulls_first {
                    rules.push(null(false));
                }
                rules
            }
        };
        Some(Self {
            rules,
            decimal_coverage: None,
        })
    }

    pub(super) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    /// The columns the rules ask, by their position in the projection.
    pub(super) fn columns(&self) -> BTreeSet<usize> {
        let mut found = BTreeSet::new();
        let mut left: Vec<&Rule> = self.rules.iter().collect();
        while let Some(rule) = left.pop() {
            match rule {
                Rule::Compare(Condition { column, .. })
                | Rule::Null { column, .. }
                | Rule::Integers { column, .. }
                | Rule::Texts { column, .. } => {
                    found.insert(*column);
                }
                Rule::All(rules) | Rule::Any(rules) => left.extend(rules),
            }
        }
        found
    }

    /// The rows no rule excludes, or `None` when none applies to this
    /// batch. `columns` maps a projected column to its place in the batch.
    pub(super) fn keeps(&self, batch: &RecordBatch, columns: &[usize]) -> Option<BooleanBuffer> {
        if self
            .decimal_coverage
            .is_some_and(|check| !check.permits_mask(batch))
        {
            return None;
        }
        all_keep(&self.rules, batch, columns)
    }
}

/// A rule that does not apply excludes nothing beside others.
fn all_keep(rules: &[Rule], batch: &RecordBatch, columns: &[usize]) -> Option<BooleanBuffer> {
    let mut kept: Option<BooleanBuffer> = None;
    for rule in rules {
        let Some(more) = rule.keeps(batch, columns) else {
            continue;
        };
        let now = kept.map_or(more.clone(), |kept| &kept & &more);
        // No further rule can drop a row.
        if now.count_set_bits() == 0 {
            return Some(now);
        }
        kept = Some(now);
    }
    kept
}

impl Rule {
    /// Compare only fields the compiled filter can see. Use the same
    /// classification when charging for literal copies before compilation.
    fn projected_comparison<'a>(
        predicate: &'a ScanPredicate,
        projection: &[&str],
    ) -> Option<(usize, Op, &'a serde_json::Value)> {
        use ScanPredicate as P;
        let (field, op, value) = match predicate {
            P::Eq { field, value } => (field, Op::Eq, value),
            P::Lt { field, value } => (field, Op::Lt, value),
            P::Le { field, value } => (field, Op::Le, value),
            P::Gt { field, value } => (field, Op::Gt, value),
            P::Ge { field, value } => (field, Op::Ge, value),
            P::PruningOnly(_)
            | P::IntegerIn { .. }
            | P::IsNull { .. }
            | P::NotNull { .. }
            | P::And(_)
            | P::Or(_) => return None,
        };
        let column = projection.iter().position(|name| name == field)?;
        Some((column, op, value))
    }

    #[cfg(feature = "host-integration")]
    fn add_text_bytes(size: usize, part: &ScanPredicate, projection: &[&str]) -> Option<usize> {
        use ScanPredicate as P;
        if let P::And(parts) | P::Or(parts) = part {
            return parts.iter().try_fold(size, |total, child| {
                Self::add_text_bytes(total, child, projection)
            });
        }
        match Self::projected_comparison(part, projection) {
            Some((_, _, serde_json::Value::String(text))) => size.checked_add(text.len()),
            _ => Some(size),
        }
    }

    fn all<'a>(
        mut parts: impl Iterator<Item = &'a ScanPredicate>,
        projection: &[&str],
    ) -> Vec<Self> {
        let Some(first) = parts.next() else {
            return Vec::new();
        };
        // Keep the single-condition path at one slot without growing a vector.
        let mut rest = parts.peekable();
        if !matches!(first, ScanPredicate::And(_)) && rest.peek().is_none() {
            return Self::compile(first, projection).into_iter().collect();
        }
        // An entire tree can consist of pruning-only evidence.
        let mut rules = Vec::new();
        for part in std::iter::once(first).chain(rest) {
            Self::append(&mut rules, part, projection);
        }
        rules.shrink_to_fit();
        rules
    }

    fn append(rules: &mut Vec<Self>, part: &ScanPredicate, projection: &[&str]) {
        // Nested conjunctions can emit directly into their parent's vector.
        // An AND below an OR still needs its own group (see compile).
        if let ScanPredicate::And(parts) = part {
            for child in parts {
                Self::append(rules, child, projection);
            }
        } else if let Some(rule) = Self::compile(part, projection) {
            rules.push(rule);
        }
    }

    /// `None` for a condition the filter cannot decide. A list of integers is
    /// evidence for files and row groups: the host sends the equalities it
    /// stands for beside it.
    fn compile(predicate: &ScanPredicate, projection: &[&str]) -> Option<Self> {
        use ScanPredicate as P;
        let (column, op, value) = match predicate {
            P::And(parts) => {
                let mut rules = Self::all(parts.iter(), projection);
                return if rules.len() > 1 {
                    Some(Self::All(rules))
                } else {
                    rules.pop()
                };
            }
            P::Or(parts) => return Self::any(parts, projection),
            P::IsNull { field } | P::NotNull { field } => {
                return Some(Self::Null {
                    column: projection.iter().position(|name| name == field)?,
                    wanted: matches!(predicate, P::IsNull { .. }),
                })
            }
            _ => Self::projected_comparison(predicate, projection)?,
        };
        let literal = match value {
            serde_json::Value::Number(n) => n.as_i64().map(Literal::Integer),
            serde_json::Value::Bool(b) => Some(Literal::Boolean(*b)),
            serde_json::Value::String(s) => Some(Literal::Text(s.clone())),
            value => date_literal(value)
                .map(Literal::Date)
                .or_else(|| timestamp_literal(value).map(Literal::Timestamp))
                .or_else(|| decimal_literal(value).map(Literal::Decimal)),
        }?;
        Some(Self::Compare(Condition {
            column,
            op,
            literal,
        }))
    }

    /// Group alternatives as they compile. A long list of equalities can
    /// become one lookup, so grow the rule vector only as groups are emitted.
    fn any(predicates: &[ScanPredicate], projection: &[&str]) -> Option<Self> {
        // A few vector comparisons take less time than a search per row.
        const FEW: usize = 8;
        let mut parts: Vec<Self> = Vec::new();
        let mut integers: Vec<(usize, Vec<i64>)> = Vec::new();
        for predicate in predicates {
            // One undecidable alternative keeps every row.
            match Self::compile(predicate, projection)? {
                Self::Compare(Condition {
                    column,
                    op: Op::Eq,
                    literal: Literal::Text(text),
                }) => {
                    let known = parts.iter_mut().find_map(|part| match part {
                        Self::Texts { column: c, texts } if *c == column => Some(texts),
                        _ => None,
                    });
                    if let Some(texts) = known {
                        texts.insert(text);
                    } else {
                        let texts = HashSet::from([text]);
                        parts.push(Self::Texts { column, texts });
                    }
                }
                Self::Compare(Condition {
                    column,
                    op: Op::Eq,
                    literal: Literal::Integer(key),
                }) => match integers.iter_mut().find(|(c, _)| *c == column) {
                    Some((_, keys)) => keys.push(key),
                    None => integers.push((column, vec![key])),
                },
                Self::Any(more) => parts.extend(more),
                rule => parts.push(rule),
            }
        }
        for (column, mut keys) in integers {
            keys.sort_unstable();
            keys.dedup();
            if keys.len() > FEW {
                // Retain slots only for the distinct keys in this lookup.
                keys.shrink_to_fit();
                parts.push(Self::Integers { column, keys });
            } else {
                parts.extend(keys.into_iter().map(|key| {
                    Self::Compare(Condition {
                        column,
                        op: Op::Eq,
                        literal: Literal::Integer(key),
                    })
                }));
            }
        }
        parts.shrink_to_fit();
        (!parts.is_empty()).then_some(Self::Any(parts))
    }

    fn keeps(&self, batch: &RecordBatch, columns: &[usize]) -> Option<BooleanBuffer> {
        match self {
            Self::Integers { column, keys } => {
                let column = batch.column(columns[*column]).as_any();
                // A row that is NULL stays, as for a comparison.
                if let Some(a) = column.downcast_ref::<Int32Array>() {
                    Some(BooleanBuffer::collect_bool(a.len(), |row| {
                        a.is_null(row) || keys.binary_search(&a.value(row).into()).is_ok()
                    }))
                } else {
                    let a = column.downcast_ref::<Int64Array>()?;
                    Some(BooleanBuffer::collect_bool(a.len(), |row| {
                        a.is_null(row) || keys.binary_search(&a.value(row)).is_ok()
                    }))
                }
            }
            Self::Texts { column, texts } => {
                let column = batch.column(columns[*column]).as_any();
                if let Some(array) = column.downcast_ref::<StringArray>() {
                    Some(text_membership(array, texts))
                } else if let Some(array) = column.downcast_ref::<LargeStringArray>() {
                    Some(text_membership(array, texts))
                } else {
                    Some(text_membership(
                        column.downcast_ref::<StringViewArray>()?,
                        texts,
                    ))
                }
            }
            Self::Compare(condition) => condition.keeps(batch.column(columns[condition.column])),
            Self::Null { column, wanted } => {
                let column = batch.column(columns[*column]);
                Some(match column.logical_nulls() {
                    Some(valid) if *wanted => !valid.inner(),
                    Some(valid) => valid.into_inner(),
                    None => BooleanBuffer::collect_bool(column.len(), |_| !wanted),
                })
            }
            Self::All(rules) => all_keep(rules, batch, columns),
            Self::Any(rules) => {
                let mut kept: Option<BooleanBuffer> = None;
                for rule in rules {
                    let more = rule.keeps(batch, columns)?;
                    let now = kept.map_or(more.clone(), |kept| &kept | &more);
                    // No further part can bring back a row.
                    if now.count_set_bits() == now.len() {
                        return Some(now);
                    }
                    kept = Some(now);
                }
                kept
            }
        }
    }
}

// Borrow the bytes from the original Arrow array, including sliced views.
fn text_membership<'a, A: Array>(array: &'a A, keys: &HashSet<String>) -> BooleanBuffer
where
    &'a A: ArrayAccessor<Item = &'a str>,
{
    BooleanBuffer::collect_bool(array.len(), |row| {
        array.is_null(row) || keys.contains(array.value(row))
    })
}

/// Each value times `factor`. One whose product does not fit becomes NULL:
/// like a NULL it is compared with nothing, so its row is kept and the host
/// refuses it. A batch without such a value pays one pass over it to learn so.
fn scaled_or_null<T>(array: &PrimitiveArray<T>, factor: i64) -> Int64Array
where
    T: ArrowPrimitiveType<Native = i64>,
{
    if super::all_fit_micros(array.values(), factor) {
        array.unary(|v| v.wrapping_mul(factor))
    } else {
        array.unary_opt(|v| v.checked_mul(factor))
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
                // a nanosecond value toward zero, and refuses a second or
                // millisecond count that microseconds cannot hold.
                let as_micros = match unit {
                    TimeUnit::Second => {
                        let a = column.as_any().downcast_ref::<TimestampSecondArray>()?;
                        scaled_or_null(a, 1_000_000)
                    }
                    TimeUnit::Millisecond => {
                        let a = column
                            .as_any()
                            .downcast_ref::<TimestampMillisecondArray>()?;
                        scaled_or_null(a, 1_000)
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
            (DataType::Utf8View, Literal::Text(s)) => {
                self.compare(&column, &StringViewArray::new_scalar(s))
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
    use anvai_io_plan::top_n::KeyOrder;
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

    fn integers_agree() {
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
    }

    fn dates_agree() {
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
    }

    /// A timestamp column in each unit the host can meet. `Host` is what the
    /// host makes of a stored value, in microseconds: it multiplies seconds
    /// and milliseconds and cuts nanoseconds toward zero.
    fn moment_columns() -> Vec<MomentColumn> {
        vec![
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
        ]
    }

    fn moments_agree() {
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
        for (column, stored, host) in moment_columns() {
            let hosts: Vec<Option<Host>> =
                stored.iter().map(|v| v.map(|v| Host(host(v)))).collect();
            check(
                &column,
                &hosts,
                &literals.map(Host),
                |moment: &Host| json!({ "timestamp": moment.0 }),
            );
        }
    }

    /// The host refuses a second or millisecond count that microseconds
    /// cannot hold. No comparison may drop its row before the host sees it.
    #[test]
    fn a_moment_beyond_microseconds_is_kept_whatever_it_is_compared_with() {
        type Moments = fn(Vec<Option<i64>>) -> ArrayRef;
        let units: [(i64, Moments); 2] = [
            (1_000_000, |v| Arc::new(TimestampSecondArray::from(v))),
            (1_000, |v| Arc::new(TimestampMillisecondArray::from(v))),
        ];
        for (factor, make) in units {
            let (last, first) = (i64::MAX / factor, i64::MIN / factor);
            let every = vec![
                Some(last),
                Some(last + 1),
                None,
                Some(first - 1),
                Some(i64::MAX),
                Some(i64::MIN),
                Some(first),
                Some(-1),
            ];
            // The pass that looks for such a count must find one that is
            // alone, and only just beyond the bound of its own unit.
            let above = vec![Some(0), Some(last + 1), Some(-1), None, Some(last)];
            let below = vec![Some(first), None, Some(1), Some(first - 1)];
            // A column without a NULL has no validity of its own to keep.
            let full = vec![Some(0), Some(last + 1), Some(-1), Some(first - 1)];
            let fits = |v: i64| v.checked_mul(factor);
            let literals = [i64::MIN, first * factor, -1, 0, 1, last * factor, i64::MAX];
            for stored in [every, above, below, full] {
                for (op, literal) in OPS.into_iter().flat_map(|op| literals.map(|l| (op, l))) {
                    let want: Vec<bool> = stored
                        .iter()
                        .map(|v| v.and_then(fits).is_none_or(|v| holds(op, &v, &literal)))
                        .collect();
                    let got = kept(make(stored.clone()), op, json!({ "timestamp": literal }));
                    assert_eq!(got, Some(want), "{factor} {op:?} {literal} {stored:?}");
                }
            }
        }
    }

    fn booleans_agree() {
        let flags = [Some(true), None, Some(false), Some(true), Some(false), None];
        check(
            &(Arc::new(BooleanArray::from(flags.to_vec())) as ArrayRef),
            &flags,
            &[true, false],
            |b| json!(b),
        );
    }

    fn decimals_agree() {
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
    }

    fn texts_agree() {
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
        check(
            &(Arc::new(StringViewArray::from(words.to_vec())) as ArrayRef),
            &owned,
            &literals,
            |s| json!(s),
        );
    }

    #[cfg(feature = "host-integration")]
    #[test]
    fn text_bytes_cover_every_projected_copy_before_or_grouping() {
        use super::super::FilePredicates;
        use ScanPredicate as P;

        let base = P::And(OPS.map(|op| leaf(op, "a", json!("é"))).into());
        let repeated = leaf(Op::Eq, "b", json!("猫"));
        let join = P::Or(vec![repeated.clone(), repeated]);
        let guarded = P::And(vec![
            P::PruningOnly(Box::new(leaf(Op::Eq, "a", json!("no")))),
            leaf(Op::Gt, "b", json!(3)),
            P::IntegerIn {
                field: "b".into(),
                keys: anvai_io_contracts::predicate::IntegerSet::try_from(vec![2, 3]).unwrap(),
            },
            P::Or(vec![
                leaf(Op::Eq, "b", json!("🦀")),
                leaf(Op::Eq, "outside", json!("skip")),
                leaf(Op::Eq, "b", json!("x")),
            ]),
        ]);
        let roots = FilePredicates::new(Some(&base), Some(&join)).with_guarded(Some(&guarded));
        // The OR can discard earlier copies and skip later ones. Bound both.
        assert_eq!(RowFilter::text_bytes(roots, &["a", "b"]), Some(10 + 6 + 5));
        assert_eq!(RowFilter::text_bytes(roots, &["a", "a"]), Some(10));
        assert_eq!(RowFilter::text_bytes(roots, &[]), Some(0));
        assert_eq!(RowFilter::compile(&guarded, &["a", "b"]).rules.len(), 1);
        assert_eq!(
            Rule::add_text_bytes(usize::MAX - 10, &base, &["a"]),
            Some(usize::MAX)
        );
        assert_eq!(Rule::add_text_bytes(usize::MAX - 9, &base, &["a"]), None);
    }

    #[test]
    fn a_mask_agrees_with_comparing_each_value() {
        integers_agree();
        dates_agree();
        moments_agree();
        booleans_agree();
        decimals_agree();
        texts_agree();
    }

    #[test]
    fn a_cutoff_keeps_the_rows_that_a_sort_could_still_take() {
        let keys = [
            None,
            Some(i32::MIN),
            Some(-1),
            Some(0),
            Some(1),
            Some(i32::MAX),
        ];
        let wide = || Int64Array::from_iter(keys.iter().map(|key| key.map(i64::from)));
        let columns: [(ArrayRef, bool); 3] = [
            (Arc::new(Int32Array::from(keys.to_vec())), false),
            (Arc::new(wide()), false),
            (Arc::new(Date32Array::from(keys.to_vec())), true),
        ];
        let cutoffs = [i64::MIN, -1, 0, 1, i64::from(i32::MAX), i64::MAX].map(Cutoff::Key);
        for (column, is_date) in columns {
            let batch = RecordBatch::try_from_iter([("k", column)]).unwrap();
            for (descending, nulls_first) in
                [(false, false), (false, true), (true, false), (true, true)]
            {
                // NULL is a cutoff only where it comes first.
                let null = nulls_first.then_some(Cutoff::Null);
                for cutoff in cutoffs.into_iter().chain(null) {
                    let top = KeyCutoff {
                        field: "k".into(),
                        is_date,
                        order: KeyOrder {
                            descending,
                            nulls_first,
                        },
                        cutoff,
                    };
                    let kept =
                        RowFilter::up_to(0, batch.column(0).data_type(), &top).map(|filter| {
                            let kept = filter.keeps(&batch, &[0]).expect("a rule for the type");
                            kept.iter().collect::<Vec<_>>()
                        });
                    let Cutoff::Key(worst) = cutoff else {
                        assert_eq!(kept.unwrap(), keys.map(|key| key.is_none()));
                        continue;
                    };
                    if is_date && i32::try_from(worst).is_err() {
                        assert!(kept.is_none(), "{top:?}");
                        continue;
                    }
                    let wanted = keys.map(|key| match key.map(i64::from) {
                        None => nulls_first,
                        Some(key) if descending => key >= worst,
                        Some(key) => key <= worst,
                    });
                    assert_eq!(kept.unwrap(), wanted, "{top:?}");
                }
            }
        }
    }

    /// Not even by its NULLs: with NULL as the cutoff, every value would go,
    /// and with it the error that the host raises for one.
    #[test]
    fn a_file_that_stores_another_type_follows_no_cutoff() {
        let columns: [(ArrayRef, bool); 4] = [
            (Arc::new(StringArray::from(vec![Some("x"), None])), false),
            (
                Arc::new(TimestampSecondArray::from(vec![Some(i64::MAX), None])),
                true,
            ),
            (Arc::new(Int32Array::from(vec![Some(7), None])), true),
            (Arc::new(Date32Array::from(vec![Some(7), None])), false),
        ];
        for (column, is_date) in columns {
            for nulls_first in [false, true] {
                for cutoff in [Cutoff::Null, Cutoff::Key(1)] {
                    let top = KeyCutoff {
                        field: "k".into(),
                        is_date,
                        order: KeyOrder {
                            descending: false,
                            nulls_first,
                        },
                        cutoff,
                    };
                    assert!(RowFilter::up_to(0, column.data_type(), &top).is_none());
                }
            }
        }
    }

    #[test]
    fn sparse_and_keeps_slots_only_for_emitted_rules() {
        use ScanPredicate as P;

        let hint = P::PruningOnly(Box::new(leaf(Op::Eq, "a", json!(42))));
        let mut parts = vec![hint; 128];
        parts.push(leaf(Op::Eq, "outside", json!("unused")));
        parts.push(P::And(vec![
            leaf(Op::Ge, "a", json!(2)),
            P::And(vec![leaf(Op::Lt, "a", json!(4))]),
        ]));
        let range = P::And(parts);
        let projection = ["a"];
        let filter = RowFilter::compile(&range, &projection);
        assert_eq!(filter.rules.len(), 2);
        assert_eq!(filter.rules.capacity(), 2);

        let join = P::And(vec![leaf(Op::Ge, "a", json!(3))]);
        let roots = super::super::FilePredicates::new(Some(&range), Some(&join));
        let combined = RowFilter::compile_all(roots, &projection);
        assert_eq!(combined.rules.len(), 3);
        assert_eq!(combined.rules.capacity(), 3);

        // Within OR the range must remain a single alternative.
        let either = P::Or(vec![range, leaf(Op::Eq, "a", json!(8))]);
        let filter = RowFilter::compile(&either, &projection);
        let [Rule::Any(alternatives)] = filter.rules.as_slice() else {
            panic!("expected alternatives");
        };
        assert!(matches!(&alternatives[0], Rule::All(rules) if rules.capacity() == 2));
        let values = Int32Array::from(vec![Some(1), Some(2), Some(4), Some(8), None]);
        let batch = RecordBatch::try_from_iter([("a", Arc::new(values) as ArrayRef)]).unwrap();
        let mask = filter.keeps(&batch, &[0]).unwrap();
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            [false, true, false, true, true]
        );
    }

    #[test]
    fn grouped_or_keeps_slots_for_groups_instead_of_input_width() {
        let mut terms = Vec::new();
        for n in 0..128 {
            terms.push(leaf(Op::Eq, "a", json!(n)));
            terms.push(leaf(Op::Eq, "b", json!(format!("text-{n}"))));
        }
        let mut predicate = ScanPredicate::Or(terms);
        let projection = ["a", "b"];
        let filter = RowFilter::compile(&predicate, &projection);
        let [Rule::Any(parts)] = filter.rules.as_slice() else {
            panic!("expected grouped alternatives");
        };
        assert_eq!(parts.len(), 2);
        assert_eq!(
            parts.capacity(),
            parts.len(),
            "retained {} rule slots",
            parts.capacity()
        );
        let batch = RecordBatch::try_from_iter([
            (
                "a",
                Arc::new(Int32Array::from(vec![Some(0), Some(-1), Some(-1), None])) as ArrayRef,
            ),
            (
                "b",
                Arc::new(StringArray::from(vec!["z", "text-127", "z", "z"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let mask = filter.keeps(&batch, &[0, 1]).unwrap();
        assert_eq!(mask.iter().collect::<Vec<_>>(), [true, true, false, true]);

        // A late undecidable alternative must discard both groups.
        let ScanPredicate::Or(terms) = &mut predicate else {
            unreachable!();
        };
        terms.push(leaf(Op::Eq, "outside", json!(3)));
        assert!(RowFilter::compile(&predicate, &projection).is_empty());
    }

    #[test]
    fn duplicate_integer_alternatives_retain_only_distinct_keys() {
        use ScanPredicate as P;

        let repeated = |field: &str, distinct: i64| {
            P::Or(
                (0..1024)
                    .rev()
                    .map(|n| leaf(Op::Eq, field, json!(n % distinct)))
                    .collect(),
            )
        };
        let either = P::Or(vec![repeated("a", 9), repeated("b", 8)]);
        let projection = ["b", "a"];
        let filter = RowFilter::compile(&either, &projection);
        let [Rule::Any(parts)] = filter.rules.as_slice() else {
            panic!("expected grouped alternatives");
        };
        assert_eq!(parts.len(), 9);
        assert_eq!(parts.capacity(), parts.len());
        let [Rule::Integers { column: 1, keys }, comparisons @ ..] = parts.as_slice() else {
            panic!("expected one lookup followed by eight comparisons");
        };
        assert_eq!(keys, &[0, 1, 2, 3, 4, 5, 6, 7, 8]);
        assert_eq!(keys.capacity(), keys.len());
        for part in comparisons {
            assert!(matches!(
                part,
                Rule::Compare(Condition {
                    column: 0,
                    op: Op::Eq,
                    ..
                })
            ));
        }

        let a = Int64Array::from(vec![Some(8), Some(9), Some(9), None, Some(9)]);
        let b = Int32Array::from(vec![Some(8), Some(7), Some(8), Some(8), None]);
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(a) as ArrayRef),
            ("b", Arc::new(b) as ArrayRef),
        ])
        .unwrap();
        let mask = filter.keeps(&batch, &[1, 0]).unwrap();
        assert_eq!(
            mask.iter().collect::<Vec<_>>(),
            [true, true, false, true, true]
        );

        // An unknown final alternative leaves the entire OR to the host.
        let unknown = P::Or(vec![either, leaf(Op::Eq, "outside", json!(9))]);
        assert!(RowFilter::compile(&unknown, &projection).is_empty());
    }

    #[test]
    fn text_membership_preserves_nulls_and_pruning_only_excludes_nothing() {
        let words = vec![
            Some("skip"),
            None,
            Some("a"),
            Some("a "),
            Some("a long non-inline key"),
        ];
        let predicate = ScanPredicate::Or(vec![
            leaf(Op::Eq, "c", json!("a")),
            leaf(Op::Eq, "c", json!("a long non-inline key")),
        ]);
        let mask = RowFilter::compile(&predicate, &["c"]);
        let hint = RowFilter::compile(&ScanPredicate::PruningOnly(Box::new(predicate)), &["c"]);
        assert!(hint.is_empty());
        let arrays: [ArrayRef; 3] = [
            Arc::new(StringArray::from(words.clone())),
            Arc::new(LargeStringArray::from(words.clone())),
            Arc::new(StringViewArray::from(words)),
        ];
        for array in arrays {
            let batch = RecordBatch::try_from_iter([("c", array.slice(1, 4))]).unwrap();
            let observed = mask.keeps(&batch, &[0]).expect("text membership");
            assert_eq!(
                observed.iter().collect::<Vec<_>>(),
                [true, true, false, true]
            );
        }
        let binary = Arc::new(arrow::array::BinaryArray::from(vec![b"a".as_slice()])) as ArrayRef;
        let batch = RecordBatch::try_from_iter([("c", binary)]).unwrap();
        assert!(mask.keeps(&batch, &[0]).is_none());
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
        assert!(matches!(&filter.rules[..], [Rule::Compare(c)] if c.column == 2));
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

    fn eq(field: &str, value: Value) -> ScanPredicate {
        leaf(Op::Eq, field, value)
    }

    fn null(field: &str) -> ScanPredicate {
        ScanPredicate::IsNull {
            field: field.into(),
        }
    }

    fn not_null(field: &str) -> ScanPredicate {
        ScanPredicate::NotNull {
            field: field.into(),
        }
    }

    fn list(keys: Vec<i64>) -> ScanPredicate {
        ScanPredicate::IntegerIn {
            field: "a".into(),
            keys: keys.try_into().unwrap(),
        }
    }

    /// What `p` keeps of the seven rows of `a`, `b` and `f`, once it agrees on
    /// a slice of them and on a file that holds the columns elsewhere.
    fn kept_wherever_the_columns_lie(batch: &RecordBatch, p: &ScanPredicate) -> Option<String> {
        for from in [0, 3] {
            let part = batch.slice(from, 7 - from);
            let whole = RowFilter::compile(p, &["a", "b", "f"]).keeps(batch, &[0, 1, 2]);
            let sliced = RowFilter::compile(p, &["a", "b", "f"]).keeps(&part, &[0, 1, 2]);
            assert_eq!(whole.map(|m| m.slice(from, 7 - from)), sliced, "{p:?}");
        }
        // A file may hold the columns of the projection in another order,
        // beside columns of the same types.
        let place = |index: usize| batch.column(index).clone();
        let moved = RecordBatch::try_from_iter([
            ("b", place(1)),
            ("d", Arc::new(StringArray::from(vec!["-"; 7])) as ArrayRef),
            ("f", place(2)),
            ("c", Arc::new(Int32Array::from(vec![-1; 7])) as ArrayRef),
            ("a", place(0)),
        ])
        .unwrap();
        let filter = RowFilter::compile(p, &["a", "b", "f"]);
        assert_eq!(
            filter.keeps(&moved, &[4, 0, 2]),
            filter.keeps(batch, &[0, 1, 2]),
            "{p:?}"
        );
        let mask = filter.keeps(batch, &[0, 1, 2])?;
        Some(mask.iter().map(|k| if k { '1' } else { '.' }).collect())
    }

    /// Lists on a column of large texts, on a wide integer column, and on two
    /// columns of texts. `b` holds the texts of the first.
    fn lists_of_other_columns_decide(b: &[Option<&str>]) {
        let any = ScanPredicate::Or;
        let large: ArrayRef = Arc::new(LargeStringArray::from(b.to_vec()));
        let batch = RecordBatch::try_from_iter([("b", large)]).unwrap();
        let either = any(vec![eq("b", json!("y")), eq("b", json!("z"))]);
        let mask = RowFilter::compile(&either, &["b"]).keeps(&batch, &[0]);
        let mask: Vec<bool> = mask.unwrap().iter().collect();
        assert_eq!(mask, [false, true, false, true, true, true, true]);
        // Many integers on a wide column, and on one that has none.
        let wide: ArrayRef = Arc::new(Int64Array::from(vec![
            Some(1 << 40),
            None,
            Some(5),
            Some(2),
        ]));
        let texts: ArrayRef = Arc::new(StringArray::from(vec!["5"; 4]));
        let batch = RecordBatch::try_from_iter([("a", wide), ("b", texts)]).unwrap();
        let many = |field: &str| {
            let keys = (5..20).chain([1 << 40]);
            any(keys.map(|n: i64| eq(field, json!(n))).collect())
        };
        let mask = RowFilter::compile(&many("a"), &["a", "b"]).keeps(&batch, &[0, 1]);
        let mask: Vec<bool> = mask.unwrap().iter().collect();
        assert_eq!(mask, [true, true, true, false]);
        let mask = RowFilter::compile(&many("b"), &["a", "b"]).keeps(&batch, &[0, 1]);
        assert!(mask.is_none());
        // Two columns of texts each keep a list of their own.
        let (one, two) = (["x", "y", "x", "z"], ["y", "x", "x", "y"]);
        let batch = RecordBatch::try_from_iter([
            ("b", Arc::new(StringArray::from(one.to_vec())) as ArrayRef),
            ("c", Arc::new(StringArray::from(two.to_vec())) as ArrayRef),
        ])
        .unwrap();
        let either = any(vec![eq("b", json!("y")), eq("c", json!("y"))]);
        let mask = RowFilter::compile(&either, &["b", "c"]).keeps(&batch, &[0, 1]);
        let mask: Vec<bool> = mask.unwrap().iter().collect();
        assert_eq!(mask, [true, true, false, true]);
        // A column the scan does not read is as good as unknown.
        let outside = any(vec![null("a"), null("elsewhere")]);
        assert!(RowFilter::compile(&outside, &["a"]).is_empty());
    }

    /// Each condition against each row, by what PostgreSQL makes of it: `None`
    /// is NULL. A row may go only when the whole is not true, and one that
    /// comes out false by comparisons and NULL tests alone has to go.
    #[test]
    fn or_and_null_tests_drop_what_no_part_admits() {
        let a = [Some(1), Some(2), None, None, Some(1), Some(3), None];
        let b = [
            Some("x"),
            None,
            Some("x"),
            None,
            Some("y"),
            Some("y"),
            Some("y"),
        ];
        let batch = RecordBatch::try_from_iter([
            ("a", Arc::new(Int32Array::from(a.to_vec())) as ArrayRef),
            ("b", Arc::new(StringArray::from(b.to_vec())) as ArrayRef),
            ("f", Arc::new(Float64Array::from(vec![1.0; 7])) as ArrayRef),
        ])
        .unwrap();
        let kept = |p: &ScanPredicate| kept_wherever_the_columns_lie(&batch, p);
        let any = ScanPredicate::Or;
        let all = ScanPredicate::And;
        let unknown = || eq("f", json!(1));
        for (predicate, want) in [
            (null("a"), Some("..11..1")),
            (not_null("a"), Some("11..11.")),
            (null("f"), Some(".......")),
            (not_null("f"), Some("1111111")),
            // A comparison with NULL keeps its row for the host.
            (
                any(vec![eq("a", json!(1)), eq("a", json!(3))]),
                Some("1.11111"),
            ),
            (any(vec![eq("a", json!(1)), null("b")]), Some("1111 1.1")),
            (any(vec![null("a"), null("b")]), Some(".111..1")),
            (
                any(vec![not_null("a"), eq("b", json!("x"))]),
                Some("1111 11."),
            ),
            (
                any(vec![
                    all(vec![eq("a", json!(1)), eq("b", json!("y"))]),
                    all(vec![null("a"), eq("b", json!("x"))]),
                ]),
                Some("..111 .1"),
            ),
            (
                any(vec![eq("b", json!("y")), eq("b", json!("z"))]),
                Some(".1.1111"),
            ),
            (
                any(vec![
                    eq("b", json!("x")),
                    eq("a", json!(3)),
                    eq("b", json!("z")),
                ]),
                Some("1111.11"),
            ),
            // A text says nothing about another type, alone or in a list.
            (any(vec![eq("a", json!("1")), eq("a", json!("2"))]), None),
            // A list is evidence for files and row groups. Its equalities
            // stand beside it.
            (any(vec![list(vec![2, 3]), null("b")]), None),
            (list(vec![2, 3]), None),
            (
                any(vec![
                    all(vec![
                        list(vec![2, 3]),
                        any(vec![eq("a", json!(2)), eq("a", json!(3))]),
                    ]),
                    null("b"),
                ]),
                Some(".111 .11"),
            ),
            // Many integers are searched, few compared.
            (
                any((3..20).rev().map(|n| eq("a", json!(n))).collect()),
                Some("..11 .11"),
            ),
            (
                any(std::iter::once(null("b"))
                    .chain((3..20).map(|n| eq("a", json!(n))))
                    .collect()),
                Some(".111 .11"),
            ),
            // What cannot be decided keeps the rows of an OR, and says
            // nothing beside an AND.
            (any(vec![eq("a", json!(1)), unknown()]), None),
            (
                any(vec![all(vec![eq("a", json!(1)), unknown()]), null("a")]),
                Some("1.11 1.1"),
            ),
            (
                all(vec![any(vec![unknown(), null("a")]), null("b")]),
                Some(".1.1..."),
            ),
            (
                any(vec![
                    null("a"),
                    ScanPredicate::PruningOnly(Box::new(null("b"))),
                ]),
                None,
            ),
            (any(vec![]), None),
            (all(vec![]), None),
        ] {
            let want = want.map(|w| w.replace(' ', ""));
            assert_eq!(kept(&predicate), want, "{predicate:?}");
        }
        lists_of_other_columns_decide(&b);
    }
}
