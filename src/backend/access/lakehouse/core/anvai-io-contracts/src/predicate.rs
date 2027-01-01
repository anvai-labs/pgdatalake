//! What a host may tell a scan about the rows it needs, and what the scan
//! may conclude about files and row groups.
use crate::metadata::{IcebergType, Schema};

/// A scan predicate. Slice 8: Eq over identity-transform partitions
/// (conservative — non-identity transforms are never pruned). Slice 14:
/// Eq/Lt/Le/Gt/Ge bounds pruning over parquet column stats; non-identity
/// transforms, unknown fields and missing bounds always KEEP the file.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum ScanPredicate {
    /// Restrict physical coverage only. The host retains the exact join.
    PruningOnly(Box<ScanPredicate>),
    And(Vec<ScanPredicate>),
    /// At least one must hold. A part that cannot be decided leaves the whole
    /// undecided, and an empty list excludes nothing.
    Or(Vec<ScanPredicate>),
    IsNull {
        field: String,
    },
    NotNull {
        field: String,
    },
    /// Membership is coverage only. The host checks the original list.
    IntegerIn {
        field: String,
        keys: IntegerSet,
    },
    Eq {
        field: String,
        value: serde_json::Value,
    },
    Lt {
        field: String,
        value: serde_json::Value,
    },
    Le {
        field: String,
        value: serde_json::Value,
    },
    Gt {
        field: String,
        value: serde_json::Value,
    },
    Ge {
        field: String,
        value: serde_json::Value,
    },
}

/// The days since 1970-01-01 of a date constant, written `{"date": N}`. The
/// unit is part of the value: a plain number never stands for a date, and
/// whoever does not know the form cannot take it for a number.
#[must_use]
pub fn date_literal(value: &serde_json::Value) -> Option<i32> {
    let object = value.as_object().filter(|object| object.len() == 1)?;
    i32::try_from(object.get("date")?.as_i64()?).ok()
}

/// The microseconds since 1970-01-01 of a timestamp constant, written
/// `{"timestamp": N}`. The unit is part of the value, as for a date.
#[must_use]
pub fn timestamp_literal(value: &serde_json::Value) -> Option<i64> {
    let object = value.as_object().filter(|object| object.len() == 1)?;
    object.get("timestamp")?.as_i64()
}

/// A decimal constant, written `{"decimal": "D"}` with the constant in plain
/// decimal text, and with `"column_scale": S` when its host declared the
/// column that scale. The scale is part of the value: a plain number never
/// stands for a decimal, whose stored digits count another unit per field.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecimalLiteral {
    /// The constant without its point: `10^scale` of these are one unit.
    pub unscaled: i128,
    pub scale: u32,
    /// The scale of the column as the host declared it, if it did.
    pub column_scale: Option<u32>,
}

impl DecimalLiteral {
    /// The constant counted on the scale a file stores its values in. `None`
    /// when that is not exact: the stored scale is below the constant's, or
    /// the host declared the column another scale, which makes it round every
    /// value before it compares.
    #[must_use]
    pub fn on_scale(&self, stored: u32) -> Option<i128> {
        if self.scale > stored || self.column_scale.is_some_and(|declared| declared != stored) {
            return None;
        }
        self.unscaled
            .checked_mul(10_i128.checked_pow(stored - self.scale)?)
    }
}

/// `{"decimal": "D"}`, or that with `"column_scale": S`.
#[must_use]
pub fn decimal_literal(value: &serde_json::Value) -> Option<DecimalLiteral> {
    let object = value.as_object()?;
    let column_scale = match object.get("column_scale") {
        None => None,
        Some(value) => Some(u32::try_from(value.as_u64()?).ok()?),
    };
    if object.len() != usize::from(column_scale.is_some()) + 1 {
        return None;
    }
    let text = object.get("decimal")?.as_str()?;
    let (negative, unsigned) = text
        .strip_prefix('-')
        .map_or((false, text), |rest| (true, rest));
    let (whole, fraction) = unsigned.split_once('.').unwrap_or((unsigned, ""));
    if whole.is_empty()
        || unsigned.ends_with('.')
        || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        || !whole.bytes().all(|byte| byte.is_ascii_digit())
    {
        return None;
    }
    // Zeros at the end of the constant change no value.
    let kept = fraction.trim_end_matches('0').len();
    let unscaled: i128 = format!("{whole}{}", &fraction[..kept]).parse().ok()?;
    Some(DecimalLiteral {
        unscaled: if negative {
            unscaled.checked_neg()?
        } else {
            unscaled
        },
        scale: u32::try_from(kept).ok()?,
        column_scale,
    })
}

impl ScanPredicate {
    /// Decode ordinary scan clauses. This checks expression shape only.
    /// Use the strict binders on the original input for pinned pruning hints.
    /// Errors must not include host expressions or literal values.
    ///
    /// # Errors
    ///
    /// Returns a fixed message when `node` is not an object, when an `and` or
    /// `or` group has other members, is not an array or is an empty `or`, when
    /// `op`, `field` or a needed `value` is missing, when the `in` list is not
    /// a bounded integer list, or when `op` is unknown. A nested clause fails
    /// the same way.
    pub fn from_json(node: &serde_json::Value) -> Result<Self, String> {
        let object = node.as_object().ok_or("expected a predicate object")?;
        for kind in ["and", "or"] {
            if let Some(children) = object.get(kind) {
                if object.len() != 1 {
                    return Err("ambiguous predicate group".into());
                }
                let children = children.as_array().ok_or("expected a predicate array")?;
                if kind == "or" && children.is_empty() {
                    return Err("empty predicate disjunction".into());
                }
                let parts = children
                    .iter()
                    .map(Self::from_json)
                    .collect::<Result<_, _>>()?;
                return Ok(if kind == "and" {
                    Self::And(parts)
                } else {
                    Self::Or(parts)
                });
            }
        }
        let text = |key: &str| object.get(key).and_then(serde_json::Value::as_str);
        let op = text("op").ok_or("predicate missing op")?;
        let field = text("field").ok_or("predicate missing field")?.to_owned();
        let value = || object.get("value").ok_or("predicate missing value");
        match op {
            "is_null" => Ok(Self::IsNull { field }),
            "not_null" => Ok(Self::NotNull { field }),
            "in" => Ok(Self::IntegerIn {
                field,
                keys: IntegerSet::from_json(value()?).ok_or("expected a bounded integer list")?,
            }),
            _ => {
                let comparison = comparison_operator(op).ok_or("unsupported predicate op")?;
                Ok(compare(field, comparison, value()?.clone()))
            }
        }
    }

    /// True when this predicate restricts physical file/row-group coverage only
    /// and compiles to no row-level filter inside the Parquet decoder.
    #[must_use]
    pub fn is_pruning_only(&self) -> bool {
        match self {
            Self::PruningOnly(_) | Self::IntegerIn { .. } => true,
            Self::And(parts) | Self::Or(parts) => {
                !parts.is_empty() && parts.iter().all(Self::is_pruning_only)
            }
            _ => false,
        }
    }
}

/// Comparison shared by ordinary clauses and type-checked pruning hints.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ComparisonOperator {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

/// Compatibility name for existing integer predicate consumers.
pub use ComparisonOperator as IntegerComparison;

/// Limit before deduplication for one literal or serialized list.
pub const INTEGER_SET_MAX: usize = 64;

/// Maximum observations for each independent serial integer set.
pub const JOIN_BUILD_MAX: usize = 256;

/// Row-aligned observations for one exclusive two-key semi join, before deduplication.
pub const JOIN_PAIR_MAX: usize = 1000;

/// Sorted, bounded membership. Decode through the same constructor as a
/// trusted host so a replay cannot present unsorted keys to binary search.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "Vec<i64>")]
pub struct IntegerSet(Vec<i64>);

impl TryFrom<Vec<i64>> for IntegerSet {
    type Error = &'static str;

    fn try_from(mut values: Vec<i64>) -> Result<Self, Self::Error> {
        if !(1..=INTEGER_SET_MAX).contains(&values.len()) {
            return Err("expected 1 to 64 signed keys");
        }
        values.sort_unstable();
        values.dedup();
        Ok(Self(values))
    }
}

impl IntegerSet {
    #[must_use]
    pub fn from_json(value: &serde_json::Value) -> Option<Self> {
        let items = value.as_array()?;
        if items.len() > INTEGER_SET_MAX {
            return None;
        }
        Self::try_from(
            items
                .iter()
                .map(serde_json::Value::as_i64)
                .collect::<Option<Vec<_>>>()?,
        )
        .ok()
    }

    #[inline]
    #[must_use]
    pub fn overlaps(&self, lo: i64, hi: i64) -> bool {
        lo > hi
            || self
                .0
                .get(self.0.partition_point(|&v| v < lo))
                .is_some_and(|&v| v <= hi)
    }

    #[inline]
    #[must_use]
    pub fn values(&self) -> &[i64] {
        &self.0
    }
}

/// A complete, necessary condition on a signed column.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum IntegerCondition {
    Compare(ComparisonOperator, i64),
    Between(i64, i64),
    In(IntegerSet),
}

/// One necessary conjunct of a host's exact filter on the pinned input.
/// Use the logical Iceberg field ID, never a column ordinal or a file name.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntegerPredicate {
    pub field_id: i64,
    pub test: IntegerCondition,
}

/// Can any complete, row-aligned integer pair fall inside both closed
/// intervals? The caller proves build EOF and preserves row alignment.
/// Unknown bounds or incomplete observations must keep the candidate.
#[must_use]
pub fn integer_pairs_may_match(
    left: &[i64],
    right: &[i64],
    bounds: [Option<(i64, i64)>; 2],
) -> bool {
    let [Some((a, b)), Some((c, d))] = bounds else {
        return true;
    };
    if a > b || c > d || left.len() != right.len() || !(1..=JOIN_PAIR_MAX).contains(&left.len()) {
        return true;
    }
    left.iter()
        .zip(right)
        .any(|(x, y)| (a..=b).contains(x) && (c..=d).contains(y))
}

/// Constant-space summary. Only a host that reached successful build EOF may
/// install it. NULLs do not match a strict equality.
#[derive(Default)]
pub struct IntegerBuildDomain {
    pub bounds: Option<(i64, i64)>,
    pub keys: u64,
    // A prefix is never a membership proof. Keep counting after the cap.
    retained: Vec<i64>,
}

impl IntegerBuildDomain {
    #[must_use]
    pub fn range(lo: i64, hi: i64) -> Self {
        Self {
            bounds: Some((lo, hi)),
            ..Self::default()
        }
    }

    // Membership improves on the range only when a key is missing.
    // Compare distances without overflowing at either signed extreme.
    fn sparse_keys(&self, span: u64) -> Option<Vec<i64>> {
        if span <= 1 || self.keys == 0 || self.keys != self.retained.len() as u64 {
            return None;
        }
        let mut keys = self.retained.clone();
        keys.sort_unstable();
        keys.dedup();
        (span >= keys.len() as u64).then_some(keys)
    }

    #[must_use]
    pub fn pruning_predicate(&self, name: &str) -> Option<ScanPredicate> {
        use ScanPredicate::{And, Ge, IntegerIn, Le, PruningOnly};
        let (lo, hi) = self.bounds?;
        if let Some(keys) = self.sparse_keys(lo.abs_diff(hi)) {
            // Keep the serialized list limit. Every chunk is sorted and
            // unique, and a match in any chunk keeps the candidate.
            let member = |values| IntegerIn {
                field: name.to_owned(),
                keys: IntegerSet(values),
            };
            if keys.len() <= INTEGER_SET_MAX {
                return Some(member(keys));
            }
            return Some(ScanPredicate::Or(
                keys.chunks(INTEGER_SET_MAX)
                    .map(|chunk| member(chunk.to_vec()))
                    .collect(),
            ));
        }
        Some(PruningOnly(Box::new(And(vec![
            Ge {
                field: name.to_owned(),
                value: lo.into(),
            },
            Le {
                field: name.to_owned(),
                value: hi.into(),
            },
        ]))))
    }

    /// Runs once per build key, so it must not grow past the cap.
    #[inline]
    pub fn include(&mut self, key: i64) {
        self.bounds = Some(
            self.bounds
                .map_or((key, key), |(lo, hi)| (lo.min(key), hi.max(key))),
        );
        if self.keys < JOIN_BUILD_MAX as u64 {
            self.retained.push(key);
        }
        self.keys = self.keys.saturating_add(1);
    }
}

/// What a coverage hint says about single rows: the same condition, with each
/// list as the equalities it stands for. A row for which it is false cannot
/// pass the host's own condition either. Use it only where the host rechecks
/// every row it gets.
#[must_use]
pub fn row_condition(hint: &ScanPredicate) -> ScanPredicate {
    let each = |parts: &[ScanPredicate]| parts.iter().map(row_condition).collect();
    match hint {
        ScanPredicate::PruningOnly(inner) => row_condition(inner),
        ScanPredicate::And(parts) => ScanPredicate::And(each(parts)),
        ScanPredicate::Or(parts) => ScanPredicate::Or(each(parts)),
        ScanPredicate::IntegerIn { field, keys } => ScanPredicate::Or(
            keys.values()
                .iter()
                .map(|&key| ScanPredicate::Eq {
                    field: field.clone(),
                    value: key.into(),
                })
                .collect(),
        ),
        other => other.clone(),
    }
}

/// Resolve IDs before converting to the internal logical names used by
/// manifest and Parquet statistics. Decline the entire hint on any mismatch.
#[must_use]
pub fn bind(schema: &Schema, terms: &[IntegerPredicate]) -> Option<ScanPredicate> {
    if terms.is_empty() || terms.len() > MAX_HINT_LEAVES {
        return None;
    }
    let mut parts = Vec::with_capacity(terms.len());
    for term in terms {
        push_term(schema, term, &mut parts)?;
    }
    Some(ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(
        parts,
    ))))
}

fn push_term(
    schema: &Schema,
    term: &IntegerPredicate,
    parts: &mut Vec<ScanPredicate>,
) -> Option<()> {
    let column = unique_column(schema, term.field_id)?;
    let valid = |n| match column.r#type {
        IcebergType::Long => true,
        IcebergType::Int => i32::try_from(n).is_ok(),
        _ => false,
    };
    let field = column.name.clone();
    match &term.test {
        IntegerCondition::Compare(op, n) if valid(*n) => {
            let value = (*n).into();
            parts.push(compare(field, *op, value));
        }
        IntegerCondition::Between(lo, hi) if valid(*lo) && valid(*hi) => {
            parts.push(ScanPredicate::Ge {
                field: field.clone(),
                value: (*lo).into(),
            });
            parts.push(ScanPredicate::Le {
                field,
                value: (*hi).into(),
            });
        }
        IntegerCondition::In(keys) if keys.values().iter().copied().all(valid) => {
            parts.push(ScanPredicate::IntegerIn {
                field,
                keys: keys.clone(),
            });
        }
        _ => return None,
    }
    Some(())
}

fn unique_column(schema: &Schema, id: i64) -> Option<&crate::metadata::Field> {
    let mut matches = schema.fields.iter().filter(|f| f.id == id);
    let column = matches.next()?;
    if matches.next().is_some()
        || schema
            .fields
            .iter()
            .any(|f| f.id != column.id && f.name == column.name)
    {
        return None;
    }
    Some(column)
}

fn comparison_operator(op: &str) -> Option<ComparisonOperator> {
    use serde::Deserialize;
    ComparisonOperator::deserialize(
        serde::de::value::StrDeserializer::<serde::de::value::Error>::new(op),
    )
    .ok()
}

fn compare(field: String, op: ComparisonOperator, value: serde_json::Value) -> ScanPredicate {
    match op {
        ComparisonOperator::Eq => ScanPredicate::Eq { field, value },
        ComparisonOperator::Lt => ScanPredicate::Lt { field, value },
        ComparisonOperator::Le => ScanPredicate::Le { field, value },
        ComparisonOperator::Gt => ScanPredicate::Gt { field, value },
        ComparisonOperator::Ge => ScanPredicate::Ge { field, value },
    }
}

const MAX_HINT_LEAVES: usize = 64;
const MAX_HINT_DEPTH: usize = 16;

// The outer conjunction is the host's list of scan clauses. Reject duplicate
// fields, mixed operators and unknown keys before binding any of its terms.
#[derive(serde::Deserialize)]
#[serde(untagged, deny_unknown_fields)]
enum Hint {
    All {
        and: Vec<Self>,
    },
    Any {
        or: Vec<Self>,
    },
    Leaf {
        field: String,
        r#type: String,
        op: String,
        value: Literal,
    },
}

// Distinguish units and reject duplicate keys before converting a tagged
// literal to the existing reader representation. Floating values stay local.
#[derive(serde::Deserialize, serde::Serialize)]
#[serde(untagged, deny_unknown_fields)]
enum Literal {
    Null(()),
    Integer(i64),
    Keys(IntegerSet),
    Boolean(bool),
    Text(String),
    Date { date: i32 },
    Timestamp { timestamp: i64 },
    Scaled { decimal: String, column_scale: u32 },
    Decimal { decimal: String },
}

fn scalar_tag(ty: &IcebergType) -> Option<&'static str> {
    use IcebergType as T;
    Some(match ty {
        T::Boolean => "boolean",
        T::Int => "int",
        T::Long => "long",
        T::Float => "float",
        T::Double => "double",
        T::Date => "date",
        T::Time => "time",
        T::Timestamp => "timestamp",
        T::Timestamptz => "timestamptz",
        T::TimestampNanos => "timestamp_ns",
        T::TimestamptzNanos => "timestamptz_ns",
        T::String => "string",
        T::Uuid => "uuid",
        T::Binary => "binary",
        T::Fixed(width) if *width > 0 => "fixed",
        T::Decimal { precision, scale } if (1..=38).contains(precision) && scale <= precision => {
            "decimal"
        }
        T::Decimal { .. }
        | T::Fixed(_)
        | T::Unknown
        | T::Variant
        | T::Struct(_)
        | T::List(_)
        | T::Map(_) => return None,
    })
}

fn typed_comparison(
    ty: &IcebergType,
    field: String,
    op: ComparisonOperator,
    literal: Literal,
) -> Option<ScanPredicate> {
    use IcebergType as T;
    let value = serde_json::to_value(literal).ok()?;
    let valid = match ty {
        T::Boolean => op == ComparisonOperator::Eq && value.is_boolean(),
        T::String => op == ComparisonOperator::Eq && value.is_string(),
        T::Date => date_literal(&value).is_some(),
        T::Timestamp | T::Timestamptz => timestamp_literal(&value).is_some(),
        T::Decimal { precision, scale } => {
            let n = decimal_literal(&value)?.on_scale(*scale)?;
            n.unsigned_abs() < 10_u128.checked_pow(*precision)?
        }
        // Signed comparisons use push_term. All other scalars are null-only.
        T::Int
        | T::Long
        | T::Time
        | T::Float
        | T::Double
        | T::TimestampNanos
        | T::TimestamptzNanos
        | T::Fixed(_)
        | T::Binary
        | T::Uuid
        | T::Unknown
        | T::Variant
        | T::Struct(_)
        | T::List(_)
        | T::Map(_) => return None,
    };
    valid.then(|| compare(field, op, value))
}

struct Binder<'a> {
    schema: &'a Schema,
    integers_only: bool,
    remaining: usize,
}

impl Binder<'_> {
    fn group(&mut self, terms: Vec<Hint>, depth: usize) -> Option<Vec<ScanPredicate>> {
        if terms.is_empty() || terms.len() > self.remaining {
            return None;
        }
        let mut parts = Vec::with_capacity(terms.len());
        for term in terms {
            match term {
                Hint::All { and } => {
                    parts.push(ScanPredicate::And(self.group(and, depth.checked_sub(1)?)?));
                }
                Hint::Any { or } => {
                    parts.push(ScanPredicate::Or(self.group(or, depth.checked_sub(1)?)?));
                }
                Hint::Leaf {
                    field,
                    r#type,
                    op,
                    value,
                } => {
                    self.remaining = self.remaining.checked_sub(1)?;
                    self.leaf(&mut parts, field, &r#type, &op, value)?;
                }
            }
        }
        Some(parts)
    }

    fn leaf(
        &self,
        parts: &mut Vec<ScanPredicate>,
        field: String,
        tag: &str,
        op: &str,
        value: Literal,
    ) -> Option<()> {
        let column = self.schema.fields.iter().find(|f| f.name == field)?;
        let ty = &column.r#type;
        if scalar_tag(ty)? != tag {
            return None;
        }
        let integer = matches!(ty, IcebergType::Int | IcebergType::Long);
        if self.integers_only && !integer {
            return None;
        }
        if !self.integers_only && matches!(value, Literal::Null(())) {
            unique_column(self.schema, column.id)?;
            parts.push(match op {
                "is_null" => ScanPredicate::IsNull { field },
                "not_null" => ScanPredicate::NotNull { field },
                _ => return None,
            });
            return Some(());
        }
        let comparison = || comparison_operator(op);
        if integer {
            let test = match value {
                Literal::Keys(keys) if op == "in" => IntegerCondition::In(keys),
                Literal::Integer(n) => IntegerCondition::Compare(comparison()?, n),
                _ => return None,
            };
            push_term(
                self.schema,
                &IntegerPredicate {
                    field_id: column.id,
                    test,
                },
                parts,
            )?;
        } else {
            unique_column(self.schema, column.id)?;
            parts.push(typed_comparison(ty, field, comparison()?, value)?);
        }
        Some(())
    }
}

fn bind_hint(schema: &Schema, hint: &str, integers_only: bool) -> Option<ScanPredicate> {
    let Hint::All { and } = serde_json::from_str(hint).ok()? else {
        return None;
    };
    let mut binder = Binder {
        schema,
        integers_only,
        remaining: MAX_HINT_LEAVES,
    };
    Some(ScanPredicate::And(binder.group(and, MAX_HINT_DEPTH)?))
}

/// Bind a host's integer hint to the selected schema. Allow up to 16 nested
/// AND/OR levels under the clause list and 64 leaves across the whole tree.
/// Any unsupported branch declines the entire hint. Always recheck the exact
/// expression in the host, including membership and null semantics.
#[must_use]
pub fn bind_integer_pruning(schema: &Schema, hint: &str) -> Option<ScanPredicate> {
    bind_hint(schema, hint, true).map(|p| ScanPredicate::PruningOnly(Box::new(p)))
}

/// Bind the same tree as [`bind_integer_pruning`] with additional scalar
/// operations. The host must prove byte-exact string equality, compatible
/// temporal units and safe omission of conversions before using these hints.
/// Flat scalar null tests require a null literal. Every condition stays
/// subject to the host's exact recheck.
#[must_use]
pub fn bind_typed_pruning(schema: &Schema, hint: &str) -> Option<ScanPredicate> {
    bind_typed_filter(schema, hint).map(|p| ScanPredicate::PruningOnly(Box::new(p)))
}

/// Bind a complete static predicate for coverage and candidate row filtering.
/// Use only after proving both the scalar semantics of [`bind_typed_pruning`]
/// and permission to omit nonmatching rows before host conversion. Membership
/// leaves remain coverage-only. The host must recheck every surviving row.
#[must_use]
pub fn bind_typed_filter(schema: &Schema, hint: &str) -> Option<ScanPredicate> {
    bind_hint(schema, hint, false)
}

#[cfg(test)]
mod tests {
    use super::{decimal_literal, timestamp_literal, DecimalLiteral, IntegerBuildDomain};
    use serde_json::json;

    /// No part may be lost, and none may become stricter than it was.
    #[test]
    fn a_hint_keeps_its_shape_as_a_condition_on_rows() {
        use super::{row_condition, IntegerSet, ScanPredicate as P};
        let is = |key: i64| P::Eq {
            field: "k".into(),
            value: key.into(),
        };
        let low = P::Lt {
            field: "n".into(),
            value: 4.into(),
        };
        let null = P::IsNull { field: "k".into() };
        let list = P::IntegerIn {
            field: "k".into(),
            keys: IntegerSet::try_from(vec![9, 3]).unwrap(),
        };
        let hint = |part: P| P::PruningOnly(Box::new(part));
        let either = P::Or(vec![null.clone(), hint(list)]);
        let whole = hint(P::And(vec![low.clone(), either]));
        let keys = P::Or(vec![is(3), is(9)]);
        assert_eq!(
            row_condition(&whole),
            P::And(vec![low, P::Or(vec![null, keys])])
        );
    }

    #[test]
    fn ordinary_scan_decoding_preserves_shape_and_refuses_invalid_children() {
        use super::ScanPredicate as P;
        let decode = |value| P::from_json(&value);
        for op in ["eq", "lt", "le", "gt", "ge"] {
            let leaf = json!({"op":op,"field":"k","value":7});
            let expression = json!({"and":[leaf,{"or":[
                {"op":"is_null","field":"k"},
                {"op":"in","field":"k","value":[7,9,7]}
            ]}]});
            let P::And(parts) = decode(expression).unwrap() else {
                panic!("expected AND")
            };
            assert_eq!(parts[0], decode(leaf).unwrap());
            assert!(matches!(&parts[1],P::Or(children) if children.len() == 2));
        }
        for invalid in [
            json!({"and":[],"or":[]}),
            json!({"or":[]}),
            json!({"and":[{"op":"regex","field":"k","value":"x"}]}),
            json!({"op":"in","field":"k","value":vec![1;65]}),
            json!({"op":"lt","field":"k"}),
        ] {
            assert!(decode(invalid).is_err());
        }
    }

    #[test]
    fn pair_bounds_do_not_cross_rows_or_trust_incomplete_coverage() {
        use super::integer_pairs_may_match as keeps;
        let bounds = [Some((1, 1)), Some((2, 2))];
        assert!(!keeps(&[1, 3], &[4, 2], bounds));
        assert!(keeps(&[1, 3, 1], &[4, 2, 2], bounds));
        assert!(keeps(&[1, 3], &[4], bounds));
        assert!(keeps(&[], &[], bounds));
        for count in [256, 257, 999, 1000] {
            let left = vec![1; count];
            let mut right = vec![4; count];
            assert!(!keeps(&left, &right, bounds));
            right[count - 1] = 2;
            assert!(keeps(&left, &right, bounds));
        }
        assert!(keeps(&[1; 1001], &[4; 1001], bounds));
        assert!(!keeps(&[1; 64], &[4; 64], bounds));
        assert!(keeps(&[1], &[4], [None, bounds[1]]));
        assert!(keeps(&[1], &[4], [Some((2, 1)), bounds[1]]));
        assert!(keeps(
            &[i64::MAX],
            &[i64::MIN],
            [Some((i64::MAX, i64::MAX)), Some((i64::MIN, i64::MIN))]
        ));
    }

    fn typed_field(ty: &serde_json::Value) -> super::Schema {
        serde_json::from_value(json!({
            "type": "struct", "schema-id": 1,
            "fields": [{"id": 9, "name": "key", "type": ty, "required": false}]
        }))
        .unwrap()
    }

    #[test]
    fn typed_null_checks_require_unambiguous_flat_fields_and_exact_tags() {
        use super::{bind_integer_pruning, bind_typed_pruning, ScanPredicate as P};
        for ty in [
            "boolean",
            "int",
            "long",
            "float",
            "double",
            "date",
            "time",
            "timestamp",
            "timestamptz",
            "timestamp_ns",
            "timestamptz_ns",
            "string",
            "uuid",
            "fixed",
            "binary",
            "decimal",
        ] {
            let physical = match ty {
                "decimal" => "decimal(5,2)",
                "fixed" => "fixed[4]",
                _ => ty,
            };
            let schema = typed_field(&json!(physical));
            for op in ["is_null", "not_null"] {
                let hint = |tag: &str, value: serde_json::Value| {
                    json!({"and":[{"field":"key","type":tag,"op":op,"value":value}]}).to_string()
                };
                let valid = hint(ty, json!(null));
                let leaf = if op == "is_null" {
                    P::IsNull {
                        field: "key".into(),
                    }
                } else {
                    P::NotNull {
                        field: "key".into(),
                    }
                };
                assert_eq!(
                    bind_typed_pruning(&schema, &valid),
                    Some(P::PruningOnly(Box::new(P::And(vec![leaf])))),
                    "{ty}"
                );
                assert!(bind_integer_pruning(&schema, &valid).is_none());
                assert!(bind_typed_pruning(&schema, &hint("bogus", json!(null))).is_none());
                assert!(bind_typed_pruning(&schema, &hint(ty, json!(0))).is_none());
            }
        }
        for ty in [
            json!("unknown"),
            json!("variant"),
            json!("fixed[0]"),
            json!("decimal(3,5)"),
            json!({"type":"struct","fields":[]}),
            json!({"type":"list","element-id":12,"element":"long"}),
            json!({"type":"map","key-id":3,"key":"int","value-id":4,"value":"long"}),
        ] {
            let schema = typed_field(&ty);
            let tag = match &schema.fields[0].r#type {
                super::IcebergType::Decimal { .. } => "decimal",
                super::IcebergType::Fixed(_) => "fixed",
                _ => ty.as_str().or_else(|| ty["type"].as_str()).unwrap(),
            };
            let hint = json!({"and":[{"field":"key","type":tag,"op":"is_null","value":null}]});
            assert!(
                bind_typed_pruning(&schema, &hint.to_string()).is_none(),
                "{ty}"
            );
        }
    }

    #[test]
    fn typed_comparisons_keep_units_and_decline_inexact_or_ambiguous_branches() {
        use super::{bind_integer_pruning, bind_typed_pruning};
        for (ty, op, value, supported) in [
            ("boolean", "eq", json!(false), true),
            ("boolean", "ge", json!(false), false),
            ("boolean", "eq", json!(0), false),
            ("string", "eq", json!("é"), true),
            ("string", "eq", json!(2), false),
            ("string", "gt", json!("ABC"), false),
            ("int", "in", json!([3, 5]), true),
            ("long", "le", json!(i64::MAX), true),
            ("int", "eq", json!(i64::MAX), false),
            (
                "decimal",
                "lt",
                json!({"decimal":"-999.99","column_scale":2}),
                true,
            ),
            ("decimal", "ge", json!({"decimal":"3.2000"}), true),
            ("decimal", "gt", json!({"decimal":"3.201"}), false),
            (
                "decimal",
                "le",
                json!({"decimal":"1","column_scale":3}),
                false,
            ),
            ("decimal", "gt", json!({"decimal":"1000"}), false),
            ("decimal", "eq", json!(1.1), false),
            ("date", "lt", json!({"date":-1}), true),
            ("date", "eq", json!({"date":i64::MAX}), false),
            ("date", "lt", json!(5), false),
            ("timestamp", "ge", json!({"timestamp":i64::MIN}), true),
            ("timestamptz", "lt", json!({"timestamp":1}), true),
            ("timestamp", "ge", json!({"timestamp":1,"date":1}), false),
            ("timestamp", "ge", json!({"date":1}), false),
            ("timestamp_ns", "gt", json!({"timestamp":1}), false),
            ("timestamptz_ns", "eq", json!({"timestamp":0}), false),
            ("time", "lt", json!(0), false),
            ("float", "eq", json!(1.0), false),
            ("double", "eq", json!(1), false),
            ("binary", "eq", json!("a"), false),
            ("fixed", "eq", json!("a"), false),
            ("uuid", "eq", json!("a"), false),
        ] {
            let physical = match ty {
                "decimal" => "decimal(5,2)",
                "fixed" => "fixed[4]",
                _ => ty,
            };
            let schema = typed_field(&json!(physical));
            let leaf = json!({"field":"key","type":ty,"op":op,"value":value});
            let null_check = json!({"field":"key","type":ty,"op":"is_null","value":null});
            let hint = json!({"and":[{"or":[null_check,{"and":[leaf]}]}]}).to_string();
            assert_eq!(
                bind_typed_pruning(&schema, &hint).is_some(),
                supported,
                "{hint}"
            );
            if !matches!(ty, "int" | "long") {
                assert!(
                    bind_integer_pruning(&schema, &json!({"and":[leaf]}).to_string()).is_none()
                );
            }
        }
    }

    #[test]
    fn typed_filter_and_coverage_share_validation_not_row_authority() {
        use super::{bind_typed_filter, bind_typed_pruning, ScanPredicate as P};
        let schema = typed_field(&json!("int"));
        let leaf = json!({"field":"key","type":"int","op":"eq","value":7});
        let null_test = json!({"field":"key","type":"int","op":"is_null","value":null});
        let hint = json!({"and":[{"or":[leaf,null_test]}]}).to_string();
        let rows = bind_typed_filter(&schema, &hint).unwrap();
        assert!(!rows.is_pruning_only());
        assert_eq!(
            bind_typed_pruning(&schema, &hint),
            Some(P::PruningOnly(Box::new(rows)))
        );
        for bad in [
            hint.replace("eq", "regex"),
            hint.replace("int", "long"),
            hint.replace('7', "2147483648"),
            hint.replace("is_null", "missing"),
            hint.replace(r#""and":"#, r#""and":[],"and":"#),
        ] {
            assert!(bind_typed_filter(&schema, &bad).is_none());
            assert!(bind_typed_pruning(&schema, &bad).is_none());
        }
    }

    #[test]
    fn typed_pruning_preserves_tagged_literals_and_rejects_duplicate_keys() {
        use super::{bind_typed_pruning, ScanPredicate as P};
        let schema = typed_field(&json!("date"));
        let hint = |value: &str| {
            let raw = r#"{"and":[{"op":"lt","field":"key","type":"date","value":LITERAL}]}"#;
            bind_typed_pruning(&schema, &raw.replace("LITERAL", value))
        };
        assert_eq!(
            hint(r#"{"date":0}"#),
            Some(P::PruningOnly(Box::new(P::And(vec![P::Lt {
                field: "key".into(),
                value: json!({"date":0})
            },]))))
        );
        assert!(hint(r#"{"date":0,"date":2}"#).is_none());
        assert!(hint(r#"{"date":0,"timestamp":0}"#).is_none());
    }

    #[test]
    fn integer_tree_checks_every_branch_and_keeps_grouping() {
        use super::{bind_integer_pruning, IntegerSet, ScanPredicate as P, Schema};
        let schema: Schema = serde_json::from_value(json!({
            "type": "struct", "schema-id": 1,
            "fields": [{"id": 7, "name": "key", "type": "int", "required": false}]
        }))
        .unwrap();
        let lower = json!({"field":"key","type":"int","op":"ge","value":-4});
        let member = json!({"field":"key","type":"int","op":"in","value":[9,3,9]});
        let tree = json!({"and":[{"or":[lower, {"and":[member]}]}]});
        let bind = |v: &serde_json::Value| bind_integer_pruning(&schema, &v.to_string());
        assert_eq!(
            bind(&tree),
            Some(P::PruningOnly(Box::new(P::And(vec![P::Or(vec![
                P::Ge {
                    field: "key".into(),
                    value: (-4).into()
                },
                P::And(vec![P::IntegerIn {
                    field: "key".into(),
                    keys: IntegerSet::try_from(vec![3, 9]).unwrap()
                }]),
            ])]))))
        );
        for invalid in [
            json!({"or":[]}),
            json!({"and":[]}),
            json!({"or":[lower],"and":[member]}),
            json!({"field":"key","type":"int","op":"in","value":[1,null]}),
            json!({"field":"key","type":"int","op":"lt","value":i64::MAX}),
            json!({"field":"key","type":"long","op":"eq","value":0}),
            json!({"field":"key","type":"int","op":"eq","value":0,"or":[lower]}),
        ] {
            assert!(bind(&json!({"and":[{"or":[lower,invalid]}]})).is_none());
        }
        assert!(bind_integer_pruning(
            &schema,
            r#"{"and":[{"field":"key","type":"int","op":"eq","op":"lt","value":0}]}"#
        )
        .is_none());
        let mut ambiguous = schema.clone();
        ambiguous.fields.push(ambiguous.fields[0].clone());
        ambiguous.fields[1].id += 1;
        assert!(bind_integer_pruning(&ambiguous, &tree.to_string()).is_none());
    }

    #[test]
    fn integer_tree_bounds_depth_and_total_leaves() {
        let schema: super::Schema = serde_json::from_value(json!({
            "type":"struct","schema-id":1,
            "fields":[{"id":1,"name":"k","type":"long","required":true}]
        }))
        .unwrap();
        let bind = |v: serde_json::Value| super::bind_integer_pruning(&schema, &v.to_string());
        let leaf = json!({"field":"k","type":"long","op":"lt","value":i64::MAX});
        assert!(bind(json!([[leaf]])).is_none());
        assert!(bind(json!({"or":[leaf]})).is_none());
        let half = json!({"or":vec![leaf.clone();32]});
        assert!(bind(json!({"and":[half,half]})).is_some());
        assert!(bind(json!({"and":[half,half,leaf]})).is_none());
        let mut group = leaf;
        for _ in 0..16 {
            group = json!({"or":[group]});
        }
        assert!(bind(json!({"and":[group]})).is_some());
        assert!(bind(json!({"and":[{"or":[group]}]})).is_none());
    }

    /// The constant is its digits and the scale they count; zeros at the end
    /// change nothing. It counts on a wider scale, never on a narrower one,
    /// and not at all where its host declared the column another scale.
    #[test]
    fn a_decimal_constant_names_its_scale() {
        let decimal = decimal_literal(&json!({ "decimal": "12.34" })).unwrap();
        assert_eq!(
            decimal,
            DecimalLiteral {
                unscaled: 1234,
                scale: 2,
                column_scale: None,
            }
        );
        for (text, unscaled, scale) in [
            ("-0.5", -5, 1),
            ("100", 100, 0),
            ("12.3400", 1234, 2),
            ("0.000", 0, 0),
            ("-0", 0, 0),
            ("00012.30", 123, 1),
            (
                "99999999999999999999999999999999999999",
                10_i128.pow(38) - 1,
                0,
            ),
        ] {
            let got = decimal_literal(&json!({ "decimal": text })).unwrap();
            assert_eq!((got.unscaled, got.scale), (unscaled, scale), "{text}");
        }
        let declared = decimal_literal(&json!({ "decimal": "12.34", "column_scale": 2 })).unwrap();
        assert_eq!(declared.column_scale, Some(2));

        let plain = decimal_literal(&json!({ "decimal": "12.34" })).unwrap();
        assert_eq!(plain.on_scale(2), Some(1234));
        assert_eq!(plain.on_scale(6), Some(12_340_000));
        assert_eq!(plain.on_scale(1), None);
        assert_eq!(declared.on_scale(2), Some(1234));
        assert_eq!(declared.on_scale(6), None);
        // 38 digits have room for one more digit behind the point, and not for two.
        let wide = decimal_literal(&json!({ "decimal": "10000000000000000000000000000000000000" }))
            .unwrap();
        assert_eq!(wide.on_scale(0), Some(10_i128.pow(37)));
        assert_eq!(wide.on_scale(1), Some(10_i128.pow(38)));
        assert_eq!(wide.on_scale(2), None);

        for other in [
            json!({ "decimal": "1e5" }),
            json!({ "decimal": ".5" }),
            json!({ "decimal": "1." }),
            json!({ "decimal": "+1" }),
            json!({ "decimal": "NaN" }),
            json!({ "decimal": "Infinity" }),
            json!({ "decimal": "-Infinity" }),
            json!({ "decimal": "" }),
            json!({ "decimal": "-" }),
            json!({ "decimal": "1.2.3" }),
            json!({ "decimal": " 1" }),
            json!({ "decimal": "１" }),
            // Forty digits: more than 128 bits can hold.
            json!({ "decimal": "1000000000000000000000000000000000000000" }),
            json!({ "decimal": 12 }),
            json!({ "decimal": "1", "zone": 2 }),
            json!({ "decimal": "1", "column_scale": -1 }),
            json!({ "decimal": "1", "column_scale": 1.5 }),
            json!({ "column_scale": 2 }),
            json!({}),
            json!(12),
        ] {
            assert_eq!(decimal_literal(&other), None, "{other}");
        }
    }

    /// The unit is part of the value: nothing else is a moment.
    #[test]
    fn a_timestamp_constant_names_its_unit() {
        for micros in [0, -1, i64::MIN, i64::MAX] {
            assert_eq!(
                timestamp_literal(&json!({ "timestamp": micros })),
                Some(micros)
            );
        }
        for other in [
            json!(0),
            json!({ "date": 0 }),
            json!({ "timestamp": 1.5 }),
            json!({ "timestamp": u64::MAX }),
            json!({ "timestamp": null }),
            json!({ "timestamp": 1, "zone": "x" }),
            json!({}),
        ] {
            assert_eq!(timestamp_literal(&other), None, "{other}");
        }
    }

    /// A build may have any number of rows; the summary may not grow with it.
    #[test]
    fn a_build_domain_retains_at_most_256_keys() {
        let mut domain = IntegerBuildDomain::default();
        for (seen, key) in (1..).zip(0..1000) {
            domain.include(key);
            assert_eq!(domain.keys, seen);
            assert_eq!(
                domain.retained.len(),
                256.min(usize::try_from(domain.keys).unwrap())
            );
        }
        assert_eq!(domain.bounds, Some((0, 999)));
    }
}
