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
    /// True when this predicate restricts physical file/row-group coverage only
    /// and compiles to no row-level filter inside the Parquet decoder.
    #[must_use]
    pub fn is_pruning_only(&self) -> bool {
        match self {
            Self::PruningOnly(_) | Self::IntegerIn { .. } => true,
            Self::And(parts) => !parts.is_empty() && parts.iter().all(Self::is_pruning_only),
            _ => false,
        }
    }
}

/// A strict comparison against a non-null signed integer constant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum IntegerComparison {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

/// Limit before deduplication, shared with the serial hash build observer.
pub const INTEGER_SET_MAX: usize = 64;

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
    Compare(IntegerComparison, i64),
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
    fn sparse_keys(&self, span: u64) -> Option<IntegerSet> {
        if span <= 1 || self.keys != self.retained.len() as u64 {
            return None;
        }
        let keys = IntegerSet::try_from(self.retained.clone()).ok()?;
        (span >= keys.values().len() as u64).then_some(keys)
    }

    #[must_use]
    pub fn pruning_predicate(&self, name: &str) -> Option<ScanPredicate> {
        use ScanPredicate::{And, Ge, IntegerIn, Le, PruningOnly};
        let (lo, hi) = self.bounds?;
        if let Some(keys) = self.sparse_keys(lo.abs_diff(hi)) {
            return Some(IntegerIn {
                field: name.to_owned(),
                keys,
            });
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
        if self.keys < INTEGER_SET_MAX as u64 {
            self.retained.push(key);
        }
        self.keys = self.keys.saturating_add(1);
    }
}

/// Resolve IDs before converting to the internal logical names used by
/// manifest and Parquet statistics. Decline the entire hint on any mismatch.
#[must_use]
pub fn bind(schema: &Schema, terms: &[IntegerPredicate]) -> Option<ScanPredicate> {
    if terms.is_empty() || terms.len() > 64 {
        return None;
    }
    let mut parts = Vec::with_capacity(terms.len());
    for term in terms {
        let mut matches = schema.fields.iter().filter(|f| f.id == term.field_id);
        let column = matches.next()?;
        if matches.next().is_some()
            || schema
                .fields
                .iter()
                .any(|f| f.id != column.id && f.name == column.name)
        {
            return None;
        }
        let valid = |n| match column.r#type {
            IcebergType::Long => true,
            IcebergType::Int => i32::try_from(n).is_ok(),
            _ => false,
        };
        let field = column.name.clone();
        match &term.test {
            IntegerCondition::Compare(op, n) if valid(*n) => {
                let value = (*n).into();
                parts.push(match op {
                    IntegerComparison::Eq => ScanPredicate::Eq { field, value },
                    IntegerComparison::Lt => ScanPredicate::Lt { field, value },
                    IntegerComparison::Le => ScanPredicate::Le { field, value },
                    IntegerComparison::Gt => ScanPredicate::Gt { field, value },
                    IntegerComparison::Ge => ScanPredicate::Ge { field, value },
                });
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
    }
    Some(ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(
        parts,
    ))))
}

#[cfg(test)]
mod tests {
    use super::{
        decimal_literal, timestamp_literal, DecimalLiteral, IntegerBuildDomain, INTEGER_SET_MAX,
    };
    use serde_json::json;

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
    fn a_build_domain_keeps_no_more_keys_than_a_set_may_hold() {
        let mut domain = IntegerBuildDomain::default();
        for (seen, key) in (1..).zip(0..1000) {
            domain.include(key);
            assert_eq!(domain.keys, seen);
            assert_eq!(
                domain.retained.len(),
                INTEGER_SET_MAX.min(domain.keys as usize)
            );
        }
        assert_eq!(domain.bounds, Some((0, 999)));
    }
}
