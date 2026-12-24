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
    use super::{timestamp_literal, IntegerBuildDomain, INTEGER_SET_MAX};
    use serde_json::json;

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
