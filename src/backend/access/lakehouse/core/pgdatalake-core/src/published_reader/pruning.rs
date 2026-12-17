//! Coverage hints from a trusted host. These never supply a row-level filter.
use crate::catalog::metadata::{IcebergType, Schema};
use crate::scan::ScanPredicate;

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
pub const PG_DATALAKE_INTEGER_SET_MAX: usize = 64;

/// Sorted, bounded membership. Decode through the same constructor as a
/// trusted host so a replay cannot present unsorted keys to binary search.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(try_from = "Vec<i64>")]
pub struct IntegerSet(Vec<i64>);

impl TryFrom<Vec<i64>> for IntegerSet {
    type Error = &'static str;

    fn try_from(mut values: Vec<i64>) -> Result<Self, Self::Error> {
        if !(1..=PG_DATALAKE_INTEGER_SET_MAX).contains(&values.len()) {
            return Err("expected 1 to 64 signed keys");
        }
        values.sort_unstable();
        values.dedup();
        Ok(Self(values))
    }
}

impl IntegerSet {
    pub(crate) fn from_json(value: &serde_json::Value) -> Option<Self> {
        let items = value.as_array()?;
        if items.len() > PG_DATALAKE_INTEGER_SET_MAX {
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

    pub(crate) fn overlaps(&self, lo: i64, hi: i64) -> bool {
        lo > hi
            || self
                .0
                .get(self.0.partition_point(|&v| v < lo))
                .is_some_and(|&v| v <= hi)
    }

    pub(crate) fn values(&self) -> &[i64] {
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

#[derive(Clone, Copy)]
pub(crate) enum Coverage<'a> {
    Join(i64, &'a super::IntegerBuildDomain),
    Filter(&'a [IntegerPredicate]),
}

/// Resolve IDs before converting to the internal logical names used by
/// manifest and Parquet statistics. Decline the entire hint on any mismatch.
pub(crate) fn bind(schema: &Schema, terms: &[IntegerPredicate]) -> Option<ScanPredicate> {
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
