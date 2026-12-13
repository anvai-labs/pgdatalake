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

/// One necessary conjunct of a host's exact filter on the pinned input.
/// Use the logical Iceberg field ID, never a column ordinal or a file name.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct IntegerPredicate {
    pub field_id: i64,
    pub comparison: IntegerComparison,
    pub value: i64,
}

#[derive(Clone, Copy)]
pub(crate) enum Coverage<'a> {
    Join(i64, super::IntegerBuildRange),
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
        match column.r#type {
            IcebergType::Long => {}
            IcebergType::Int if i32::try_from(term.value).is_ok() => {}
            _ => return None,
        }
        let field = column.name.clone();
        let value = term.value.into();
        parts.push(match term.comparison {
            IntegerComparison::Eq => ScanPredicate::Eq { field, value },
            IntegerComparison::Lt => ScanPredicate::Lt { field, value },
            IntegerComparison::Le => ScanPredicate::Le { field, value },
            IntegerComparison::Gt => ScanPredicate::Gt { field, value },
            IntegerComparison::Ge => ScanPredicate::Ge { field, value },
        });
    }
    Some(ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(
        parts,
    ))))
}
