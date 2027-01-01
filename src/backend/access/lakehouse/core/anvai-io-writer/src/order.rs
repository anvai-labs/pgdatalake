//! A declared row order, and the check that rows were written in it.
//! The check reads typed values. It shares no code with the sort, so an error
//! in one of the two cannot vouch for itself.
use super::field_id;
use arrow::array::{Array, Int32Array, Int64Array};
use arrow::datatypes::{DataType, Schema};
use arrow::record_batch::RecordBatch;
use parquet::file::metadata::SortingColumn;
use std::cmp::Ordering;

/// One key of an order: the signed value of an integer column. The place of
/// the NULLs does not depend on the direction, as in Iceberg and Parquet.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize)]
pub struct SortField {
    pub field_id: i64,
    pub descending: bool,
    pub nulls_first: bool,
}

/// A key bound to the column of one frozen schema.
#[derive(Clone, Copy)]
pub(crate) struct Key {
    pub(crate) column: usize,
    pub(crate) descending: bool,
    pub(crate) nulls_first: bool,
}

/// Bind an order to a flat schema by field ID.
pub(crate) fn bind(schema: &Schema, order: &[SortField]) -> Result<Vec<Key>, String> {
    if order.is_empty() {
        return Err("a sort needs at least one key".into());
    }
    let mut keys = Vec::<Key>::with_capacity(order.len());
    for key in order {
        let column = schema
            .fields()
            .iter()
            .position(|f| field_id(f) == Some(key.field_id))
            .ok_or("a sort key names no column of the schema")?;
        if !matches!(
            schema.field(column).data_type(),
            DataType::Int32 | DataType::Int64
        ) {
            return Err("a sort key must be an integer column".into());
        }
        if keys.iter().any(|k| k.column == column) {
            return Err("a sort names a column twice".into());
        }
        keys.push(Key {
            column,
            descending: key.descending,
            nulls_first: key.nulls_first,
        });
    }
    Ok(keys)
}

/// The Parquet form of an order. In a flat schema the ordinal of a leaf is
/// the position of its column.
pub(crate) fn sorting_columns(keys: &[Key]) -> Result<Vec<SortingColumn>, String> {
    keys.iter()
        .map(|k| {
            Ok(SortingColumn {
                column_idx: i32::try_from(k.column).map_err(|e| e.to_string())?,
                descending: k.descending,
                nulls_first: k.nulls_first,
            })
        })
        .collect()
}

enum Values<'a> {
    Int(&'a Int32Array),
    Long(&'a Int64Array),
}

impl Values<'_> {
    fn get(&self, row: usize) -> Option<i64> {
        match self {
            Self::Int(a) => a.is_valid(row).then(|| i64::from(a.value(row))),
            Self::Long(a) => a.is_valid(row).then(|| a.value(row)),
        }
    }
}

fn compare(key: Key, a: Option<i64>, b: Option<i64>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) if key.descending => b.cmp(&a),
        (Some(a), Some(b)) => a.cmp(&b),
        (None, None) => Ordering::Equal,
        (None, Some(_)) if key.nulls_first => Ordering::Less,
        (Some(_), None) if !key.nulls_first => Ordering::Less,
        _ => Ordering::Greater,
    }
}

/// Follows a stream and says whether each batch continues the order.
pub(crate) struct Observer {
    pub(crate) keys: Vec<Key>,
    last: Option<Vec<Option<i64>>>,
}

impl Observer {
    pub(crate) fn new(keys: Vec<Key>) -> Self {
        Self { keys, last: None }
    }

    /// Whether the rows are in order, among themselves and after the rows
    /// of every earlier batch.
    pub(crate) fn follows(&mut self, batch: &RecordBatch) -> Result<bool, String> {
        let columns = self
            .keys
            .iter()
            .map(|k| {
                let array = batch.column(k.column).as_any();
                array
                    .downcast_ref::<Int32Array>()
                    .map(Values::Int)
                    .or_else(|| array.downcast_ref::<Int64Array>().map(Values::Long))
                    .ok_or("invalid sort key array")
            })
            .collect::<Result<Vec<_>, _>>()?;
        for row in 0..batch.num_rows() {
            if let Some(last) = &mut self.last {
                let mut order = Ordering::Equal;
                for ((key, column), last) in self.keys.iter().zip(&columns).zip(last) {
                    let value = column.get(row);
                    order = order.then_with(|| compare(*key, *last, value));
                    *last = value;
                }
                if order == Ordering::Greater {
                    return Ok(false);
                }
            } else {
                self.last = Some(columns.iter().map(|c| c.get(row)).collect());
            }
        }
        Ok(true)
    }
}
