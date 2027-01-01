//! Preserve group boundaries across transport batches. Keep one partial
//! group, the current input batch and one open file per lane.
use super::assemble::Fragments;
use super::{Encoded, GroupWriter, ParquetFile, Target, WritePolicy};
use arrow::array::{Array, BinaryArray, StringArray};
use arrow::datatypes::{DataType, SchemaRef};
use arrow::record_batch::RecordBatch;

/// Logical input bytes, using the 05d row adapter's conservative slot
/// charges. The caller owns admission for retained arrays and encoder scratch.
pub(super) struct Widths<'a> {
    fixed: usize,
    variable: Vec<(&'a [i32], &'a dyn Array)>,
}

impl<'a> Widths<'a> {
    pub(super) fn new(batch: &'a RecordBatch) -> Result<Self, String> {
        let mut fixed = batch.num_columns(); // validity allowance
        let mut variable = Vec::new();
        for array in batch.columns() {
            match array.data_type() {
                DataType::Utf8 => variable.push((
                    array
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .ok_or("invalid Utf8 array")?
                        .value_offsets(),
                    array.as_ref(),
                )),
                DataType::Binary => variable.push((
                    array
                        .as_any()
                        .downcast_ref::<BinaryArray>()
                        .ok_or("invalid Binary array")?
                        .value_offsets(),
                    array.as_ref(),
                )),
                DataType::Date32 | DataType::Int32 | DataType::Float32 => fixed += 4,
                DataType::Decimal128(..) | DataType::FixedSizeBinary(_) => fixed += 16,
                _ => fixed += 8,
            }
        }
        Ok(Self { fixed, variable })
    }

    pub(super) fn row(&self, index: usize) -> usize {
        self.variable
            .iter()
            .fold(self.fixed, |sum, (offsets, col)| {
                // append_array copies the full offset span, even under a null.
                let bytes = 4 + offsets[index + 1].abs_diff(offsets[index]) as usize;
                sum.saturating_add(if col.is_null(index) {
                    bytes.max(8)
                } else {
                    bytes
                })
            })
    }
}

#[derive(Default)]
struct Group {
    rows: usize,
    bytes: usize,
}

impl Group {
    // Return the prefix that fits. A zero prefix closes a previously
    // populated group. A single wide row can exceed the soft limit.
    fn take(
        &mut self,
        widths: &Widths<'_>,
        start: usize,
        end: usize,
        policy: &WritePolicy,
    ) -> Result<usize, String> {
        if widths.variable.is_empty() {
            let rows = (policy.group_bytes.saturating_sub(self.bytes) / widths.fixed)
                .max(usize::from(self.rows == 0))
                .min(policy.group_rows - self.rows)
                .min(end - start);
            self.rows += rows;
            self.bytes += rows * widths.fixed;
            return Ok(start + rows);
        }
        let mut next = start;
        while next < end && self.rows < policy.group_rows {
            let bytes = widths.row(next);
            if bytes > 128 << 20 {
                return Err("row exceeds 128 MiB writer admission limit".into());
            }
            if self.rows > 0 && self.bytes + bytes > policy.group_bytes {
                break;
            }
            self.rows += 1;
            self.bytes += bytes;
            next += 1;
        }
        Ok(next)
    }
}

/// Encode a fallible stream under a frozen, target-bound schema. Empty
/// batches still undergo schema checks. The synchronous receiver consumes
/// one provisional spool at a time and can reject it to stop further pulls.
/// Only a successful return permits the host to consider publication. On
/// any error the host must discard or reconcile every provisional output.
///
/// # Errors
///
/// Returns the error of `input` or of `receive` unchanged. Otherwise returns a
/// message when [`GroupWriter::new`] refuses the schema, when a batch does not
/// match the frozen schema, holds a decimal beyond its precision or a null in a
/// required column, when a row is wider than 128 MiB, when the row count
/// overflows `u64`, or when the spool file or the Parquet encoder fails.
pub fn emit_batches(
    schema: SchemaRef,
    policy: WritePolicy,
    input: impl IntoIterator<Item = Result<RecordBatch, String>>,
    receive: impl FnMut(Encoded) -> Result<(), String>,
) -> Result<u64, String> {
    emit(GroupWriter::new(schema, policy)?, input, receive)
}

/// Standalone Parquet. Untagged schemas stay untagged. Preserve a complete
/// set of supplied field IDs without inferring table membership. As with
/// [`emit_batches`], all received files are provisional until success.
///
/// # Errors
///
/// Fails as [`emit_batches`] does, except that a schema needs field IDs only
/// when at least one column carries one.
pub fn emit_parquet(
    schema: SchemaRef,
    policy: WritePolicy,
    input: impl IntoIterator<Item = Result<RecordBatch, String>>,
    mut receive: impl FnMut(ParquetFile) -> Result<(), String>,
) -> Result<u64, String> {
    let writer = GroupWriter::for_target(schema, policy, Target::Direct)?;
    emit(writer, input, |file| {
        receive(ParquetFile {
            spool: file.spool,
            rows: file.rows,
            bytes: file.bytes,
        })
    })
}

pub(super) fn emit(
    mut writer: GroupWriter,
    input: impl IntoIterator<Item = Result<RecordBatch, String>>,
    mut receive: impl FnMut(Encoded) -> Result<(), String>,
) -> Result<u64, String> {
    let policy = writer.policy.clone();
    let mut group = Group::default();
    let mut fragments = Fragments::default();
    let mut rows = 0u64;
    for batch in input {
        let batch = batch?;
        writer.check(&batch)?;
        rows = rows
            .checked_add(batch.num_rows() as u64)
            .ok_or("stream row count overflow")?;
        let widths = Widths::new(&batch)?;
        let mut start = 0;
        while start < batch.num_rows() {
            let continued = group.rows != 0;
            let end = group.take(&widths, start, batch.num_rows(), &policy)?;
            let full = end < batch.num_rows()
                || group.rows == policy.group_rows
                || group.bytes >= policy.group_bytes;
            let slice = batch.slice(start, end - start);
            if !continued && full {
                // Aligned group. No assembly or copy is necessary.
                writer.write(&slice)?;
            } else {
                if end > start {
                    fragments.append(&slice)?;
                }
                if full {
                    writer.write(&fragments.finish(batch.schema())?)?;
                }
            }
            if full {
                if let Some(file) = writer.flush(group.rows)? {
                    receive(file)?;
                }
                group = Group::default();
            }
            start = end;
        }
    }
    if group.rows > 0 {
        writer.write(&fragments.finish(writer.schema.clone())?)?;
        if let Some(file) = writer.flush(group.rows)? {
            receive(file)?;
        }
    }
    if let Some(file) = writer.finish()? {
        receive(file)?;
    }
    Ok(rows)
}

pub(super) fn validate_group(batch: &RecordBatch, policy: &WritePolicy) -> Result<(), String> {
    let widths = Widths::new(batch)?;
    let count = Group::default().take(&widths, 0, batch.num_rows(), policy)?;
    if count == 0 || count != batch.num_rows() {
        return Err("invalid pre-sized group length".into());
    }
    Ok(())
}
