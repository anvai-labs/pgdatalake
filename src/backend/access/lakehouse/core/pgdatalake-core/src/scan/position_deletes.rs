//! Load the rows of position-delete files. The file is read as Arrow
//! columns, batch by batch, and its rows are taken in runs that name one data
//! file: one decision and one addition to a set for each run. Writers sort
//! the rows by path and then by position, so a run is as long as it can be. A
//! file in another order has shorter runs and gives the same positions.

use super::{IcebergType, RowDeleteLoad, RowFileReader, ScanTask};
use super::{ScopedFieldMode, ScopedFields};
use crate::parquet::{CellValue, DeleteText, LoadedDeletes, ParquetRows, NO_ABSENT_FIELDS};
use crate::storage::{ReadInterrupt, StorageError, StorageIo};
use arrow::array::{Array, AsArray, Int64Array, StringArray};
use arrow::datatypes::Int64Type;
use std::borrow::Cow;
use std::collections::BTreeMap;

#[cfg(test)]
mod tests;

/// The two columns of one decoded batch. A value is read from its array, and
/// a value that the array cannot give goes through the cell, which also names
/// it in the error: a NULL, a negative position, or a column of another type.
/// Without field IDs to check against, the cells decide which types do.
struct DeleteRows<'a> {
    file: &'a str,
    rows: &'a ParquetRows,
    columns: [usize; 2],
    paths: Option<&'a StringArray>,
    positions: Option<&'a Int64Array>,
}

impl<'a> DeleteRows<'a> {
    fn of(rows: &'a ParquetRows, columns: [usize; 2], file: &'a str) -> Self {
        let [paths, positions] = columns.map(|index| rows.decoded_column(index));
        Self {
            file,
            rows,
            columns,
            paths: paths.and_then(|paths| paths.as_string_opt()),
            positions: positions.and_then(|positions| positions.as_primitive_opt::<Int64Type>()),
        }
    }

    fn path(&self, row: usize) -> Result<Cow<'a, str>, StorageError> {
        if let Some(paths) = self.paths.filter(|paths| paths.is_valid(row)) {
            return Ok(Cow::Borrowed(paths.value(row)));
        }
        match self.rows.value_at(self.columns[0], row)? {
            CellValue::Str(path) => Ok(Cow::Owned(path)),
            value => Err(StorageError::Decode(format!(
                "position delete file {}: file_path is not a string: {value:?}",
                self.file
            ))),
        }
    }

    fn position(&self, row: usize) -> Result<u64, StorageError> {
        let position = self.positions.filter(|positions| positions.is_valid(row));
        if let Some(Ok(position)) = position.map(|all| u64::try_from(all.value(row))) {
            return Ok(position);
        }
        match self.rows.value_at(self.columns[1], row)? {
            CellValue::Int64(position) if position >= 0 => Ok(position.cast_unsigned()),
            value => Err(StorageError::Decode(format!(
                "position delete file {}: pos is not a row number: {value:?}",
                self.file
            ))),
        }
    }

    /// The first row after `row`, of `count`, that does not name `path`.
    fn run_end(&self, path: &str, row: usize, count: usize) -> usize {
        let Some(paths) = self.paths else {
            return row + 1;
        };
        (row + 1..count)
            .find(|&next| paths.is_null(next) || paths.value(next) != path)
            .unwrap_or(count)
    }
}

/// The positions that the list of a run may hold before its first compaction.
const LIST_LIMIT: usize = 1 << 16;

/// The positions of one data file that are not in its set yet. A run goes on
/// in the next batch, so that the set of a file is built once where the
/// delete file is sorted. A file may repeat a position any number of times,
/// so a full list is freed of repeated ones before it may grow: it holds at
/// most `LIST_LIMIT` positions, or four times those that differ.
struct Run<'a> {
    path: String,
    positions: Vec<u64>,
    limit: usize,
    interrupt: Option<&'a ReadInterrupt>,
}

impl<'a> Run<'a> {
    fn new(interrupt: Option<&'a ReadInterrupt>) -> Self {
        Self {
            path: String::new(),
            positions: Vec::new(),
            limit: LIST_LIMIT,
            interrupt,
        }
    }

    /// The run to add to for `path`. The positions of another path are stored.
    fn of(
        &mut self,
        path: &str,
        sequence: i64,
        loaded: &mut LoadedDeletes,
    ) -> Result<&mut Self, StorageError> {
        if self.path != path {
            self.store(sequence, loaded)?;
            path.clone_into(&mut self.path);
        }
        Ok(self)
    }

    fn push(&mut self, position: u64) -> Result<(), StorageError> {
        if self.positions.len() == self.limit {
            self.compact()?;
        }
        self.positions.push(position);
        Ok(())
    }

    /// Free a full list of repeated positions. One that stays more than half
    /// full may grow to twice its length, so at least half a list of rows
    /// comes between two sorts.
    fn compact(&mut self) -> Result<(), StorageError> {
        self.check()?;
        #[cfg(test)]
        tests::probe::count(|counts| {
            counts.compactions += 1;
            counts.longest = counts.longest.max(self.positions.len());
        });
        self.positions.sort_unstable();
        self.positions.dedup();
        if self.positions.len() > self.limit / 2 {
            self.limit *= 2;
        }
        Ok(())
    }

    /// Ask the host before work that grows with the list.
    fn check(&self) -> Result<(), StorageError> {
        self.interrupt.map_or(Ok(()), ReadInterrupt::check)
    }

    fn store(&mut self, sequence: i64, loaded: &mut LoadedDeletes) -> Result<(), StorageError> {
        self.limit = LIST_LIMIT;
        if self.positions.is_empty() {
            return Ok(());
        }
        self.check()?;
        #[cfg(test)]
        tests::probe::count(|counts| {
            counts.stores += 1;
            counts.longest = counts.longest.max(self.positions.len());
        });
        let sets = loaded.positions_by_file.entry(self.path.clone());
        let set = sets.or_default().entry(sequence).or_default();
        if set.is_empty() {
            // From a list the set is built in one pass.
            *set = std::mem::take(&mut self.positions).into_iter().collect();
        } else {
            set.extend(self.positions.drain(..));
        }
        Ok(())
    }
}

impl RowDeleteLoad<'_> {
    /// What the rules for a path say about the rows of `t` that name it: the
    /// row count that bounds their positions and whether the scan reads that
    /// data file, or `None` when the rows do not apply.
    fn admitted(&mut self, t: &ScanTask, path: &str) -> Result<Option<(u64, bool)>, StorageError> {
        #[cfg(test)]
        tests::probe::count(|counts| counts.lookups += 1);
        let declared = t.entry.data_file.referenced_data_file.as_ref();
        if declared.is_some_and(|declared| *declared != path) {
            return Err(StorageError::Decode(format!(
                "delete file {}: position delete path differs from the declared data file",
                t.entry.data_file.file_path
            )));
        }
        if self.loaded.deletion_vectors.contains_key(path) {
            return Ok(None);
        }
        let Some((rows, selected, sequence)) = self.position_target(t, path)? else {
            return Ok(None);
        };
        let vector = self.vector_sequences.get(path);
        if !selected && vector.is_some_and(|&vector| vector >= sequence) {
            return Ok(None);
        }
        Ok(Some((rows, selected)))
    }

    /// Load the rows of the position-delete file of `t`, opened at `key`.
    /// The first row that breaks a rule gives the error. In one row that is
    /// the path's type, the position's, the rules for the path, the bound.
    pub(super) fn position_deletes(
        &mut self,
        t: &ScanTask,
        reader: RowFileReader,
        io: &StorageIo,
        key: &str,
    ) -> Result<(), StorageError> {
        let file = t.entry.data_file.file_path.as_str();
        // Iceberg's reserved IDs identify these columns independently
        // of table fields and the optional deleted-row payload.
        let fields = self.field_mode.map(|_| {
            BTreeMap::from([
                ("file_path".into(), (2_147_483_546, IcebergType::String)),
                ("pos".into(), (2_147_483_545, IcebergType::Long)),
            ])
        });
        let fields = fields.as_ref().map(|fields| ScopedFields {
            fields,
            mode: ScopedFieldMode::Stable,
            absent: &NO_ABSENT_FIELDS,
        });
        // The format says so, whether the file does or not.
        let path = DeleteText {
            columns: &["file_path"],
            only: true,
            any_type: false,
        };
        let mut rows = reader.open_delete_rows(io, key, fields, path)?;
        let column = |name: &str| {
            let index = rows.column_names().iter().position(|n| n == name);
            index.ok_or_else(|| {
                StorageError::Decode(format!("position delete file {file} has no {name} column"))
            })
        };
        let columns = [column("file_path")?, column("pos")?];
        let mut run = Run::new(io.read_interrupt());
        while let Some(count) = rows.next_decoded()? {
            let batch = DeleteRows::of(&rows, columns, file);
            let mut row = 0;
            while row < count {
                let path = batch.path(row)?;
                let end = batch.run_end(&path, row, count);
                // The first position comes before the rules for its path.
                batch.position(row)?;
                let admitted = self.admitted(t, &path)?;
                let mut kept = match admitted {
                    Some((_, true)) => Some(run.of(&path, t.sequence_number, &mut self.loaded)?),
                    _ => None,
                };
                for row in row..end {
                    let position = batch.position(row)?;
                    if admitted.is_some_and(|(rows, _)| position >= rows) {
                        return Err(StorageError::Decode(format!(
                            "delete file {file}: position delete exceeds the referenced data file \
                             row count"
                        )));
                    }
                    if let Some(kept) = &mut kept {
                        kept.push(position)?;
                    }
                }
                row = end;
            }
        }
        run.store(t.sequence_number, &mut self.loaded)
    }
}
