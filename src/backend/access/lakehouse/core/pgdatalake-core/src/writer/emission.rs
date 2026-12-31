//! PostgreSQL cell staging for the shared Anvai Lake I/O Writer.
use super::{BatchWriter, CellValue, IcebergType, StorageError, WriteColumn};
use anvai_io_writer::GroupWriter;
pub(crate) use anvai_io_writer::{inventory_target, Encoded, WritePolicy};
use std::collections::{BTreeMap, BTreeSet};

/// What the user should hear about files of one session, each once.
#[derive(Default)]
pub(crate) struct Notices {
    waiting: std::collections::VecDeque<String>,
    /// Columns without a filter in files that a savepoint may still discard,
    /// with the subtransaction of each file.
    files: Vec<(u32, Vec<String>)>,
    told: BTreeSet<String>,
}

impl Notices {
    pub(crate) fn add(&mut self, texts: impl IntoIterator<Item = String>) {
        for text in texts {
            if self.told.insert(text.clone()) {
                self.waiting.push_back(text);
            }
        }
    }

    pub(crate) fn unfiltered(&mut self, columns: Vec<String>, subid: u32) {
        if !columns.is_empty() {
            self.files.push((subid, columns));
        }
    }

    /// Nothing is said about the files of these subtransactions.
    pub(crate) fn discard_from(&mut self, subid: u32) {
        self.files.retain(|(id, _)| *id < subid);
    }

    /// Asked for before the first row and after a commit, not in between.
    pub(crate) fn next(&mut self) -> Option<String> {
        for (_, columns) in std::mem::take(&mut self.files) {
            self.add(columns.iter().map(|column| {
                format!(
                    "Bloom filter of column \"{column}\" left out of a data file, it is too large \
                     for what the column holds"
                )
            }));
        }
        self.waiting.pop_front()
    }
}

pub(crate) struct Emission {
    batch: BatchWriter,
    pub(crate) required_ids: BTreeSet<i64>,
    raw: usize,
    encoder: Option<GroupWriter>,
    pub(crate) policy: WritePolicy,
}

impl Emission {
    pub(crate) fn new(columns: Vec<WriteColumn>) -> Result<Self, StorageError> {
        Ok(Self {
            batch: BatchWriter::new(columns)?,
            required_ids: BTreeSet::new(),
            raw: 0,
            encoder: None,
            policy: WritePolicy::resolve("{}", &BTreeMap::new()).map_err(StorageError::Config)?,
        })
    }

    /// What the policy leaves out for these columns although the table asks.
    pub(crate) fn notices(&self) -> Result<Vec<String>, StorageError> {
        let fields = self.batch.columns.iter().map(|column| {
            let ty = super::arrow_type(&column.ty)?;
            Ok(arrow::datatypes::Field::new(&column.name, ty, true))
        });
        let fields = fields.collect::<Result<Vec<_>, StorageError>>()?;
        self.policy
            .notices(&arrow::datatypes::Schema::new(fields))
            .map_err(StorageError::Config)
    }

    pub(crate) fn num_rows(&self) -> usize {
        self.batch.num_rows() + self.encoder.as_ref().map_or(0, GroupWriter::pending_rows)
    }

    pub(crate) fn discard(&mut self) -> Result<(), StorageError> {
        #[cfg(test)]
        crate::test_fault::check("discard buffer")?;
        self.batch = BatchWriter::new(self.batch.columns.clone())?;
        self.raw = 0;
        self.encoder = None;
        Ok(())
    }

    /// Conservative Arrow slot budget, including validity and offsets.
    fn row_bytes(&self, row: &[CellValue]) -> Result<usize, String> {
        let bytes = row
            .iter()
            .zip(&self.batch.columns)
            .map(|(v, c)| {
                1 + match (&c.ty, v) {
                    (IcebergType::String, CellValue::Str(s)) => 4 + s.len(),
                    (_, CellValue::Bytes(s)) => 4 + s.len(),
                    (IcebergType::Decimal { .. } | IcebergType::Uuid, _) => 16,
                    (IcebergType::Int | IcebergType::Float | IcebergType::Date, _) => 4,
                    _ => 8,
                }
            })
            .sum::<usize>();
        if bytes > 128 << 20 {
            return Err("row exceeds 128 MiB writer admission limit".into());
        }
        Ok(bytes)
    }

    /// Take one row on its way to a sort instead of the encoder, and give
    /// back the batch that it completes.
    #[cfg(feature = "host-integration")]
    pub(crate) fn stage(
        &mut self,
        row: &[CellValue],
        limit: usize,
    ) -> Result<Option<arrow::record_batch::RecordBatch>, String> {
        self.raw += self.row_bytes(row)?;
        self.batch.push(row).map_err(|e| e.to_string())?;
        if self.raw < limit && self.batch.num_rows() < 8192 {
            return Ok(None);
        }
        self.staged().map(Some)
    }

    /// The rows staged since the last batch, under the encoder's schema.
    #[cfg(feature = "host-integration")]
    pub(crate) fn staged(&mut self) -> Result<arrow::record_batch::RecordBatch, String> {
        self.raw = 0;
        self.batch
            .take_batch(&self.required_ids)
            .map_err(|e| e.to_string())
    }

    pub(crate) fn push(&mut self, row: &[CellValue]) -> Result<Option<Encoded>, String> {
        let bytes = self.row_bytes(row)?;
        let mut closed = None;
        if self.raw > 0 && self.raw + bytes > self.policy.group_bytes() {
            closed = self.group()?;
        }
        self.batch.push(row).map_err(|e| e.to_string())?;
        self.raw += bytes;
        if closed.is_none()
            && (self.batch.num_rows() >= self.policy.group_rows()
                || self.raw >= self.policy.group_bytes())
        {
            closed = self.group()?;
        }
        Ok(closed)
    }

    fn group(&mut self) -> Result<Option<Encoded>, String> {
        let batch = self
            .batch
            .take_batch(&self.required_ids)
            .map_err(|e| e.to_string())?;
        self.raw = 0;
        let encoder = match &mut self.encoder {
            Some(encoder) => encoder,
            slot @ None => slot.insert(GroupWriter::new(batch.schema(), self.policy.clone())?),
        };
        encoder.push_group(&batch)
    }

    pub(crate) fn finish(&mut self) -> Result<Option<Encoded>, String> {
        if self.batch.num_rows() > 0 {
            if let Some(file) = self.group()? {
                return Ok(Some(file));
            }
        }
        self.encoder
            .as_mut()
            .map_or(Ok(None), GroupWriter::flush_file)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn arrow_slices_and_postgres_rows_emit_equal_file_layouts() {
        use arrow::array::{Int64Array, StringArray};
        use arrow::record_batch::RecordBatch;
        use std::sync::Arc;
        let columns = vec![
            WriteColumn {
                name: "id".into(),
                field_id: Some(7),
                ty: IcebergType::Long,
            },
            WriteColumn {
                name: "val".into(),
                field_id: Some(8),
                ty: IcebergType::String,
            },
        ];
        let mut pg = Emission::new(columns.clone()).unwrap();
        let mut policy = WritePolicy::resolve(
            r#"{"parquet_row_group_size":1024,"parquet_row_group_rows":37}"#,
            &BTreeMap::new(),
        )
        .unwrap();
        policy.set_target(4096);
        pg.policy = policy.clone();
        let schema = BatchWriter::new(columns)
            .unwrap()
            .take_batch(&pg.required_ids)
            .unwrap()
            .schema();
        let label = |i: i64| {
            (i % 7 != 0).then(|| format!("{i:0width$}", width = usize::try_from(i % 93).unwrap()))
        };
        let mut expected = Vec::new();
        let describe = |f: Encoded| {
            (
                f.bytes,
                f.rows,
                f.stats.lower_bounds,
                f.stats.upper_bounds,
                f.stats.null_value_counts,
                f.stats.column_sizes,
            )
        };
        for i in 0..2000 {
            if let Some(f) = pg
                .push(&[
                    CellValue::Int64(i),
                    label(i).map_or(CellValue::Null, CellValue::Str),
                ])
                .unwrap()
            {
                expected.push(describe(f));
            }
        }
        expected.extend(pg.finish().unwrap().map(describe));
        assert!(expected.len() > 1);
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![
                Arc::new(Int64Array::from_iter_values(0..2000)),
                Arc::new(StringArray::from_iter((0..2000).map(label))),
            ],
        )
        .unwrap();
        for step in [1, 29, 2000] {
            let input = (0..2000)
                .step_by(step)
                .map(|i| Ok(batch.slice(i, step.min(2000 - i))));
            let mut actual = Vec::new();
            anvai_io_writer::emit_batches(schema.clone(), policy.clone(), input, |f| {
                actual.push(describe(f));
                Ok(())
            })
            .unwrap();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn wide_group_respects_chunk_limit() {
        let mut writer = Emission::new(
            (1..=129)
                .map(|id| WriteColumn {
                    name: format!("v{id}"),
                    ty: IcebergType::Long,
                    field_id: Some(id),
                })
                .collect(),
        )
        .unwrap();
        writer.policy =
            WritePolicy::resolve(r#"{"parquet_row_group_rows":1}"#, &BTreeMap::new()).unwrap();
        let row = vec![CellValue::Int64(42); 129];
        for i in 1..=254 {
            let file = writer.push(&row).unwrap();
            assert_eq!(file.is_some(), i == 254);
        }
    }

    #[test]
    fn one_segment_rolls_without_losing_rows_and_keeps_typed_bounds() {
        use arrow::array::Int64Array;
        use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
        let mut writer = Emission::new(vec![WriteColumn {
            name: "id".into(),
            ty: IcebergType::Long,
            field_id: Some(1),
        }])
        .unwrap();
        writer.policy =
            WritePolicy::resolve(r#"{"parquet_row_group_rows":128}"#, &BTreeMap::new()).unwrap();
        writer.policy.set_target(4096);
        let mut files = Vec::new();
        for value in -4096..4096 {
            if let Some(file) = writer.push(&[CellValue::Int64(value)]).unwrap() {
                files.push(file);
            }
            assert!(writer.batch.num_rows() <= 128);
        }
        files.extend(writer.finish().unwrap());
        assert!(files.len() > 1 && files.len() < 64, "{}", files.len());
        let mut next = -4096_i64;
        for file in files {
            let builder = ParquetRecordBatchReaderBuilder::try_new(file.spool).unwrap();
            let n = builder.metadata().file_metadata().num_rows();
            assert_eq!(file.stats.lower_bounds[&1], next.to_le_bytes());
            assert_eq!(file.stats.upper_bounds[&1], (next + n - 1).to_le_bytes());
            assert_eq!(file.stats.value_counts[&1], n);
            assert_eq!(file.stats.null_value_counts[&1], 0);
            assert_eq!(
                file.stats.column_sizes[&1],
                builder
                    .metadata()
                    .row_groups()
                    .iter()
                    .map(|g| g.column(0).compressed_size())
                    .sum::<i64>()
            );
            for batch in builder.build().unwrap() {
                let batch = batch.unwrap();
                for &v in batch
                    .column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .values()
                {
                    assert_eq!(v, next);
                    next += 1;
                }
            }
        }
        assert_eq!(next, 4096);
    }

    #[test]
    fn ownership_flush_keeps_file_learning_until_abort() {
        let mut writer = Emission::new(vec![WriteColumn {
            name: "value".into(),
            ty: IcebergType::Binary,
            field_id: Some(1),
        }])
        .unwrap();
        writer.policy = WritePolicy::resolve(
            r#"{"parquet_row_group_rows":1,"parquet_compression":"uncompressed"}"#,
            &BTreeMap::new(),
        )
        .unwrap();
        writer.policy.set_target(4096);
        let row = [CellValue::Bytes(vec![77; 2100])];
        assert!(writer
            .push(&[CellValue::Bytes(vec![55; 5900])])
            .unwrap()
            .is_some());
        assert!(writer.finish().unwrap().is_none());
        assert!(writer.push(&row).unwrap().is_some());
        writer.discard().unwrap();
        assert!(writer.push(&row).unwrap().is_none());
    }
}
