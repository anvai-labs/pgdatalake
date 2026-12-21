//! An independently authorized, already resident Parquet data file.
//! The direct adapter owns no table state or source of credentials.
use super::{
    file_batches, validate_read_field, ArrowReaderOptions, BatchReader, Bytes, DecodeBatchRows,
    ParquetRecordBatchReaderBuilder, PhysicalProjection, RecordBatch, SchemaRef, StorageError,
};
use crate::storage::ReadCancellation;
use std::collections::BTreeMap;
use std::sync::Arc;

/// The host supplies both values from trusted evidence for the granted object.
/// This names file content. It does not authorize access or identify a table.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct DirectFilePin {
    pub length: u64,
    pub sha256: [u8; 32],
}

/// Physical rows from a single immutable file. Never use this as a fallback
/// for a table scan. It does not apply table deletes, mapping or policies.
pub struct DirectParquet {
    schema: SchemaRef,
    reorder: Vec<usize>,
    batches: Option<BatchReader>,
    cancellation: ReadCancellation,
}

impl DirectParquet {
    /// Take ownership of one complete object without copying it. The host
    /// admits its allocation and grants all physical rows before calling.
    /// Select distinct, exact column names in order, or all with an empty list.
    pub fn open(
        bytes: Vec<u8>,
        pin: DirectFilePin,
        projection: &[&str],
        rows: DecodeBatchRows,
        cancellation: ReadCancellation,
    ) -> Result<Self, StorageError> {
        cancellation.check()?;
        if pin.length != bytes.len() as u64 {
            return Err(StorageError::Precondition("Parquet length changed".into()));
        }
        let mut digest = ring::digest::Context::new(&ring::digest::SHA256);
        for chunk in bytes.chunks(1 << 20) {
            cancellation.check()?;
            digest.update(chunk);
        }
        if digest.finish().as_ref() != pin.sha256 {
            return Err(StorageError::Precondition("Parquet content changed".into()));
        }
        cancellation.check()?;
        let builder = ParquetRecordBatchReaderBuilder::try_new_with_options(
            Bytes::from(bytes),
            ArrowReaderOptions::new().with_skip_arrow_metadata(true),
        )
        .map_err(|e| StorageError::Decode(format!("parquet open: {e}")))?;
        let (schema, columns, reorder) = select(builder.schema(), projection)?;
        let rows = columns.batch_rows(builder.schema(), false, rows);
        let batches = file_batches(
            builder.with_batch_size(rows.get()),
            &columns,
            Some(&cancellation),
        )?;
        cancellation.check()?;
        Ok(Self {
            schema,
            reorder,
            batches: Some(batches),
            cancellation,
        })
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }
}

// Parquet returns the requested columns in physical order. Compute the
// permutation once so the consumer sees its requested order on every pull.
fn select(
    schema: &SchemaRef,
    projection: &[&str],
) -> Result<(SchemaRef, PhysicalProjection, Vec<usize>), StorageError> {
    let mut names = BTreeMap::new();
    for (index, field) in schema.fields().iter().enumerate() {
        if field.name().is_empty() || names.insert(field.name().as_str(), index).is_some() {
            return Err(StorageError::Config("ambiguous Parquet field names".into()));
        }
    }
    let requested: Vec<usize> = if projection.is_empty() {
        (0..names.len()).collect()
    } else {
        projection
            .iter()
            .map(|name| {
                names
                    .get(name)
                    .copied()
                    .ok_or_else(|| StorageError::Config("missing Parquet column".into()))
            })
            .collect::<Result<_, _>>()?
    };
    let selected = PhysicalProjection::new(requested.clone());
    if selected.roots.is_empty() || selected.roots.len() != requested.len() {
        return Err(StorageError::Config(
            "expected distinct Parquet columns".into(),
        ));
    }
    let reorder = requested.iter().map(|&i| selected.rank(i)).collect();
    let schema = schema
        .project(&requested)
        .map_err(|e| StorageError::Config(e.to_string()))?;
    for field in schema.fields() {
        validate_read_field(field.name(), field.data_type(), None)?;
    }
    Ok((Arc::new(schema), selected, reorder))
}

impl Iterator for DirectParquet {
    type Item = Result<RecordBatch, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        let mut batches = self.batches.take()?;
        let result = batches.next()?.and_then(|batch| {
            self.cancellation.check()?;
            let columns = self
                .reorder
                .iter()
                .map(|&i| batch.column(i).clone())
                .collect();
            RecordBatch::try_new(self.schema.clone(), columns)
                .map_err(|e| StorageError::Decode(e.to_string()))
        });
        if result.is_ok() {
            self.batches = Some(batches);
        }
        Some(result)
    }
}

impl std::iter::FusedIterator for DirectParquet {}
