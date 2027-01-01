//! An independently authorized, already resident Parquet data file.
//! The direct adapter owns no table state or source of credentials.
use super::{
    file_batches, file_reader, unmarked_text, validate_read_field, BatchReader, Bytes,
    DecodeBatchRows, DirectFilePin, DirectInventory, DirectPart, PhysicalProjection, RecordBatch,
    SchemaRef, StorageError,
};
use crate::storage::{ReadCancellation, ReadInterrupt};
use std::collections::BTreeMap;
use std::sync::Arc;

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
    ///
    /// # Errors
    ///
    /// Returns `StorageError::Precondition` when the length or the SHA-256 of
    /// `bytes` is not that of `pin`, `StorageError::Decode` when they are not a
    /// Parquet file or a column chunk names another file, and
    /// `StorageError::Config` when `projection` names a column that the file
    /// lacks or names one twice, the file has an empty or a repeated column
    /// name, no column is selected, or a selected column has a type the reader
    /// does not convert. Returns the error of the cancellation check when the
    /// read is cancelled. The reader's build and its memory grant can fail
    /// with their own errors.
    pub fn open(
        bytes: Vec<u8>,
        pin: DirectFilePin,
        projection: &[&str],
        rows: DecodeBatchRows,
        cancellation: ReadCancellation,
    ) -> Result<Self, StorageError> {
        Self::open_checked(bytes, pin, projection, rows, cancellation, None)
    }

    fn open_checked(
        bytes: Vec<u8>,
        pin: DirectFilePin,
        projection: &[&str],
        rows: DecodeBatchRows,
        cancellation: ReadCancellation,
        expected: Option<(&SchemaRef, u64)>,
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
        let bytes = Bytes::from(bytes);
        let builder = file_reader(bytes.clone())
            .map_err(|e| StorageError::Decode(format!("parquet open: {e}")))?;
        // No table says what is text here, so the file does.
        let roots = builder.parquet_schema().root_schema().get_fields();
        let (stored, text) = unmarked_text::Columns::find(builder.schema(), |root| {
            unmarked_text::is_marked(&roots[root])
        })?;
        // Use the generation schema for set batches, including its trusted
        // schema-level metadata. Never restore annotations from file bytes.
        let source = if let Some((physical, count)) = expected {
            if stored.fields() != physical.fields()
                || u64::try_from(builder.metadata().file_metadata().num_rows()) != Ok(count)
            {
                return Err(StorageError::Precondition(
                    "direct file schema or count changed".into(),
                ));
            }
            physical
        } else {
            &stored
        };
        let (schema, columns, reorder) = select(source, projection)?;
        let rows = columns.batch_rows(builder.schema(), false, rows);
        let batches = file_batches(
            bytes,
            builder.with_batch_size(rows.get()),
            &columns,
            Some(&ReadInterrupt::Token(cancellation.clone())),
        )?;
        let batches: BatchReader = match text.map(|text| text.in_batch(&columns)) {
            None => batches,
            Some(text) => Box::new(batches.map(move |batch| {
                unmarked_text::read(batch?, &text.roots).map_err(StorageError::Decode)
            })),
        };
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

/// An ordered scan over one fixed inventory. The host binds the full
/// physical Arrow schema to that same generation. Retained batches and
/// admission of the current whole object are the host's responsibility.
pub struct DirectSetReader<'a, F> {
    remaining: std::slice::Iter<'a, DirectPart>,
    physical: &'a SchemaRef,
    projection: &'a [&'a str],
    schema: SchemaRef,
    rows: DecodeBatchRows,
    cancellation: ReadCancellation,
    load: F,
    current: Option<DirectParquet>,
    left: u64,
    done: bool,
}

impl<'a, F> DirectSetReader<'a, F>
where
    F: FnMut(&DirectPart) -> Result<Vec<u8>, StorageError>,
{
    /// Authorize each complete object in load, including cached content.
    /// Abort use of the entire result on any error, including after a prefix.
    ///
    /// # Errors
    ///
    /// Returns the error of the cancellation check when the read is already
    /// cancelled, and `StorageError::Config` when `projection` names a column
    /// that `physical` lacks or names one twice, `physical` has an empty or a
    /// repeated column name, no column is selected, or a selected column has a
    /// type the reader does not convert.
    pub fn open(
        inventory: &'a DirectInventory,
        physical: &'a SchemaRef,
        projection: &'a [&'a str],
        rows: DecodeBatchRows,
        cancellation: ReadCancellation,
        load: F,
    ) -> Result<Self, StorageError> {
        cancellation.check()?;
        let (schema, _, _) = select(physical, projection)?;
        Ok(Self {
            remaining: inventory.parts().iter(),
            physical,
            projection,
            schema,
            rows,
            cancellation,
            load,
            current: None,
            left: 0,
            done: false,
        })
    }

    #[must_use]
    pub fn schema(&self) -> &SchemaRef {
        &self.schema
    }

    fn pull(&mut self) -> Result<Option<RecordBatch>, StorageError> {
        loop {
            self.cancellation.check()?;
            if let Some(file) = &mut self.current {
                if let Some(batch) = file.next() {
                    let batch = batch?;
                    self.left = self
                        .left
                        .checked_sub(batch.num_rows() as u64)
                        .ok_or_else(|| StorageError::Decode("extra direct rows".into()))?;
                    return Ok(Some(batch));
                }
                self.current = None;
                if self.left != 0 {
                    return Err(StorageError::Decode("missing direct rows".into()));
                }
            }
            let Some(part) = self.remaining.next() else {
                return Ok(None);
            };
            let bytes = (self.load)(part)?;
            self.current = Some(DirectParquet::open_checked(
                bytes,
                part.pin,
                self.projection,
                self.rows,
                self.cancellation.clone(),
                Some((self.physical, part.rows)),
            )?);
            self.left = part.rows;
        }
    }
}

impl<F> Iterator for DirectSetReader<'_, F>
where
    F: FnMut(&DirectPart) -> Result<Vec<u8>, StorageError>,
{
    type Item = Result<RecordBatch, StorageError>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }
        let result = self.pull().transpose();
        if !matches!(result, Some(Ok(_))) {
            self.current = None;
            self.done = true;
        }
        result
    }
}

impl<F> std::iter::FusedIterator for DirectSetReader<'_, F> where
    F: FnMut(&DirectPart) -> Result<Vec<u8>, StorageError>
{
}
