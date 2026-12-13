//! Ordered output-byte rollover for managed and direct writes (05d).

use super::{BatchWriter, CellValue, ColumnStats, IcebergType, StorageError, WriteColumn};
use parquet::arrow::ArrowWriter;
use parquet::basic::Compression;
use parquet::file::properties::WriterProperties;
use std::{collections::BTreeMap, fs::File};

#[derive(Clone, Copy)]
pub(crate) struct WritePolicy {
    pub(crate) target_bytes: usize,
    group_bytes: usize,
    group_rows: usize,
    codec: Compression,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    target_file_size: Option<u64>,
    parquet_row_group_size: Option<u64>,
    parquet_row_group_rows: Option<u64>,
    parquet_compression: Option<String>,
    default_target_file_size: Option<u64>,
    default_parquet_row_group_size: Option<u64>,
    default_parquet_row_group_rows: Option<u64>,
    default_parquet_compression: Option<String>,
}

fn size(
    properties: &BTreeMap<String, String>,
    local: Option<u64>,
    key: &str,
    fallback: u64,
    min: u64,
    max: u64,
) -> Result<usize, String> {
    let v = match (local, properties.get(key)) {
        (Some(v), _) => v,
        (None, Some(s)) => s.parse::<u64>().map_err(|_| format!("invalid {key}"))?,
        (None, None) => fallback,
    };
    if !(min..=max).contains(&v) {
        return Err(format!("{key} outside {min}..={max}"));
    }
    usize::try_from(v).map_err(|_| format!("{key} exceeds platform limit"))
}

fn target_from(opts: &Options, properties: &BTreeMap<String, String>) -> Result<usize, String> {
    size(
        properties,
        opts.target_file_size,
        "write.target-file-size-bytes",
        opts.default_target_file_size.unwrap_or(128 << 20),
        32 << 20,
        4 << 30,
    )
}

pub(crate) fn inventory_target(
    json: &str,
    properties: &BTreeMap<String, String>,
) -> Result<usize, String> {
    let opts: Options =
        serde_json::from_str(json).map_err(|e| format!("invalid writer options: {e}"))?;
    target_from(&opts, properties)
}

impl WritePolicy {
    pub(crate) fn identity(&self) -> (usize, usize, usize, String) {
        (
            self.target_bytes,
            self.group_bytes,
            self.group_rows,
            self.codec.to_string(),
        )
    }

    pub(crate) fn set_target(&mut self, bytes: i64) {
        self.target_bytes = if bytes <= 0 {
            usize::MAX
        } else {
            bytes as usize
        };
        self.group_bytes = self.group_bytes.min(self.target_bytes);
    }

    pub(crate) fn resolve(
        json: &str,
        properties: &BTreeMap<String, String>,
    ) -> Result<Self, String> {
        let opts: Options =
            serde_json::from_str(json).map_err(|e| format!("invalid writer options: {e}"))?;
        let target_bytes = target_from(&opts, properties)?;
        let group_bytes = size(
            properties,
            opts.parquet_row_group_size,
            "write.parquet.row-group-size-bytes",
            opts.default_parquet_row_group_size.unwrap_or(32 << 20),
            1024,
            128 << 20,
        )?;
        let group_rows = opts
            .parquet_row_group_rows
            .or(opts.default_parquet_row_group_rows)
            .unwrap_or(262_144);
        if !(1..=1_048_576).contains(&group_rows) {
            return Err("invalid parquet_row_group_rows".into());
        }
        let codec = match opts
            .parquet_compression
            .as_ref()
            .or_else(|| properties.get("write.parquet.compression-codec"))
            .or(opts.default_parquet_compression.as_ref())
            .map_or("zstd", String::as_str)
            .to_ascii_lowercase()
            .as_str()
        {
            "snappy" => Compression::SNAPPY,
            "zstd" => Compression::ZSTD(parquet::basic::ZstdLevel::default()),
            "uncompressed" => Compression::UNCOMPRESSED,
            _ => return Err("unsupported write.parquet.compression-codec".into()),
        };
        Ok(Self {
            target_bytes,
            group_bytes: group_bytes.min(target_bytes),
            group_rows: group_rows as usize,
            codec,
        })
    }
}

// The file target is soft. This quota is hard, including indexes and footer.
// Allow a full 4 GiB target plus a final group and its closing metadata.
struct Spool {
    file: File,
    remaining: u64,
}

impl std::io::Write for Spool {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if bytes.len() as u64 > self.remaining {
            return Err(std::io::Error::other(
                "Parquet spool exceeds single-upload quota",
            ));
        }
        let actual = self.file.write(bytes)?;
        self.remaining -= actual as u64;
        Ok(actual)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

struct OpenFile {
    writer: ArrowWriter<Spool>,
    rows: usize,
    stats: ColumnStats,
}

pub(crate) struct Encoded {
    pub(crate) spool: File,
    pub(crate) rows: usize,
    pub(crate) bytes: usize,
    pub(crate) stats: ColumnStats,
}

pub(crate) struct Emission {
    batch: BatchWriter,
    pub(crate) required_ids: std::collections::BTreeSet<i64>,
    raw: usize,
    open: Option<OpenFile>,
    previous: Option<(usize, usize)>,
    pub(crate) policy: WritePolicy,
}

fn compare(ty: &IcebergType, a: &[u8], b: &[u8]) -> std::cmp::Ordering {
    // Both slices come from column_bounds on this same, frozen schema.
    macro_rules! value {
        ($t:ty,$v:expr) => {
            <$t>::from_le_bytes($v.try_into().expect("typed column bound"))
        };
    }
    match ty {
        IcebergType::Int | IcebergType::Date => value!(i32, a).cmp(&value!(i32, b)),
        IcebergType::Long
        | IcebergType::Time
        | IcebergType::Timestamp
        | IcebergType::Timestamptz => value!(i64, a).cmp(&value!(i64, b)),
        IcebergType::Float => value!(f32, a).total_cmp(&value!(f32, b)),
        IcebergType::Double => value!(f64, a).total_cmp(&value!(f64, b)),
        IcebergType::String => a.cmp(b),
        _ => unreachable!("unsupported type produced a bound"),
    }
}

fn merge_stats(stats: &mut ColumnStats, mut group: ColumnStats, columns: &[WriteColumn]) {
    for c in columns {
        let Some(id) = c.field_id else { continue };
        *stats.value_counts.entry(id).or_default() += group.value_counts[&id];
        *stats.null_value_counts.entry(id).or_default() += group.null_value_counts[&id];
        for (dst, src, lower) in [
            (&mut stats.lower_bounds, &mut group.lower_bounds, true),
            (&mut stats.upper_bounds, &mut group.upper_bounds, false),
        ] {
            if let Some(v) = src.remove(&id) {
                if dst.get(&id).is_none_or(|old| {
                    if lower {
                        compare(&c.ty, &v, old).is_lt()
                    } else {
                        compare(&c.ty, &v, old).is_gt()
                    }
                }) {
                    dst.insert(id, v);
                }
            }
        }
    }
}

impl Emission {
    pub(crate) fn new(columns: Vec<WriteColumn>) -> Result<Self, StorageError> {
        Ok(Self {
            batch: BatchWriter::new(columns)?,
            required_ids: std::collections::BTreeSet::new(),
            raw: 0,
            open: None,
            previous: None,
            policy: WritePolicy::resolve("{}", &BTreeMap::new()).map_err(StorageError::Config)?,
        })
    }

    pub(crate) fn num_rows(&self) -> usize {
        self.batch.num_rows() + self.open.as_ref().map_or(0, |f| f.rows)
    }

    pub(crate) fn discard(&mut self) -> Result<(), StorageError> {
        self.batch = BatchWriter::new(self.batch.columns.clone())?;
        self.raw = 0;
        self.open = None;
        self.previous = None;
        Ok(())
    }

    pub(crate) fn push(&mut self, row: &[CellValue]) -> Result<Option<Encoded>, String> {
        // Conservative Arrow slot budget, including validity and offsets.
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
        let mut closed = None;
        if self.raw > 0 && self.raw + bytes > self.policy.group_bytes {
            closed = self.group()?;
        }
        self.batch.push(row).map_err(|e| e.to_string())?;
        self.raw += bytes;
        if closed.is_none()
            && (self.batch.num_rows() >= self.policy.group_rows
                || self.raw >= self.policy.group_bytes)
        {
            closed = self.group()?;
        }
        Ok(closed)
    }

    fn group(&mut self) -> Result<Option<Encoded>, String> {
        let (batch, stats) = self
            .batch
            .take_batch(&self.required_ids)
            .map_err(|e| e.to_string())?;
        self.raw = 0;
        if self.open.is_none() {
            let props = WriterProperties::builder()
                .set_compression(self.policy.codec)
                .set_max_row_group_row_count(Some(self.policy.group_rows))
                .build();
            let file = tempfile::tempfile().map_err(|e| format!("Parquet spool: {e}"))?;
            let writer = ArrowWriter::try_new(
                Spool {
                    file,
                    remaining: 5_u64 << 30,
                },
                batch.schema(),
                Some(props),
            )
            .map_err(|e| e.to_string())?;
            self.open = Some(OpenFile {
                writer,
                rows: 0,
                stats: ColumnStats::default(),
            });
        }
        let f = self.open.as_mut().expect("opened above");
        f.writer
            .write(&batch)
            .and_then(|()| f.writer.flush())
            .map_err(|e| e.to_string())?;
        f.rows += batch.num_rows();
        merge_stats(&mut f.stats, stats, &self.batch.columns);
        let groups = f.writer.flushed_row_groups().len();
        let chunks = groups * self.batch.columns.len();
        let payload = f.writer.bytes_written() as u128;
        // The first real group is the probe. Limit the previous file's
        // influence to one group as the current file accumulates evidence.
        let n = batch.num_rows() as u128;
        let (prior, weight) = self.previous.map_or((0, 0), |(size, rows)| {
            let w = n.min(rows as u128);
            (size as u128 * w / rows as u128, w)
        });
        let predicted = (payload + prior) * n / (f.rows as u128 + weight);
        let estimated = payload + 256 + 128 * chunks as u128;
        if chunks + self.batch.columns.len() > 32768
            || estimated + predicted / 2 >= self.policy.target_bytes as u128
        {
            return self.close().map(Some);
        }
        Ok(None)
    }

    fn close(&mut self) -> Result<Encoded, String> {
        let mut f = self.open.take().expect("close a nonempty file");
        let payload = f.writer.bytes_written();
        let footer = f.writer.finish().map_err(|e| e.to_string())?;
        for group in footer.row_groups() {
            for (col, meta) in self.batch.columns.iter().zip(group.columns()) {
                if let Some(id) = col.field_id {
                    *f.stats.column_sizes.entry(id).or_default() += meta.compressed_size();
                }
            }
        }
        let spool = f
            .writer
            .inner()
            .file
            .try_clone()
            .map_err(|e| e.to_string())?;
        let bytes = usize::try_from(spool.metadata().map_err(|e| e.to_string())?.len())
            .map_err(|e| e.to_string())?;
        self.previous = Some((payload, f.rows));
        Ok(Encoded {
            spool,
            bytes,
            rows: f.rows,
            stats: f.stats,
        })
    }

    pub(crate) fn finish(&mut self) -> Result<Option<Encoded>, String> {
        if self.batch.num_rows() > 0 {
            if let Some(file) = self.group()? {
                return Ok(Some(file));
            }
        }
        if self.open.is_some() {
            self.close().map(Some)
        } else {
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
        writer.policy.group_rows = 1;
        let row = vec![CellValue::Int64(42); 129];
        for i in 1..=254 {
            let file = writer.push(&row).unwrap();
            assert_eq!(file.is_some(), i == 254);
        }
    }

    #[test]
    fn spool_limit_is_checked_before_growth() {
        use std::io::Write;
        let mut spool = Spool {
            file: tempfile::tempfile().unwrap(),
            remaining: 4,
        };
        spool.write_all(b"data").unwrap();
        assert!(spool.write_all(b"x").is_err());
        assert_eq!(spool.file.metadata().unwrap().len(), 4);
    }

    #[test]
    fn policy_is_resolved_per_field_and_checked_before_open() {
        let mut remote = BTreeMap::from([
            ("write.target-file-size-bytes".into(), "67108864".into()),
            ("write.parquet.compression-codec".into(), "snappy".into()),
            ("write.parquet.row-group-size-bytes".into(), "4096".into()),
        ]);
        let policy = WritePolicy::resolve(r#"{"target_file_size":33554432,"default_parquet_compression":"zstd","default_parquet_row_group_rows":5}"#,&remote).unwrap();
        assert_eq!(policy.target_bytes, 1 << 25);
        assert_eq!(policy.codec, Compression::SNAPPY);
        assert_eq!((policy.group_bytes, policy.group_rows), (4096, 5));
        assert_eq!(
            WritePolicy::resolve("{}", &remote).unwrap().target_bytes,
            1 << 26
        );
        remote.insert("write.target-file-size-bytes".into(), "4294967297".into());
        assert!(WritePolicy::resolve("{}", &remote).is_err());
        for bad in [
            r#"{"parquet_row_group_rows":0}"#,
            r#"{"parquet_compression":"other"}"#,
            r#"{"parquet_row_group_size":-1}"#,
        ] {
            assert!(WritePolicy::resolve(bad, &BTreeMap::new()).is_err());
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
        writer.policy.group_rows = 128;
        writer.policy.target_bytes = 4_096;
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
}
