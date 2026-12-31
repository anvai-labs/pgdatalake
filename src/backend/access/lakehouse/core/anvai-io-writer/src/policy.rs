//! Frozen Parquet settings and Iceberg property resolution (05d).
use super::bloom::Blooms;
use parquet::basic::Compression;
use std::collections::BTreeMap;
use std::sync::Arc;

#[derive(Clone)]
pub struct WritePolicy {
    pub(crate) target_bytes: usize,
    pub(crate) group_bytes: usize,
    pub(crate) group_rows: usize,
    pub(crate) codec: Compression,
    pub(crate) blooms: Arc<Blooms>,
}

#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
struct Options {
    target_file_size: Option<u64>,
    parquet_row_group_size: Option<u64>,
    parquet_row_group_rows: Option<u64>,
    parquet_compression: Option<String>,
    parquet_bloom_columns: Option<Vec<String>>,
    parquet_bloom_fpp: Option<f64>,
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

/// The target file size that [`WritePolicy::resolve`] would choose.
///
/// # Errors
///
/// Returns a message when `json` is not a valid options object, or when the
/// target file size does not parse, is outside 32 MiB to 4 GiB, or does not fit
/// `usize`.
pub fn inventory_target(
    json: &str,
    properties: &BTreeMap<String, String>,
) -> Result<usize, String> {
    let opts: Options =
        serde_json::from_str(json).map_err(|e| format!("invalid writer options: {e}"))?;
    target_from(&opts, properties)
}

impl WritePolicy {
    #[must_use]
    pub fn target_bytes(&self) -> usize {
        self.target_bytes
    }

    #[must_use]
    pub fn group_rows(&self) -> usize {
        self.group_rows
    }

    #[must_use]
    pub fn group_bytes(&self) -> usize {
        self.group_bytes
    }

    #[must_use]
    pub fn identity(&self) -> (usize, usize, usize, String) {
        (
            self.target_bytes,
            self.group_bytes,
            self.group_rows,
            self.codec.to_string() + &self.blooms.identity(),
        )
    }

    /// What files of this schema will not have although a table property asks
    /// for it.
    ///
    /// # Errors
    /// When a local option asks for it.
    pub fn notices(&self, schema: &arrow::datatypes::Schema) -> Result<Vec<String>, String> {
        self.blooms.notices(schema)
    }

    pub fn set_target(&mut self, bytes: i64) {
        self.target_bytes = usize::try_from(bytes)
            .ok()
            .filter(|&bytes| bytes > 0)
            .unwrap_or(usize::MAX);
        self.group_bytes = self.group_bytes.min(self.target_bytes);
    }

    /// Resolve the policy of one write. A local option in `json` goes before
    /// the table property, which goes before the default in `json`.
    ///
    /// # Errors
    ///
    /// Returns a message when `json` is not a valid options object, when the
    /// target file size or the row-group size does not parse or is out of its
    /// range, when `parquet_row_group_rows` is outside 1 to 1048576, when the
    /// compression codec is not `snappy`, `zstd` or `uncompressed`, or when
    /// `parquet_bloom_fpp` is out of its range.
    pub fn resolve(json: &str, properties: &BTreeMap<String, String>) -> Result<Self, String> {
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
        let rows = u32::try_from(group_rows).map_err(|e| e.to_string())?;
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
            group_rows: usize::try_from(group_rows).map_err(|e| e.to_string())?,
            codec,
            blooms: Arc::new(Blooms::resolve(
                properties,
                rows,
                opts.parquet_bloom_columns.as_deref(),
                opts.parquet_bloom_fpp,
            )?),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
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
}
