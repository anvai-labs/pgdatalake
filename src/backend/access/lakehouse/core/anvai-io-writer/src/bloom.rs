//! Bloom filters a table asks for by its local options or its Iceberg
//! properties (05e). None are written unless a column is named.
use anvai_io_plan::parquet::bloom_filter_pays;
use arrow::datatypes::{DataType, Field, Schema};
use parquet::bloom_filter::Sbbf;
use parquet::file::properties::{
    BloomFilterPosition, BloomFilterProperties, WriterPropertiesBuilder,
};
use parquet::schema::types::ColumnPath;
use std::collections::BTreeMap;

/// The writer of files with filters. Other files keep the name of the library.
/// The reader decides by such a name whether filters are complete.
pub const FILTERING_WRITER: &str = concat!("anvai-io-writer version ", env!("CARGO_PKG_VERSION"));

const ENABLED: &str = "write.parquet.bloom-filter-enabled.column.";
const FPP: &str = "write.parquet.bloom-filter-fpp.column.";
const NDV: &str = "write.parquet.bloom-filter-ndv.column.";
const MAX_BYTES: &str = "write.parquet.bloom-filter-max-bytes";
const ADAPTIVE: &str = "write.parquet.bloom-filter-adaptive-enabled";

const DEFAULT_FPP: f64 = 0.01;
const LEAST_FPP: f64 = 0.0001;
const MOST_FPP: f64 = 0.1;
const LARGEST: u32 = 1 << 20;

/// Filters stay in memory until their file ends. This many bytes per file,
/// then groups go without. The default target cannot reach it.
pub(crate) const MAX_PENDING: usize = 64 << 20;

#[derive(Clone, Debug, PartialEq)]
struct Bloom {
    fpp: f64,
    ndv: u64,
}

/// The columns that ask for a filter, and what was passed over or changed.
#[derive(Debug, Default)]
pub(crate) struct Blooms {
    columns: BTreeMap<String, Bloom>,
    /// The columns come from the local option, which has to be followed.
    local: bool,
    max_bytes: u32,
    notices: Vec<String>,
}

/// The number in this property, moved into the domain. Another engine may
/// allow more, and its tables stay writable, so nothing here is an error.
fn number(
    properties: &BTreeMap<String, String>,
    key: &str,
    fallback: f64,
    least: f64,
    most: f64,
    notices: &mut Vec<String>,
) -> f64 {
    let Some(text) = properties.get(key) else {
        return fallback;
    };
    match text.trim().parse::<f64>() {
        Ok(value) if !value.is_nan() => {
            let used = value.clamp(least, most);
            if used.to_bits() != value.to_bits() {
                notices.push(format!(
                    "table property \"{key}\" is outside {least} through {most}, using {used}"
                ));
            }
            used
        }
        _ => {
            notices.push(format!(
                "table property \"{key}\" is not a number, using {fallback}"
            ));
            fallback
        }
    }
}

/// The whole part of `value`, as `value as u64` gives it: nothing for a
/// NaN or a value below one, and the greatest `u64` from 2^64 upwards.
pub(crate) fn whole(value: f64) -> u64 {
    const HIDDEN: u64 = 1 << 52;
    // The exponent field of 1.0, and the one whose last place is a unit.
    const ONE: u64 = 1023;
    const UNITS: u64 = ONE + 52;

    let bits = value.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    let significand = (bits & (HIDDEN - 1)) | HIDDEN;
    if value.is_nan() || value.is_sign_negative() || exponent < ONE {
        0
    } else if exponent >= ONE + 64 {
        u64::MAX
    } else if exponent >= UNITS {
        significand << (exponent - UNITS)
    } else {
        significand >> (UNITS - exponent)
    }
}

impl Blooms {
    /// Field by field: a local list of columns replaces the one of the
    /// properties, and a local rate that of every column.
    pub(crate) fn resolve(
        properties: &BTreeMap<String, String>,
        group_rows: u32,
        local_columns: Option<&[String]>,
        local_fpp: Option<f64>,
    ) -> Result<Self, String> {
        if local_fpp.is_some_and(|fpp| !(LEAST_FPP..=MOST_FPP).contains(&fpp)) {
            return Err("invalid parquet_bloom_fpp".into());
        }
        let mut found = Self {
            local: local_columns.is_some(),
            ..Self::default()
        };
        let notices = &mut found.notices;
        let columns = match local_columns {
            Some(columns) => columns.iter().map(String::as_str).collect(),
            None => Self::enabled(properties, notices),
        };
        for column in columns {
            let rows = f64::from(group_rows);
            let fpp = local_fpp.unwrap_or_else(|| {
                let key = format!("{FPP}{column}");
                number(properties, &key, DEFAULT_FPP, LEAST_FPP, MOST_FPP, notices)
            });
            let ndv = format!("{NDV}{column}");
            let ndv = whole(number(properties, &ndv, rows, 1.0, rows, notices));
            found.columns.insert(column.to_owned(), Bloom { fpp, ndv });
        }
        if found.columns.is_empty() {
            return Ok(found);
        }
        let largest = f64::from(LARGEST);
        let max_bytes = whole(number(
            properties, MAX_BYTES, largest, 32.0, largest, notices,
        ));
        found.max_bytes = u32::try_from(max_bytes).unwrap_or(u32::MAX);
        if properties
            .get(ADAPTIVE)
            .is_some_and(|value| value.trim().eq_ignore_ascii_case("true"))
        {
            notices.push(format!(
                "table property \"{ADAPTIVE}\" has no effect, each filter is fitted to its values"
            ));
        }
        Ok(found)
    }

    /// The columns whose properties ask for a filter.
    fn enabled<'a>(
        properties: &'a BTreeMap<String, String>,
        notices: &mut Vec<String>,
    ) -> Vec<&'a str> {
        let mut columns = Vec::new();
        for (key, value) in properties {
            let Some(column) = key.strip_prefix(ENABLED) else {
                continue;
            };
            match value.trim().to_ascii_lowercase().as_str() {
                "true" => (),
                "false" => continue,
                _ => {
                    notices.push(format!(
                        "table property \"{key}\" is neither true nor false, writing no Bloom filter"
                    ));
                    continue;
                }
            }
            columns.push(column);
        }
        columns
    }

    fn of(&self, field: &Field) -> Option<&Bloom> {
        matches!(
            field.data_type(),
            DataType::Int32 | DataType::Int64 | DataType::Utf8
        )
        .then(|| self.columns.get(field.name()))?
    }

    /// Whether a file of this schema has a column that asks for a filter.
    pub(crate) fn apply(&self, schema: &Schema) -> bool {
        schema.fields().iter().any(|field| self.of(field).is_some())
    }

    /// What this writer does not do as the properties say, for this schema. An
    /// error for the local option.
    pub(crate) fn notices(&self, schema: &Schema) -> Result<Vec<String>, String> {
        let mut notices = self.notices.clone();
        for column in self.columns.keys() {
            let reason = match schema.fields().iter().find(|field| field.name() == column) {
                // A foreign table may lack it, and a nested one has no name here.
                None => "names no column declared here",
                Some(field) if self.of(field).is_none() => "names a column of another type",
                Some(_) => continue,
            };
            if self.local {
                return Err(format!("parquet_bloom_columns: \"{column}\" {reason}"));
            }
            notices.push(format!(
                "table property \"{ENABLED}{column}\" {reason}, writing no Bloom filter"
            ));
        }
        Ok(notices)
    }

    /// Part of the identity of a rewrite. Empty without filters.
    pub(crate) fn identity(&self) -> String {
        if self.columns.is_empty() {
            return String::new();
        }
        format!("; bloom {} {:?}", self.max_bytes, self.columns)
    }

    /// Ask the library for the filters, all behind the last group, where one
    /// request can take those of a column.
    pub(crate) fn configure(
        &self,
        schema: &Schema,
        mut builder: WriterPropertiesBuilder,
    ) -> Result<WriterPropertiesBuilder, String> {
        if !self.apply(schema) {
            return Ok(builder);
        }
        for field in schema.fields() {
            if let Some(bloom) = self.of(field) {
                let properties = BloomFilterProperties::builder()
                    .with_fpp(bloom.fpp)
                    .with_max_ndv(fitting(bloom, self.max_bytes))
                    .try_build()
                    .map_err(|e| e.to_string())?;
                let path = ColumnPath::new(vec![field.name().clone()]);
                builder = builder.set_column_bloom_filter_properties(path, properties);
            }
        }
        Ok(builder
            .set_bloom_filter_position(BloomFilterPosition::End)
            .set_created_by(FILTERING_WRITER.to_owned()))
    }
}

/// The library has no limit in bytes. It takes the next power of two above
/// -8 n / ln(1 - fpp^(1/8)) bits, so give it the largest n that keeps to it.
fn fitting(bloom: &Bloom, max_bytes: u32) -> u64 {
    let bytes = 1_u32 << max_bytes.max(32).ilog2();
    let most = -(1.0 - bloom.fpp.powf(0.125)).ln() * f64::from(bytes);
    bloom.ndv.min(whole(most)).max(1)
}

/// The encoded length of a filter that is worth its place in the file.
pub(crate) fn kept(filter: &Sbbf, payload: u64, pending: usize) -> Result<Option<usize>, String> {
    struct Length(usize);
    impl std::io::Write for Length {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut length = Length(0);
    filter.write(&mut length).map_err(|e| e.to_string())?;
    let keep = bloom_filter_pays(length.0 as u64, payload) && pending + length.0 <= MAX_PENDING;
    Ok(keep.then_some(length.0))
}
