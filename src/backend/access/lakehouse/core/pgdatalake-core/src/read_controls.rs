//! Checked preferences for language bindings and same-build worker assignments.
//! The ordinary Rust builder remains permissive. Only the controller boundary
//! rejects requests that the reader would have to clamp or ignore.
use anvai_io_contracts::read_policy::{ReadWindowGrowth, RANGE_PREFETCH_MAX};
use anvai_io_plan::parquet::{
    groups::{MAX_GAP, OFF},
    projection::DecodeBatchRows,
};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{json, Value};

use crate::read_policy::ReadPreferences;

const VERSION: u8 = 1;

/// Sparse, versioned physical preferences. This record confers no resource
/// reservation, access rights or evidence that any range will be read.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize)]
#[serde(into = "Fields")]
pub struct ReadProfileV1(ReadPreferences);

impl TryFrom<ReadPreferences> for ReadProfileV1 {
    type Error = &'static str;
    fn try_from(p: ReadPreferences) -> Result<Self, Self::Error> {
        if p.range_prefetch_concurrency
            .is_some_and(|v| !(1..=RANGE_PREFETCH_MAX).contains(&v))
        {
            return Err("range_prefetch_concurrency outside the reader limits");
        }
        if p.group_gap_bytes
            .is_some_and(|v| !u64::try_from(v).is_ok_and(|v| v <= MAX_GAP))
        {
            return Err("group_gap_bytes outside the reader limits");
        }
        if p.whole_group_threshold_bps
            .is_some_and(|v| !u64::try_from(v).is_ok_and(|v| v <= OFF))
        {
            return Err("whole_group_threshold_bps outside the reader limits");
        }
        Ok(Self(p))
    }
}

impl ReadProfileV1 {
    #[must_use]
    pub fn preferences(self) -> ReadPreferences {
        self.0
    }

    /// Preview a complete record under the given interruption capability.
    #[must_use]
    pub fn resolved(self, interruptible: bool) -> Self {
        Self::snapshot(self.0, interruptible)
    }

    pub(crate) fn snapshot(intent: ReadPreferences, interruptible: bool) -> Self {
        let p = intent.resolve(interruptible);
        Self(ReadPreferences {
            window_growth: Some(p.window_growth),
            decode_batch_rows: Some(p.decode_batch_rows),
            coalescing: Some(p.coalescing),
            parallel_small_ranges: Some(p.parallel_small_ranges),
            range_prefetch_concurrency: Some(p.range_prefetch_concurrency),
            // A resolved policy holds at most MAX_GAP and OFF, both far below
            // the i32 range.
            group_gap_bytes: i32::try_from(p.group_gap_bytes()).ok(),
            whole_group_threshold_bps: i32::try_from(p.whole_group_threshold_bps()).ok(),
        })
    }

    #[cfg(any(test, feature = "host-integration"))]
    pub(crate) fn complete(self) -> Result<ReadPreferences, &'static str> {
        if self.resolved(true) != self {
            return Err("incomplete worker read preferences");
        }
        Ok(self.0)
    }

    /// Describe reader defaults before caller overrides, for interruptible
    /// reads. All preferences remain subject to demand and admission.
    #[must_use]
    pub fn capabilities() -> Value {
        use ReadWindowGrowth::{Auto, Budgeted, Bulk, Off, On};
        json!({
            "version":VERSION, "scope":"scan", "advisory":true, "interruptible":true,
            "defaults":Self::default().resolved(true),
            "fields":{
                "window_growth":{"values":[Off,On,Auto,Budgeted,Bulk]},
                "decode_batch_rows":{"unit":"rows","min":DecodeBatchRows::MIN,"max":DecodeBatchRows::MAX},
                "coalescing":{"values":[false,true],"inherit":"bulk"},
                "parallel_small_ranges":{"values":[false,true]},
                "range_prefetch_concurrency":{"unit":"requests","min":1,"max":RANGE_PREFETCH_MAX},
                "group_gap_bytes":{"unit":"bytes","min":0,"max":MAX_GAP},
                "whole_group_threshold_bps":{"unit":"basis_points","min":0,"max":OFF,"off":OFF},
            }
        })
    }
}

// Omission inherits. An explicit null must not silently reset a preference.
fn present<'de, T: Deserialize<'de>, D: Deserializer<'de>>(d: D) -> Result<Option<T>, D::Error> {
    T::deserialize(d).map(Some)
}

fn growth<'de, D: Deserializer<'de>>(d: D) -> Result<Option<ReadWindowGrowth>, D::Error> {
    let name = String::deserialize(d)?;
    ReadWindowGrowth::deserialize(serde::de::IntoDeserializer::into_deserializer(name)).map(Some)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Fields {
    version: u8,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "growth"
    )]
    window_growth: Option<ReadWindowGrowth>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    decode_batch_rows: Option<usize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    coalescing: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    parallel_small_ranges: Option<bool>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    range_prefetch_concurrency: Option<usize>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    group_gap_bytes: Option<i32>,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present"
    )]
    whole_group_threshold_bps: Option<i32>,
}

impl From<ReadProfileV1> for Fields {
    fn from(ReadProfileV1(p): ReadProfileV1) -> Self {
        Self {
            version: VERSION,
            window_growth: p.window_growth,
            decode_batch_rows: p.decode_batch_rows.map(DecodeBatchRows::get),
            coalescing: p.coalescing,
            parallel_small_ranges: p.parallel_small_ranges,
            range_prefetch_concurrency: p.range_prefetch_concurrency,
            group_gap_bytes: p.group_gap_bytes,
            whole_group_threshold_bps: p.whole_group_threshold_bps,
        }
    }
}

// Serde can decode a struct positionally. Require named fields even when
// a positional input happens to match today's declaration order. Decode
// from the original map so duplicate keys remain visible to the parser.
impl<'de> Deserialize<'de> for ReadProfileV1 {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        struct Profile;
        impl<'de> serde::de::Visitor<'de> for Profile {
            type Value = ReadProfileV1;
            fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.write_str("a read preferences object")
            }
            fn visit_map<M: serde::de::MapAccess<'de>>(
                self,
                map: M,
            ) -> Result<Self::Value, M::Error> {
                Fields::deserialize(serde::de::value::MapAccessDeserializer::new(map))?
                    .try_into()
                    .map_err(serde::de::Error::custom)
            }
        }
        d.deserialize_map(Profile)
    }
}

impl TryFrom<Fields> for ReadProfileV1 {
    type Error = &'static str;
    fn try_from(f: Fields) -> Result<Self, Self::Error> {
        if f.version != VERSION {
            return Err("unsupported read preferences version");
        }
        ReadPreferences {
            window_growth: f.window_growth,
            decode_batch_rows: f
                .decode_batch_rows
                .map(|n| {
                    DecodeBatchRows::new(n).ok_or("decode_batch_rows outside the reader limits")
                })
                .transpose()?,
            coalescing: f.coalescing,
            parallel_small_ranges: f.parallel_small_ranges,
            range_prefetch_concurrency: f.range_prefetch_concurrency,
            group_gap_bytes: f.group_gap_bytes,
            whole_group_threshold_bps: f.whole_group_threshold_bps,
        }
        .try_into()
    }
}
