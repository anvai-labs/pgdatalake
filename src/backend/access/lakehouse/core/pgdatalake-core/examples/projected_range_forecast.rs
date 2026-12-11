//! Disposable host for the projected-range qualification. Reads only a local
//! copy of the fixture footer and its recorded evidence. No credentials or I/O to the origin.
use std::collections::BTreeMap;
use std::error::Error;
use std::fs::File;
use std::io::{self, Read};

use bytes::Bytes;
use parquet::file::metadata::ParquetMetaDataReader;
use pgdatalake_core::read_estimate::file_pass::{FilePassScope, FileReadIo};
use pgdatalake_core::read_estimate::projected_range::{
    FileRangeObservation, GroupDemand, ProjectedRangeSummary,
};
use serde::{Deserialize, Serialize};

#[derive(Deserialize)]
struct Target {
    /// None means partial or unknown demand.
    groups: Option<Vec<usize>>,
    scope: Option<FilePassScope>,
}

#[derive(Deserialize)]
struct Control {
    scope: FilePassScope,
    file_len: u64,
    leaves: Vec<usize>,
    ranges: Vec<[u64; 2]>,
    observed_file: FileReadIo,
    shared: FileReadIo,
    targets: BTreeMap<String, Target>,
}

#[derive(Serialize)]
struct Forecast {
    file: FileReadIo,
    with_shared: FileReadIo,
}

fn bounded_read(input: impl Read, limit: u64) -> io::Result<Vec<u8>> {
    let mut buf = Vec::new();
    input.take(limit + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > limit {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "fixture input too large",
        ));
    }
    Ok(buf)
}

fn main() -> Result<(), Box<dyn Error>> {
    let path = std::env::args_os()
        .nth(1)
        .ok_or("expected local footer path")?;
    let footer = Bytes::from(bounded_read(File::open(path)?, 256 * 1024 + 8)?);
    let c: Control = serde_json::from_slice(&bounded_read(io::stdin().lock(), 1024 * 1024)?)?;
    let tail = footer
        .len()
        .checked_sub(8)
        .ok_or("missing footer trailer")?;
    if footer[tail + 4..] != *b"PAR1"
        || u32::from_le_bytes(footer[tail..tail + 4].try_into()?) as usize != tail
    {
        return Err("expected exactly one complete plaintext Parquet footer".into());
    }
    if c.shared.gets == 0 && c.shared.response_bytes != 0 {
        return Err("shared response bytes require a GET".into());
    }
    let mut reader = ParquetMetaDataReader::new();
    reader.try_parse_sized(&footer, c.file_len)?;
    let metadata = reader.finish()?;
    let observation = FileRangeObservation {
        file_len: c.file_len,
        footer_start: c
            .file_len
            .checked_sub(footer.len() as u64)
            .ok_or("invalid footer length")?,
        ranges: c
            .ranges
            .into_iter()
            .map(|[start, end]| start..end)
            .collect(),
        observed: c.observed_file,
    };
    let summary = ProjectedRangeSummary::from_complete_pass(
        c.scope.clone(),
        &metadata,
        &c.leaves,
        observation,
    );
    let forecasts: BTreeMap<_, _> = c
        .targets
        .into_iter()
        .map(|(name, t)| {
            let demand = t
                .groups
                .as_deref()
                .map_or(GroupDemand::PartialOrUnknown, GroupDemand::CompleteOnce);
            let result = summary
                .as_ref()
                .and_then(|s| s.forecast(t.scope.as_ref().unwrap_or(&c.scope), demand))
                .and_then(|file| {
                    Some(Forecast {
                        file,
                        with_shared: file.checked_add(c.shared)?,
                    })
                });
            (name, result)
        })
        .collect();
    serde_json::to_writer(io::stdout().lock(), &forecasts)?;
    Ok(())
}
