//! Disposable JSON host for the per-file forecast qualification.
use std::collections::BTreeMap;
use std::error::Error;
use std::io::{self, Read};

use pgdatalake_core::read_estimate::file_pass::{
    FilePassScope, FilePassSummary, FileReadDemand, FileReadIo,
};
use serde::Deserialize;

#[derive(Deserialize)]
struct Target {
    demand: FileReadDemand,
    selected: Vec<usize>,
    /// Omit when the candidate shares the full calibration binding.
    scope: Option<FilePassScope>,
}

#[derive(Deserialize)]
struct Control {
    scope: FilePassScope,
    observed: FileReadIo,
    shared: FileReadIo,
    files: Vec<FileReadIo>,
    targets: BTreeMap<String, Target>,
}

fn main() -> Result<(), Box<dyn Error>> {
    let mut buf = Vec::new();
    let limit = 1024 * 1024;
    io::stdin().take(limit + 1).read_to_end(&mut buf)?;
    if buf.len() as u64 > limit {
        return Err("fixture input exceeds 1 MiB".into());
    }
    let c: Control = serde_json::from_slice(&buf)?;
    let summary = FilePassSummary::from_observation(
        c.scope.clone(),
        FileReadDemand::CompleteFilesOnce,
        c.shared,
        c.files,
        c.observed,
    )
    .ok_or("invalid full-pass calibration")?;
    let forecasts: BTreeMap<_, _> = c
        .targets
        .into_iter()
        .map(|(name, t)| {
            let target = t.scope.as_ref().unwrap_or(&c.scope);
            (name, summary.forecast(target, t.demand, &t.selected))
        })
        .collect();
    serde_json::to_writer(io::stdout().lock(), &forecasts)?;
    Ok(())
}
