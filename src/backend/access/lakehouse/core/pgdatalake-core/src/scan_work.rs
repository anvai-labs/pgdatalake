//! Cumulative physical scan work in the units observed by the reader.

use anvai_io_contracts::scan_evidence::{EvidenceScope, Measure, Origin, Pass, ScanEvidenceV1};
use anvai_io_plan::work::{estimate, Amount, Work};

fn observed(value: Measure) -> Amount {
    match value {
        Measure::Exact(n, Origin::Observation) => Amount::Known(n),
        _ => Amount::Unknown,
    }
}

fn pass(input: Pass) -> Work {
    Work {
        requests: observed(input.requests),
        fetched_bytes: observed(input.fetched_bytes),
        decoded_rows: observed(input.decoded_rows),
        ..Work::default()
    }
}

/// The host supplies a verified target only after checking authorization,
/// freshness and attribution to a physical scan. Count actual reader
/// passes separately from buffered consumers. Split runs whose repeat
/// behavior changes. Never substitute statement totals for a pass.
///
/// No match returns `None`. A matching scope can still have unknown work.
#[must_use]
pub fn physical_work(
    record: &ScanEvidenceV1,
    verified_target: Option<&EvidenceScope>,
    physical_passes: Option<u64>,
) -> Option<Work> {
    let scan = record.complete(1, verified_target?)?;
    Some(estimate(
        physical_passes,
        pass(scan.first),
        pass(scan.repeat),
    ))
}
