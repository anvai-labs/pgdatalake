//! Exercise the real ordered-prefix consumer without a PostgreSQL adapter.
use super::{GrantClass, ReleaseOutcome, Server, Table};
use crate::memory::front;
use crate::staged::{Column, StagedScan};
use arrow::array::{ArrayRef, Int64Array};
use arrow::record_batch::RecordBatch;

const OWN: u64 = 1024;

fn columns() -> Vec<Column> {
    vec![Column {
        name: "id".into(),
        ty: crate::catalog::metadata::IcebergType::Long,
        field_id: None,
    }]
}

// The Arrow allocation depends on the build. Price a completed one-row
// batch independently of the amounts returned by the owner.
fn batch_cost() -> usize {
    let mut scan = StagedScan::new(columns(), &[true], 1 << 20).unwrap();
    scan.append(b"[[11]]", |_| panic!("unexpected spill"), || Ok(()))
        .unwrap();
    scan.retained()[0].get_array_memory_size()
        + size_of::<ArrayRef>()
        + 4 * size_of::<RecordBatch>()
}

fn value(batch: &RecordBatch) -> i64 {
    assert_eq!(batch.num_rows(), 1);
    batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .unwrap()
        .value(0)
}

#[test]
fn staged_prefix_under_retention_pressure() {
    let cost = batch_cost();
    let cap = 3 * cost;
    let table = Table::new();
    let server = Server::start(1, OWN + cap as u64 + 4096, 4096, table.bytes(), &table);
    replay(&server, cost);
}

#[test]
fn domain_pressure_preserves_staged_prefix_and_overflow() {
    let cost = batch_cost();
    let pair = super::domains::Domains::fixed(OWN + (3 * cost) as u64 + 4096, 4096, 8192, 2048);
    replay(&pair.private, cost);
    let peer = pair.group.client();
    for bytes in [1, 6144] {
        let held = peer.reserve(GrantClass::Retention, bytes).unwrap();
        replay(&pair.private, cost);
        assert_eq!(pair.group.memory()["retention_bytes"], bytes);
        assert_eq!(peer.release(held.id), Some(ReleaseOutcome::Released));
        assert_eq!(pair.group.memory()["records"], 0);
        replay(&pair.private, cost);
    }
}

fn replay(server: &Server, cost: usize) {
    let cap = 3 * cost;
    super::super::set_owner(Some(&server.path));
    front::set_enabled(true);
    let client = server.client();
    let own = client.reserve(GrantClass::Retention, OWN).unwrap();
    for free in [cap, cap - 1, cost, cost - 1, cap] {
        let other = (free < cap).then(|| {
            client
                .reserve(GrantClass::Retention, (cap - free) as u64)
                .unwrap()
        });
        let mut grants = Vec::new();
        let mut scan = StagedScan::metered(columns(), &[true], cap).unwrap();
        let mut overflow = Vec::new();
        let mut requests = Vec::new();
        for row in [11, 22, 33] {
            scan.append_with_credit(
                format!("[[{row}]]").as_bytes(),
                |min, max| {
                    let (bytes, grant) = front::retain_prefix(min as u64, max as u64);
                    requests.push((min, max, bytes));
                    grants.extend(grant);
                    bytes
                },
                |batch| {
                    overflow.push(value(batch));
                    Ok(())
                },
                || Ok(()),
            )
            .unwrap();
        }
        assert_eq!(scan.rows(), 3);
        // Only a confirmed grant funds complete batches. Even the
        // unusable tail of a partial grant stays charged until release.
        let funded = if free >= cost { free } else { 0 };
        let base = OWN + (cap - free) as u64;
        assert_eq!(requests, [(cost, cap, funded)]);
        assert_eq!(grants.len(), usize::from(funded > 0));
        assert_eq!(scan.retained().len(), funded / cost);
        assert_eq!(overflow.len(), 3 - funded / cost);
        assert_eq!(server.memory()["retention_bytes"], base + funded as u64);
        assert_eq!(
            scan.retained()
                .iter()
                .map(value)
                .chain(overflow)
                .collect::<Vec<_>>(),
            [11, 22, 33]
        );
        drop(scan);
        drop(grants);
        front::flush_all();
        assert_eq!(server.memory()["retention_bytes"], base);
        if let Some(grant) = other {
            assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
        }
        assert_eq!(server.memory()["retention_bytes"], OWN);
    }
    assert_eq!(client.release(own.id), Some(ReleaseOutcome::Released));
    assert_eq!(server.memory()["records"], 0);
    assert!(!front::has_pending_releases());
    front::set_enabled(false);
    super::super::set_owner(None);
}
