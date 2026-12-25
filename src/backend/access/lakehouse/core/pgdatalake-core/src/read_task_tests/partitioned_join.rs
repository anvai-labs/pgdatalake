//! Reuse the signed two-file fixture, including the rename and equality delete.
use super::*;
use crate::published_reader::{
    IntegerBuildEvent::{self, Batch, Complete},
    PartitionedIntegerBuild, PublishedReadPlan,
};
use std::num::NonZeroU16;

fn prepare(
    table: &PublishedTable,
    token: ReadCancellation,
    events: impl IntoIterator<Item = Result<IntegerBuildEvent, VisibleReadError>>,
) -> Result<PublishedReadPlan, VisibleReadError> {
    let mut request = VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET);
    request.cancellation = token;
    table.prepare_partitioned_integer_join(
        &["ns"],
        "events",
        fixture_credentials(),
        request,
        PartitionedIntegerBuild {
            probe_field_id: 17,
            partitions: NonZeroU16::new(3).unwrap(),
            events,
        },
    )
}

fn no_probe(fixture: &SignedFixture) {
    assert!(fixture
        .requests()
        .iter()
        .all(|r| !matches!(r.name, FIRST | LATER)));
}

fn batch(partition: u16, keys: &[Option<i64>]) -> IntegerBuildEvent {
    Batch {
        partition,
        keys: Int64Array::from(keys.to_vec()),
    }
}

fn values(plan: PublishedReadPlan) -> Vec<i64> {
    let mut reader = plan.open_all(ReadCancellation::default()).unwrap();
    let mut keys = Vec::new();
    while let Some(batch) = reader.next_batch().unwrap() {
        keys.extend(long_column(batch.record_batch(), 0).iter().flatten());
    }
    keys
}

#[test]
fn late_partition_keeps_the_only_high_match_and_preserves_join_multiplicity() {
    let fixture = SignedFixture::ordinary();
    let table = fixture.published_table();
    let events = [
        batch(2, &[Some(10), Some(11), None]),
        Complete(0),
        batch(1, &[Some(11)]),
        Complete(2),
        batch(1, &[Some(21)]),
        Complete(1),
    ];
    let plan = prepare(
        &table,
        ReadCancellation::default(),
        events.into_iter().map(Ok),
    )
    .unwrap();
    no_probe(&fixture);
    let stats = plan.join_pruning_stats().unwrap();
    assert_eq!(plan.filter_pruning_stats(), None);
    assert_eq!(stats.build_non_null_keys, 4);
    assert_eq!(stats.files_selected, 2);
    let full = table
        .prepare(
            &["ns"],
            "events",
            fixture_credentials(),
            VisibleScanRequest::new(PIN, &[17], 1, BYTE_BUDGET),
        )
        .unwrap();
    // Recheck the exact bag against the unpruned scan. Key 10 was deleted.
    let join = |rows: Vec<i64>| {
        let mut result = Vec::new();
        for row in rows {
            result.extend([10, 11, 11, 21].into_iter().filter(|&key| key == row));
        }
        result
    };
    let expected = join(values(full));
    assert_eq!(expected, [11, 11, 21]);
    assert_eq!(join(values(plan)), expected);
}

#[test]
fn missing_duplicate_unknown_and_late_events_cannot_open_a_probe() {
    let fixture = SignedFixture::ordinary();
    let table = fixture.published_table();
    for suffix in [
        vec![],
        vec![Complete(1)],
        vec![Complete(3)],
        vec![batch(3, &[Some(21)]), Complete(2)],
        vec![Complete(2), batch(0, &[Some(21)])],
        vec![Complete(2), Complete(2)],
    ] {
        let events = [batch(0, &[Some(11)]), Complete(0), Complete(1)]
            .into_iter()
            .chain(suffix)
            .map(Ok);
        assert!(prepare(&table, ReadCancellation::default(), events).is_err());
        no_probe(&fixture);
    }
    let failure = VisibleReadError::Unavailable("late worker failure".into());
    let events = [
        Ok(Complete(2)),
        Ok(Complete(0)),
        Ok(Complete(1)),
        Err(failure),
    ];
    assert!(
        matches!(prepare(&table, ReadCancellation::default(), events),
        Err(VisibleReadError::Unavailable(reason)) if reason == "late worker failure")
    );
    no_probe(&fixture);
}

#[test]
fn cancelled_attempt_does_not_contaminate_a_new_build_at_the_same_pin() {
    let fixture = SignedFixture::ordinary();
    let table = fixture.published_table();
    let token = ReadCancellation::default();
    let events = [batch(0, &[Some(11)]), Complete(0), Complete(1), Complete(2)]
        .into_iter()
        .map(Ok)
        .chain(std::iter::from_fn(|| {
            token.cancel();
            None
        }));
    assert!(matches!(
        prepare(&table, token.clone(), events),
        Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
    ));
    no_probe(&fixture);
    for key in [Some(21), None] {
        let events = [Complete(0), batch(1, &[key]), Complete(2), Complete(1)];
        let plan = prepare(
            &table,
            ReadCancellation::default(),
            events.into_iter().map(Ok),
        )
        .unwrap();
        assert_eq!(
            plan.join_pruning_stats().unwrap().build_non_null_keys,
            u64::from(key.is_some())
        );
        let rows = values(plan);
        if key.is_some() {
            assert_eq!(rows, [20, 21, 22]);
        } else {
            assert_eq!(rows, [11, 12, 20, 21, 22]);
        }
    }
}

#[test]
fn denied_probe_never_polls_the_build_and_empty_build_keeps_ordinary_coverage() {
    let denied = SignedFixture::new(fixture_objects(Some(7)), ProviderResponse::DenyCatalog);
    let events = std::iter::from_fn(|| panic!("build polled before probe admission"));
    assert!(matches!(
        prepare(
            &denied.published_table(),
            ReadCancellation::default(),
            events
        ),
        Err(VisibleReadError::PermissionDenied(_))
    ));
    no_probe(&denied);

    let fixture = SignedFixture::ordinary();
    let events = [Complete(1), Complete(2), Complete(0)].into_iter().map(Ok);
    let plan = prepare(
        &fixture.published_table(),
        ReadCancellation::default(),
        events,
    )
    .unwrap();
    no_probe(&fixture);
    let stats = plan.join_pruning_stats().unwrap();
    assert_eq!(stats.build_non_null_keys, 0);
    assert_eq!(stats.files_selected, 2);
    assert_eq!(values(plan), [11, 12, 20, 21, 22]);
}
