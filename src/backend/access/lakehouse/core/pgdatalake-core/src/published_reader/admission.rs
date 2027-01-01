//! Turn an authorized observation or bound plan into the published reader's
//! own plan, so that the binding layer needs no published type for it.
use super::{
    pruning::{bind, Coverage},
    transport_schema, CoverageStats, FilterPruningStats, PublishedReadPlan, VisibleReadError,
};
use crate::read_binding::{BoundReadObservation, BoundSnapshotPlan};
use crate::read_policy::ReadPreferences;
use crate::retained_batch::RetainedBatchBudget;
use crate::storage::ReadCancellation;

impl BoundReadObservation {
    /// Preserve native cancellation when scoped storage errors cross the PostgreSQL status boundary.
    pub(crate) fn plan_for_host(
        self,
        snapshot_id: i64,
        token: &ReadCancellation,
    ) -> Result<BoundSnapshotPlan, VisibleReadError> {
        let plan = self.plan_snapshot(snapshot_id, None);
        token.check()?;
        Ok(plan?)
    }
}

impl BoundSnapshotPlan {
    pub(crate) fn prepare_visible<I: Copy + Into<i64>>(
        self,
        (field_ids, expected): (&[I], Option<&super::SchemaRef>),
        max_batches: usize,
        max_bytes: usize,
        cancellation: &ReadCancellation,
        preferences: ReadPreferences,
        coverage: Option<Coverage<'_>>,
    ) -> Result<PublishedReadPlan, VisibleReadError> {
        cancellation.check()?;
        if self.is_filtered() || max_batches == 0 {
            return Err(VisibleReadError::Unsupported(
                "owned streams require an unfiltered plan and at least one batch slot".into(),
            ));
        }
        let schema = transport_schema(self.schema(), field_ids)?;
        // Preparing the plan reads deletes even if pruning will exclude
        // every data file. Check the full enrolled projection first.
        if expected.is_some_and(|enrolled| enrolled != &schema) {
            return Err(VisibleReadError::BindingChanged(
                "published projection changed".into(),
            ));
        }
        let format_version = self.format_version();
        let mut plan = self.prepare_owned(cancellation)?;
        // The host filters by each of them, also if none binds.
        let filtered = match coverage {
            Some(Coverage::Join(field, _)) => vec![field],
            Some(Coverage::Filter(terms)) => terms.iter().map(|term| term.field_id).collect(),
            None => Vec::new(),
        };
        let coverage = match coverage {
            Some(Coverage::Join(field, domain)) => {
                CoverageStats::Join(plan.restrict_integer_join(field, domain, cancellation)?)
            }
            Some(Coverage::Filter([])) | None => CoverageStats::None,
            Some(Coverage::Filter(terms)) => {
                let files_considered = plan.plan().tasks.len();
                let hint = if terms
                    .iter()
                    .all(|term| field_ids.iter().any(|&id| id.into() == term.field_id))
                {
                    bind(plan.schema(), terms)
                } else {
                    None
                };
                let bound = hint.is_some();
                if let Some(hint) = hint {
                    plan.restrict_coverage(hint, cancellation)?;
                }
                CoverageStats::Filter(FilterPruningStats {
                    bound,
                    files_considered,
                    files_selected: plan.plan().tasks.len(),
                })
            }
        };
        cancellation.check()?;
        Ok(PublishedReadPlan::new(
            plan,
            format_version,
            schema,
            RetainedBatchBudget::new(max_batches, max_bytes),
            preferences,
            (coverage, filtered),
        ))
    }

    #[cfg(all(test, feature = "host-integration"))]
    pub(crate) fn into_visible_stream(
        self,
        field_ids: &[i64],
        max_batches: usize,
        max_bytes: usize,
        cancellation: ReadCancellation,
        growth: super::ReadWindowGrowth,
    ) -> Result<super::VisibleBatchStream, VisibleReadError> {
        self.prepare_visible(
            (field_ids, None),
            max_batches,
            max_bytes,
            &cancellation,
            ReadPreferences {
                window_growth: Some(growth),
                ..Default::default()
            },
            None,
        )?
        .open_all(cancellation)
    }
}

#[cfg(all(test, target_os = "linux", feature = "host-integration"))]
mod tests {
    use super::*;
    use crate::catalog::digest::{hex_digest, sha256};
    use crate::read_binding::ScopedReadRoot;
    use crate::scan::ScanPredicate;
    use crate::storage::StorageError;
    use serde_json::json;

    const ROOT: &str = "file:///warehouse/events";
    const PIN: i64 = 42;

    /// An empty retained snapshot, observed under a token of its own.
    fn observed() -> (tempfile::TempDir, BoundReadObservation) {
        let uuid = uuid::Uuid::from_u128(7);
        let metadata = serde_json::to_vec(&json!({
            "format-version": 2,
            "table-uuid": uuid,
            "location": ROOT,
            "schemas": [{"type": "struct", "schema-id": 0, "fields": [
                {"id": 1, "name": "id", "required": true, "type": "long"}
            ]}],
            "current-schema-id": 0,
            "current-snapshot-id": PIN,
            "snapshots": [{"snapshot-id": PIN, "schema-id": 0, "timestamp-ms": 1,
                "manifest-list": format!("{ROOT}/list.avro")}]
        }))
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("metadata.json"), &metadata).unwrap();
        std::fs::write(
            dir.path().join("list.avro"),
            crate::manifest::encode::build_manifest_list_bytes(&[]).unwrap(),
        )
        .unwrap();
        let root =
            ScopedReadRoot::local(ROOT.into(), std::fs::File::open(dir.path()).unwrap()).unwrap();
        let observation = BoundReadObservation::observe_local(
            root,
            &format!("{ROOT}/metadata.json"),
            uuid,
            &hex_digest(sha256(&metadata)),
            &ReadCancellation::default(),
        )
        .unwrap();
        (dir, observation)
    }

    fn cancelled() -> ReadCancellation {
        let token = ReadCancellation::default();
        token.cancel();
        token
    }

    #[test]
    fn a_cancelled_plan_reports_the_cancellation_and_not_its_own_failure() {
        let (_dir, observation) = observed();
        assert!(matches!(
            observation.plan_for_host(PIN + 1, &cancelled()),
            Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
        ));
        let (_dir, observation) = observed();
        assert!(matches!(
            observation.plan_for_host(PIN, &cancelled()),
            Err(VisibleReadError::Storage(StorageError::ReadInterrupted))
        ));
        let (_dir, observation) = observed();
        assert!(matches!(
            observation.plan_for_host(PIN + 1, &ReadCancellation::default()),
            Err(VisibleReadError::PinUnavailable(_))
        ));
    }

    /// Each case also breaks every rule checked after the one it names.
    #[test]
    fn admission_checks_the_token_then_the_plan_then_the_projection() {
        let filter = ScanPredicate::Eq {
            field: "id".into(),
            value: json!(1),
        };
        let prepare = |filtered: bool, batches, token| {
            let (_dir, observation) = observed();
            let plan = observation
                .plan_snapshot(PIN, filtered.then_some(&filter))
                .unwrap();
            let Err(error) = plan.prepare_visible(
                (&[999], None),
                batches,
                1,
                &token,
                ReadPreferences::default(),
                None,
            ) else {
                panic!("an unknown transport field was admitted");
            };
            error
        };
        assert!(matches!(
            prepare(true, 0, cancelled()),
            VisibleReadError::Storage(StorageError::ReadInterrupted)
        ));
        for (filtered, batches) in [(true, 1), (false, 0)] {
            let error = prepare(filtered, batches, ReadCancellation::default());
            assert!(
                matches!(&error, VisibleReadError::Unsupported(detail) if detail
                    == "owned streams require an unfiltered plan and at least one batch slot"),
                "{error:?}"
            );
        }
        let error = prepare(false, 1, ReadCancellation::default());
        assert!(
            matches!(&error, VisibleReadError::Unsupported(detail) if detail
                == "transport field ID 999 is absent from the selected schema"),
            "{error:?}"
        );
    }

    #[test]
    fn a_filter_is_offered_only_when_the_projection_carries_its_field() {
        use crate::published_reader::{IntegerComparison, IntegerCondition, IntegerPredicate};
        let term = |field_id| IntegerPredicate {
            field_id,
            test: IntegerCondition::Compare(IntegerComparison::Eq, 1),
        };
        let prepare = |terms: Option<&[IntegerPredicate]>, fields: &[i64]| {
            let (_dir, observation) = observed();
            let token = ReadCancellation::default();
            observation
                .plan_for_host(PIN, &token)
                .unwrap()
                .prepare_visible(
                    (fields, None),
                    1,
                    1,
                    &token,
                    ReadPreferences::default(),
                    terms.map(Coverage::Filter),
                )
                .unwrap()
        };
        let bound = |terms: &[IntegerPredicate], fields: &[i64]| {
            prepare(Some(terms), fields)
                .filter_pruning_stats()
                .unwrap()
                .bound
        };
        assert!(bound(&[term(1)], &[1]));
        assert!(!bound(&[term(1)], &[]));
        assert!(!bound(&[term(1), term(2)], &[1]));
        assert_eq!(prepare(Some(&[]), &[1]).filter_pruning_stats(), None);
        assert_eq!(prepare(None, &[1]).filter_pruning_stats(), None);
        assert_eq!(prepare(None, &[1]).join_pruning_stats(), None);

        let recorded = [1_i32];
        for (id, expected) in [(1, true), ((1_i64 << 32) + 1, false)] {
            let (_dir, observation) = observed();
            let token = ReadCancellation::default();
            let plan = observation
                .plan_for_host(PIN, &token)
                .unwrap()
                .prepare_visible(
                    (&recorded, None),
                    1,
                    1,
                    &token,
                    ReadPreferences::default(),
                    Some(Coverage::Filter(&[term(id)])),
                )
                .unwrap();
            assert_eq!(plan.filter_pruning_stats().unwrap().bound, expected);
        }
    }
}
