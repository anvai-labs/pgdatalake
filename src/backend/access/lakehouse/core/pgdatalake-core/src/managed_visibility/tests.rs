use super::*;
use crate::catalog::metadata::{IcebergType, Schema};
use crate::scan::predicate_from_json;
use anvai_io_contracts::predicate::ScanPredicate;

const BASE: i64 = i64::MAX;
const HEAD: i64 = 9_007_199_254_740_993;
const FIRST: i64 = 9_007_199_254_740_992;
const SECOND: i64 = FIRST + 1;

#[test]
fn cut_pruning_requires_integer_conjuncts_bound_to_the_selected_schema() {
    use serde_json::json;
    let schema: Schema =
        serde_json::from_value(json!({"type": "struct", "schema-id": 1, "fields": [
            {"id": 1, "name": "grp", "type": "int", "required": false},
            {"id": 2, "name": "id", "type": "long", "required": true}
        ]}))
        .unwrap();
    let range = json!({"field": "grp", "type": "int", "op": "ge", "value": -2});
    let equality = json!({"field": "id", "type": "long", "op": "eq", "value": i64::MAX});
    let bind = |hint: serde_json::Value| bind_integer_pruning(&schema, &hint.to_string());
    let bound = bind(json!({"and": [range, equality]})).unwrap();
    assert_eq!(
        bound,
        ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(vec![
            predicate_from_json(&range).unwrap(),
            predicate_from_json(&equality).unwrap(),
        ])))
    );
    let nested = json!({"and": [{"or": [range, {"and": [equality, range]}]}]});
    assert_eq!(
        bind(nested.clone()).unwrap(),
        ScanPredicate::PruningOnly(Box::new(predicate_from_json(&nested).unwrap()))
    );
    for (key, value) in [
        ("field", json!("absent")),
        ("type", json!("long")),
        ("op", json!("unknown")),
        ("op", json!({"gt": null})),
        ("value", json!("3")),
        ("value", json!(3.5)),
        ("value", json!(null)),
        ("and", json!([])),
    ] {
        let mut invalid = range.clone();
        invalid[key] = value;
        assert!(bind(json!({"and": [equality, invalid]})).is_none());
        assert!(bind(json!({"and": [{"or": [equality, invalid]}]})).is_none());
    }
    let membership = |keys: serde_json::Value| {
        bind(json!({"and":[{"field":"grp","type":"int","op":"in","value":keys}]}))
    };
    assert!(membership(json!([30, 10, 10])).is_some());
    for invalid in [
        json!([]),
        json!([null, 10]),
        json!([20.5]),
        json!(["10"]),
        json!([i64::MAX]),
        json!(vec![1; 65]),
    ] {
        assert!(membership(invalid).is_none());
    }
    assert!(bind(json!({"and": []})).is_none());
    assert!(bind_integer_pruning(&schema, "{").is_none());
}

fn lineage() -> ManagedReadScope {
    ManagedReadScope {
        authority_id: Uuid::from_u128(1),
        table_uuid: Uuid::from_u128(2),
        incarnation_id: Uuid::from_u128(3),
        ref_name: "main".into(),
        storage_root: "s3://warehouse/events".into(),
    }
}

fn retained(segment_id: i64) -> VisibleSegment {
    VisibleSegment {
        segment_id,
        payload_retained: true,
    }
}

#[test]
fn a_mixed_batch_can_only_read_its_older_compatible_pin() {
    let scope = lineage();
    // The catalog certifies ancestry, independent of numeric pin ordering.
    let candidates = [
        ManagedPinCandidate {
            scope: &scope,
            pin: HEAD,
            membership: PinMembership::Complete(&[FIRST, SECOND]),
        },
        ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Complete(&[]),
        },
    ];

    assert_eq!(
        select_compatible_pin(&scope, &candidates, &[]),
        Ok(ManagedReadCut {
            pin: BASE,
            overlay_segment_ids: vec![],
        })
    );
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &[retained(FIRST)]),
        Ok(ManagedReadCut {
            pin: BASE,
            overlay_segment_ids: vec![FIRST],
        })
    );
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &[retained(SECOND), retained(FIRST)]),
        Ok(ManagedReadCut {
            pin: HEAD,
            overlay_segment_ids: vec![]
        })
    );
    assert_eq!(
        select_compatible_pin(
            &scope,
            &candidates[1..],
            &[retained(SECOND), retained(FIRST)]
        ),
        Ok(ManagedReadCut {
            pin: BASE,
            overlay_segment_ids: vec![FIRST, SECOND]
        })
    );
}

#[test]
fn unknown_and_expired_pins_cannot_prove_an_empty_base() {
    let scope = lineage();
    let unavailable = [
        ManagedPinCandidate {
            scope: &scope,
            pin: HEAD,
            membership: PinMembership::Unknown,
        },
        ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Expired,
        },
    ];
    assert_eq!(
        select_compatible_pin(&scope, &unavailable, &[]),
        Err(ManagedReadError::NoCompatiblePin)
    );

    let fallback = [
        unavailable[0],
        ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Complete(&[]),
        },
    ];
    assert_eq!(
        select_compatible_pin(&scope, &fallback, &[retained(FIRST)]),
        Ok(ManagedReadCut {
            pin: BASE,
            overlay_segment_ids: vec![FIRST]
        })
    );
}

#[test]
fn invisible_published_segment_with_expired_parent_is_blocked() {
    let scope = lineage();
    let candidates = [
        ManagedPinCandidate {
            scope: &scope,
            pin: HEAD,
            membership: PinMembership::Complete(&[FIRST, SECOND]),
        },
        ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Expired,
        },
    ];
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &[retained(FIRST)]),
        Err(ManagedReadError::NoCompatiblePin)
    );
}

#[test]
fn reclaimed_payload_cannot_be_replaced_by_an_empty_overlay() {
    let scope = lineage();
    let candidates = [
        ManagedPinCandidate {
            scope: &scope,
            pin: HEAD,
            membership: PinMembership::Complete(&[FIRST]),
        },
        ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Complete(&[]),
        },
    ];
    let visible = [VisibleSegment {
        segment_id: FIRST,
        payload_retained: false,
    }];
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &visible),
        Ok(ManagedReadCut {
            pin: HEAD,
            overlay_segment_ids: vec![]
        })
    );
    assert_eq!(
        select_compatible_pin(&scope, &candidates[1..], &visible),
        Err(ManagedReadError::NoCompatiblePin)
    );
}

#[test]
fn changed_lineage_invalidates_the_whole_proof() {
    let scope = lineage();
    let valid = ManagedPinCandidate {
        scope: &scope,
        pin: HEAD,
        membership: PinMembership::Complete(&[]),
    };
    for other in [
        ManagedReadScope {
            incarnation_id: Uuid::from_u128(4),
            ..scope.clone()
        },
        ManagedReadScope {
            authority_id: Uuid::from_u128(4),
            ..scope.clone()
        },
        ManagedReadScope {
            table_uuid: Uuid::from_u128(4),
            ..scope.clone()
        },
        ManagedReadScope {
            ref_name: "branch".into(),
            ..scope.clone()
        },
        ManagedReadScope {
            storage_root: "s3://warehouse/rebound".into(),
            ..scope.clone()
        },
    ] {
        let changed = ManagedPinCandidate {
            scope: &other,
            pin: BASE,
            membership: PinMembership::Unknown,
        };
        assert_eq!(
            select_compatible_pin(&scope, &[valid, changed], &[]),
            Err(ManagedReadError::ScopeMismatch)
        );
    }
}

#[test]
fn malformed_or_contradictory_ids_fail_closed() {
    let scope = lineage();
    let valid = ManagedPinCandidate {
        scope: &scope,
        pin: HEAD,
        membership: PinMembership::Complete(&[FIRST]),
    };
    for invalid in [
        valid,
        ManagedPinCandidate { pin: 0, ..valid },
        ManagedPinCandidate {
            pin: BASE,
            membership: PinMembership::Complete(&[FIRST, FIRST]),
            ..valid
        },
        ManagedPinCandidate {
            pin: BASE,
            membership: PinMembership::Complete(&[SECOND]),
            ..valid
        },
        ManagedPinCandidate {
            pin: BASE,
            membership: PinMembership::Complete(&[-1]),
            ..valid
        },
    ] {
        assert_eq!(
            select_compatible_pin(
                &scope,
                &[valid, invalid],
                &[retained(FIRST), retained(SECOND)]
            ),
            Err(ManagedReadError::InvalidProof)
        );
    }
    assert_eq!(
        select_compatible_pin(&scope, &[valid], &[retained(FIRST), retained(FIRST)]),
        Err(ManagedReadError::InvalidProof)
    );
}

mod refresh;
mod refresh_cases;
mod refresh_replay;
mod refresh_work;

mod provider_ancestry {
    use super::*;
    use crate::catalog::metadata::{Snapshot, TableMetadata};
    use crate::managed_visibility::ancestry::{MAX_MANAGED_ANCESTRY_PINS, MAX_MANAGED_SNAPSHOTS};

    const SIBLING: i64 = HEAD + 1;

    fn metadata(scope: &ManagedReadScope) -> TableMetadata {
        serde_json::from_value(serde_json::json!({
            "format-version": 2,
            "table-uuid": scope.table_uuid,
            "location": scope.storage_root,
            "schemas": [],
            "current-schema-id": 0,
            "current-snapshot-id": HEAD,
            "refs": {"main": {"snapshot-id": HEAD, "type": "branch"}},
            "snapshots": [
                snapshot(HEAD, Some(BASE), 3),
                snapshot(SIBLING, Some(BASE), 2),
                snapshot(BASE, None, 1)
            ]
        }))
        .unwrap()
    }

    fn snapshot(id: i64, parent: Option<i64>, sequence: i64) -> Snapshot {
        serde_json::from_value(serde_json::json!({
            "snapshot-id": id,
            "parent-snapshot-id": parent,
            "sequence-number": sequence,
            "timestamp-ms": sequence,
            "manifest-list": format!("s3://warehouse/events/metadata/{id}.avro"),
            "summary": {"operation": "append"}
        }))
        .unwrap()
    }

    fn observe<'a>(
        scope: &'a ManagedReadScope,
        metadata: &'a TableMetadata,
    ) -> ManagedCatalogObservation<'a> {
        ManagedCatalogObservation {
            authority_id: scope.authority_id,
            incarnation_id: scope.incarnation_id,
            ref_name: &scope.ref_name,
            metadata,
        }
    }

    #[test]
    fn identity_partition_fields_can_be_renamed_but_cannot_change_source() {
        let mut table = metadata(&lineage());
        table.format_version = FormatVersion::V3;
        table.default_partition_spec_id = Some(2);
        table.schemas = serde_json::from_value(serde_json::json!([{
            "type": "struct", "schema-id": 0,
            "fields": [{"id": 1, "name": "id", "required": true, "type": "long"},
                       {"id": 2, "name": "grp", "required": true, "type": "long"}]
        }]))
        .unwrap();
        table.partition_specs = serde_json::from_value(serde_json::json!([
            {"spec-id": 1, "fields": [{"source-id": 1, "field-id": 1000, "name": "old", "transform": "identity"}]},
            {"spec-id": 2, "fields": [{"source-id": 1, "field-id": 1000, "name": "new", "transform": "identity"}]}
        ])).unwrap();
        assert_eq!(
            ManagedV3PartitionLayout::for_enrollment(&table, 2),
            Some(ManagedV3PartitionLayout::IdentityHistory)
        );
        table.partition_specs[1].fields[0].source_id = 2;
        assert_eq!(ManagedV3PartitionLayout::for_enrollment(&table, 2), None);
    }

    /// The pieces of `refresh_checks_the_statement_cut_before_comparing_work`:
    /// its fixtures, and each group of statements it compares with the first.
    mod refresh_cut {
        use super::super::refresh::{Decision, Identity, Inputs, OwnWrites};
        use super::super::refresh_replay;
        use super::super::refresh_work::{Assessment, Profile};
        use super::*;
        use anvai_io_contracts::{
            run_input::{RunInput, SnapshotPin},
            scan_evidence::{Coverage, EvidenceScope, ScanEvidenceV1, ScanFacts},
        };
        use anvai_io_plan::work::{Amount, Work};
        use serde_json::json;

        /// The lineage's table with one schema of two required fields.
        pub(super) fn table(scope: &ManagedReadScope) -> TableMetadata {
            let mut table = metadata(scope);
            for snapshot in &mut table.snapshots {
                snapshot.schema_id = Some(0);
            }
            table.schemas = serde_json::from_value(json!([{
                "type":"struct", "schema-id":0, "fields":[
                    {"id":1,"name":"customer","type":"long","required":true},
                    {"id":2,"name":"item","type":"int","required":true}
                ]
            }]))
            .unwrap();
            table
        }

        /// The scope of the evidence: the fixture's input, pinned at `BASE`.
        pub(super) fn target(scope: &ManagedReadScope) -> EvidenceScope {
            let fixture: serde_json::Value =
                serde_json::from_str(include_str!("../../tests/fixtures/run-input-v1.json"))
                    .unwrap();
            let mut input: RunInput =
                serde_json::from_value(fixture["inputs"]["orders"].clone()).unwrap();
            input.table_uuid = scope.table_uuid;
            input.snapshot_id = SnapshotPin::Id(BASE);
            input.field_ids = vec![1, 2];
            input.schema_id = Some(0);
            EvidenceScope {
                input,
                predicate: None,
                inventory: [1; 32],
                visibility: [2; 32],
                conditions: [3; 32],
            }
        }

        pub(super) fn record(s: &EvidenceScope, coverage: Coverage) -> ScanEvidenceV1 {
            ScanEvidenceV1::new(s.clone(), coverage, ScanFacts::default()).unwrap()
        }

        pub(super) fn segment(id: i64) -> SealedPendingMember {
            SealedPendingMember {
                segment_id: id,
                row_count: 2,
                payload_digest: [7; 32],
            }
        }

        fn cost(n: u64) -> Profile {
            Profile {
                first: Work {
                    requests: Amount::Known(n),
                    fetched_bytes: Amount::Known(n),
                    decoded_rows: Amount::Known(n),
                    ..Work::default()
                },
                repeat: Work::default(),
                peak_bytes: Some(1),
            }
        }

        pub(super) fn costs() -> Assessment {
            Assessment {
                uses: Some(1),
                memory_limit: 1,
                baseline: cost(8),
                reuse: cost(1),
                partial: cost(2),
                rebuild: cost(4),
            }
        }

        /// The first statement, the identity its refresh left and what the
        /// later statements are compared against.
        #[derive(Clone, Copy)]
        pub(super) struct Case<'a> {
            pub scope: &'a ManagedReadScope,
            pub table: &'a TableMetadata,
            pub ancestry: &'a ManagedAncestry<'a>,
            pub candidates: &'a [ManagedPinCandidate<'a>; 2],
            pub target: &'a EvidenceScope,
            pub costs: &'a Assessment,
            pub request: Inputs<'a>,
            pub prior: &'a Identity,
        }

        impl Case<'_> {
            /// What a statement may do with what `previous` left.
            fn decide(&self, r: Inputs<'_>, previous: &Identity) -> Option<Decision> {
                self.ancestry
                    .shadow_refresh(r, Some(previous), self.costs)
                    .map(|(_, action)| action)
            }

            pub(super) fn refuses_a_statement_whose_inputs_differ(&self) {
                let Case {
                    candidates,
                    target,
                    request,
                    ..
                } = *self;
                let check = |r: Inputs<'_>| self.decide(r, self.prior);
                assert_eq!(check(request), Some(Decision::Reuse));
                for writes in [OwnWrites::Present, OwnWrites::Unknown] {
                    assert_eq!(
                        check(Inputs {
                            own_writes: writes,
                            ..request
                        }),
                        None
                    );
                }
                assert_eq!(
                    check(Inputs {
                        verified: None,
                        ..request
                    }),
                    None
                );
                assert_eq!(
                    check(Inputs {
                        overlay: &[],
                        ..request
                    }),
                    None
                );
                assert_eq!(
                    check(Inputs {
                        overlay: &[segment(FIRST), segment(FIRST)],
                        ..request
                    }),
                    None
                );
                assert_eq!(
                    check(Inputs {
                        published: &record(target, Coverage::Partial),
                        ..request
                    }),
                    None
                );
                let mut conflict = segment(FIRST);
                conflict.payload_digest[0] ^= 1;
                assert_eq!(
                    check(Inputs {
                        overlay: &[conflict],
                        ..request
                    }),
                    None
                );

                // Two claims about the same immutable pin cannot silently
                // transfer a staged contribution into that pin.
                let inconsistent = ManagedPinCandidate {
                    membership: PinMembership::Complete(&[FIRST]),
                    ..candidates[1]
                };
                assert_eq!(
                    check(Inputs {
                        candidates: &[inconsistent],
                        overlay: &[],
                        ..request
                    }),
                    None
                );
                for invalidate in [
                    |s: &mut EvidenceScope| s.input.schema_id = Some(8),
                    |s: &mut EvidenceScope| s.input.field_ids = vec![1, 1],
                    |s: &mut EvidenceScope| s.input.field_ids = vec![1, 3],
                    |s: &mut EvidenceScope| s.predicate = Some([1; 32]),
                    |s: &mut EvidenceScope| s.input.table_uuid = Uuid::from_u128(88),
                ] {
                    let mut invalid = target.clone();
                    invalidate(&mut invalid);
                    let fresh = record(&invalid, Coverage::Complete);
                    assert_eq!(
                        check(Inputs {
                            published: &fresh,
                            verified: Some(&invalid),
                            ..request
                        }),
                        None
                    );
                }
            }

            pub(super) fn refreshes_a_changed_overlay_in_part(&self) {
                let Case {
                    ancestry,
                    costs,
                    request,
                    ..
                } = *self;
                let check = |r: Inputs<'_>| self.decide(r, self.prior);
                // A different statement sees only the other staged contribution.
                let next = Inputs {
                    visible: &[retained(SECOND)],
                    overlay: &[segment(SECOND)],
                    ..request
                };
                let delta = check(next).unwrap();
                assert_eq!(
                    delta,
                    Decision::Partial {
                        remove: vec![FIRST],
                        load: vec![SECOND]
                    }
                );
                // Apply the change to retained contributions, then compare with
                // an independent count of the complete next statement input.
                let base_rows = [(7, 1), (7, 2)];
                let staged =
                    BTreeMap::from([(FIRST, [(7, 1), (8, 2)]), (SECOND, [(7, 2), (7, 2)])]);
                let mut pieces = BTreeMap::from([(FIRST, staged[&FIRST])]);
                if let Decision::Partial { remove, load } = delta {
                    for id in remove {
                        pieces.remove(&id).unwrap();
                    }
                    for id in load {
                        assert!(pieces.insert(id, staged[&id]).is_none());
                    }
                }
                let mut counts = BTreeMap::new();
                for key in base_rows.iter().chain(pieces.values().flatten()) {
                    *counts.entry(*key).or_insert(0) += 1;
                }
                assert_eq!(counts, BTreeMap::from([((7, 1), 1), ((7, 2), 3)]));

                // Segment order is immaterial, but each seal must occur once.
                let other = SECOND + 1;
                let expanded = Inputs {
                    visible: &[retained(other), retained(FIRST)],
                    overlay: &[segment(other), segment(FIRST)],
                    ..request
                };
                assert_eq!(
                    check(expanded),
                    Some(Decision::Partial {
                        remove: vec![],
                        load: vec![other]
                    })
                );
                assert_eq!(
                    check(Inputs {
                        overlay: &[segment(FIRST), segment(FIRST)],
                        ..expanded
                    }),
                    None
                );
                let (combined, _) = ancestry.shadow_refresh(expanded, None, costs).unwrap();
                refresh_replay::check(ancestry, expanded, &combined, costs);
                let reordered = Inputs {
                    overlay: &[segment(FIRST), segment(other)],
                    ..expanded
                };
                assert_eq!(
                    ancestry
                        .shadow_refresh(reordered, Some(&combined), costs)
                        .unwrap()
                        .1,
                    Decision::Reuse
                );
            }

            /// Returns the identity the promoted head leaves without an overlay.
            pub(super) fn never_counts_a_promoted_segment_twice(&self) -> Identity {
                let Case {
                    ancestry,
                    candidates,
                    target,
                    costs,
                    request,
                    ..
                } = *self;
                let check = |r: Inputs<'_>| self.decide(r, self.prior);
                // A new head now covers both segments. Never double count them.
                let promoted = Inputs {
                    visible: &[retained(SECOND), retained(FIRST)],
                    ..request
                };
                assert_eq!(check(promoted), None);
                let mut latest = target.clone();
                latest.input.snapshot_id = SnapshotPin::Id(HEAD);
                let current = record(&latest, Coverage::Complete);
                let moved = Inputs {
                    verified: Some(&latest),
                    published: &current,
                    ..promoted
                };
                assert_eq!(check(moved), None);
                assert_eq!(
                    check(Inputs {
                        overlay: &[],
                        ..moved
                    }),
                    Some(Decision::Rebuild)
                );
                let (published, _) = ancestry
                    .shadow_refresh(
                        Inputs {
                            overlay: &[],
                            ..moved
                        },
                        None,
                        costs,
                    )
                    .unwrap();
                let fallback = |r: Inputs<'_>| self.decide(r, &published);
                assert_eq!(fallback(request), Some(Decision::Rebuild));
                let reordered_head = ManagedPinCandidate {
                    membership: PinMembership::Complete(&[SECOND, FIRST]),
                    ..candidates[0]
                };
                assert_eq!(
                    check(Inputs {
                        candidates: &[reordered_head, candidates[1]],
                        ..request
                    }),
                    Some(Decision::Reuse)
                );
                let ids = (1..=16_385).collect::<Vec<i64>>();
                for (count, expected) in [(16_384, Some(Decision::Rebuild)), (16_385, None)] {
                    let large = ManagedPinCandidate {
                        membership: PinMembership::Complete(&ids[..count]),
                        ..candidates[0]
                    };
                    let result = ancestry
                        .shadow_refresh(
                            Inputs {
                                candidates: &[large, candidates[1]],
                                ..request
                            },
                            None,
                            costs,
                        )
                        .map(|(_, choice)| choice);
                    assert_eq!(result, expected);
                }

                published
            }

            pub(super) fn agrees_across_skipped_pins(&self) {
                let Case {
                    scope,
                    table,
                    ancestry,
                    candidates,
                    costs,
                    request,
                    ..
                } = *self;
                // Complete claims must also agree across skipped, distinct pins.
                // Both statements see only FIRST, so each selects the empty BASE.
                let mut chain = table.clone();
                chain.snapshots[0].parent_snapshot_id = Some(SIBLING);
                let longer = ManagedAncestry::certify(scope, BASE, observe(scope, &chain)).unwrap();
                let mut prefix = chain.clone();
                prefix.current_snapshot_id = Some(SIBLING);
                prefix.refs.get_mut("main").unwrap().snapshot_id = SIBLING;
                let shorter =
                    ManagedAncestry::certify(scope, BASE, observe(scope, &prefix)).unwrap();
                let (head, _) = longer.shadow_refresh(request, None, costs).unwrap();
                let mut comparisons = Vec::new();
                for member in [SECOND, SECOND + 1] {
                    let mid = ManagedPinCandidate {
                        pin: SIBLING,
                        membership: PinMembership::Complete(&[member]),
                        scope,
                    };
                    let middle = Inputs {
                        candidates: &[mid, candidates[1]],
                        ..request
                    };
                    for view in [&longer, &shorter] {
                        let (prior_mid, _) = view.shadow_refresh(middle, None, costs).unwrap();
                        comparisons.push(
                            view.shadow_refresh(middle, Some(&head), costs)
                                .map(|(_, choice)| choice),
                        );
                        comparisons.push(
                            longer
                                .shadow_refresh(request, Some(&prior_mid), costs)
                                .map(|(_, choice)| choice),
                        );
                    }
                }
                assert_eq!(
                    comparisons,
                    [
                        Some(Decision::Reuse),
                        Some(Decision::Reuse),
                        Some(Decision::Reuse),
                        Some(Decision::Reuse),
                        None,
                        None,
                        None,
                        None,
                    ]
                );
                // HEAD cannot acquire a different parent in the same lineage.
                assert_eq!(
                    ancestry
                        .shadow_refresh(request, Some(&head), costs)
                        .map(|(_, choice)| choice),
                    None
                );
            }

            pub(super) fn permits_no_comparison_over_a_disputed_pin(&self, published: &Identity) {
                let Case {
                    scope,
                    table,
                    candidates,
                    target,
                    costs,
                    request,
                    prior,
                    ..
                } = *self;
                let check = |r: Inputs<'_>| self.decide(r, self.prior);
                let fallback = |r: Inputs<'_>| self.decide(r, published);
                // The disputed pin is skipped now, and may also have been skipped
                // by the earlier statement. Neither case permits a comparison.
                let disputed = ManagedPinCandidate {
                    membership: PinMembership::Complete(&[SECOND]),
                    ..candidates[0]
                };
                let skipped = Inputs {
                    candidates: &[disputed, candidates[1]],
                    ..request
                };
                let mut malformed = table.clone();
                let mut other_schema = malformed.schemas[0].clone();
                other_schema.fields[0].r#type = IcebergType::String;
                malformed.schemas.push(other_schema);
                let mut results = vec![fallback(skipped), check(skipped)];
                for _ in 0..2 {
                    let ambiguous =
                        ManagedAncestry::certify(scope, BASE, observe(scope, &malformed)).unwrap();
                    results.push(
                        ambiguous
                            .shadow_refresh(request, Some(prior), costs)
                            .map(|(_, action)| action),
                    );
                    malformed.schemas.reverse();
                }
                assert_eq!(results, [None, None, None, None]);
                for change in [
                    |s: &mut EvidenceScope| s.inventory[0] ^= 1,
                    |s: &mut EvidenceScope| s.input.field_ids.reverse(),
                    |s: &mut EvidenceScope| s.visibility[0] ^= 1,
                    |s: &mut EvidenceScope| s.conditions[0] ^= 1,
                    |s: &mut EvidenceScope| s.input.generation += 1,
                ] {
                    let mut changed = target.clone();
                    change(&mut changed);
                    let stale = Inputs {
                        verified: Some(&changed),
                        ..request
                    };
                    assert_eq!(check(stale), None);
                    assert_eq!(
                        check(Inputs {
                            published: &record(&changed, Coverage::Complete),
                            ..stale
                        }),
                        Some(Decision::Rebuild)
                    );
                }
            }
        }
    }

    #[test]
    fn refresh_checks_the_statement_cut_before_comparing_work() {
        use super::refresh::{Decision, Inputs, OwnWrites};
        use anvai_io_contracts::scan_evidence::Coverage;
        use refresh_cut::{record, segment, Case};

        let scope = lineage();
        let table = refresh_cut::table(&scope);
        let ancestry = ManagedAncestry::certify(&scope, BASE, observe(&scope, &table)).unwrap();
        let candidates = [
            ManagedPinCandidate {
                scope: &scope,
                pin: HEAD,
                membership: PinMembership::Complete(&[FIRST, SECOND]),
            },
            ManagedPinCandidate {
                scope: &scope,
                pin: BASE,
                membership: PinMembership::Complete(&[]),
            },
        ];
        let target = refresh_cut::target(&scope);
        let observed = record(&target, Coverage::Complete);
        let costs = &refresh_cut::costs();
        let overlay = [segment(FIRST)];
        let request = Inputs {
            candidates: &candidates,
            visible: &[retained(FIRST)],
            published: &observed,
            verified: Some(&target),
            overlay: &overlay,
            own_writes: OwnWrites::None,
        };
        let (prior, action) = ancestry.shadow_refresh(request, None, costs).unwrap();
        assert_eq!(action, Decision::Rebuild);
        let case = Case {
            scope: &scope,
            table: &table,
            ancestry: &ancestry,
            candidates: &candidates,
            target: &target,
            costs,
            request,
            prior: &prior,
        };
        case.refuses_a_statement_whose_inputs_differ();
        case.refreshes_a_changed_overlay_in_part();
        let published = case.never_counts_a_promoted_segment_twice();
        case.agrees_across_skipped_pins();
        case.permits_no_comparison_over_a_disputed_pin(&published);
    }

    #[test]
    fn follows_exact_provider_parent_links_and_rejects_sibling_or_reversed_candidates() {
        let scope = lineage();
        let metadata = metadata(&scope);
        let ancestry = ManagedAncestry::certify(&scope, BASE, observe(&scope, &metadata)).unwrap();
        assert_eq!(ancestry.pins(), &[HEAD, BASE]);
        let head = ManagedPinCandidate {
            scope: &scope,
            pin: HEAD,
            membership: PinMembership::Complete(&[FIRST, SECOND]),
        };
        let base = ManagedPinCandidate {
            scope: &scope,
            pin: BASE,
            membership: PinMembership::Complete(&[]),
        };
        let visible = [retained(FIRST)];
        assert_eq!(
            ancestry.select(&[head, base], &visible),
            Ok(ManagedReadCut {
                pin: BASE,
                overlay_segment_ids: vec![FIRST],
            })
        );
        assert_eq!(
            ancestry.select(&[base, head], &visible),
            Err(ManagedReadError::InvalidProof)
        );
        assert_eq!(
            ancestry.select(
                &[ManagedPinCandidate {
                    pin: SIBLING,
                    ..base
                }],
                &visible
            ),
            Err(ManagedReadError::InvalidProof)
        );
    }

    #[test]
    fn checks_all_scope_facts_and_exact_provider_branch() {
        let scope = lineage();
        let metadata = metadata(&scope);
        for observation in [
            ManagedCatalogObservation {
                authority_id: Uuid::from_u128(9),
                ..observe(&scope, &metadata)
            },
            ManagedCatalogObservation {
                incarnation_id: Uuid::from_u128(9),
                ..observe(&scope, &metadata)
            },
            ManagedCatalogObservation {
                ref_name: "audit",
                ..observe(&scope, &metadata)
            },
        ] {
            assert_eq!(
                ManagedAncestry::certify(&scope, BASE, observation).unwrap_err(),
                ManagedReadError::ScopeMismatch
            );
        }
        for metadata in [
            TableMetadata {
                table_uuid: Uuid::from_u128(9),
                ..metadata.clone()
            },
            TableMetadata {
                location: "s3://warehouse/events-sibling".into(),
                ..metadata.clone()
            },
        ] {
            assert_eq!(
                ManagedAncestry::certify(&scope, BASE, observe(&scope, &metadata)).unwrap_err(),
                ManagedReadError::ScopeMismatch
            );
        }
        for metadata in [
            TableMetadata {
                format_version: crate::catalog::metadata::FormatVersion::V3,
                ..metadata.clone()
            },
            TableMetadata {
                current_snapshot_id: Some(SIBLING),
                ..metadata.clone()
            },
            {
                let mut metadata = metadata.clone();
                metadata.refs.get_mut("main").unwrap().kind = "tag".into();
                metadata
            },
        ] {
            assert_eq!(
                ManagedAncestry::certify(&scope, BASE, observe(&scope, &metadata)).unwrap_err(),
                ManagedReadError::InvalidProof
            );
        }
    }

    #[test]
    fn fails_closed_for_missing_anchor_detours_cycles_and_inconsistent_sequences() {
        let scope = lineage();
        let valid = metadata(&scope);
        for invalid_metadata in [
            TableMetadata {
                snapshots: vec![snapshot(HEAD, Some(HEAD), 3), snapshot(BASE, None, 1)],
                ..valid.clone()
            },
            TableMetadata {
                snapshots: vec![snapshot(HEAD, Some(BASE), 3), snapshot(BASE, None, 3)],
                ..valid.clone()
            },
            TableMetadata {
                snapshots: vec![
                    snapshot(HEAD, Some(BASE), 3),
                    snapshot(BASE, None, 1),
                    snapshot(BASE, None, 2),
                ],
                ..valid.clone()
            },
            {
                let mut metadata = valid.clone();
                metadata.snapshots[0].manifest_list = "s3://warehouse/other/metadata/1.avro".into();
                metadata
            },
            {
                let mut metadata = valid.clone();
                metadata.snapshots[0]
                    .summary
                    .insert("operation".into(), "overwrite".into());
                metadata
            },
        ] {
            assert_eq!(
                ManagedAncestry::certify(&scope, BASE, observe(&scope, &invalid_metadata))
                    .unwrap_err(),
                ManagedReadError::InvalidProof
            );
        }
        for missing in [
            TableMetadata {
                snapshots: vec![snapshot(HEAD, Some(SIBLING), 3), snapshot(BASE, None, 1)],
                ..valid.clone()
            },
            TableMetadata {
                snapshots: vec![snapshot(HEAD, None, 3), snapshot(BASE, None, 1)],
                ..valid
            },
        ] {
            assert_eq!(
                ManagedAncestry::certify(&scope, BASE, observe(&scope, &missing)).unwrap_err(),
                ManagedReadError::AncestryUnavailable
            );
        }
    }

    #[test]
    fn caps_snapshot_inventory_and_walk_before_accepting_a_pin() {
        let scope = lineage();
        let mut metadata = metadata(&scope);
        metadata.snapshots = vec![snapshot(BASE, None, 1); MAX_MANAGED_SNAPSHOTS + 1];
        assert_eq!(
            ManagedAncestry::certify(&scope, BASE, observe(&scope, &metadata)).unwrap_err(),
            ManagedReadError::AncestryLimitExceeded
        );

        let head = i64::try_from(MAX_MANAGED_ANCESTRY_PINS).unwrap() + 1;
        metadata.current_snapshot_id = Some(head);
        metadata.refs.get_mut("main").unwrap().snapshot_id = head;
        metadata.snapshots = (1..=head)
            .map(|id| snapshot(id, (id > 1).then_some(id - 1), id))
            .collect();
        assert_eq!(
            ManagedAncestry::certify(&scope, 1, observe(&scope, &metadata)).unwrap_err(),
            ManagedReadError::AncestryLimitExceeded
        );
        let bounded = ManagedAncestry::certify(&scope, 2, observe(&scope, &metadata)).unwrap();
        assert_eq!(bounded.pins().len(), MAX_MANAGED_ANCESTRY_PINS);
        assert_eq!(bounded.pins().last(), Some(&2));
    }
}

#[test]
fn shared_membership_prefixes_visit_each_id_at_most_twice() {
    let scope = lineage();
    let ids: Vec<i64> = (1..=128).rev().collect();
    let chain: Vec<_> = (0..=ids.len())
        .rev()
        .map(|n| ManagedPinCandidate {
            scope: &scope,
            pin: i64::try_from(n).unwrap() + 1,
            membership: PinMembership::Complete(&ids[..n]),
        })
        .collect();
    let mut visible: Vec<_> = ids[..40].iter().copied().map(retained).collect();
    visible[30].payload_retained = false;
    visible.extend([retained(1000), retained(900)]);
    MEMBER_VISITS.set(0);
    let cut = select_compatible_pin(&scope, &chain, &visible).unwrap();
    assert_eq!(cut.pin, 41);
    assert_eq!(cut.overlay_segment_ids, [900, 1000]);
    let visits = MEMBER_VISITS.get();
    assert!(visits <= 2 * ids.len(), "{visits} visits");

    // A pending head has its own backing store, possibly in another order.
    let mut pending = ids.clone();
    pending.sort_unstable();
    let mut candidates = chain.clone();
    candidates[0].membership = PinMembership::Complete(&pending);
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &visible),
        Ok(cut)
    );
    candidates[60].membership = PinMembership::Expired;
    candidates[61].membership = PinMembership::Unknown;
    candidates.swap(95, 96);
    assert_eq!(
        select_compatible_pin(&scope, &candidates, &visible),
        Err(ManagedReadError::InvalidProof)
    );
}
