//! Cross-open reuse never substitutes a cached admission for the provider.
use super::*;
use crate::published_reader::{IntegerCondition, IntegerPredicate};
use crate::reuse::test_origin::Served;
use crate::storage::S3RequestMeter;
use crate::InventoryCache;

const DATA_MANIFEST: &str = "/warehouse/ns/events/data.avro";
const DELETE_MANIFEST: &str = "/warehouse/ns/events/deletes.avro";
const METADATA: &str = "/warehouse/ns/events/metadata.json";
const LIST: &str = "/warehouse/ns/events/list.avro";
struct Fixture {
    origin: Origin,
    witness: String,
    cache: InventoryCache,
    /// The first and second data file, as request paths.
    data: [&'static str; 2],
    generation: i64,
    route: Vec<&'static str>,
    authority: &'static str,
    key: &'static str,
    fields: Vec<i64>,
    max_outstanding_batches: usize,
    hints: Vec<IntegerPredicate>,
    token: ReadCancellation,
    runtime: Option<crate::published_reader::ReaderIoRuntime>,
    rest: bool,
    required: Option<crate::published_reader::run::S3DataValidatorLimits>,
    validators: Option<crate::published_reader::run::S3DataValidators>,
    ranges: Option<ReaderCache>,
    admission: Option<crate::published_reader::ReaderAdmission>,
}

impl Fixture {
    fn new(bytes: u64) -> Self {
        Self::from_objects(bytes, sibling_objects())
    }
    fn from_objects(bytes: u64, objects: BTreeMap<&'static str, Vec<u8>>) -> Self {
        let witness = hex_digest(sha256(&objects["list.avro"]));
        let origin = Origin::start(
            objects
                .into_iter()
                .map(|(name, data)| (format!("/warehouse/ns/events/{name}"), data))
                .collect(),
            &format!("{ROOT}/metadata.json"),
        );
        Self {
            origin,
            witness,
            cache: InventoryCache::new(bytes),
            data: [FIRST_PATH, SECOND_PATH],
            generation: 1,
            route: ROUTE.to_vec(),
            authority: "trial",
            key: "test-key",
            fields: vec![17, 11],
            max_outstanding_batches: 1,
            hints: Vec::new(),
            token: ReadCancellation::default(),
            runtime: None,
            rest: false,
            required: None,
            validators: None,
            ranges: None,
            admission: None,
        }
    }
    fn read(&self) -> Result<(Vec<i64>, Vec<Served>), VisibleReadError> {
        self.read_guarded(|| {
            Ok(RunAccess::Direct {
                generation: self.generation,
            })
        })
    }
    fn read_guarded(
        &self,
        grant: impl FnMut() -> Result<RunAccess, VisibleReadError>,
    ) -> Result<(Vec<i64>, Vec<Served>), VisibleReadError> {
        let start = self.origin.mark();
        let (values, requests) = self.open_and_count(grant)?;
        let calls: Vec<_> = self
            .origin
            .since(start)
            .into_iter()
            .filter(|r| r.path.starts_with("/warehouse/"))
            .collect();
        assert_eq!(
            requests.whole_get.attempts()
                + requests.range_get.attempts()
                + requests.head.attempts(),
            calls.len() as u64
        );
        Ok((values, calls))
    }
    fn open_and_count(
        &self,
        grant: impl FnMut() -> Result<RunAccess, VisibleReadError>,
    ) -> Result<(Vec<i64>, crate::storage::S3RequestMetrics), VisibleReadError> {
        let meter = S3RequestMeter::default();
        let mut values = Vec::new();
        self.with_stream(self.key, &self.token, &meter, grant, |stream| {
            while let Some(batch) = stream.next_batch()? {
                values.extend(
                    long_column(batch.record_batch(), 0)
                        .iter()
                        .map(|key| key.expect("null recorded key")),
                );
            }
            Ok(())
        })?;
        Ok((values, meter.snapshot()))
    }
    fn with_stream(
        &self,
        key: &str,
        token: &ReadCancellation,
        meter: &S3RequestMeter,
        mut grant: impl FnMut() -> Result<RunAccess, VisibleReadError>,
        consume: impl FnOnce(
            &mut crate::published_reader::run::RunStream<'_>,
        ) -> Result<(), VisibleReadError>,
    ) -> Result<(), VisibleReadError> {
        let current = RunEnrollment {
            authority: self.authority,
            ..enrollment(self.generation)
        };
        let (request, record) = assignments(
            self.generation,
            self.authority,
            &self.witness,
            &[("events", &self.fields)],
        );
        let run = RecordedRun {
            request: &request,
            record: &record,
            run_id: "read",
            alias: "events",
        };
        let mut options = RunReadLimits {
            max_outstanding_batches: self.max_outstanding_batches,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: token.clone(),
        }
        .with_integer_pruning(self.hints.clone())
        .with_inventory_cache(&self.cache);
        if let Some(runtime) = &self.runtime {
            options = options.with_io_runtime(runtime);
        }
        if let Some(limits) = self.required {
            options = options.require_data_validators(limits);
        }
        if let Some(validators) = &self.validators {
            options = options.with_data_validators(validators.clone());
        }
        if let Some(pool) = &self.admission {
            options = options.with_admission(pool);
        }
        if let Some(owner) = &self.ranges {
            options = options.with_reader_cache(owner);
        }
        let mut credentials = fixture_credentials();
        credentials.access_key_id = key.into();
        let direct = S3PublishedTable::new(ROOT.into(), &self.origin.endpoint, "us-east-1".into())
            .unwrap()
            .with_catalog_identity(&self.route)
            .with_request_meter(meter.clone());
        let table = PublishedTable::new(
            PublishedTableConfig {
                table_uuid: UUID.into(),
                storage_root: ROOT.into(),
                catalog_prefix: "site".into(),
                signing_region: "us-east-1".into(),
                catalog_endpoint: self.origin.endpoint.clone(),
                storage_endpoint: self.origin.endpoint.clone(),
            },
            "fixture".into(),
        )
        .unwrap()
        .with_request_meter(meter.clone());
        let binding = CatalogRunBinding {
            table: &table,
            namespace: &["ns"],
            table_name: "events",
            installation: current.installation,
            authority: current.authority,
            profile: current.profile,
            binding_id: current.binding_id,
            generation: self.generation,
            reference: current.reference,
        };
        self.origin.point(CATALOG, &format!("{ROOT}/metadata.json"));
        let mut stream = if self.rest {
            binding.open(run, credentials, options, |_| grant())?
        } else {
            direct.open(&current, run, credentials, options, grant, || {
                Ok(format!("{ROOT}/metadata.json"))
            })?
        };
        consume(&mut stream)
    }
    fn check(&self, warm: bool) {
        let (values, calls) = self.read().unwrap();
        assert_eq!(values, [11, 12, 20, 21, 22]);
        for path in [METADATA, LIST, DATA_MANIFEST, DELETE_MANIFEST] {
            let records = calls
                .iter()
                .filter(|req| req.path == path)
                .collect::<Vec<_>>();
            assert_eq!(records.len(), 1, "per-object decision {path}");
            let item = records[0];
            let probe = warm && [DATA_MANIFEST, DELETE_MANIFEST].contains(&path);
            assert_eq!(item.if_match.is_some(), probe, "{path}");
            if probe {
                assert_eq!(item.byte_range, Some((0, Some(0))));
                assert_eq!(item.status, 206);
            }
        }
        assert!(calls.iter().any(|req| req.path.ends_with(DELETE)));
    }
}

#[test]
fn fresh_opens_validate_each_manifest_and_rebuild_deletes_and_coverage() {
    let mut f = Fixture::new(1 << 20);
    let _scope = crate::reuse::scope::implicit();
    f.check(false);
    f.check(true);
    f.fields = vec![17];
    f.hints = vec![IntegerPredicate {
        field_id: 17,
        test: IntegerCondition::Between(100, 103),
    }];
    let (values, calls) = f.read().unwrap();
    assert_eq!(values, [] as [i64; 0]);
    assert!(calls
        .iter()
        .any(|req| req.path == DATA_MANIFEST && req.if_match.is_some()));
    f.hints.clear();
    f.check(true);
    f.rest = true;
    f.check(false);
    f.check(true);
    assert_eq!(f.cache.stats().entries, 2);
    assert_eq!(f.cache.stats().hits, 4);
}

#[test]
fn a_new_generation_route_principal_or_metadata_observation_misses() {
    let mut f = Fixture::new(1 << 20);
    f.check(false);
    f.generation += 1;
    f.check(false);
    f.route[1] = "other";
    f.check(false);
    f.key = "another-key";
    f.check(false);
    let mut bytes = f.origin.object(METADATA).unwrap();
    bytes.push(b' ');
    f.origin.replace(METADATA, bytes);
    f.check(false);
    f.check(true);
    f.route.clear();
    f.check(false);
    f.check(false);
    f.route = vec!["fixture", "other", "analytics", "events"];
    f.check(true);
    f.cache = InventoryCache::new(1 << 20);
    f.check(false);
}

#[test]
fn warm_opens_propagate_refusal_interruption_and_changed_pins() {
    let mut f = Fixture::new(1 << 20);
    f.check(false);
    let mark = f.origin.mark();
    assert!(f.read_guarded(|| Ok(RunAccess::Governed)).is_err());
    f.token.cancel();
    assert!(f.read().is_err());
    assert_eq!(f.origin.mark(), mark);
    f.token = ReadCancellation::default();
    f.origin.script(DELETE_MANIFEST, Answer::Status(403));
    assert!(f.read().is_err());
    assert_eq!(f.origin.since(mark).last().unwrap().status, 403);
    assert_eq!(f.cache.stats().entries, 0);
    f.check(false);
    let mut body = f.origin.object(DATA_MANIFEST).unwrap();
    let original = body.clone();
    body[4] ^= 1;
    f.origin.replace(DATA_MANIFEST, body);
    assert!(f.read().is_err());
    assert_eq!(f.origin.since(mark).last().unwrap().status, 412);
    f.origin.replace(DATA_MANIFEST, original);
    f.check(false);
    let mut list = f.origin.object(LIST).unwrap();
    list[0] ^= 1;
    f.origin.replace(LIST, list);
    assert!(f.read().is_err());
    assert_eq!(f.origin.since(mark).last().unwrap().path, LIST);
}

#[test]
fn invalid_probe_and_incomplete_fill_never_admit() {
    let f = Fixture::new(1 << 20);
    for tag in [None, Some("W/\"weak\""), Some("\"unknown\"")] {
        f.origin.script(DELETE_MANIFEST, Answer::Tag(tag));
        f.check(false);
        assert_eq!(f.cache.stats().entries, 0);
    }
    for reply in [
        Answer::Status(404),
        Answer::FullBody,
        Answer::Tag(None),
        Answer::Partial("bytes 0-0/1", vec![b'O']),
        Answer::Status(304),
    ] {
        f.check(false);
        f.origin.script(DELETE_MANIFEST, reply);
        assert!(f.read().is_err());
        assert_eq!(f.cache.stats().entries, 0);
    }
    for limit in [0, 1, 128] {
        let bypass = Fixture::new(limit);
        bypass.check(false);
        bypass.check(false);
        assert_eq!(bypass.cache.stats().bytes, 0);
    }
}

// The callback can inspect its owner: no lock may span a grant check.
// A revoked open must not populate the shared index after walking children.
#[test]
fn revoke_after_planning_or_during_delivery_and_cancel_before_admission() {
    let f = Fixture::new(1 << 20);
    let mark = f.origin.mark();
    let denied = f.read_guarded(|| {
        assert_eq!(f.cache.stats().entries, 0);
        if f.origin
            .since(mark)
            .iter()
            .any(|r| r.path == DELETE_MANIFEST)
        {
            return Err(VisibleReadError::PermissionDenied("revoked".into()));
        }
        Ok(RunAccess::Direct {
            generation: f.generation,
        })
    });
    assert!(matches!(denied, Err(VisibleReadError::PermissionDenied(_))));
    assert_eq!(f.cache.stats().entries, 0);
    f.check(false);
    let mark = f.origin.mark();
    let denied = f.read_guarded(|| {
        assert_eq!(f.cache.stats().entries, 1);
        if f.origin.since(mark).iter().any(|r| r.path == FIRST_PATH) {
            return Err(VisibleReadError::PermissionDenied("revoked".into()));
        }
        Ok(RunAccess::Direct {
            generation: f.generation,
        })
    });
    assert!(matches!(denied, Err(VisibleReadError::PermissionDenied(_))));
    f.check(true);
    let other = Fixture::new(1 << 20);
    assert!(other
        .read_guarded(|| {
            if other
                .origin
                .since(0)
                .iter()
                .any(|r| r.path == DATA_MANIFEST)
            {
                other.token.cancel();
            }
            Ok(RunAccess::Direct {
                generation: other.generation,
            })
        })
        .is_err());
    assert_eq!(other.cache.stats().entries, 0);
}

#[test]
fn exact_capacity_reclaims_evictions_and_invalidations_in_lru_order() {
    let mut f = Fixture::new(1 << 20);
    f.check(false);
    let charge = f.cache.stats().bytes;
    assert!(charge > 0);
    f.cache = InventoryCache::new(charge - 1);
    f.check(false);
    assert_eq!(f.cache.stats().entries, 0);
    f.cache = InventoryCache::new(2 * charge);
    for (generation, warm) in [
        (1, false),
        (2, false),
        (1, true),
        (3, false),
        (1, true),
        (2, false),
    ] {
        f.generation = generation;
        f.check(warm);
    }
    let stats = f.cache.stats();
    assert_eq!(
        (stats.evictions, stats.entries, stats.bytes),
        (2, 2, 2 * charge)
    );
    f.origin.script(DATA_MANIFEST, Answer::Status(404));
    assert!(f.read().is_err());
    assert_eq!(f.cache.stats().bytes, charge);
    f.generation = 4;
    f.check(false);
    assert_eq!(f.cache.stats().bytes, 2 * charge);
    assert_eq!(f.cache.stats().evictions, 2);
}

#[test]
fn delete_rows_and_the_schema_are_fresh_on_every_replay() {
    let f = Fixture::new(1 << 20);
    f.check(false);
    let delete = parquet(vec![(
        "older_label",
        Some(11),
        Arc::new(StringArray::from(vec!["spare"])),
    )]);
    f.origin
        .replace(&format!("/warehouse/ns/events/{DELETE}"), delete);
    let (rows, _) = f.read().unwrap();
    assert_eq!(rows, [10, 11, 12, 20, 21, 22]);
    assert_eq!(f.cache.stats().hits, 1);
    let metadata = f.origin.object(METADATA).unwrap();
    let mut parsed: serde_json::Value = serde_json::from_slice(&metadata).unwrap();
    parsed["snapshots"][0]["schema-id"] = json!(8);
    f.origin
        .replace(METADATA, serde_json::to_vec(&parsed).unwrap());
    let mark = f.origin.mark();
    assert!(f.read().is_err());
    assert_eq!(f.origin.since(mark).last().unwrap().path, METADATA);
    f.origin.replace(METADATA, metadata);
    f.origin.script(DATA_MANIFEST, Answer::Status(403));
    assert!(f.read().is_err());
    assert_eq!(f.cache.stats().entries, 0);
}

#[test]
fn empty_inventory_checks_the_assigned_list_every_time() {
    let mut f = Fixture::new(1 << 20);
    let empty = build_manifest_list_bytes(&[]).unwrap();
    f.witness = hex_digest(sha256(&empty));
    f.origin.replace(LIST, empty);
    for _ in 0..2 {
        let (values, calls) = f.read().unwrap();
        assert_eq!(values, [] as [i64; 0]);
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].path, METADATA);
        assert_eq!(calls[1].path, LIST);
    }
    assert_eq!(f.cache.stats().hits, 1);
    f.origin.script(LIST, Answer::Status(403));
    assert!(f.read().is_err());
}

#[test]
fn wide_manifest_probe_is_conditional_and_checks_the_exact_prefix() {
    let mut f = Fixture::new(1 << 20);
    f.cache = InventoryCache::new_with_probe(1 << 20, crate::ValidationProbe::Prefix2KiB);
    f.check(false);
    let (_, calls) = f.read().unwrap();
    let mut widened = 0;
    for path in [DATA_MANIFEST, DELETE_MANIFEST] {
        let object = f.origin.object(path).unwrap();
        let probe = calls.iter().find(|r| r.path == path).unwrap();
        let end = if object.len() > 2048 {
            widened += 1;
            2047
        } else {
            0
        };
        assert_eq!(probe.byte_range, Some((0, Some(end))));
        assert_eq!(probe.if_match.as_deref(), probe.e_tag.as_deref());
    }
    assert!(widened > 0);
    // Keep the real lengths, tag and response span. A modified last byte
    // must fail validation even when every header matches.
    f.origin.script(DATA_MANIFEST, Answer::DamagedRange);
    assert!(f.read().is_err());
    assert_eq!(f.cache.stats().entries, 0);
}

#[test]
fn parallel_warm_children_still_require_every_object() {
    let mut f = Fixture::new(1 << 20);
    f.cache = f
        .cache
        .with_validation_concurrency(NonZeroUsize::new(4).unwrap());
    f.check(false);
    f.check(true);
    let mark = f.origin.mark();
    f.origin.script(DELETE_MANIFEST, Answer::Status(403));
    assert!(f.read().is_err());
    assert!(f
        .origin
        .since(mark)
        .iter()
        .all(|r| !r.path.ends_with(".parquet")));
    assert_eq!(f.cache.stats().invalidations, 1);
    f.check(false);
}

#[test]
fn simultaneous_arms_have_independent_grants_and_request_meters() {
    let mut f = Fixture::new(1 << 20);
    f.cache = f
        .cache
        .with_validation_concurrency(NonZeroUsize::new(2).unwrap());
    f.check(false);
    let start = f.origin.mark();
    let barrier = std::sync::Barrier::new(4);
    let arms = std::thread::scope(|s| {
        (0..4)
            .map(|i| {
                let table = &f;
                let gate = &barrier;
                s.spawn(move || {
                    gate.wait();
                    table.open_and_count(|| {
                        if i == 0 {
                            Ok(RunAccess::Governed)
                        } else {
                            Ok(RunAccess::Direct { generation: 1 })
                        }
                    })
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|task| task.join().unwrap())
            .collect::<Vec<_>>()
    });
    let mut calls = 0;
    let mut expected = None;
    for (i, outcome) in arms.into_iter().enumerate() {
        if i == 0 {
            assert!(matches!(outcome, Err(VisibleReadError::Unsupported(_))));
            continue;
        }
        let (rows, meter) = outcome.unwrap();
        assert_eq!(rows, [11, 12, 20, 21, 22]);
        assert_eq!(*expected.get_or_insert(meter), meter);
        calls += meter.whole_get.attempts() + meter.range_get.attempts() + meter.head.attempts();
    }
    let observed = f.origin.since(start);
    assert_eq!(calls, observed.len() as u64);
    for path in [LIST, DATA_MANIFEST, DELETE_MANIFEST] {
        assert_eq!(observed.iter().filter(|r| r.path == path).count(), 3);
    }
    assert_eq!(f.cache.stats().hits, 3);
}

#[test]
fn a_truncated_but_decodable_manifest_is_never_an_empty_scan() {
    for capacity in [0, 1 << 20] {
        let f = Fixture::new(capacity);
        let bytes = f.origin.object(DATA_MANIFEST).unwrap();
        // Avro's sync marker terminates the header and is repeated at EOF.
        // A header alone decodes to a legitimate empty collection.
        let sync = &bytes[bytes.len() - 16..];
        let end = bytes.windows(16).position(|p| p == sync).unwrap() + 16;
        assert!(end < bytes.len());
        assert_eq!(
            crate::manifest::parse_manifest(&bytes[..end])
                .unwrap()
                .len(),
            0
        );
        for answer in [
            Answer::PartialWhole(end),
            Answer::PartialWhole(bytes.len()),
            Answer::Body(bytes[..end].to_owned()),
        ] {
            f.origin.script(DATA_MANIFEST, answer);
            assert!(
                f.read().is_err(),
                "partial child accepted with capacity {capacity}"
            );
            assert_eq!(f.cache.stats().entries, 0);
        }
        f.check(false);
    }
}

#[test]
fn recorded_manifests_match_the_authenticated_length_before_decoding() {
    for length in [-1, 0, 1, i64::MAX] {
        let mut f = Fixture::new(1 << 20);
        let mut list =
            crate::manifest::parse_manifest_list(&f.origin.object(LIST).unwrap()).unwrap();
        list[0].manifest_length = length;
        let body = build_manifest_list_bytes(&list).unwrap();
        f.witness = hex_digest(sha256(&body));
        f.origin.replace(LIST, body);
        assert!(f.read().is_err(), "accepted manifest_length {length}");
        assert_eq!(f.cache.stats().entries, 0);
    }
}

#[test]
fn pre_body_service_errors_can_retry_the_same_one_byte_request() {
    let f = Fixture::new(1 << 20);
    f.check(false);
    f.origin.script(DATA_MANIFEST, Answer::Status(503));
    let (values, calls) = f.read().unwrap();
    assert_eq!(values, [11, 12, 20, 21, 22]);
    let requests = calls
        .iter()
        .filter(|request| request.path == DATA_MANIFEST)
        .collect::<Vec<_>>();
    assert_eq!(requests.len(), 2);
    assert_eq!((requests[0].status, requests[1].status), (503, 206));
    assert!(requests[0].if_match.is_some());
    assert_eq!(requests[0].if_match, requests[1].if_match);
    assert!(requests.iter().all(|r| r.byte_range == Some((0, Some(0)))));
    assert_eq!(f.cache.stats().hits, 1);
}

#[test]
fn duplicate_manifest_headers_never_admit_or_revalidate() {
    let f = Fixture::new(1 << 20);
    for (warm, header, value) in [
        (false, "ETag", "\"changed\""),
        (true, "ETag", "\"changed\""),
        (true, "Content-Range", "bytes 0-0/123456"),
    ] {
        if warm {
            f.check(false);
        }
        let mark = f.origin.mark();
        f.origin
            .script(DATA_MANIFEST, Answer::Additional(header, value));
        assert!(f.read().is_err(), "warm={warm} header={header}");
        assert_eq!(f.cache.stats().entries, 0);
        assert_eq!(f.cache.stats().hits, 0);
        assert!(f
            .origin
            .since(mark)
            .iter()
            .all(|r| !r.path.ends_with(".parquet")));
    }
    f.check(false);
    f.check(true);
}

#[test]
fn same_pin_and_credentials_do_not_bridge_authorities() {
    let mut f = Fixture::new(1 << 20);
    f.check(false);
    f.authority = "another-authority";
    f.check(false);
    f.check(true);
    f.authority = "trial";
    f.check(true);
    assert_eq!(f.cache.stats().entries, 2);
    assert_eq!(f.cache.stats().hits, 2);
}

#[test]
fn self_join_shares_the_unfiltered_inventory_but_neither_residuals_nor_meters() {
    let f = Fixture::new(1 << 20);
    let (request, record) = assignments(
        1,
        "trial",
        &f.witness,
        &[("a", &[17, 7]), ("b", &[7, 17, 11])],
    );
    let scan = |alias: &str, bounds: (i64, i64), warm: bool, cache: Option<&InventoryCache>| {
        let meter = S3RequestMeter::default();
        let table = S3PublishedTable::new(ROOT.into(), &f.origin.endpoint, "us-east-1".into())
            .unwrap()
            .with_catalog_identity(&ROUTE)
            .with_request_meter(meter.clone());
        let mut options = RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: ReadCancellation::default(),
        }
        .with_integer_pruning(vec![IntegerPredicate {
            field_id: 17,
            test: IntegerCondition::Between(bounds.0, bounds.1),
        }]);
        if let Some(cache) = cache {
            options = options.with_inventory_cache(cache);
        }
        let start = f.origin.mark();
        let mut grants = 0;
        let mut stream = table
            .open(
                &enrollment(1),
                RecordedRun {
                    request: &request,
                    record: &record,
                    run_id: "read",
                    alias,
                },
                fixture_credentials(),
                options,
                || {
                    grants += 1;
                    Ok(RunAccess::Direct { generation: 1 })
                },
                || Ok(format!("{ROOT}/metadata.json")),
            )
            .unwrap();
        let mut rows = Vec::new();
        let prefix_col = usize::from(alias == "b");
        while let Some(batch) = stream.next_batch().unwrap() {
            let batch = batch.record_batch();
            assert_eq!(batch.num_columns(), 2 + prefix_col);
            let prefix = long_column(batch, prefix_col);
            let score = long_column(batch, 1 - prefix_col);
            for i in 0..batch.num_rows() {
                let key = prefix.value(i);
                // Host rechecks the full residual after reader pruning.
                if (bounds.0..=bounds.1).contains(&key) && (alias != "a" || key != 20) {
                    rows.push((key, score.value(i)));
                }
            }
        }
        drop(stream);
        assert!(grants > 0);
        let calls = f.origin.since(start);
        let count = meter.snapshot();
        assert_eq!(
            count.whole_get.attempts() + count.range_get.attempts() + count.head.attempts(),
            calls.len() as u64
        );
        for path in [DATA_MANIFEST, DELETE_MANIFEST] {
            let req = calls.iter().find(|r| r.path == path).unwrap();
            assert_eq!(req.if_match.is_some(), warm);
        }
        rows
    };
    let join = |cache: Option<&InventoryCache>, first_warm| {
        let left = scan("a", (10, 21), first_warm, cache);
        let right = scan("b", (20, 22), cache.is_some(), cache);
        let mut pairs = Vec::new();
        for (a, score) in left {
            for &(b, other) in &right {
                if score == other {
                    pairs.push((a, b));
                }
            }
        }
        pairs.sort_unstable();
        pairs
    };
    let expected = join(None, false);
    assert_eq!(
        expected,
        [(11, 21), (11, 22), (12, 21), (12, 22), (21, 21), (21, 22)]
    );
    assert_eq!(join(Some(&f.cache), false), expected);
    assert_eq!(join(Some(&f.cache), true), expected);
    assert_eq!(f.cache.stats().fills, 1);
    assert_eq!(f.cache.stats().hits, 3);
}

#[test]
fn signed_or_overflowing_probe_spans_never_validate() {
    for probe in [
        crate::ValidationProbe::OneByte,
        crate::ValidationProbe::Prefix2KiB,
    ] {
        let mut f = Fixture::new(1 << 20);
        f.cache = InventoryCache::new_with_probe(1 << 20, probe);
        for response in [
            Answer::SignedRange,
            Answer::Partial("bytes 0-18446744073709551615/1", vec![b'O']),
        ] {
            f.check(false);
            f.origin.script(DATA_MANIFEST, response);
            assert!(f.read().is_err(), "{probe:?}");
            assert_eq!(f.cache.stats().entries, 0);
            assert_eq!(f.cache.stats().hits, 0);
        }
        f.check(false);
        let (rows, calls) = f.read().unwrap();
        assert_eq!(rows, [11, 12, 20, 21, 22]);
        assert_eq!(f.cache.stats().hits, 1);
        let call = calls.iter().find(|r| r.path == DATA_MANIFEST).unwrap();
        let end = match probe {
            crate::ValidationProbe::OneByte => 0,
            crate::ValidationProbe::Prefix2KiB => 2047,
        };
        assert_eq!(call.byte_range, Some((0, Some(end))));
    }
}

#[path = "data_pin.rs"]
mod data_pin;

#[test]
fn inventory_charges_verified_paths_and_follows_a_new_list_witness() {
    const MOVED: &str = "/warehouse/ns/events/moved/data.avro";
    let mut f = Fixture::new(1 << 20);
    f.check(false);
    let charge = f.cache.stats().bytes;
    let mut list = crate::manifest::parse_manifest_list(&f.origin.object(LIST).unwrap()).unwrap();
    list[0].manifest_path = format!("s3:/{MOVED}");
    let bytes = build_manifest_list_bytes(&list).unwrap();
    f.origin
        .replace(MOVED, f.origin.object(DATA_MANIFEST).unwrap());
    f.origin.remove(DATA_MANIFEST);
    f.origin.replace(LIST, bytes.clone());

    // A changed list with the old witness must stop before opening any child.
    let mark = f.origin.mark();
    assert!(f.read().is_err());
    assert_eq!(f.origin.since(mark).last().unwrap().path, LIST);
    f.witness = hex_digest(sha256(&bytes));
    for warm in [false, true] {
        let (values, calls) = f.read().unwrap();
        assert_eq!(values, [11, 12, 20, 21, 22]);
        assert!(!calls.iter().any(|r| r.path == DATA_MANIFEST));
        for path in [MOVED, DELETE_MANIFEST] {
            let mut matching = calls.iter().filter(|r| r.path == path);
            assert_eq!(matching.next().unwrap().if_match.is_some(), warm);
            assert!(matching.next().is_none());
        }
    }
    let extra = (MOVED.len() - DATA_MANIFEST.len()) as u64;
    assert_eq!(f.cache.stats().bytes, charge * 2 + extra);
    f.cache = InventoryCache::new(charge + extra - 1);
    f.read().unwrap();
    assert_eq!(f.cache.stats().entries, 0);
}

#[test]
fn only_verified_inventory_hits_skip_list_decoding() {
    use crate::manifest::LIST_DECODES;

    let mut f = Fixture::new(1 << 20);
    for rest in [false, true] {
        f.rest = rest;
        let before = LIST_DECODES.get();
        f.check(false);
        assert_eq!(LIST_DECODES.get(), before + 1);
        f.check(true);
        assert_eq!(LIST_DECODES.get(), before + 1);
    }
    f.cache = InventoryCache::new(0);
    let before = LIST_DECODES.get();
    f.check(false);
    f.check(false);
    assert_eq!(LIST_DECODES.get(), before + 2);
}
mod cold;
