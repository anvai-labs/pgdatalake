//! The provider sees every new admission, including a warm one.
use super::*;
use crate::catalog::digest::{hex_digest, sha256};
use crate::catalog::run_input::{RunRecord, RunRequest};
use crate::published_reader::catalog_run::CatalogRunBinding;
use crate::published_reader::run::{
    RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions,
};
use crate::published_reader::s3_run::S3PublishedTable;
use crate::reuse::test_origin::{Answer, Origin};
use crate::ReaderCache;

mod finite_tiles;
mod inventory;
mod late_runs;
pub(super) mod portable;
mod scan_inventory;

fn assignment(generation: i64, witness: &str, fields: &[i64]) -> (RunRequest, RunRecord) {
    assignments(generation, "trial", witness, &[("events", fields)])
}

/// A single immutable assignment may refer to one pin through several aliases.
fn assignments(
    generation: i64,
    authority: &str,
    witness: &str,
    aliases: &[(&str, &[i64])],
) -> (RunRequest, RunRecord) {
    let mut inputs = serde_json::Map::new();
    for (alias, fields) in aliases {
        let target = json!({"resolved_by":"catalog","authority":authority,"profile":"direct-s3","binding_id":"events",
            "generation":generation,"table_uuid":UUID,"ref":"main","field_ids":fields,"snapshot_id":PIN.to_string()});
        assert!(inputs.insert(alias.to_string(), target).is_none());
    }
    let selection = json!({"kind":"exact"});
    let request = RunRequest::decode(
        &serde_json::to_vec(&json!({
            "version":1,"selection":selection,"inputs":inputs
        }))
        .unwrap(),
    )
    .unwrap();
    for target in inputs.values_mut() {
        target["schema_id"] = json!(0);
        target["metadata_identity"] = json!({"kind":"manifest_list_sha256","value":witness});
    }
    let record = RunRecord::decode(&serde_json::to_vec(&json!({
        "version":1,"installation":"trial","run_id":"read","intent_sha256":request.intent_sha256(),
        "selection":selection,"inputs":inputs
    })).unwrap()).unwrap();
    (request, record)
}
fn enrollment(generation: i64) -> RunEnrollment<'static> {
    RunEnrollment {
        installation: "trial",
        authority: "trial",
        profile: "direct-s3",
        binding_id: "events",
        generation,
        reference: "main",
        table_uuid: UUID.parse().unwrap(),
    }
}

const FIRST_PATH: &str = "/warehouse/ns/events/east/events.parquet";
const SECOND_PATH: &str = "/warehouse/ns/events/west/events.parquet";
const ROUTE: [&str; 4] = ["fixture", "sales", "analytics", "events"];

/// Same table, basename, encoding, byte lengths and range offsets. Only
/// the directory and values distinguish the two data objects.
fn sibling_objects() -> BTreeMap<&'static str, Vec<u8>> {
    let mut objects = fixture_objects(Some(7));
    let mut entries = crate::manifest::parse_manifest(&objects["data.avro"]).unwrap();
    for (entry, (path, base)) in entries
        .iter_mut()
        .zip([(FIRST_PATH, 10), (SECOND_PATH, 20)])
    {
        let bytes = parquet(vec![
            (
                "prefix",
                Some(17),
                Arc::new(Int64Array::from(vec![base, base + 1, base + 2])),
            ),
            (
                "label",
                Some(11),
                Arc::new(StringArray::from(vec!["erase", "keep", "keep"])),
            ),
            (
                "score",
                Some(7),
                Arc::new(Int64Array::from(vec![99, 20, 20])),
            ),
        ]);
        let key = path.strip_prefix("/warehouse/ns/events/").unwrap();
        entry.data_file.file_path = format!("{ROOT}/{key}");
        entry.data_file.file_size_in_bytes = i64::try_from(bytes.len()).unwrap();
        objects.insert(key, bytes);
    }
    objects.remove(FIRST);
    objects.remove(LATER);
    let mut list = crate::manifest::parse_manifest_list(&objects["list.avro"]).unwrap();
    let body = build_manifest_bytes_entries(&entries).unwrap();
    list[0].manifest_length = i64::try_from(body.len()).unwrap();
    objects.insert("data.avro", body);
    objects.insert("list.avro", build_manifest_list_bytes(&list).unwrap());
    objects
}

/// The origin, pin and admission that every recorded open of one test
/// shares.
struct RecordedScans<'a> {
    origin: &'a Origin,
    metadata: &'a str,
    witness: &'a str,
    admission: &'a crate::published_reader::ReaderAdmission,
}

impl RecordedScans<'_> {
    /// The table as the catalog publishes it under `route`, and as a direct
    /// reader names it, with the route as its resolver identity unless the
    /// provider is empty.
    fn published_tables(&self, route: [&str; 4]) -> (PublishedTable, S3PublishedTable) {
        let Self {
            origin, metadata, ..
        } = *self;
        let [provider, catalog, database, name] = route;
        origin.point(
            &format!("/v1/{catalog}/namespaces/{database}/tables/{name}"),
            metadata,
        );
        let table = PublishedTable::new(
            PublishedTableConfig {
                table_uuid: UUID.into(),
                storage_root: ROOT.into(),
                catalog_prefix: catalog.into(),
                signing_region: "us-east-1".into(),
                catalog_endpoint: origin.endpoint.clone(),
                storage_endpoint: origin.endpoint.clone(),
            },
            provider.into(),
        )
        .unwrap();
        let direct =
            S3PublishedTable::new(ROOT.into(), &origin.endpoint, "us-east-1".into()).unwrap();
        let direct = if provider.is_empty() {
            direct
        } else {
            direct.with_catalog_identity(&route)
        };
        (table, direct)
    }

    /// Opens the recorded run through the catalog (`rest`) or directly,
    /// under `route`, reads it to its end while a second open is refused
    /// for the stream limit, and returns its requests for the two data
    /// files.
    fn scan_route(
        &self,
        rest: bool,
        generation: i64,
        owner: Option<&ReaderCache>,
        route: [&str; 4],
    ) -> Result<Vec<crate::reuse::test_origin::Served>, VisibleReadError> {
        let Self {
            origin,
            metadata,
            witness,
            admission,
        } = *self;
        let [_, _, database, name] = route;
        let (table, direct) = self.published_tables(route);
        let (request, record) = assignment(generation, witness, &[17, 11]);
        let run = RecordedRun {
            request: &request,
            record: &record,
            run_id: "read",
            alias: "events",
        };
        let enrollment = enrollment(generation);
        let binding = CatalogRunBinding {
            table: &table,
            namespace: &[database],
            table_name: name,
            installation: enrollment.installation,
            authority: enrollment.authority,
            profile: enrollment.profile,
            binding_id: enrollment.binding_id,
            generation,
            reference: enrollment.reference,
        };
        let mut options = RunReadOptions::from(RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: ReadCancellation::default(),
        });
        options = options.with_admission(admission);
        if let Some(owner) = owner {
            options = options.with_reader_cache(owner);
        }
        let grant = || Ok(RunAccess::Direct { generation });
        let mark = origin.mark();
        let mut stream = if rest {
            binding.open(run, fixture_credentials(), options, |_| grant())?
        } else {
            direct.open(
                &enrollment,
                run,
                fixture_credentials(),
                options,
                grant,
                || Ok(metadata.to_string()),
            )?
        };
        assert_eq!(admission.active_streams(), 1);
        let busy = origin.mark();
        let alternate = RunReadOptions::from(RunReadLimits {
            max_outstanding_batches: 1,
            max_retained_bytes: BYTE_BUDGET,
            cancellation: ReadCancellation::default(),
        })
        .with_admission(admission);
        assert!(matches!(
            binding.open(run, fixture_credentials(), alternate, |_| grant()),
            Err(VisibleReadError::Unavailable(detail)) if detail.contains("stream limit")
        ));
        assert_eq!(origin.mark(), busy);
        let mut rows = vec![];
        while let Some(batch) = stream.next_batch()? {
            rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
        }
        // A terminal stream can stay in scope without holding the only slot.
        assert_eq!(admission.active_streams(), 0);
        assert!(stream.next_batch()?.is_none());
        assert_eq!(rows, [11, 12, 20, 21, 22]);
        let requests = origin.since(mark);
        assert!(requests
            .iter()
            .any(|r| r.path.ends_with(DELETE) && r.if_match.is_none()));
        assert!(requests.iter().any(|r| r.path.ends_with("metadata.json")
            && r.method == Method::Get
            && r.if_match.is_none()));
        Ok::<_, VisibleReadError>(
            requests
                .into_iter()
                .filter(|r| r.path == FIRST_PATH || r.path == SECOND_PATH)
                .collect::<Vec<_>>(),
        )
    }

    /// A second open of a route probes each data file and fetches less,
    /// while a sibling route, another generation, another cache and no
    /// cache each read as a first open does.
    fn assert_only_the_same_route_and_grant_reuse_data(&self, rest: bool, cache: &ReaderCache) {
        let origin = self.origin;
        let scan_route = |rest, generation, owner: Option<&ReaderCache>, route| {
            self.scan_route(rest, generation, owner, route)
        };
        let scan = |rest, generation, owner: Option<&ReaderCache>| {
            scan_route(rest, generation, owner, ROUTE)
        };
        let cold = scan(rest, 1, Some(cache)).unwrap();
        assert!(cold[0].if_match.is_none());
        let ranges = |path| {
            cold.iter()
                .filter(|r| r.path == path)
                .map(|r| r.byte_range)
                .collect::<Vec<_>>()
        };
        assert_eq!(ranges(FIRST_PATH), ranges(SECOND_PATH));
        assert_ne!(origin.object(FIRST_PATH), origin.object(SECOND_PATH));
        // Rotate one route component at a time, holding the request,
        // pin, S3 user, object keys and content constant. Each sibling
        // populates its own entry and leaves the first route warm.
        for index in 0..ROUTE.len() {
            let mut other = ROUTE;
            other[index] = "archive";
            let sibling = scan_route(rest, 1, Some(cache), other).unwrap();
            assert_eq!(sibling, cold, "shared component {index}, REST={rest}");
            assert_eq!(scan(rest, 1, Some(cache)).unwrap().len(), 2);
            assert_eq!(scan_route(rest, 1, Some(cache), other).unwrap().len(), 2);
        }
        let warm = scan(rest, 1, Some(cache)).unwrap();
        assert_eq!(warm.len(), 2, "one probe per data file");
        for probe in &warm {
            assert_eq!(probe.byte_range, Some((0, Some(0))));
            assert_eq!(probe.status, 206);
            assert!(probe.if_match.is_some());
            let source = cold.iter().find(|r| r.path == probe.path).unwrap();
            assert_eq!(probe.if_match, source.e_tag);
        }
        let bytes = |requests: &[crate::reuse::test_origin::Served]| {
            requests
                .iter()
                .map(|r| {
                    let (start, Some(end)) = r.byte_range.unwrap() else {
                        panic!("expected bounded data GET")
                    };
                    end - start + 1
                })
                .sum::<u64>()
        };
        assert!(bytes(&cold) > bytes(&warm));
        println!(
            "REST={rest}, cold={} bytes, warm={} bytes",
            bytes(&cold),
            bytes(&warm)
        );
        for other in [
            scan(rest, 1, None),
            scan(rest, 2, Some(cache)),
            scan(rest, 1, Some(&ReaderCache::new(1 << 20, 0))),
        ] {
            assert!(other.unwrap()[0].if_match.is_none());
        }
    }
}

#[test]
fn embedded_cache_rechecks_each_recorded_open_and_reuses_only_data() {
    // A surrounding statement must never lend one open another's grant.
    let _scope = crate::reuse::scope::implicit();
    let objects = sibling_objects();
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let metadata = format!("{ROOT}/metadata.json");
    let origin = Origin::start(
        objects
            .into_iter()
            .map(|(name, data)| (format!("/warehouse/ns/events/{name}"), data))
            .collect(),
        &metadata,
    );
    let cache = ReaderCache::new(1 << 20, 0);
    let admission = crate::published_reader::ReaderAdmission::new(1, 1, BYTE_BUDGET);
    let scans = RecordedScans {
        origin: &origin,
        metadata: &metadata,
        witness: &witness,
        admission: &admission,
    };
    let scan_route = |rest, generation: i64, owner: Option<&ReaderCache>, route: [&str; 4]| {
        scans.scan_route(rest, generation, owner, route)
    };
    let scan =
        |rest, generation, owner: Option<&ReaderCache>| scan_route(rest, generation, owner, ROUTE);
    for rest in [true, false] {
        scans.assert_only_the_same_route_and_grant_reuse_data(rest, &cache);
    }
    // Without an explicit resolver identity the native host may read,
    // but cannot offer entries to a different resolver on a later open.
    for _ in 0..2 {
        let unqualified =
            scan_route(false, 1, Some(&cache), ["", "sales", "analytics", "events"]).unwrap();
        assert!(unqualified[0].if_match.is_none());
    }
    // One transport failure cannot disable other files or other opens on a
    // long-lived host. The affected file must be reloaded and may recover.
    origin.script(FIRST_PATH, Answer::Status(400));
    assert!(scan(false, 1, Some(&cache)).is_err());
    let retry = scan(false, 1, Some(&cache)).unwrap();
    assert!(retry[0].if_match.is_none());
    assert_eq!(retry.iter().filter(|r| r.path == SECOND_PATH).count(), 1);
    assert_eq!(scan(false, 1, Some(&cache)).unwrap().len(), 2);
    origin.script(FIRST_PATH, Answer::Status(403));
    assert!(scan(false, 1, Some(&cache)).is_err());
    assert_eq!(origin.since(0).last().unwrap().status, 403);
    let unchanged_route = ["fixture", "sales", "analytics", "archive"];
    assert_eq!(
        scan_route(false, 1, Some(&cache), unchanged_route)
            .unwrap()
            .len(),
        2
    );
    let mut bytes = origin.object(FIRST_PATH).unwrap();
    bytes[0] ^= 1;
    origin.replace(FIRST_PATH, bytes);
    assert!(scan(true, 1, Some(&cache)).is_err());
    assert_eq!(origin.since(0).last().unwrap().status, 412);
}
