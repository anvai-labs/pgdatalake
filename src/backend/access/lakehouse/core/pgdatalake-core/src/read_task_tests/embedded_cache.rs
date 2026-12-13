//! The provider sees every new admission, including a warm one.
use super::*;
use crate::catalog::publication::{hex_digest, sha256};
use crate::catalog::run_input::{RunRecord, RunRequest};
use crate::published_reader::catalog_run::CatalogRunBinding;
use crate::published_reader::run::{
    RecordedRun, RunAccess, RunEnrollment, RunReadLimits, RunReadOptions,
};
use crate::published_reader::s3_run::S3PublishedTable;
use crate::reuse::test_origin::{Answer, Origin};
use crate::ReaderCache;

const FIRST_PATH: &str = "/warehouse/ns/events/first.parquet";

#[test]
fn embedded_cache_rechecks_each_recorded_open_and_reuses_only_data() {
    // A surrounding statement must never lend one open another's grant.
    let _scope = crate::reuse::scope::implicit();
    let objects = fixture_objects(Some(7));
    let witness = hex_digest(sha256(&objects["list.avro"]));
    let metadata = format!("{ROOT}/metadata.json");
    let origin = Origin::start(
        objects
            .into_iter()
            .map(|(name, data)| (format!("/warehouse/ns/events/{name}"), data))
            .collect(),
        &metadata,
    );
    let table = PublishedTable::new(
        PublishedTableConfig {
            table_uuid: UUID.into(),
            storage_root: ROOT.into(),
            catalog_prefix: String::new(),
            signing_region: "us-east-1".into(),
            catalog_endpoint: origin.endpoint.clone(),
            storage_endpoint: origin.endpoint.clone(),
        },
        "fixture".into(),
    )
    .unwrap();
    let direct = S3PublishedTable::new(ROOT.into(), &origin.endpoint, "us-east-1".into()).unwrap();
    let cache = ReaderCache::new(1 << 20, 0);
    let scan = |rest, generation: i64, owner: Option<&ReaderCache>| {
        let mut target = json!({"resolved_by":"catalog","authority":"trial","profile":"direct-s3","binding_id":"events",
            "generation":generation,"table_uuid":UUID,"ref":"main","field_ids":[17],"snapshot_id":PIN.to_string()});
        let selection = json!({"kind":"exact"});
        let request = RunRequest::decode(
            &serde_json::to_vec(&json!({
                "version":1,"selection":selection,"inputs":{"events":target}
            }))
            .unwrap(),
        )
        .unwrap();
        target["schema_id"] = json!(0);
        target["metadata_identity"] = json!({"kind":"manifest_list_sha256","value":witness});
        let record = RunRecord::decode(&serde_json::to_vec(&json!({
            "version":1,"installation":"trial","run_id":"read","intent_sha256":request.intent_sha256(),
            "selection":selection,"inputs":{"events":target}
        })).unwrap()).unwrap();
        let run = RecordedRun {
            request: &request,
            record: &record,
            run_id: "read",
            alias: "events",
        };
        let enrollment = RunEnrollment {
            installation: "trial",
            authority: "trial",
            profile: "direct-s3",
            binding_id: "events",
            generation,
            reference: "main",
            table_uuid: UUID.parse().unwrap(),
        };
        let binding = CatalogRunBinding {
            table: &table,
            namespace: &["analytics"],
            table_name: "events",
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
                || Ok(metadata.clone()),
            )?
        };
        let mut rows = vec![];
        while let Some(batch) = stream.next_batch()? {
            rows.extend(long_column(batch.record_batch(), 0).into_iter().flatten());
        }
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
                .filter(|r| r.path == FIRST_PATH || r.path.ends_with(LATER))
                .collect::<Vec<_>>(),
        )
    };
    for rest in [true, false] {
        let cold = scan(rest, 1, Some(&cache)).unwrap();
        assert!(cold[0].if_match.is_none());
        let warm = scan(rest, 1, Some(&cache)).unwrap();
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
            scan(rest, 2, Some(&cache)),
            scan(rest, 1, Some(&ReaderCache::new(1 << 20, 0))),
        ] {
            assert!(other.unwrap()[0].if_match.is_none());
        }
    }
    // One transport failure cannot disable other files or other opens on a
    // long-lived host. The affected file must be reloaded and may recover.
    origin.script(FIRST_PATH, Answer::Status(400));
    assert!(scan(false, 1, Some(&cache)).is_err());
    let retry = scan(false, 1, Some(&cache)).unwrap();
    assert!(retry[0].if_match.is_none());
    assert_eq!(retry.iter().filter(|r| r.path.ends_with(LATER)).count(), 1);
    assert_eq!(scan(false, 1, Some(&cache)).unwrap().len(), 2);
    origin.script(FIRST_PATH, Answer::Status(403));
    assert!(scan(false, 1, Some(&cache)).is_err());
    assert_eq!(origin.since(0).last().unwrap().status, 403);
    let mut bytes = origin.object(FIRST_PATH).unwrap();
    bytes[0] ^= 1;
    origin.replace(FIRST_PATH, bytes);
    assert!(scan(true, 1, Some(&cache)).is_err());
    assert_eq!(origin.since(0).last().unwrap().status, 412);
}
