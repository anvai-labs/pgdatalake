//! Exercise the Reader's routing after planning, independently of host policy.
use super::*;
use crate::read_binding::{PreparedReadPlan, ReadTaskOptions};
use crate::reuse::scope;
use crate::reuse::test_origin::{DEFAULT_KEY, DEFAULT_WAREHOUSE};
use crate::storage::S3ClientOptions;
use crate::table_reader::TableReader;

fn prepare(origin: &Origin, path: &str, explicit: bool) -> PreparedReadPlan {
    let _statement = scope::implicit();
    let client = if explicit {
        origin.client_in(DEFAULT_WAREHOUSE, DEFAULT_KEY, "", "fixture")
    } else {
        origin.vend(DEFAULT_WAREHOUSE);
        let options = S3ClientOptions {
            endpoint: Some(origin.endpoint.clone()),
            region: Some("us-east-1".into()),
            path_style: true,
            ..S3ClientOptions::default()
        };
        TableReader::new(&origin.endpoint, DEFAULT_WAREHOUSE, "", &options).unwrap()
    };
    let (table, mut plan) = client
        .observe_and_plan(&["analytics"], "events", false, &[], |table| {
            table.plan(None, None)
        })
        .unwrap();
    // Inject a task after planning to test the opener even for a path
    // the catalog walk would reject outside the table root.
    path.clone_into(&mut plan.tasks[0].entry.data_file.file_path);
    PreparedReadPlan::legacy_under(
        plan,
        table.schema().unwrap(),
        table.s3().clone(),
        None,
        table.authority().clone(),
    )
    .unwrap()
    .with_static_data_grant(explicit)
}

fn read_file(read: &PreparedReadPlan) {
    let mut rows = read
        .open_task(0, &["id"], ReadTaskOptions::default())
        .unwrap();
    assert_eq!(rows.next_batch().unwrap().unwrap().live_idx, [0, 1, 2]);
    assert!(rows.next_batch().unwrap().is_none());
}

#[test]
fn a_new_mapping_is_cold_and_bypass_leaves_the_first_mapping_warm() {
    let origin = source();
    let _head = crate::read_parallel::test_skip_file_head(true);
    let path = format!("s3:/{DATA}");
    // The same credentials and file can yield two private entries.
    for (mapping, address, expected_files, probe) in [
        (4, None, 1, false),
        (4, Some(""), 1, false),
        (5, None, 2, false),
        (4, None, 2, true),
        (5, None, 2, true),
    ] {
        let mut read = prepare(&origin, &path, true);
        assert!(read.instance_eligible());
        // Like the adapter, attach only while the plan captures its route.
        instance::attach_catalog(
            address.map(str::to_owned),
            [1, 2, 3, mapping],
            [b"route"; 4],
        );
        read.set_instance();
        instance::attach_catalog(None, [0; 4], [b""; 4]);
        let mark = origin.mark();
        read_file(&read);
        let requests = origin.since(mark);
        assert_eq!(requests[0].path, DATA);
        assert_eq!(requests[0].status, 206);
        assert_eq!(
            requests[0].if_match.is_some(),
            probe,
            "mapping {mapping}, address {address:?}"
        );
        if probe {
            assert_eq!(requests.len(), 1);
            assert_eq!(requests[0].byte_range, Some((0, Some(0))));
        } else {
            assert!(matches!(requests[0].byte_range, Some((start, Some(end))) if end > start));
        }
        assert_eq!(private_memory_stats().entries, expected_files);
    }
}

#[test]
fn unsupported_routes_read_without_entering_the_range_pool() {
    let origin = source();
    let bytes = origin.object(DATA).unwrap();
    let foreign = format!("/other/{KEY}");
    origin.replace(&foreign, bytes.clone());
    let local = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(local.path(), &bytes).unwrap();
    crate::storage::test_allow_local_stores();

    // Each control is a successful three-row read with room to retain it.
    let path = format!("s3:/{DATA}");
    let _head = crate::read_parallel::test_skip_file_head(true);
    let read = prepare(&origin, &format!("s3:/{foreign}"), true);
    assert!(!read.instance_eligible());
    let mark = origin.mark();
    read_file(&read);
    assert!(origin.since(mark).iter().any(|r| r.path == foreign));

    let read = prepare(&origin, local.path().to_str().unwrap(), true);
    assert!(!read.instance_eligible());
    let mark = origin.mark();
    read_file(&read);
    assert_eq!(origin.mark(), mark);

    let read = prepare(&origin, &path, false);
    assert!(!read.instance_eligible());
    let mark = origin.mark();
    read_file(&read);
    assert!(origin
        .since(mark)
        .iter()
        .any(|r| r.path == DATA && r.access_key == "vended"));

    let read = {
        let _ask = crate::read_parallel::test_skip_file_head(false);
        prepare(&origin, &path, true)
    };
    assert!(!read.instance_eligible());
    read_file(&read);
    assert_eq!(private_memory_stats().entries, 0);

    let read = prepare(&origin, &path, true);
    assert!(read.instance_eligible());
    read_file(&read);
    assert_eq!(private_memory_stats().entries, 1);
}
