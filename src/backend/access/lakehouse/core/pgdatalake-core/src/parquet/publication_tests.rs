use super::publication::{Generation, StageGeneration as _};
use super::DirectLimits;
use crate::storage::{Location, ReadCancellation, StorageError, StorageIo};
use anvai_io_writer::WritePolicy;
use arrow::{array::Int64Array, record_batch::RecordBatch};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;

fn local() -> (tempfile::TempDir, StorageIo) {
    crate::storage::test_allow_local_stores();
    let dir = tempfile::tempdir().unwrap();
    let io = StorageIo::open(
        &Location::Local {
            root: dir.path().display().to_string(),
        },
        None,
    )
    .unwrap();
    (dir, io)
}
fn batch() -> RecordBatch {
    RecordBatch::try_from_iter([(
        "id",
        Arc::new(Int64Array::from(vec![1, 2, 3])) as arrow::array::ArrayRef,
    )])
    .unwrap()
}
fn limits() -> DirectLimits {
    DirectLimits {
        max_files: 2,
        max_file_bytes: 1 << 20,
    }
}
fn policy() -> WritePolicy {
    WritePolicy::resolve("{}", &BTreeMap::new()).unwrap()
}

#[test]
fn direct_publication_is_manifest_last_and_exactly_replayable() {
    let (_dir, io) = local();
    let gen = Generation::new("qualified/sales", Uuid::new_v4()).unwrap();
    let prepared = gen
        .stage(&io, batch().schema(), policy(), [Ok(batch())], limits())
        .unwrap();
    let pin = prepared.pin();
    assert!(matches!(
        gen.open(&io, pin, limits()),
        Err(StorageError::NotFound(_))
    ));
    // A competing attempt prepared before the first commit cannot replace it.
    let other = gen
        .stage(&io, batch().schema(), policy(), [], limits())
        .unwrap();
    prepared.commit().unwrap();
    prepared.commit().unwrap();
    assert!(matches!(other.commit(), Err(StorageError::Conflict(_))));
    drop(prepared);
    let set = gen.open(&io, pin, limits()).unwrap();
    assert_eq!(set.inventory().rows(), 3);
    assert_eq!(set.schema(), &batch().schema());
    let mut reader = set
        .scan(
            &[],
            super::DecodeBatchRows::default(),
            ReadCancellation::default(),
            |_| Ok(()),
        )
        .unwrap();
    assert_eq!(reader.next().unwrap().unwrap(), batch());
    assert!(reader.next().is_none());
    assert!(gen
        .open(
            &io,
            pin,
            DirectLimits {
                max_files: 0,
                ..limits()
            }
        )
        .is_err());
    let mut longer = pin;
    longer.length += 1;
    assert!(matches!(
        gen.open(&io, longer, limits()),
        Err(StorageError::Precondition(_))
    ));
    let mut wrong = pin;
    wrong.sha256[0] ^= 1;
    assert!(gen.open(&io, wrong, limits()).is_err());
    let different = Generation::new("qualified/other", Uuid::new_v4()).unwrap();
    io.put_bytes(
        &different.manifest_key(),
        io.get_bytes(&gen.manifest_key()).unwrap(),
    )
    .unwrap();
    assert!(different.open(&io, pin, limits()).is_err());
    assert!(gen
        .stage(&io, batch().schema(), policy(), [Ok(batch())], limits())
        .is_err());
}

#[test]
fn direct_publication_refuses_partial_input_and_bad_scope() {
    for path in [
        "", "/root", "root/", "a//b", "a/../b", "x%2fy", "a?b", "a\\b", "s3://b/k",
    ] {
        assert!(Generation::new(path, Uuid::new_v4()).is_err());
    }
    let (_dir, io) = local();
    let gen = Generation::new("qualified/empty", Uuid::new_v4()).unwrap();
    assert!(gen
        .stage(
            &io,
            batch().schema(),
            policy(),
            [Ok(batch()), Err("source failed".into())],
            limits()
        )
        .is_err());
    assert!(matches!(
        io.get_bytes(&gen.manifest_key()),
        Err(StorageError::NotFound(_))
    ));
    let empty = gen
        .stage(&io, batch().schema(), policy(), [], limits())
        .unwrap();
    empty.commit().unwrap();
    let loaded = gen.open(&io, empty.pin(), limits()).unwrap();
    assert_eq!(loaded.schema(), &batch().schema());
    assert_eq!(loaded.inventory().rows(), 0);
}

#[test]
fn direct_publication_rechecks_grant_and_file_after_reopen() {
    let (_dir, io) = local();
    let gen = Generation::new("qualified/items", Uuid::new_v4()).unwrap();
    let b = batch();
    let s = Arc::new(
        b.schema()
            .as_ref()
            .clone()
            .with_metadata(std::collections::HashMap::from([(
                "owner".to_string(),
                "demo".to_string(),
            )])),
    );
    let data = RecordBatch::try_new(s.clone(), b.columns().to_vec()).unwrap();
    let prepared = gen
        .stage(&io, s.clone(), policy(), [Ok(data)], limits())
        .unwrap();
    prepared.commit().unwrap();
    let set = gen.open(&io, prepared.pin(), limits()).unwrap();
    assert_eq!(set.schema(), &s);
    let key = &set.inventory().parts()[0].object;
    let mut bytes = io.get_bytes(key).unwrap();
    bytes[6] ^= 1;
    io.put_bytes(key, bytes).unwrap();
    let mut denied = set
        .scan(
            &[],
            super::DecodeBatchRows::default(),
            ReadCancellation::default(),
            |_| Err(StorageError::ReadDenied("revoked".into())),
        )
        .unwrap();
    assert!(matches!(
        denied.next(),
        Some(Err(StorageError::ReadDenied(_)))
    ));
    assert!(denied.next().is_none());
    let mut replaced = set
        .scan(
            &[],
            super::DecodeBatchRows::default(),
            ReadCancellation::default(),
            |_| Ok(()),
        )
        .unwrap();
    assert!(matches!(
        replaced.next(),
        Some(Err(StorageError::Precondition(_)))
    ));
    assert!(replaced.next().is_none());
}

#[test]
fn direct_publication_unknown_when_no_manifest_can_be_verified() {
    let (dir, io) = local();
    let gen = Generation::new("qualified/unknown", Uuid::new_v4()).unwrap();
    let prepared = gen
        .stage(&io, batch().schema(), policy(), [], limits())
        .unwrap();
    std::fs::create_dir_all(dir.path().join(gen.manifest_key())).unwrap();
    assert!(matches!(
        prepared.commit(),
        Err(StorageError::CommitStateUnknown(_))
    ));
}

#[test]
fn direct_publication_admits_only_canonical_columns_and_pinned_versions() {
    use arrow::datatypes::{DataType, Field, Schema};
    use std::collections::HashMap;
    let (_dir, io) = local();
    let gen = Generation::new("qualified/fields", Uuid::new_v4()).unwrap();
    let field = |name: &str, ty, id: &str| {
        Field::new(name, ty, true).with_metadata(HashMap::from([(
            "PARQUET:field_id".to_string(),
            id.to_string(),
        )]))
    };
    for bad in [
        field("x", DataType::Int32, "01"),
        field("x", DataType::Float64, "1"),
        Field::new("bad", DataType::Boolean, true).with_metadata(HashMap::from([(
            "comment".to_string(),
            "extra".to_string(),
        )])),
    ] {
        assert!(gen
            .stage(
                &io,
                Arc::new(Schema::new(vec![bad])),
                policy(),
                [],
                limits()
            )
            .is_err());
    }
    let schema = Arc::new(Schema::new(vec![
        field("ok", DataType::Boolean, "7"),
        field("amount", DataType::Decimal128(9, 2), "15"),
        field("day", DataType::Date32, "9"),
        field("v", DataType::Utf8, "11"),
        field("key", DataType::Int32, "22"),
        field("big", DataType::Int64, "30"),
    ]));
    let prepared = gen
        .stage(&io, schema.clone(), policy(), [], limits())
        .unwrap();
    prepared.commit().unwrap();
    let set = gen.open(&io, prepared.pin(), limits()).unwrap();
    assert_eq!(set.schema(), &schema);
    let key = gen.manifest_key();
    let manifest = String::from_utf8(io.get_bytes(&key).unwrap()).unwrap();
    for bad in [
        manifest.replace("\"version\":1", "\"version\":2"),
        manifest.replace("\"field_id\":15", "\"field_id\":7"),
        manifest.replace("\"parts\":[]", "\"parts\":[],\"path\":\"elsewhere\""),
    ] {
        assert_ne!(bad, manifest);
        let pin = super::DirectFilePin {
            length: bad.len() as u64,
            sha256: crate::catalog::digest::sha256(bad.as_bytes()),
        };
        io.put_bytes(&key, bad.into_bytes()).unwrap();
        assert!(gen.open(&io, pin, limits()).is_err());
    }
}

#[test]
fn direct_publication_interrupts_a_blocked_part_get() {
    use crate::storage::S3Options;
    use std::time::Duration;
    use tiny_http::{Header, Response, Server};

    let (_dir, local) = local();
    let gen = Generation::new("published", Uuid::new_v4()).unwrap();
    let staged = gen
        .stage(&local, batch().schema(), policy(), [Ok(batch())], limits())
        .unwrap();
    staged.commit().unwrap();
    let manifest = local.get_bytes(&gen.manifest_key()).unwrap();
    let server = Server::http("127.0.0.1:0").unwrap();
    let remote = StorageIo::open(
        &Location::S3 {
            bucket: "fixture".into(),
            key: "published".into(),
        },
        Some(&S3Options {
            region: Some("us-east-1".into()),
            endpoint: Some(format!("http://{}", server.server_addr())),
            access_key_id: Some("test".into()),
            secret_access_key: Some("test".into()),
            path_style: true,
        }),
    )
    .unwrap();
    let stop = ReadCancellation::default();
    let trigger = stop.clone();
    let (release, waiting) = std::sync::mpsc::channel();
    let responder = std::thread::spawn(move || {
        let receive = || {
            server
                .recv_timeout(Duration::from_secs(5))
                .unwrap()
                .unwrap()
        };
        let first = receive();
        assert!(first.url().ends_with("/manifest.json"));
        let range = format!("bytes 0-{}/{}", manifest.len() - 1, manifest.len());
        let mut response = Response::from_data(manifest).with_status_code(206);
        for (key, value) in [
            ("Content-Range", range.as_str()),
            ("ETag", "\"manifest\""),
            ("Last-Modified", "Sat, 21 Nov 2026 14:00:00 GMT"),
        ] {
            response.add_header(Header::from_bytes(key, value).unwrap());
        }
        first.respond(response).unwrap();
        let part = receive();
        assert!(part.url().ends_with("/part-00000.parquet"));
        trigger.cancel();
        if waiting.recv_timeout(Duration::from_secs(3)).is_err() {
            let _ = part.respond(Response::empty(403));
        }
    });
    let dataset = gen.open(&remote, staged.pin(), limits()).unwrap();
    let mut reader = dataset
        .scan(&[], super::DecodeBatchRows::default(), stop, |_| Ok(()))
        .unwrap();
    let first = reader.next();
    let released = release.send(());
    responder.join().unwrap();
    assert!(
        matches!(first, Some(Err(StorageError::ReadInterrupted))),
        "{first:?}"
    );
    released.unwrap();
    assert!(reader.next().is_none());
}
