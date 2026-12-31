//! Real, pre-bound Reader HTTP requests with its own retention disabled.
//! The test driver connects these responses to synthetic issued grants.
use super::{unchanged, Arc, Binding, Error, Host, Opened};
use crate::reuse::ranges::{
    bind_embedded,
    ranges_tests::{recorded_handle, KEY},
    ReaderCache, RecordedData, ValidationMaxAge,
};
use crate::reuse::test_origin::{etag, Answer, Origin, DATA, METADATA};
use crate::storage::{StorageError, StorageIo};
use std::collections::BTreeMap;
use std::mem::discriminant;

const BODY: &[u8; 16] = b"abcdefghijklmnop";

fn handle(origin: &Origin) -> StorageIo {
    let (mut io, s3) = recorded_handle(origin, Binding::approved().len);
    let uri = format!("s3://fixture/{KEY}");
    bind_embedded(
        &mut io,
        &s3,
        KEY,
        (uuid::Uuid::from_u128(1), 1, 1),
        &RecordedData {
            owner: ReaderCache::new(0, 0)
                .with_validation_max_age(ValidationMaxAge::resolve(None, Some(0))),
            domain: [1; 32],
            validators: Some(BTreeMap::from([(uri.clone(), etag(BODY))])),
        },
        &uri,
    )
    .unwrap();
    io
}

// Each call opens an independent lease. The two registrations deliberately
// use the same fixture credentials, file and pin. Only a reader's own hit can probe.
fn read(
    origin: &Origin,
    host: &mut Host,
    opened: &Opened,
    retain: bool,
) -> Result<Vec<u8>, StorageError> {
    let warm = opened.candidate(&host.owner).unwrap();
    let io = handle(origin);
    if warm {
        let lease = io.data_lease.as_ref().unwrap();
        io.read(lease.probe(&io, KEY, Arc::from(etag(BODY))))?;
        let pin = opened.lookup(&mut host.owner, 4, 8).unwrap().unwrap();
        return Ok(host.owner.deliver(pin).unwrap());
    }
    let bytes = io.get_range(KEY, 4, 4)?;
    if retain {
        let plan = opened
            .response(&host.owner, &Binding::approved(), 4, &bytes)
            .unwrap();
        host.owner.commit(plan.compare()).unwrap();
    }
    Ok(bytes)
}

fn request(origin: &Origin, mark: usize, warm: bool, status: u16) {
    let trace = origin.since(mark);
    assert_eq!(trace.len(), 1);
    let get = &trace[0];
    assert_eq!(get.method, tiny_http::Method::Get);
    assert_eq!(get.path, DATA);
    assert_eq!(get.if_match.as_ref(), Some(&etag(BODY)));
    assert_eq!(get.status, status);
    let range = if warm { (0, Some(0)) } else { (4, Some(7)) };
    assert_eq!(get.byte_range, Some(range));
}

#[test]
fn a_peer_never_changes_the_first_conditional_request_or_its_error() {
    let origin = Origin::start(BTreeMap::from([(DATA.into(), BODY.to_vec())]), METADATA);
    let file = Binding::approved();
    let mut expected = None;
    // No retention, independently retained copies, then equal-body linking.
    for mode in [None, Some(0), Some(2)] {
        let retain = mode.is_some();
        let (mut host, [a, b]) = Host::new(mode.unwrap_or_default());
        let aged = Binding {
            data_age: 1,
            ..file
        };
        let mark = origin.mark();
        assert_eq!(host.issue(&a, &aged).err(), Some(Error::Denied));
        assert_eq!(origin.mark(), mark);
        let first = host.issue(&a, &file).unwrap();
        assert_eq!(read(&origin, &mut host, &first, retain).unwrap(), b"efgh");
        request(&origin, mark, false, 206);
        let second = host.issue(&b, &file).unwrap();
        let cold = failures(&origin, &mut host, &second, retain);
        let mark = origin.mark();
        assert_eq!(read(&origin, &mut host, &second, retain).unwrap(), b"efgh");
        request(&origin, mark, false, 206);
        let saved = host.owner.logical.stats().1.total() - host.owner.physical.stats().1.total();
        assert_eq!(saved, if mode == Some(2) { 4 } else { 0 });
        assert_eq!(first.candidate(&host.owner), Ok(retain));
        assert_eq!(second.candidate(&host.owner), Ok(retain));
        let repeat = failures(&origin, &mut host, &second, retain);
        assert_eq!(cold, repeat);
        if let Some(reference) = &expected {
            assert_eq!(&cold, reference);
        } else {
            expected = Some(cold);
        }
        let mark = origin.mark();
        assert_eq!(read(&origin, &mut host, &second, retain).unwrap(), b"efgh");
        request(&origin, mark, retain, 206);
    }
}

fn failures(
    origin: &Origin,
    host: &mut Host,
    opened: &Opened,
    retain: bool,
) -> Vec<std::mem::Discriminant<StorageError>> {
    let warm = opened.candidate(&host.owner).unwrap();
    let mut errors = Vec::new();
    for (answer, status) in [
        (Some(Answer::Status(403)), 403),
        (Some(Answer::Status(404)), 404),
        (Some(Answer::FullBody), 200),
        (Some(Answer::Tag(None)), 206),
        (Some(Answer::Tag(Some("W/\"weak\""))), 206),
        (Some(Answer::SignedRange), 206),
        (None, 412),
    ] {
        let mark = origin.mark();
        if let Some(answer) = answer {
            origin.script(DATA, answer);
        } else {
            // A real same-size replacement fails the original If-Match.
            origin.replace(DATA, vec![b'x'; BODY.len()]);
        }
        unchanged(host, |h| {
            let error = read(origin, h, opened, retain).unwrap_err();
            match status {
                403 => assert!(matches!(error, StorageError::ReadDenied(_))),
                404 => assert!(matches!(error, StorageError::NotFound(_))),
                412 => assert!(matches!(error, StorageError::Precondition(_))),
                _ => {}
            }
            errors.push(discriminant(&error));
        });
        request(origin, mark, warm, status);
        origin.replace(DATA, BODY.to_vec());
    }
    errors
}
