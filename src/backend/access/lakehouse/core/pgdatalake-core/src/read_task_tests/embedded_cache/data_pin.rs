//! Recorded S3 generations must survive loss of all retained data ranges.
use super::*;
use crate::published_reader::run::{S3DataValidatorLimits, S3DataValidators};

fn trusted_data(f: &Fixture) -> S3DataValidators {
    S3DataValidators {
        installation: "trial".into(),
        authority: f.authority.into(),
        profile: "direct-s3".into(),
        binding_id: "events".into(),
        generation: f.generation,
        storage_endpoint: f.origin.endpoint.clone(),
        signing_region: "us-east-1".into(),
        table_uuid: UUID.parse().unwrap(),
        snapshot_id: PIN,
        schema_id: 0,
        manifest_list_sha256: f.witness.clone(),
        files: [FIRST_PATH, SECOND_PATH]
            .into_iter()
            .map(|path| {
                (
                    format!("s3:/{path}"),
                    crate::reuse::test_origin::etag(&f.origin.object(path).unwrap()),
                )
            })
            .collect(),
    }
}

#[test]
fn recorded_data_pin_limits_precede_provider_io_even_on_warm_retry() {
    for rest in [false, true] {
        let mut f = reordered_publication(rest, false);
        f.ranges = Some(ReaderCache::new(1 << 20, 0));
        let limits = S3DataValidatorLimits {
            max_files: 2,
            max_string_bytes: 4096,
        };
        f.required = Some(limits);
        assert_eq!(f.read().unwrap().0, [20, 21, 22, 11, 12]);
        let mark = f.origin.mark();
        f.required = Some(S3DataValidatorLimits {
            max_files: 1,
            ..limits
        });
        assert!(matches!(f.read(), Err(VisibleReadError::Unsupported(_))));
        f.required = Some(S3DataValidatorLimits {
            max_string_bytes: 1,
            ..limits
        });
        assert!(matches!(f.read(), Err(VisibleReadError::Unsupported(_))));
        f.required = Some(limits);
        let proof = f.validators.take();
        assert!(matches!(f.read(), Err(VisibleReadError::BindingChanged(_))));
        assert!(matches!(
            f.read_guarded(|| Ok(RunAccess::Governed)),
            Err(VisibleReadError::Unsupported(_))
        ));
        assert_eq!(f.origin.mark(), mark);
        assert_eq!(f.cache.stats().hits, 0);
        f.validators = proof;
        let mut calls = 0;
        let revoked = f.read_guarded(|| {
            calls += 1;
            if calls > 1 {
                return Err(VisibleReadError::PermissionDenied("revoked".into()));
            }
            Ok(RunAccess::Direct {
                generation: f.generation,
            })
        });
        assert!(matches!(
            revoked,
            Err(VisibleReadError::PermissionDenied(_))
        ));
        assert_eq!(f.origin.mark(), mark);
        assert_eq!(f.read().unwrap().0, [20, 21, 22, 11, 12]);
        assert_eq!(f.cache.stats().hits, 1);
    }
}

#[test]
fn recorded_data_pin_survives_owner_loss_and_bypass() {
    for rest in [false, true] {
        let mut f = Fixture::new(1 << 20);
        f.rest = rest;
        let policy = S3DataValidatorLimits {
            max_files: 2,
            max_string_bytes: 4096,
        };
        let (bytes, pin) = trusted_data(&f).encode_sidecar(policy).unwrap();
        f.required = Some(policy);
        f.validators = Some(S3DataValidators::recover_sidecar(&bytes, pin, policy).unwrap());
        f.ranges = Some(ReaderCache::new(1 << 20, 0));
        let original = f.origin.object(FIRST_PATH).unwrap();
        let replacement = f.origin.object(SECOND_PATH).unwrap();
        assert_ne!(original, replacement);
        assert_eq!(original.len(), replacement.len());
        let tag = crate::reuse::test_origin::etag(&original);
        for warm in [false, true] {
            let (rows, calls) = f.read().unwrap();
            assert_eq!(rows, [11, 12, 20, 21, 22]);
            let reads: Vec<_> = calls.iter().filter(|r| r.path == FIRST_PATH).collect();
            assert_ne!(reads.len(), 0);
            assert!(reads.iter().all(|r| r.if_match.as_ref() == Some(&tag)));
            if warm {
                assert_eq!(reads.len(), 1);
                assert_eq!(reads[0].byte_range, Some((0, Some(0))));
            }
        }
        f.origin.replace(FIRST_PATH, replacement);
        for owner in [
            f.ranges.take(),
            Some(ReaderCache::new(1 << 20, 0)),
            Some(ReaderCache::new(0, 0)),
            None,
        ] {
            f.ranges = owner;
            let mark = f.origin.mark();
            assert!(f.read().is_err());
            let calls = f.origin.since(mark);
            let reads: Vec<_> = calls.iter().filter(|r| r.path == FIRST_PATH).collect();
            assert_eq!(reads.len(), 1);
            assert_eq!(reads[0].status, 412);
            assert_eq!(reads[0].if_match.as_ref(), Some(&tag));
        }
        f.origin.replace(FIRST_PATH, original);
        assert_eq!(f.read().unwrap().0, [11, 12, 20, 21, 22]);
    }
}

fn reordered_publication(rest: bool, duplicate: bool) -> Fixture {
    let mut f = Fixture::new(1 << 20);
    f.rest = rest;
    let mut entries =
        crate::manifest::parse_manifest(&f.origin.object(DATA_MANIFEST).unwrap()).unwrap();
    if duplicate {
        // A v2 publication lists east twice. The proof still has two valid
        // entries (east, west), so a count and independent lookups agree.
        entries[1].data_file.file_path = format!("s3:/{FIRST_PATH}");
    } else {
        entries.reverse();
    }
    let body = build_manifest_bytes_entries(&entries).unwrap();
    let mut list = crate::manifest::parse_manifest_list(&f.origin.object(LIST).unwrap()).unwrap();
    list[0].manifest_length = i64::try_from(body.len()).unwrap();
    let bytes = build_manifest_list_bytes(&list).unwrap();
    f.witness = hex_digest(sha256(&bytes));
    f.origin.replace(DATA_MANIFEST, body);
    f.origin.replace(LIST, bytes);
    f.validators = Some(trusted_data(&f));
    f
}

#[test]
fn recorded_data_pin_preserves_unsorted_task_order() {
    for rest in [false, true] {
        let f = reordered_publication(rest, false);
        for _ in 0..2 {
            assert_eq!(f.read().unwrap().0, [20, 21, 22, 11, 12]);
        }
        assert_eq!(f.cache.stats().hits, 1);
    }
}

#[test]
fn recorded_data_pin_rejects_duplicate_uri_masking_unused_tag() {
    for rest in [false, true] {
        let f = reordered_publication(rest, true);
        let mark = f.origin.mark();
        let result = f.read().map(|(rows, _)| rows);
        assert!(
            matches!(result, Err(VisibleReadError::BindingChanged(_))),
            "{result:?}"
        );
        assert!(f
            .origin
            .since(mark)
            .iter()
            .all(|r| r.path != FIRST_PATH && r.path != SECOND_PATH));
        assert_eq!(f.cache.stats().fills, 0);
    }
}

#[test]
fn recorded_data_pin_requires_complete_publication_evidence() {
    let mut f = Fixture::new(1 << 20);
    // Even a predicate that will discard both files must not mask missing evidence.
    f.hints = vec![IntegerPredicate {
        field_id: 17,
        test: IntegerCondition::Between(100, 103),
    }];
    for change in 0..11 {
        let mut proof = trusted_data(&f);
        match change {
            0 => proof.snapshot_id += 1,
            1 => proof.schema_id += 1,
            2 => proof.table_uuid = uuid::Uuid::nil(),
            3 => proof.manifest_list_sha256 = "a".repeat(64),
            6 => proof.installation.push('x'),
            7 => proof.profile.push('x'),
            8 => proof.binding_id.push('x'),
            9 => proof.storage_endpoint.push('x'),
            10 => proof.signing_region.push('x'),
            4 => {
                proof.files.remove(&format!("s3:/{SECOND_PATH}"));
            }
            _ => {
                proof.files.insert(format!("s3:/{FIRST_PATH}"), "*".into());
            }
        }
        f.validators = Some(proof);
        let mark = f.origin.mark();
        assert!(f.read().is_err());
        assert!(f
            .origin
            .since(mark)
            .iter()
            .all(|r| r.path != FIRST_PATH && r.path != SECOND_PATH));
    }
}

#[test]
fn recorded_data_pin_refuses_rebound_enrollment_and_anonymous_routes() {
    let mut f = Fixture::new(1 << 20);
    f.validators = Some(trusted_data(&f));
    f.authority = "different";
    assert!(f.read().is_err());
    f.authority = "trial";
    f.generation += 1;
    assert!(f.read().is_err());
    f.generation -= 1;
    f.route.clear();
    let before = f.origin.mark();
    assert!(matches!(f.read(), Err(VisibleReadError::Unsupported(_))));
    assert_eq!(f.origin.mark(), before);
}

#[test]
fn recorded_data_pin_rejects_ambiguous_responses_without_retry() {
    let mut f = Fixture::new(1 << 20);
    f.validators = Some(trusted_data(&f));
    for answer in [
        Answer::Additional("ETag", "\"changed\""),
        Answer::Additional("Content-Range", "bytes 0-0/123456"),
        Answer::Tag(None),
        Answer::Tag(Some("\"00000000000000000000000000000000\"")),
        Answer::FullBody,
        Answer::Status(403),
    ] {
        let mark = f.origin.mark();
        f.origin.script(FIRST_PATH, answer);
        assert!(f.read().is_err());
        assert_eq!(
            f.origin
                .since(mark)
                .iter()
                .filter(|r| r.path == FIRST_PATH)
                .count(),
            1
        );
    }
}

#[test]
fn recorded_data_pin_checks_later_misses_and_never_substitutes_a_warm_tag() {
    let mut f = Fixture::new(1 << 20);
    f.validators = Some(trusted_data(&f));
    f.origin.script(FIRST_PATH, Answer::Natural);
    f.origin
        .script(FIRST_PATH, Answer::Additional("ETag", "\"changed\""));
    assert!(f.read().is_err());

    f.ranges = Some(ReaderCache::new(1 << 20, 0));
    assert_eq!(f.read().unwrap().0, [11, 12, 20, 21, 22]);
    let mut other = trusted_data(&f);
    other.files.insert(
        format!("s3:/{FIRST_PATH}"),
        "\"00000000000000000000000000000000\"".into(),
    );
    f.validators = Some(other);
    assert!(f.read().is_err());
}

#[path = "recorded_sessions.rs"]
mod recorded_sessions;
