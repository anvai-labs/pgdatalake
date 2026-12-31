//! `ScanUnit` v1: its JSON, what the tag covers, the inventory bytes and every
//! check that needs no I/O, clock or key. `fixtures/scan_unit_v1.py` computes
//! the expected bytes from the specification, without this crate.
use anvai_io_contracts::run_input::{MetadataIdentity, RunInput, SnapshotPin};
use anvai_io_contracts::scan_unit::{
    check_coverage, check_tiled_coverage, write_inventory, InventoryDelete, InventoryFile,
    ScanUnit, ScanUnitClaims, ScanUnitRefusal as Refusal, SealedScanUnit, TrustedInventory,
    MAX_TAG_BYTES, MAX_UNIT_BYTES,
};
use serde_json::Value;
use std::cell::Cell;

#[path = "scan_unit/dispatch.rs"]
mod dispatch;

const FIXTURE: &str = include_str!("fixtures/scan-unit-v1.json");

fn fixture(key: &str) -> String {
    let all: Value = serde_json::from_str(FIXTURE).unwrap();
    all[key].as_str().unwrap().to_owned()
}

fn hex(text: &str) -> Vec<u8> {
    assert_eq!(text.len() % 2, 0);
    (0..text.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&text[i..i + 2], 16).unwrap())
        .collect()
}

fn digest(key: &str) -> [u8; 32] {
    hex(&fixture(key)).try_into().unwrap()
}

fn input() -> RunInput {
    let unit: Value = serde_json::from_str(&fixture("unit")).unwrap();
    serde_json::from_value(unit["input"].clone()).unwrap()
}

/// The claims of the fixture, written out by hand.
fn claims() -> ScanUnitClaims {
    ScanUnitClaims {
        audience: "reader-a".into(),
        statement: "nightly-17".into(),
        epoch: u64::MAX,
        partition: 0,
        input: input(),
        predicate: Some(digest("predicate_sha256")),
        inventory: digest("inventory_sha256"),
        tasks: 3,
        max_files: 2,
        target_file_bytes: 64 << 20,
        start: 0,
        end: 2,
        expires_at_ms: 1_798_000_000_000,
    }
}

fn unit(change: impl Fn(&mut ScanUnitClaims)) -> ScanUnit {
    let mut claims = claims();
    change(&mut claims);
    ScanUnit::new(claims).unwrap()
}

fn refused(change: impl Fn(&mut ScanUnitClaims)) -> Refusal {
    let mut claims = claims();
    change(&mut claims);
    ScanUnit::new(claims).unwrap_err()
}

/// A keyed checksum. It shows which bytes a tag covers and secures nothing.
fn toy_tag(message: &[u8]) -> Vec<u8> {
    let sum = b"key"
        .iter()
        .chain(message)
        .fold(0xcbf2_9ce4_8422_2325_u64, |sum, byte| {
            (sum ^ u64::from(*byte)).wrapping_mul(0x0100_0000_01b3)
        });
    sum.to_be_bytes().to_vec()
}

fn judge(message: &[u8], tag: &[u8]) -> Result<(), Refusal> {
    if toy_tag(message) == tag {
        Ok(())
    } else {
        Err(Refusal::InvalidTag)
    }
}

/// Open JSON whose tag the host accepts, so that only its content can refuse.
fn open(json: &str) -> Result<ScanUnit, Refusal> {
    SealedScanUnit::new(json.into(), vec![1])?.open("reader-a", |_, _| Ok(()))
}

/// Replace the only occurrence, so that a stale case cannot pass.
fn edit(text: &str, from: &str, to: &str) -> String {
    assert_eq!(text.matches(from).count(), 1, "{from} in {text}");
    text.replace(from, to)
}

/// Replay steps 1 and 2 on the exact bytes of the independent v1 vector.
/// The host answer is an input, so replay needs no key or tag algorithm.
#[test]
fn replay_portable_scan_unit_refusals() {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Case {
        id: String,
        replace: Option<[String; 2]>,
        audience: String,
        tag: Vec<u8>,
        accept: bool,
        result: String,
        calls: usize,
    }

    let cases: Vec<Case> =
        serde_json::from_str(include_str!("fixtures/scan-unit-refusals-v1.json")).unwrap();
    let seed = fixture("unit");
    let mut replayed = Vec::new();
    for case in cases {
        let json = match case.replace {
            Some([from, to]) => edit(&seed, &from, &to),
            None => seed.clone(),
        };
        let mut calls = 0;
        let opened =
            SealedScanUnit::new(json.as_bytes().to_vec(), case.tag.clone()).and_then(|sealed| {
                sealed.open(&case.audience, |message, tag| {
                    calls += 1;
                    assert_eq!(
                        message.strip_prefix(b"anvai-lake-io/scan-unit/v1\0"),
                        Some(json.as_bytes()),
                        "{}",
                        case.id
                    );
                    assert_eq!(tag, case.tag, "{}", case.id);
                    case.accept.then_some(()).ok_or(Refusal::InvalidTag)
                })
            });
        let result = opened.err().map_or("ok", Refusal::code);
        assert_eq!(result, case.result, "{}", case.id);
        assert_eq!(calls, case.calls, "{}", case.id);
        replayed.push(case.id);
    }
    assert_eq!(
        replayed,
        [
            "valid",
            "empty_tag",
            "tag_before_version",
            "unsupported_version",
            "tag_before_audience",
            "wrong_audience",
            "tag_before_malformed",
            "malformed",
            "snapshot_underflow",
            "snapshot_overflow",
            "numeric_snapshot",
            "epoch_overflow",
            "duplicate_version",
            "future_version_extra_member",
            "unknown_member",
            "duplicate_generation",
            "missing_predicate",
            "null_predicate",
        ]
    );
}

/// Replay the record checks in steps 4–6, holding the trusted inventory
/// fixed at the independent seed. The supplied tile ends are synthetic.
#[test]
fn replay_portable_scan_unit_checks() {
    #[derive(serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Case {
        id: String,
        replace: Vec<[String; 2]>,
        evidence: Option<String>,
        ends: Vec<u64>,
        result: String,
        consumed: usize,
    }

    let cases: Vec<Case> =
        serde_json::from_str(include_str!("fixtures/scan-unit-checks-v1.json")).unwrap();
    let seed = fixture("unit");
    let input = input();
    let trusted = TrustedInventory {
        table_uuid: input.table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: input.metadata_identity.as_ref().unwrap(),
        sha256: digest("inventory_sha256"),
        tasks: 3,
    };
    let mut replayed = Vec::new();
    for case in cases {
        let mut json = seed.clone();
        for [from, to] in case.replace {
            json = edit(&json, &from, &to);
        }
        let opened = open(&json).unwrap();
        let mut ends = case.ends.iter().copied();
        let checked = opened
            .check_evidence(case.evidence.as_deref().map(digest))
            .and_then(|()| opened.check_inventory(&trusted, &mut ends));
        let result = checked.err().map_or("ok", Refusal::code);
        assert_eq!(result, case.result, "{}", case.id);
        assert_eq!(case.ends.len() - ends.len(), case.consumed, "{}", case.id);
        replayed.push(case.id);
    }
    assert_eq!(
        replayed,
        [
            "valid_prefix",
            "valid_without_predicate",
            "missing_evidence",
            "unexpected_evidence",
            "changed_evidence",
            "evidence_before_binding",
            "changed_table",
            "changed_snapshot",
            "changed_schema",
            "changed_witness",
            "changed_inventory",
            "changed_tasks",
            "binding_before_pin_and_inventory",
            "pin_before_inventory",
            "zero_end",
            "repeated_end",
            "reversed_end",
            "over_file_limit",
            "skipped_start",
            "skipped_end",
            "incomplete",
        ]
    );
}

#[test]
fn a_unit_is_written_and_read_byte_for_byte() {
    let json = fixture("unit");
    let sealed = unit(|_| ()).seal(|m| Ok(toy_tag(m))).unwrap();
    assert_eq!(std::str::from_utf8(sealed.json()).unwrap(), json);
    let received = SealedScanUnit::new(sealed.json().into(), sealed.tag().into()).unwrap();
    let opened = received.open("reader-a", judge).unwrap();
    assert_eq!(opened.claims(), &claims());
    let none = unit(|c| c.predicate = None).seal(|_| Ok(vec![1])).unwrap();
    let hash = format!("\"{}\"", fixture("predicate_sha256"));
    assert_eq!(sealed.json().len() - none.json().len(), hash.len() - 4);
    let text = edit(&json, &hash, "null");
    assert_eq!(std::str::from_utf8(none.json()).unwrap(), text);
    assert_eq!(open(&text).unwrap().claims().predicate, None);
}

#[test]
fn the_tag_covers_the_label_and_the_exact_bytes() {
    let expected = hex(&fixture("message_hex"));
    unit(|_| ())
        .seal(|message| {
            assert_eq!(message, expected);
            Ok(vec![1])
        })
        .unwrap();
    // Other bytes for the same values are another message, and stay as sent.
    let spaced = fixture("unit").replace(',', " , ");
    let sealed = SealedScanUnit::new(spaced.clone().into(), vec![1]).unwrap();
    let opened = sealed.open("reader-a", |message, tag| {
        assert_eq!(
            message,
            [b"anvai-lake-io/scan-unit/v1\0", spaced.as_bytes()].concat()
        );
        assert_eq!(tag, [1]);
        Ok(())
    });
    assert_eq!(opened.unwrap().claims(), &claims());
}

#[test]
fn sealing_and_reopening_share_the_message_backing() {
    const LABEL: &[u8] = b"anvai-lake-io/scan-unit/v1\0";
    let mut signed = std::ptr::null();
    let minted = unit(|_| ())
        .seal(|message| {
            signed = message.strip_prefix(LABEL).unwrap().as_ptr();
            Ok(toy_tag(message))
        })
        .unwrap();
    assert_eq!(signed, minted.json().as_ptr());

    let received = SealedScanUnit::new(minted.json().into(), minted.tag().into()).unwrap();
    let mut padded = Vec::with_capacity(minted.json().len() + LABEL.len());
    let original = padded.as_ptr();
    padded.extend_from_slice(minted.json());
    let reused = SealedScanUnit::new(padded, minted.tag().into()).unwrap();
    assert_eq!(reused.json().as_ptr(), original.wrapping_add(LABEL.len()));
    for sealed in [&minted, &received, &reused] {
        for _ in 0..2 {
            sealed
                .open("reader-a", |message, tag| {
                    let suffix = message.strip_prefix(LABEL).unwrap();
                    assert!(std::ptr::eq(suffix, sealed.json()));
                    judge(message, tag)
                })
                .unwrap();
        }
    }
}

#[test]
fn a_change_to_any_member_breaks_the_tag() {
    let json = fixture("unit");
    let tag = toy_tag(&hex(&fixture("message_hex")));
    let other = "0".repeat(64);
    let (predicate, inventory) = (fixture("predicate_sha256"), fixture("inventory_sha256"));
    for (from, to) in [
        (r#""audience":"reader-a""#, r#""audience":"reader-b""#),
        (r#""statement":"nightly-17""#, r#""statement":"nightly-18""#),
        (r#""epoch":"18446744073709551615""#, r#""epoch":"1""#),
        (r#""partition":"0""#, r#""partition":"1""#),
        ("warehouse-a", "warehouse-b"),
        (r#""generation":7"#, r#""generation":8"#),
        ("9007199254740993", "9007199254740992"),
        ("[7,3]", "[7,3,4]"),
        (predicate.as_str(), other.as_str()),
        (inventory.as_str(), other.as_str()),
        (r#""tasks":"3""#, r#""tasks":"4""#),
        (r#""max_files":"2""#, r#""max_files":"3""#),
        (
            r#""target_file_bytes":"67108864""#,
            r#""target_file_bytes":"1""#,
        ),
        (r#""start":"0""#, r#""start":"1""#),
        (r#""end":"2""#, r#""end":"3""#),
        (
            r#""expires_at_ms":"1798000000000""#,
            r#""expires_at_ms":"1799000000000""#,
        ),
    ] {
        let changed = edit(&json, from, to);
        // The change alone is well formed: only the tag can refuse it.
        SealedScanUnit::new(changed.clone().into(), vec![1])
            .unwrap()
            .open(
                if to.contains("reader-b") {
                    "reader-b"
                } else {
                    "reader-a"
                },
                |_, _| Ok(()),
            )
            .unwrap();
        let sealed = SealedScanUnit::new(changed.into(), tag.clone()).unwrap();
        assert_eq!(
            sealed.open("reader-a", judge).unwrap_err(),
            Refusal::InvalidTag,
            "{to}"
        );
    }
    // The version cannot change without a new contract, so test it apart.
    let next = edit(&json, r#""version":1"#, r#""version":2"#);
    let sealed = SealedScanUnit::new(next.into(), tag).unwrap();
    assert_eq!(
        sealed.open("reader-a", judge).unwrap_err(),
        Refusal::InvalidTag
    );
}

#[test]
fn the_tag_is_judged_before_anything_else_is_read() {
    let calls = Cell::new(0);
    let sealed = SealedScanUnit::new(b"not json".to_vec(), vec![1]).unwrap();
    let said = |answer: Result<(), Refusal>| {
        sealed.open("reader-b", |_, _| {
            calls.set(calls.get() + 1);
            answer
        })
    };
    assert_eq!(
        said(Err(Refusal::InvalidTag)).unwrap_err(),
        Refusal::InvalidTag
    );
    // The host's own answer is passed on.
    assert_eq!(
        said(Err(Refusal::Unavailable)).unwrap_err(),
        Refusal::Unavailable
    );
    assert_eq!(said(Ok(())).unwrap_err(), Refusal::InvalidUnit);
    assert_eq!(calls.get(), 3);
    let sealed = SealedScanUnit::new(fixture("unit").into(), vec![1]).unwrap();
    for other in ["reader-b", "", "reader-a "] {
        let said = sealed.open(other, |_, _| Ok(()));
        assert_eq!(said.unwrap_err(), Refusal::WrongAudience, "{other}");
    }
    // A signer that fails leaves nothing to send.
    let failed = unit(|_| ()).seal(|_| Err(Refusal::Unavailable));
    assert_eq!(failed.err(), Some(Refusal::Unavailable));
}

#[test]
fn sizes_are_bounded_before_the_host_hashes_anything() {
    let json = fixture("unit");
    let padded = |size: usize| json.clone() + &" ".repeat(size - json.len());
    open(&padded(MAX_UNIT_BYTES)).unwrap();
    assert_eq!(
        open(&padded(MAX_UNIT_BYTES + 1)).unwrap_err(),
        Refusal::InvalidUnit
    );
    for (size, good) in [
        (0, false),
        (1, true),
        (MAX_TAG_BYTES, true),
        (MAX_TAG_BYTES + 1, false),
    ] {
        let wrong = (!good).then_some(Refusal::InvalidTag);
        let received = SealedScanUnit::new(json.clone().into(), vec![0; size]).err();
        assert_eq!(received, wrong, "{size}");
        let minted = unit(|_| ()).seal(|_| Ok(vec![0; size])).err();
        assert_eq!(minted, wrong, "{size}");
    }
    // A host cannot mint what no executor would read.
    let wide = unit(|c| c.input.field_ids = vec![1; MAX_UNIT_BYTES / 2]);
    let said = wide.seal(|_| panic!("signed an oversized unit"));
    assert_eq!(said.err(), Some(Refusal::InvalidUnit));
}

#[test]
fn every_member_is_required_once_and_no_other_is_known() {
    let json = fixture("unit");
    let all: serde_json::Map<String, Value> = serde_json::from_str(&json).unwrap();
    assert_eq!(all.len(), 14);
    let inner = all["input"].as_object().unwrap();
    assert_eq!(inner.len(), 11);
    for (members, nested) in [(&all, false), (inner, true)] {
        for name in members.keys() {
            let mut fewer = all.clone();
            let place = if nested {
                fewer["input"].as_object_mut().unwrap()
            } else {
                &mut fewer
            };
            place.remove(name).unwrap();
            let text = Value::Object(fewer).to_string();
            assert_eq!(
                open(&text).unwrap_err(),
                Refusal::InvalidUnit,
                "without {name}"
            );
            let member = format!("\"{name}\":");
            let twice = edit(
                &json,
                &member,
                &format!("{member}{},{member}", members[name]),
            );
            assert_eq!(
                open(&twice).unwrap_err(),
                Refusal::InvalidUnit,
                "twice {name}"
            );
        }
    }
    for (from, to) in [
        (r#""epoch":"#, r#""token":0,"epoch":"#),
        (r#""ref":"#, r#""token":0,"ref":"#),
        (r#""end":"2""#, r#""end":null"#),
        (r#""audience":"reader-a""#, r#""audience":null"#),
    ] {
        assert_eq!(
            open(&edit(&json, from, to)).unwrap_err(),
            Refusal::InvalidUnit,
            "{to}"
        );
    }
    // Keep the declared order, which serde would accept for a derived struct.
    let names = |text: &str, map: &serde_json::Map<String, Value>| {
        let mut names: Vec<String> = map.keys().cloned().collect();
        names.sort_by_key(|name| text.find(&format!("\"{name}\":")));
        names
    };
    let values = |map: &serde_json::Map<String, Value>| {
        let ordered = names(&json, map).into_iter().map(|name| map[&name].clone());
        Value::Array(ordered.collect())
    };
    let array = values(&all).to_string();
    for text in [
        format!("{json} {{}}"),
        format!("{json}x"),
        format!("[{json}]"),
        array,
        String::new(),
        "null".into(),
    ] {
        assert_eq!(open(&text).unwrap_err(), Refusal::InvalidUnit, "{text}");
    }
    let mut positional = all.clone();
    positional["input"] = values(inner);
    let positional = Value::Object(positional).to_string();
    assert_eq!(open(&positional).unwrap_err(), Refusal::InvalidUnit);
    open(&format!(" {json}\n")).unwrap();
}

#[test]
fn another_version_says_so_whatever_else_it_holds() {
    let json = fixture("unit");
    for (to, said) in [
        (r#""version":0"#, Refusal::UnsupportedContract),
        (r#""version":2"#, Refusal::UnsupportedContract),
        (r#""version":2,"future":[1]"#, Refusal::UnsupportedContract),
        (r#""version":"1""#, Refusal::InvalidUnit),
        (r#""version":1.0"#, Refusal::InvalidUnit),
        (r#""version":-1"#, Refusal::InvalidUnit),
        (r#""version":2,"version":2"#, Refusal::InvalidUnit),
    ] {
        let said_now = open(&edit(&json, r#""version":1"#, to)).unwrap_err();
        assert_eq!(said_now, said, "{to}");
    }
}

/// Every 64-bit member, at its limits and in each spelling that is not canonical.
#[test]
fn numbers_are_canonical_decimal_strings() {
    type Read = fn(&ScanUnitClaims) -> u64;
    // The interval members bound each other, so widen them all first.
    let json = edit(
        &fixture("unit"),
        r#""tasks":"3""#,
        r#""tasks":"18446744073709551615""#,
    );
    let json = edit(&json, r#""end":"2""#, r#""end":"18446744073709551615""#);
    let members: [(&str, Read, u64); 8] = [
        ("epoch", |c| c.epoch, 0),
        ("partition", |c| c.partition, 0),
        ("tasks", |c| c.tasks, u64::MAX),
        ("max_files", |c| c.max_files, 1),
        ("target_file_bytes", |c| c.target_file_bytes, 0),
        ("start", |c| c.start, 0),
        ("end", |c| c.end, 1),
        ("expires_at_ms", |c| c.expires_at_ms, 0),
    ];
    let whole: Value = serde_json::from_str(&json).unwrap();
    for (name, read, least) in members {
        let with = |value: Value| {
            let mut unit = whole.clone();
            unit[name] = value;
            open(&unit.to_string())
        };
        // `start` stays below `end`, which cannot pass `tasks`.
        let most = if name == "start" {
            u64::MAX - 1
        } else {
            u64::MAX
        };
        for value in [least, (1 << 53) + 1, 1 << 63, most] {
            if value < least {
                continue;
            }
            assert_eq!(
                read(with(value.to_string().into()).unwrap().claims()),
                value,
                "{name}"
            );
        }
        for text in [
            "",
            "01",
            "+1",
            "-0",
            "-1",
            " 1",
            "1 ",
            "1.0",
            "1e3",
            "18446744073709551616",
        ] {
            assert_eq!(
                with(text.into()).unwrap_err(),
                Refusal::InvalidUnit,
                "{name} {text:?}"
            );
        }
        for value in [Value::from(1), Value::Null, Value::from(true)] {
            assert_eq!(with(value).unwrap_err(), Refusal::InvalidUnit, "{name}");
        }
    }
}

#[test]
fn digests_are_64_lowercase_hex_digits() {
    let json = fixture("unit");
    for key in ["predicate_sha256", "inventory_sha256"] {
        let good = fixture(key);
        let wide = format!("{good}0");
        let foreign = format!("{}é", &good[..62]);
        for bad in [&good[1..], &wide, &good.to_uppercase(), &foreign, ""] {
            let text = edit(&json, &format!("\"{good}\""), &format!("\"{bad}\""));
            assert_eq!(open(&text).unwrap_err(), Refusal::InvalidUnit, "{bad}");
        }
        let sign = format!("+{}", &good[1..]);
        let text = edit(&json, &good, &sign);
        assert_eq!(open(&text).unwrap_err(), Refusal::InvalidUnit);
    }
    let text = edit(
        &json,
        &format!("\"{}\"", fixture("inventory_sha256")),
        "null",
    );
    assert_eq!(open(&text).unwrap_err(), Refusal::InvalidUnit);
}

/// Minting and reading share their rules. Each case breaks one.
#[test]
fn minting_refuses_what_reading_refuses() {
    type Change = fn(&mut ScanUnitClaims);
    let json = fixture("unit");
    let cases: [(Change, &str, &str); 14] = [
        (|c| c.audience = " ".into(), "reader-a", " "),
        (|c| c.statement = String::new(), "nightly-17", ""),
        (
            |c| c.max_files = 0,
            r#""max_files":"2""#,
            r#""max_files":"0""#,
        ),
        (|c| c.end = 0, r#""end":"2""#, r#""end":"0""#),
        (|c| c.start = 3, r#""start":"0""#, r#""start":"3""#),
        (|c| c.end = 4, r#""end":"2""#, r#""end":"4""#),
        (|c| c.tasks = 0, r#""tasks":"3""#, r#""tasks":"0""#),
        (
            |c| c.input.generation = 0,
            r#""generation":7"#,
            r#""generation":0"#,
        ),
        (|c| c.input.field_ids = vec![0], "[7,3]", "[0]"),
        (
            |c| c.input.schema_id = Some(-1),
            r#""schema_id":2"#,
            r#""schema_id":-1"#,
        ),
        (|c| c.input.schema_id = None, r#","schema_id":2"#, ""),
        // An empty table has no tasks, so it has no units either.
        (
            |c| c.input.snapshot_id = SnapshotPin::Empty,
            r#""9007199254740993""#,
            "null",
        ),
        (
            |c| c.input.snapshot_id = SnapshotPin::Unspecified,
            r#","snapshot_id":"9007199254740993""#,
            "",
        ),
        (
            |c| c.input.reference = " ".into(),
            r#""ref":"main""#,
            r#""ref":" ""#,
        ),
    ];
    for (change, from, to) in cases {
        assert_eq!(refused(change), Refusal::InvalidUnit, "{from}");
        let text = edit(&json, from, to);
        let read = SealedScanUnit::new(text.into(), vec![1]).unwrap();
        assert_eq!(
            read.open("reader-a", |_, _| Ok(())).unwrap_err(),
            Refusal::InvalidUnit,
            "{to}"
        );
    }
    unit(|c| c.input.field_ids = vec![]);
    unit(|c| c.input.snapshot_id = SnapshotPin::Id(i64::MIN));
    unit(|c| (c.start, c.end) = (2, 3));
}

#[test]
fn evidence_and_predicate_agree_in_both_directions() {
    let with = unit(|_| ());
    let without = unit(|c| c.predicate = None);
    let evidence = Some(digest("predicate_sha256"));
    with.check_evidence(evidence).unwrap();
    without.check_evidence(None).unwrap();
    for (unit, received) in [
        (&with, None),
        (&with, Some(digest("inventory_sha256"))),
        (&without, evidence),
    ] {
        assert_eq!(
            unit.check_evidence(received),
            Err(Refusal::EvidenceMismatch)
        );
    }
}

#[test]
fn the_trusted_inventory_must_be_the_one_the_unit_names() {
    type Change = fn(&mut TrustedInventory<'static>);
    static OTHER: MetadataIdentity = MetadataIdentity::Sha256(String::new());
    static WITNESS: std::sync::OnceLock<MetadataIdentity> = std::sync::OnceLock::new();
    let witness = WITNESS.get_or_init(|| input().metadata_identity.unwrap());
    let trusted = || TrustedInventory {
        table_uuid: input().table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: witness,
        sha256: digest("inventory_sha256"),
        tasks: 3,
    };
    let unit = unit(|_| ());
    unit.check_inventory(&trusted(), [2, 3]).unwrap();
    // Each case also breaks everything that is checked after it.
    let cases: [(Change, Refusal); 6] = [
        (
            |t| t.table_uuid = "00000000-0000-0000-0000-000000000000".parse().unwrap(),
            Refusal::ChangedBinding,
        ),
        (|t| t.snapshot_id -= 1, Refusal::PinMismatch),
        (|t| t.schema_id = 3, Refusal::PinMismatch),
        (|t| t.metadata_identity = &OTHER, Refusal::PinMismatch),
        (|t| t.sha256[31] ^= 1, Refusal::InventoryMismatch),
        (|t| t.tasks = 4, Refusal::InventoryMismatch),
    ];
    for (i, (change, said)) in cases.iter().enumerate() {
        let mut one = trusted();
        change(&mut one);
        assert_eq!(unit.check_inventory(&one, [2, 3]), Err(*said), "{i}");
        for (later, _) in &cases[i..] {
            later(&mut one);
        }
        assert_eq!(unit.check_inventory(&one, [1]), Err(*said), "{i}");
    }
    assert_eq!(
        unit.check_inventory(&trusted(), [1, 3]),
        Err(Refusal::MisalignedInterval)
    );
}

#[test]
fn reject_the_first_impossible_tile_without_reading_a_suffix() {
    let input = input();
    let trusted = TrustedInventory {
        table_uuid: input.table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: input.metadata_identity.as_ref().unwrap(),
        sha256: digest("inventory_sha256"),
        tasks: 6,
    };
    let checked = unit(|c| (c.tasks, c.start, c.end) = (6, 2, 5));
    assert_eq!(checked.claims().max_files, 2);
    for (ends, consumed) in [
        (vec![0, 2, 4, 5], 1), // empty first tile
        (vec![2, 2, 4, 5], 2), // no progress
        (vec![2, 1, 3, 5], 2), // reversed
        (vec![2, 5], 2),       // too many files in one tile
        (vec![1, 3, 5], 2),    // skipped start
        (vec![2, 4, 6], 3),    // skipped end
        (vec![2, 4], 2),       // incomplete
    ] {
        let mut boundaries = ends.iter().copied();
        assert_eq!(
            checked.check_inventory(&trusted, &mut boundaries),
            Err(Refusal::MisalignedInterval),
            "{ends:?}"
        );
        assert_eq!(ends.len() - boundaries.len(), consumed, "{ends:?}");
    }
    let mut valid = [2, 4, 5, 6].into_iter();
    checked.check_inventory(&trusted, &mut valid).unwrap();
    assert_eq!(valid.as_slice(), [6]);
}

/// Every interval over every way to cut six tasks into tiles.
#[test]
fn an_interval_must_begin_and_end_on_a_tile_boundary() {
    let input = input();
    let tasks = 6;
    let trusted = TrustedInventory {
        table_uuid: input.table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: input.metadata_identity.as_ref().unwrap(),
        sha256: digest("inventory_sha256"),
        tasks,
    };
    for cuts in 0..1_u32 << (tasks - 1) {
        let ends: Vec<u64> = (1..=tasks)
            .filter(|&end| end == tasks || cuts & (1 << (end - 1)) != 0)
            .collect();
        for start in 0..tasks {
            for end in start + 1..=tasks {
                let aligned = (start == 0 || ends.contains(&start)) && ends.contains(&end);
                for max_files in [1, 2, tasks] {
                    let unit = unit(|c| {
                        (c.tasks, c.start, c.end, c.max_files) = (tasks, start, end, max_files);
                    });
                    // Each task in the checked prefix must reach a boundary
                    // within the next max_files tasks, including itself.
                    let fits = (0..end).all(|i| (i + 1..=i + max_files).any(|n| ends.contains(&n)));
                    let wanted = if aligned && fits {
                        Ok(())
                    } else {
                        Err(Refusal::MisalignedInterval)
                    };
                    let said = unit.check_inventory(&trusted, ends.iter().copied());
                    assert_eq!(
                        said, wanted,
                        "[{start},{end}) over {ends:?}, cap {max_files}"
                    );
                }
            }
        }
    }
}

/// Up to three units in every order, against a count of each task's owners.
#[test]
fn coverage_agrees_with_counting_every_task() {
    let mut intervals = vec![];
    for start in 0..4 {
        intervals.extend((start + 1..=4).map(|end| (start, end)));
    }
    let mut sets: Vec<Vec<(u64, u64)>> = vec![vec![]];
    let mut last = sets.clone();
    for _ in 0..3 {
        last = last
            .iter()
            .flat_map(|set| {
                intervals
                    .iter()
                    .map(|next| [set.as_slice(), &[*next]].concat())
            })
            .collect();
        sets.extend(last.iter().cloned());
    }
    assert_eq!(sets.len(), 1 + 10 + 100 + 1000);
    let (mut good, mut gaps, mut overlaps) = (0, 0, 0);
    for set in sets {
        let units: Vec<ScanUnit> = (0..)
            .zip(&set)
            .map(|(partition, &(start, end))| {
                unit(|c| (c.partition, c.tasks, c.start, c.end) = (partition, 4, start, end))
            })
            .collect();
        let owners = |task| set.iter().filter(|(s, e)| (*s..*e).contains(&task)).count();
        let missed = (0..4).any(|task| owners(task) == 0);
        let shared = (0..4).any(|task| owners(task) > 1);
        match check_coverage(4, &units) {
            Ok(()) => {
                assert!(!missed && !shared, "{set:?}");
                good += 1;
            }
            Err(Refusal::CoverageGap) => {
                assert!(missed, "{set:?}");
                gaps += 1;
            }
            Err(Refusal::CoverageOverlap) => {
                assert!(shared, "{set:?}");
                overlaps += 1;
            }
            Err(other) => panic!("{other} for {set:?}"),
        }
    }
    // One whole, three cuts in two orders, three double cuts in six orders.
    assert_eq!(good, 1 + 3 * 2 + 3 * 6);
    assert!(gaps > 0 && overlaps > 0);
}

#[test]
fn tiled_coverage_checks_the_complete_dispatch_in_one_pass() {
    let witness = input().metadata_identity.unwrap();
    let trusted = TrustedInventory {
        table_uuid: input().table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: &witness,
        sha256: digest("inventory_sha256"),
        tasks: 3,
    };
    let mut units = [
        unit(|c| {
            (c.partition, c.start, c.end) = (1, 2, 3);
            c.audience = "reader-b".into();
        }),
        unit(|_| ()),
    ];
    let check = |ends: &[u64]| check_tiled_coverage(&trusted, &units, ends.iter().copied());
    check(&[1, 2, 3]).unwrap();
    check(&[2, 3]).unwrap();
    for invalid in [&[1, 3][..], &[2], &[2, 2, 3], &[2, 3, 4], &[3]] {
        assert_eq!(check(invalid), Err(Refusal::MisalignedInterval));
    }
    assert_eq!(units[0].claims().partition, 1);
    let empty = TrustedInventory {
        tasks: 0,
        ..trusted
    };
    check_tiled_coverage(&empty, &[], []).unwrap();
    assert_eq!(
        check_tiled_coverage(&empty, &[], [1]),
        Err(Refusal::MisalignedInterval)
    );

    // Coverage and binding failures must precede any access to tiles.
    let unread = || std::iter::from_fn(|| panic!("read a tile"));
    let changed = TrustedInventory {
        schema_id: 3,
        ..trusted
    };
    assert_eq!(
        check_tiled_coverage(&changed, &units, unread()),
        Err(Refusal::PinMismatch)
    );
    assert_eq!(
        check_tiled_coverage(&trusted, &units[..1], unread()),
        Err(Refusal::CoverageGap)
    );
    units[0] = unit(|_| ());
    assert_eq!(
        check_tiled_coverage(&trusted, &units, unread()),
        Err(Refusal::DuplicatePartition)
    );
    units[0] = unit(|c| c.epoch -= 1);
    assert_eq!(
        check_tiled_coverage(&trusted, &units, unread()),
        Err(Refusal::MixedUnits)
    );
}

#[test]
fn tiled_coverage_checks_ordered_dispatch_and_late_duplicates() {
    let witness = input().metadata_identity.unwrap();
    let trusted = TrustedInventory {
        table_uuid: input().table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: &witness,
        sha256: digest("inventory_sha256"),
        tasks: 3,
    };
    let at =
        |partition, start| unit(|c| (c.partition, c.start, c.end) = (partition, start, start + 1));
    let mut units = [at(0, 0), at(7, 1), at(u64::MAX, 2)];
    check_tiled_coverage(&trusted, &units, [1, 2, 3]).unwrap();
    assert_eq!(
        check_tiled_coverage(&trusted, &units, [1, 3]),
        Err(Refusal::MisalignedInterval)
    );

    // Task order alone proves neither uniqueness nor partition order.
    units[2] = at(1, 2);
    check_tiled_coverage(&trusted, &units, [1, 2, 3]).unwrap();
    units[2] = at(0, 2);
    let unread = std::iter::from_fn(|| panic!("read a tile"));
    assert_eq!(
        check_tiled_coverage(&trusted, &units, unread),
        Err(Refusal::DuplicatePartition)
    );
}

#[test]
fn a_set_of_units_describes_one_scan() {
    type Change = fn(&mut ScanUnitClaims);
    let pair = |change: Change| {
        let second = unit(|c| {
            (c.partition, c.start, c.end) = (1, 2, 3);
            change(c);
        });
        check_coverage(3, &[unit(|_| ()), second])
    };
    pair(|_| ()).unwrap();
    // Each unit may have its own executor and its own deadline.
    pair(|c| c.audience = "reader-b".into()).unwrap();
    pair(|c| c.expires_at_ms = 1).unwrap();
    let mixed: [Change; 10] = [
        |c| c.statement = "other".into(),
        |c| c.epoch = 1,
        |c| c.input.schema_id = Some(3),
        |c| c.input.generation = 8,
        |c| c.input.field_ids = vec![7],
        |c| c.predicate = None,
        |c| c.inventory = [0; 32],
        |c| c.tasks = 4,
        |c| c.max_files = 3,
        |c| c.target_file_bytes = 1,
    ];
    for (i, change) in mixed.into_iter().enumerate() {
        assert_eq!(pair(change), Err(Refusal::MixedUnits), "{i}");
    }
    assert_eq!(pair(|c| c.partition = 0), Err(Refusal::DuplicatePartition));
    // The host states how many tasks it planned.
    assert_eq!(
        check_coverage(4, &[unit(|c| c.end = 3)]),
        Err(Refusal::InventoryMismatch)
    );
    check_coverage(0, &[]).unwrap();
    assert_eq!(check_coverage(1, &[]), Err(Refusal::CoverageGap));
    assert_eq!(
        check_coverage(0, &[unit(|_| ())]),
        Err(Refusal::InventoryMismatch)
    );
}

fn data(path: &str, size: Option<i64>, sequence_number: i64) -> InventoryFile<'_> {
    InventoryFile {
        path,
        size,
        sequence_number,
    }
}

fn inventory(
    files: &[InventoryFile<'_>],
    deletes: &[InventoryDelete<'_>],
) -> Result<Vec<u8>, Refusal> {
    inventory_at(9_007_199_254_740_993, files, deletes)
}

fn inventory_at(
    snapshot: i64,
    files: &[InventoryFile<'_>],
    deletes: &[InventoryDelete<'_>],
) -> Result<Vec<u8>, Refusal> {
    let mut bytes = vec![];
    write_inventory(
        input().table_uuid,
        snapshot,
        2,
        files.iter().copied(),
        deletes.iter().copied(),
        |part| bytes.extend_from_slice(part),
    )?;
    Ok(bytes)
}

fn inventory_files() -> ([InventoryFile<'static>; 3], [InventoryDelete<'static>; 2]) {
    let files = [
        data("s3://w/t/a.parquet", Some(1024), 1),
        data("s3://w/t/ü.parquet", None, i64::MAX),
        data("", Some(0), 0),
    ];
    let deletes = [
        InventoryDelete {
            file: data("s3://w/t/d.puffin", Some(77), 3),
            content_offset: Some(4),
            content_length: Some(40),
        },
        InventoryDelete {
            file: data("s3://w/t/e.parquet", None, 3),
            content_offset: None,
            content_length: None,
        },
    ];
    (files, deletes)
}

#[test]
fn signed_snapshot_boundaries_round_trip_through_the_unit_and_inventory() {
    let vectors: Value = serde_json::from_str(FIXTURE).unwrap();
    let (files, deletes) = inventory_files();
    for (name, snapshot, other) in [
        ("snapshot_min", i64::MIN, i64::MAX),
        ("snapshot_max", i64::MAX, i64::MIN),
    ] {
        let vector = vectors.get(name).expect("missing signed snapshot vector");
        assert_eq!(vector["predicate_sha256"], vectors["predicate_sha256"]);
        let bytes = inventory_at(snapshot, &files, &deletes).unwrap();
        assert_eq!(bytes, hex(vector["inventory_hex"].as_str().unwrap()));
        let digest = hex(vector["inventory_sha256"].as_str().unwrap())
            .try_into()
            .unwrap();
        let expected = unit(|c| {
            c.input.snapshot_id = SnapshotPin::Id(snapshot);
            c.inventory = digest;
        });
        let sealed = expected
            .seal(|message| {
                assert_eq!(message, hex(vector["message_hex"].as_str().unwrap()));
                Ok(toy_tag(message))
            })
            .unwrap();
        assert_eq!(sealed.json(), vector["unit"].as_str().unwrap().as_bytes());
        let opened = sealed.open("reader-a", judge).unwrap();
        assert_eq!(opened.claims(), expected.claims());

        let input = input();
        let mut trusted = TrustedInventory {
            table_uuid: input.table_uuid,
            snapshot_id: snapshot,
            schema_id: 2,
            metadata_identity: input.metadata_identity.as_ref().unwrap(),
            sha256: digest,
            tasks: 3,
        };
        opened.check_inventory(&trusted, [2, 3]).unwrap();
        trusted.snapshot_id = other;
        assert_eq!(
            opened.check_inventory(&trusted, [2, 3]),
            Err(Refusal::PinMismatch)
        );
    }
}

#[test]
fn the_inventory_bytes_follow_the_specification() {
    let (files, deletes) = inventory_files();
    let bytes = inventory(&files, &deletes).unwrap();
    assert_eq!(bytes, hex(&fixture("inventory_hex")));
    // Moving a file between the lists or changing the order changes the bytes.
    let [first, second, third] = files;
    assert_ne!(inventory(&[second, first, third], &deletes).unwrap(), bytes);
    let [vector, other] = deletes;
    assert_ne!(inventory(&files, &[other, vector]).unwrap(), bytes);
    assert_ne!(
        inventory(&[first, second, third, vector.file], &[other]).unwrap(),
        bytes
    );
}

/// Deliberately break `ExactSizeIterator`'s promise in either direction.
struct Advertised<I>(I, usize);

impl<I: Iterator> Iterator for Advertised<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        self.1 = self.1.saturating_sub(1);
        self.0.next()
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.1, Some(self.1))
    }
}

impl<I: Iterator> ExactSizeIterator for Advertised<I> {}

#[test]
fn invalid_data_never_initializes_the_delete_iterator() {
    struct Deletes;
    impl IntoIterator for Deletes {
        type Item = InventoryDelete<'static>;
        type IntoIter = std::iter::Empty<Self::Item>;

        fn into_iter(self) -> Self::IntoIter {
            panic!("initialized deletes after invalid data");
        }
    }
    for count in [0, 2] {
        let result = write_inventory(
            input().table_uuid,
            9_007_199_254_740_993,
            2,
            Advertised([data("one", Some(1), 1)].into_iter(), count),
            Deletes,
            |_| (),
        );
        assert_eq!(result, Err(Refusal::InvalidInventory));
    }
}

#[test]
fn inventory_counts_match_the_entries_streamed() {
    let (files, deletes) = inventory_files();
    let write = |tasks, removals| {
        let mut data = files.into_iter();
        let mut drop_files = deletes.into_iter();
        let mut bytes = Vec::new();
        let result = write_inventory(
            input().table_uuid,
            9_007_199_254_740_993,
            2,
            Advertised(&mut data, tasks),
            Advertised(&mut drop_files, removals),
            |part| bytes.extend_from_slice(part),
        );
        assert_eq!(
            result,
            Err(Refusal::InvalidInventory),
            "{tasks}, {removals}"
        );
        (bytes, data.len(), drop_files.len())
    };
    // Pull the first unexpected item without emitting it or reading further.
    let mut prefix = inventory(&files[..1], &[]).unwrap();
    prefix.truncate(prefix.len() - 8); // omit the delete count
    assert_eq!(write(1, 2), (prefix, 1, 2));
    let data_only = inventory(&files, &[]).unwrap();
    assert_eq!(write(3, 0), (data_only.clone(), 0, 1));

    // A short data list must not consume any delete entries.
    assert_eq!(write(4, 2).2, 2);
    assert_eq!(write(3, 3).2, 0);

    // An unrepresentable count must not reach the sink or start its list.
    if let Ok(overflow) = usize::try_from(1_u64 << 63) {
        let mut header = inventory(&[], &[]).unwrap();
        header.truncate(header.len() - 16);
        assert_eq!(write(overflow, 2), (header, 3, 2));
        let mut prefix = data_only;
        prefix.truncate(prefix.len() - 8);
        assert_eq!(write(3, overflow), (prefix, 0, 2));
    }
}

/// A real negative number must not read as the -1 of an absent one.
#[test]
fn a_negative_size_offset_or_length_is_refused() {
    let good = InventoryDelete {
        file: data("d", Some(1), 1),
        content_offset: Some(0),
        content_length: Some(0),
    };
    for value in [-1, i64::MIN] {
        let bad = Some(value);
        let file = data("d", bad, 1);
        assert_eq!(inventory(&[file], &[]), Err(Refusal::InvalidInventory));
        for delete in [
            InventoryDelete { file, ..good },
            InventoryDelete {
                content_offset: bad,
                ..good
            },
            InventoryDelete {
                content_length: bad,
                ..good
            },
        ] {
            assert_eq!(inventory(&[], &[delete]), Err(Refusal::InvalidInventory));
        }
    }
    inventory(&[good.file], &[good]).unwrap();
}

#[test]
fn every_refusal_has_a_stable_code_and_names_only_its_check() {
    let all = [
        (Refusal::InvalidTag, "invalid_tag"),
        (Refusal::InvalidUnit, "invalid_unit"),
        (Refusal::UnsupportedContract, "unsupported_contract"),
        (Refusal::WrongAudience, "wrong_audience"),
        (Refusal::StaleEpoch, "stale_epoch"),
        (Refusal::Expired, "expired"),
        (Refusal::Denied, "denied"),
        (Refusal::ChangedBinding, "changed_binding"),
        (Refusal::Unavailable, "unavailable"),
        (Refusal::EvidenceMismatch, "evidence_mismatch"),
        (Refusal::ProjectionMismatch, "projection_mismatch"),
        (Refusal::PinMismatch, "pin_mismatch"),
        (Refusal::InvalidInventory, "invalid_inventory"),
        (Refusal::InventoryMismatch, "inventory_mismatch"),
        (Refusal::MisalignedInterval, "misaligned_interval"),
        (Refusal::MixedUnits, "mixed_units"),
        (Refusal::DuplicatePartition, "duplicate_partition"),
        (Refusal::CoverageOverlap, "coverage_overlap"),
        (Refusal::CoverageGap, "coverage_gap"),
    ];
    let mut texts = std::collections::BTreeSet::new();
    for (refusal, code) in all {
        assert_eq!(refusal.code(), code);
        assert!(texts.insert(refusal.to_string()), "{code}");
    }
}

/// Claims can be read only after the tag was judged, and a unit exists only
/// after its rules were. If one of these conversions appears, two impls apply
/// and this file no longer compiles.
#[test]
fn no_unit_can_be_built_around_its_checks() {
    trait Closed<Marker> {
        fn check() {}
    }
    struct Read;
    struct Converted;
    struct Defaulted;
    impl<T> Closed<()> for T {}
    impl<T: serde::de::DeserializeOwned> Closed<Read> for T {}
    impl<T: From<ScanUnitClaims>> Closed<Converted> for T {}
    impl<T: Default> Closed<Defaulted> for T {}

    // Claims convert from themselves, so only reading them is excluded.
    trait Unread<Marker> {
        fn check() {}
    }
    impl<T> Unread<()> for T {}
    impl<T: serde::de::DeserializeOwned> Unread<Read> for T {}

    <ScanUnit as Closed<_>>::check();
    <SealedScanUnit as Closed<_>>::check();
    <ScanUnitClaims as Unread<_>>::check();
}

#[test]
fn replay_dispatch_with_recorded_tile_boundaries() {
    let case = dispatch::tile_case();
    // Fixed test facts. The planner suite separately reconstructs this digest
    // from the data and delete files and computes the ends from the sizes.
    let expected = ScanUnitClaims {
        predicate: None,
        inventory: hex("4f3bed43bd8da05ea84b088b38546df5615e1917b899ceb67f4083f33e1b3c37")
            .try_into()
            .unwrap(),
        tasks: 14,
        end: 14,
        target_file_bytes: 10,
        ..claims()
    };
    assert_eq!(case.unit.claims(), &expected);
    assert_eq!(case.sizes.len(), 14);
    assert_eq!(case.ends, [2, 4, 5, 6, 7, 8, 9, 10, 11, 12, 14]);
    let trusted = TrustedInventory {
        table_uuid: expected.input.table_uuid,
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: expected.input.metadata_identity.as_ref().unwrap(),
        sha256: expected.inventory,
        tasks: expected.tasks,
    };
    case.unit
        .check_inventory(&trusted, case.ends.iter().copied())
        .unwrap();
    dispatch::replay_dispatches(case.unit.claims(), &trusted, &case.ends);
    dispatch::replay_statement(case.unit.claims(), &trusted, &case.ends);
}
