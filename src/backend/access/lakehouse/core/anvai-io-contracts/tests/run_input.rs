//! The JSON of run requests and records. Hosts store these bytes and compare
//! their digests, so both the text and every refusal are fixed here.
use anvai_io_contracts::run_input::{
    MetadataIdentity, RecordWire, ReleaseWire, RequestWire, ResolutionSource, RunInput,
    RunInputError, Selection, SnapshotPin,
};
use serde::de::DeserializeOwned;
use std::fmt::Debug;

const HASH: &str = "d2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ea";
const INPUT: &str = r#"{"resolved_by":"catalog","authority":"warehouse-a","profile":"local-v1","binding_id":"orders-a","generation":7,"table_uuid":"ea230505-d856-4ebe-9f70-09f007f68e4c","ref":"main","field_ids":[7],"snapshot_id":"9007199254740993","schema_id":2,"metadata_identity":{"kind":"sha256","value":"d2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ea"}}"#;
const RELEASE: &str = r#"{"kind":"release","publisher":"p","name":"n","revision":"r"}"#;

fn request(raw: &str) -> Result<(), RunInputError> {
    RequestWire::decode(raw.as_bytes()).map(drop)
}

/// The text the decoded record is written as.
fn record(raw: &str) -> Result<String, RunInputError> {
    let record = RecordWire::decode(raw.as_bytes())?;
    Ok(serde_json::to_string(&record).unwrap())
}

fn record_text(selection: &str, input: &str) -> String {
    format!(
        r#"{{"version":1,"installation":"tenant-a","run_id":"nightly-17","intent_sha256":"{HASH}","selection":{selection},"inputs":{{"orders":{input}}}}}"#
    )
}

fn request_text(selection: &str, input: &str) -> String {
    format!(r#"{{"version":1,"selection":{selection},"inputs":{{"orders":{input}}}}}"#)
}

/// Replace the only occurrence, so that a stale case cannot pass.
fn edit(text: &str, from: &str, to: &str) -> String {
    assert_eq!(text.matches(from).count(), 1, "{from} in {text}");
    text.replace(from, to)
}

fn without(text: &str, members: &[&str]) -> String {
    members
        .iter()
        .fold(text.to_owned(), |t, member| edit(&t, member, ""))
}

fn refusal<T: DeserializeOwned + Debug>(raw: &str) -> String {
    serde_json::from_str::<T>(raw).unwrap_err().to_string()
}

const SCHEMA: &str = r#","schema_id":2"#;
const PIN: &str = r#","snapshot_id":"9007199254740993""#;

fn witness() -> String {
    format!(r#","metadata_identity":{{"kind":"sha256","value":"{HASH}"}}"#)
}

#[test]
fn records_are_written_byte_for_byte() {
    let hash = format!(r#"{{"kind":"sha256","value":"{HASH}"}}"#);
    let list = format!(r#"{{"kind":"manifest_list_sha256","value":"{HASH}"}}"#);
    let revision = r#"{"kind":"provider_revision","value":"etag-7"}"#;
    let limits = edit(INPUT, ":7,", ":9223372036854775807,");
    let limits = edit(&limits, "[7]", "[2147483647,1,1]");
    let limits = edit(&limits, r#""schema_id":2"#, r#""schema_id":2147483647"#);
    for (selection, input) in [
        (r#"{"kind":"exact"}"#, INPUT.to_owned()),
        (r#"{"kind":"current"}"#, INPUT.to_owned()),
        (RELEASE, INPUT.to_owned()),
        (r#"{"kind":"exact"}"#, limits),
        (
            r#"{"kind":"exact"}"#,
            edit(INPUT, "catalog", "static_metadata"),
        ),
        (r#"{"kind":"exact"}"#, edit(INPUT, &hash, &list)),
        (r#"{"kind":"exact"}"#, edit(INPUT, &hash, revision)),
        (
            r#"{"kind":"exact"}"#,
            edit(INPUT, r#""9007199254740993""#, "null"),
        ),
    ] {
        let text = record_text(selection, &input);
        assert_eq!(record(&text).unwrap(), text);
    }
    // Aliases are written in order, whatever order they came in.
    let two = record_text(r#"{"kind":"exact"}"#, INPUT);
    let zebra_first = edit(
        &two,
        r#"{"orders":"#,
        &format!(r#"{{"zebra":{INPUT},"orders":"#),
    );
    let sorted = edit(&two, "}}}}", &format!(r#"}}}},"zebra":{INPUT}}}}}"#));
    assert_eq!(record(&zebra_first).unwrap(), sorted);
}

#[test]
fn an_input_omits_what_the_request_leaves_open() {
    let open = without(INPUT, &[PIN, SCHEMA, &witness()]);
    let input: RunInput = serde_json::from_str(&open).unwrap();
    assert_eq!(input.resolved_by, ResolutionSource::Catalog);
    assert_eq!(input.snapshot_id, SnapshotPin::Unspecified);
    assert_eq!((input.schema_id, &input.metadata_identity), (None, &None));
    assert_eq!(serde_json::to_string(&input).unwrap(), open);
}

#[test]
fn snapshot_ids_are_canonical_decimal_strings() {
    for id in [i64::MIN, -(1 << 53) - 1, -1, 0, 1, (1 << 53) + 1, i64::MAX] {
        let text = format!("\"{id}\"");
        let pin: SnapshotPin = serde_json::from_str(&text).unwrap();
        assert_eq!(pin, SnapshotPin::Id(id));
        assert_eq!(serde_json::to_string(&pin).unwrap(), text);
    }
    assert_eq!(
        serde_json::from_str::<SnapshotPin>("null").unwrap(),
        SnapshotPin::Empty
    );
    assert_eq!(serde_json::to_string(&SnapshotPin::Empty).unwrap(), "null");
    assert_eq!(SnapshotPin::default(), SnapshotPin::Unspecified);
    assert_eq!(
        serde_json::to_string(&SnapshotPin::Unspecified)
            .unwrap_err()
            .to_string(),
        "unspecified snapshot ID"
    );
    for raw in [
        "",
        "+7",
        "-0",
        "01",
        " 1",
        "1.0",
        "9223372036854775808",
        "-9223372036854775809",
    ] {
        assert!(
            refusal::<SnapshotPin>(&format!("\"{raw}\"")).starts_with("invalid snapshot ID"),
            "{raw}"
        );
    }
    assert!(refusal::<SnapshotPin>("7").starts_with("invalid type: integer `7`"));
}

#[test]
fn each_part_names_what_it_refuses() {
    for (raw, text) in [
        (r#""rest""#, "invalid resolution source"),
        ("0", "invalid type: integer `0`, expected a string"),
    ] {
        assert!(refusal::<ResolutionSource>(raw).starts_with(text), "{raw}");
    }
    for (raw, text) in [
        (
            r#"{"kind":"md5","value":"x"}"#,
            "invalid metadata identity kind",
        ),
        (r#"{"kind":"sha256"}"#, "missing field `value`"),
        (r#"{"value":"x"}"#, "missing field `kind`"),
        (
            r#"{"kind":"sha256","value":"x","token":0}"#,
            "unknown field `token`, expected `kind` or `value`",
        ),
        (
            r#"{"kind":"sha256","value":"x","value":"y"}"#,
            "duplicate field `value`",
        ),
        (
            r#"["sha256","x"]"#,
            "invalid type: sequence, expected a JSON object",
        ),
    ] {
        assert!(refusal::<MetadataIdentity>(raw).starts_with(text), "{raw}");
    }
    for (raw, text) in [
        (
            r#"{"kind":"latest"}"#,
            "unknown variant `latest`, expected one of `exact`, `current`, `release`",
        ),
        ("{}", "missing field `kind`"),
        (
            r#"{"kind":"exact","name":"n"}"#,
            "unknown field `name`, there are no fields",
        ),
        (
            r#"{"kind":"release","name":"n"}"#,
            "missing field `publisher`",
        ),
        (
            r#"{"kind":"release","publisher":"p"}"#,
            "missing field `name`",
        ),
    ] {
        assert!(refusal::<Selection>(raw).starts_with(text), "{raw}");
    }
    for (from, to, text) in [
        (
            r#""generation":7"#,
            r#""generation":7,"token":0"#,
            "unknown field `token`, expected one of `resolved_by`, `authority`, `profile`, \
             `binding_id`, `generation`, `table_uuid`, `ref`, `field_ids`, `snapshot_id`, \
             `schema_id`, `metadata_identity`",
        ),
        (
            r#""generation":7"#,
            r#""generation":7,"generation":7"#,
            "duplicate field `generation`",
        ),
        ("ea230505-", "EA230505-", "invalid table UUID"),
        (
            "ea230505-d856-4ebe-9f70-09f007f68e4c",
            "ea230505d8564ebe9f7009f007f68e4c",
            "invalid table UUID",
        ),
        (
            r#""schema_id":2"#,
            r#""schema_id":null"#,
            "invalid type: null, expected i32",
        ),
    ] {
        let said = refusal::<RunInput>(&edit(INPUT, from, to));
        assert!(said.starts_with(text), "{said}");
    }
}

#[test]
fn every_required_member_is_required() {
    let exact = r#"{"kind":"exact"}"#;
    for member in [
        r#""resolved_by":"catalog","#,
        r#""authority":"warehouse-a","#,
        r#""profile":"local-v1","#,
        r#""binding_id":"orders-a","#,
        r#""generation":7,"#,
        r#""table_uuid":"ea230505-d856-4ebe-9f70-09f007f68e4c","#,
        r#""ref":"main","#,
        r#""field_ids":[7],"#,
    ] {
        let bad = without(INPUT, &[member]);
        let bad = record(&record_text(exact, &bad));
        assert_eq!(bad, Err(RunInputError::InvalidWire), "{member}");
    }
    let digest = format!(r#""intent_sha256":"{HASH}","#);
    for member in [
        r#""version":1,"#,
        r#""installation":"tenant-a","#,
        r#""run_id":"nightly-17","#,
        &digest,
        r#""selection":{"kind":"exact"},"#,
    ] {
        let bad = record(&without(&record_text(exact, INPUT), &[member]));
        assert_eq!(bad, Err(RunInputError::InvalidWire), "{member}");
    }
    let wanted = without(INPUT, &[SCHEMA]);
    for member in [r#""version":1,"#, r#""selection":{"kind":"exact"},"#] {
        let bad = request(&without(&request_text(exact, &wanted), &[member]));
        assert_eq!(bad, Err(RunInputError::InvalidWire), "{member}");
    }
}

/// Each edit breaks one rule of an otherwise valid request and record.
#[test]
fn both_wires_refuse_the_same_values() {
    let exact = r#"{"kind":"exact"}"#;
    let chosen = record_text(exact, INPUT);
    let wanted = request_text(exact, &without(INPUT, &[SCHEMA]));
    record(&chosen).unwrap();
    request(&wanted).unwrap();
    let unsupported = Err(RunInputError::UnsupportedVersion);
    let invalid = Err(RunInputError::InvalidWire);
    let short = &HASH[1..];
    let upper = HASH.to_uppercase();
    let orders = &chosen[chosen.find(r#"{"orders":"#).unwrap()..chosen.len() - 1];
    for (from, to, wrong) in [
        (r#""version":1"#, r#""version":0"#, &unsupported),
        (r#""version":1"#, r#""version":2"#, &unsupported),
        (r#""version":1"#, r#""version":-1"#, &invalid),
        (r#""version":1"#, r#""version":2,"extra":0"#, &invalid),
        (r#""version":1"#, r#""version":1,"extra":0"#, &invalid),
        (r#""version":1"#, r#""version":1,"version":1"#, &invalid),
        ("warehouse-a", "", &invalid),
        ("local-v1", " \\t", &invalid),
        ("orders-a", "\\u001c\\u001f", &invalid),
        (r#""ref":"main""#, "\"ref\":\"\u{2003}\"", &invalid),
        (r#""orders":"#, r#""":"#, &invalid),
        (r#""generation":7"#, r#""generation":0"#, &invalid),
        (r#""generation":7"#, r#""generation":-1"#, &invalid),
        ("[7]", "[7,0]", &invalid),
        ("[7]", "[-1]", &invalid),
        ("[7]", "[2147483648]", &invalid),
        (r#""catalog""#, r#""rest""#, &invalid),
        (
            r#""sha256","value":"d2"#,
            r#""sha256","value":"g2"#,
            &invalid,
        ),
        (HASH_VALUE, &format!(r#""value":"{short}""#), &invalid),
        (HASH_VALUE, &format!(r#""value":"{upper}""#), &invalid),
        (
            &witness()[1..],
            r#""metadata_identity":{"kind":"provider_revision","value":" "}"#,
            &invalid,
        ),
        (PIN, "", &invalid),
    ] {
        assert_eq!(&record(&edit(&chosen, from, to)).map(drop), wrong, "{to}");
        assert_eq!(&request(&edit(&wanted, from, to)), wrong, "{to}");
    }
    assert_eq!(record(&edit(&chosen, orders, "{}")).map(drop), invalid);
    assert_eq!(request(&request_text(exact, "[]")), invalid);
    assert_eq!(
        request(r#"{"version":1,"selection":{"kind":"exact"},"inputs":{}}"#),
        invalid
    );
    // An empty table has no manifest list to name.
    let empty = |text: &str| {
        let text = edit(text, r#""9007199254740993""#, "null");
        edit(&text, r#""sha256""#, r#""manifest_list_sha256""#)
    };
    assert_eq!(record(&empty(&chosen)).map(drop), invalid);
    assert_eq!(request(&empty(&wanted)), invalid);
    // One document, nothing after it, and an object at the top.
    for raw in [
        format!("{wanted} {{}}"),
        format!("[{wanted}]"),
        String::new(),
    ] {
        assert_eq!(request(&raw), invalid, "{raw}");
    }
    request(&format!(" {wanted}\n")).unwrap();
}

const HASH_VALUE: &str =
    r#""value":"d2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ead2ea""#;

#[test]
fn only_a_record_carries_the_resolved_facts() {
    let exact = r#"{"kind":"exact"}"#;
    let invalid = Err(RunInputError::InvalidWire);
    let chosen = record_text(exact, INPUT);
    for member in [SCHEMA, PIN, &witness()] {
        let bad = record(&without(&chosen, &[member])).map(drop);
        assert_eq!(bad, invalid, "{member}");
    }
    for (from, to) in [
        ("tenant-a", " "),
        ("nightly-17", ""),
        (r#""intent_sha256":"d"#, r#""intent_sha256":"D"#),
        (r#""schema_id":2"#, r#""schema_id":-1"#),
    ] {
        assert_eq!(record(&edit(&chosen, from, to)).map(drop), invalid, "{to}");
    }
    assert_eq!(request(&request_text(exact, INPUT)), invalid);
}

/// What a request may already name depends on how the host shall select.
#[test]
fn a_request_names_only_what_its_selection_leaves_to_it() {
    let invalid = Err(RunInputError::InvalidWire);
    let exact = r#"{"kind":"exact"}"#;
    let named = without(INPUT, &[SCHEMA]);
    let unproven = without(&named, &[&witness()]);
    let open = without(&unproven, &[PIN]);
    let proven = without(&named, &[PIN]);
    let fixed = |input: &str| edit(input, r#""catalog""#, r#""static_metadata""#);
    for (selection, input, good) in [
        (exact, named.clone(), true),
        (exact, unproven.clone(), true),
        (exact, open.clone(), false),
        (exact, fixed(&named), true),
        // A static export has no catalog to vouch for the pin.
        (exact, fixed(&unproven), false),
        (r#"{"kind":"current"}"#, open.clone(), true),
        (r#"{"kind":"current"}"#, unproven.clone(), false),
        (r#"{"kind":"current"}"#, proven.clone(), false),
        (r#"{"kind":"current"}"#, fixed(&open), false),
        (RELEASE, open.clone(), true),
        (RELEASE, fixed(&open), true),
        (RELEASE, unproven, false),
        (RELEASE, proven, false),
    ] {
        let said = request(&request_text(selection, &input));
        assert_eq!(
            said,
            if good { Ok(()) } else { invalid },
            "{selection} {input}"
        );
    }
    // An absent witness and an explicit null are different values.
    let null = edit(&named, &witness(), r#","metadata_identity":null"#);
    assert_eq!(request(&request_text(exact, &null)), invalid);
    for kind in ["manifest_list_sha256", "provider_revision"] {
        let other = edit(&fixed(&named), r#""sha256""#, &format!("\"{kind}\""));
        assert_eq!(request(&request_text(exact, &other)), invalid, "{kind}");
    }
    let moving = r#"{"kind":"release","publisher":"p","name":"n"}"#;
    request(&request_text(moving, &open)).unwrap();
    assert_eq!(record(&record_text(moving, INPUT)).map(drop), invalid);
    for (from, to) in [
        (r#""publisher":"p""#, r#""publisher":"""#),
        (r#""name":"n""#, r#""name":" ""#),
        (r#""revision":"r""#, r#""revision":"""#),
        (r#""revision":"r""#, r#""revision":null"#),
    ] {
        let selection = edit(RELEASE, from, to);
        let said = request(&request_text(&selection, &open));
        assert_eq!(said, invalid, "{to}");
        assert_eq!(record(&record_text(&selection, INPUT)).map(drop), invalid);
    }
}

/// Compare the record with the request, given the digest the record expects.
fn assigned(wanted: &str, chosen: &str) -> Result<(), RunInputError> {
    let request = RequestWire::decode(wanted.as_bytes()).unwrap();
    RecordWire::decode(chosen.as_bytes())
        .unwrap()
        .verify_assignment(&request, HASH, "tenant-a", "nightly-17")
}

#[test]
fn a_requested_empty_table_never_matches_a_snapshot() {
    let exact = r#"{"kind":"exact"}"#;
    let empty = |input: &str| edit(input, r#""9007199254740993""#, "null");
    let wanted = request_text(exact, &empty(&without(INPUT, &[SCHEMA])));
    assigned(&wanted, &record_text(exact, &empty(INPUT))).unwrap();
    assert_eq!(
        assigned(&wanted, &record_text(exact, INPUT)),
        Err(RunInputError::SelectionMismatch)
    );
}

#[test]
fn a_release_without_a_revision_still_names_its_publisher() {
    let open = without(INPUT, &[PIN, SCHEMA, &witness()]);
    let moving = edit(RELEASE, r#","revision":"r""#, "");
    let wanted = request_text(&moving, &open);
    assigned(&wanted, &record_text(RELEASE, INPUT)).unwrap();
    for (from, to) in [
        (r#""publisher":"p""#, r#""publisher":"other""#),
        (r#""name":"n""#, r#""name":"weekly""#),
    ] {
        let other = edit(RELEASE, from, to);
        assert_eq!(
            assigned(&wanted, &record_text(&other, INPUT)),
            Err(RunInputError::SelectionMismatch),
            "{to}"
        );
    }
}

/// Only `decode` may build a wire, because a derived reader skips the rules.
/// If one of them gains `Deserialize`, both impls apply and this file no
/// longer compiles.
#[test]
fn no_wire_can_be_read_around_its_rules() {
    trait NotRead<Marker> {
        fn check() {}
    }
    struct Readable;
    impl<T> NotRead<()> for T {}
    impl<T: DeserializeOwned> NotRead<Readable> for T {}

    <RequestWire as NotRead<_>>::check();
    <RecordWire as NotRead<_>>::check();
    <ReleaseWire as NotRead<_>>::check();
}

/// The private shape must not show in what a host logs.
#[test]
fn debug_prints_a_wire_as_one_struct() {
    let exact = r#"{"kind":"exact"}"#;
    let wanted = request_text(exact, &without(INPUT, &[SCHEMA]));
    let wanted = RequestWire::decode(wanted.as_bytes()).unwrap();
    assert!(format!("{wanted:?}").starts_with("RequestWire { version: 1, selection: Exact"));
    let chosen = RecordWire::decode(record_text(exact, INPUT).as_bytes()).unwrap();
    assert!(format!("{chosen:?}").starts_with("RecordWire { version: 1, installation:"));
}

#[test]
fn refusals_say_what_kind_of_check_failed() {
    for (error, text) in [
        (RunInputError::InvalidWire, "invalid run input"),
        (
            RunInputError::UnsupportedVersion,
            "unsupported run input version",
        ),
        (RunInputError::RunKeyMismatch, "run key mismatch"),
        (RunInputError::IntentMismatch, "request digest mismatch"),
        (
            RunInputError::SelectionMismatch,
            "selected inputs differ from request",
        ),
        (
            RunInputError::ReleaseMismatch,
            "selected inputs differ from publisher release",
        ),
    ] {
        assert_eq!(error.to_string(), text);
    }
}

/// The shape is checked first and the values second. The host judges the
/// record in between, so a refusal must come from the same step as before.
#[test]
fn a_release_manifest_is_checked_in_two_steps() {
    let member = format!(
        r#"{{"authority":"a","table_uuid":"ea230505-d856-4ebe-9f70-09f007f68e4c","ref":"main","snapshot_id":"9007199254740993","schema_id":0,"metadata_identity":{{"kind":"sha256","value":"{HASH}"}}}}"#
    );
    let good = format!(
        r#"{{"version":1,"kind":"release","publisher":"p","name":"n","revision":"r","members":{{"orders":{member}}}}}"#
    );
    let checked = |raw: &str| ReleaseWire::decode(raw.as_bytes()).unwrap().validate();
    let release = checked(&good).unwrap();
    assert_eq!(release.publisher, "p");
    assert_eq!(release.name, "n");
    assert_eq!(release.revision, "r");
    let orders = &release.members["orders"];
    assert_eq!(orders.authority, "a");
    assert_eq!(orders.reference, "main");
    assert_eq!(orders.snapshot_id, Some(9_007_199_254_740_993));
    assert_eq!(orders.schema_id, 0);
    assert_eq!(
        orders.table_uuid.to_string(),
        "ea230505-d856-4ebe-9f70-09f007f68e4c"
    );
    assert_eq!(
        orders.metadata_identity,
        MetadataIdentity::Sha256(HASH.into())
    );
    let empty = edit(&good, r#""9007199254740993""#, "null");
    assert_eq!(checked(&empty).unwrap().members["orders"].snapshot_id, None);

    for (from, to) in [
        (r#""version":1"#, r#""version":1,"extra":0"#),
        (r#""version":1,"#, ""),
        (r#""kind":"release","#, ""),
        (r#""name":"n","#, ""),
        (r#""schema_id":0"#, r#""schema_id":0,"extra":0"#),
        (r#""schema_id":0,"#, ""),
        (r#""snapshot_id":"9007199254740993","#, ""),
        (r#""9007199254740993""#, "9007199254740993"),
        ("ea230505-", "EA230505-"),
        (&member, "[]"),
        (
            r#"{"orders":"#,
            &format!(r#"{{"orders":{member},"orders":"#),
        ),
    ] {
        let said = ReleaseWire::decode(edit(&good, from, to).as_bytes()).err();
        assert_eq!(said, Some(RunInputError::InvalidWire), "{to}");
    }
    let invalid = RunInputError::InvalidWire;
    for (from, to, wrong) in [
        (
            r#""version":1"#,
            r#""version":2"#,
            RunInputError::UnsupportedVersion,
        ),
        (r#""kind":"release""#, r#""kind":"draft""#, invalid),
        (&member, "", invalid),
        (r#""orders""#, r#"" ""#, invalid),
        (r#""authority":"a""#, r#""authority":"""#, invalid),
        (r#""ref":"main""#, r#""ref":" ""#, invalid),
        (r#""schema_id":0"#, r#""schema_id":-1"#, invalid),
        (r#""value":"d2"#, r#""value":"D2"#, invalid),
    ] {
        let mut bad = edit(&good, from, to);
        if to.is_empty() {
            bad = edit(&bad, r#"{"orders":}"#, "{}");
        }
        assert_eq!(checked(&bad).err(), Some(wrong), "{to}");
    }
    let unlisted = edit(&empty, r#""sha256""#, r#""manifest_list_sha256""#);
    assert_eq!(checked(&unlisted).err(), Some(invalid));
}
