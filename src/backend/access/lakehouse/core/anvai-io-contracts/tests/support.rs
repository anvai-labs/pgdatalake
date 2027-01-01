//! The support record against the portable examples.
use anvai_io_contracts::support::{
    SupportRecord, SupportRefusal, MAX_SUPPORT_RECORD_BYTES, SUPPORT_RECORD_VERSION,
};
use serde::Deserialize;
use std::collections::BTreeSet;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Examples {
    accepted: Vec<Accepted>,
    refused: Vec<Refused>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Accepted {
    id: String,
    record: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Refused {
    id: String,
    record: String,
    code: String,
}

fn examples() -> Examples {
    serde_json::from_str(include_str!("fixtures/support-record-v1.json")).unwrap()
}

#[test]
fn accepted_records_keep_their_exact_text() {
    let examples = examples();
    assert_eq!(examples.accepted.len(), 4);
    for case in &examples.accepted {
        let record = SupportRecord::decode(case.record.as_bytes()).expect(&case.id);
        assert_eq!(
            record.encode().unwrap(),
            case.record.as_bytes(),
            "{}",
            case.id
        );
    }
}

#[test]
fn malformed_records_are_refused_by_code() {
    let examples = examples();
    let ids: BTreeSet<_> = examples.refused.iter().map(|case| &case.id).collect();
    assert_eq!((ids.len(), examples.refused.len()), (26, 26));
    for case in &examples.refused {
        let refusal = SupportRecord::decode(case.record.as_bytes()).expect_err(&case.id);
        assert_eq!(refusal.code(), case.code, "{}", case.id);
    }
}

#[test]
fn a_record_has_a_size_limit() {
    assert_eq!(SUPPORT_RECORD_VERSION, 1);
    let mut text = examples().accepted[1].record.clone();
    text.push_str(&" ".repeat(MAX_SUPPORT_RECORD_BYTES - text.len()));
    assert!(SupportRecord::decode(text.as_bytes()).is_ok());
    text.push(' ');
    assert_eq!(
        SupportRecord::decode(text.as_bytes()),
        Err(SupportRefusal::InvalidRecord)
    );
}
