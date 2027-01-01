//! Design examples for 06h, run against the support record. The profiles,
//! generation labels and event names belong only to this test.
use anvai_io_contracts::run_input::MetadataIdentity;
use anvai_io_contracts::scan_unit::{
    ScanUnitRefusal, SealedScanUnit, TrustedInventory, SCAN_UNIT_VERSION,
};
use anvai_io_contracts::support::{
    admit, BuildIdentity, ReaderProfile, ScanUnitSupport, SupportRecord,
};
use serde::Deserialize;
use std::collections::BTreeMap;

type Profile = BTreeMap<String, String>;
type Pair = (String, u32);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Examples {
    profiles: BTreeMap<String, Profile>,
    pinned_generation: String,
    cases: Vec<Case>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Case {
    id: String,
    request: Pair,
    qualified: Vec<Pair>,
    loaded: Vec<Pair>,
    generation: String,
    tag_accepted: bool,
    grant_live: bool,
    outcome: String,
    events: Vec<String>,
}

fn examples() -> Examples {
    serde_json::from_str(include_str!("fixtures/scan-unit-versions-v1.json")).unwrap()
}

impl Examples {
    fn supports(&self, case: &Case, profile: &Profile) -> bool {
        // A request that lacks a part is not a profile at all.
        let Some(profile) = complete(profile) else {
            return false;
        };
        let qualified = self.record(&self.pinned_generation, &case.qualified);
        let loaded = self.record(&case.generation, &case.loaded);
        admit(&qualified, &loaded, &profile, case.request.1).is_ok()
    }

    fn record(&self, generation: &str, pairs: &[Pair]) -> SupportRecord {
        let mut versions = BTreeMap::<&str, Vec<u32>>::new();
        for (name, version) in pairs {
            versions.entry(name).or_default().push(*version);
        }
        let entries = versions
            .into_iter()
            .map(|(name, versions)| ScanUnitSupport {
                profile: complete(&self.profiles[name]).unwrap(),
                versions,
            })
            .collect();
        // The label g1 stands for the build of commit 1111…, g2 for 2222….
        let digit = generation.strip_prefix('g').unwrap();
        let build = BuildIdentity {
            source_commit: digit.repeat(40),
            settings: "0".repeat(64),
        };
        SupportRecord::new(Some(build), entries).unwrap()
    }
}

fn complete(profile: &Profile) -> Option<ReaderProfile> {
    serde_json::from_value(serde_json::to_value(profile).unwrap()).ok()
}

fn digest(hex: &str) -> [u8; 32] {
    assert_eq!(hex.len(), 64);
    std::array::from_fn(|i| u8::from_str_radix(&hex[2 * i..2 * i + 2], 16).unwrap())
}

// Every request uses the same independently generated v1 unit. The
// illustrative v2 request must not silently turn into a v1 read.
fn replay(
    examples: &Examples,
    case: &Case,
    profile: &Profile,
    events: &mut Vec<&'static str>,
) -> Result<(), &'static str> {
    if !examples.supports(case, profile) {
        return Err("unsupported");
    }
    events.push("dispatch");
    let seed: serde_json::Value =
        serde_json::from_str(include_str!("fixtures/scan-unit-v1.json")).unwrap();
    let bytes = seed["unit"].as_str().unwrap().as_bytes();
    let sealed = SealedScanUnit::new(bytes.to_vec(), vec![1]).unwrap();
    let unit = sealed
        .open("reader-a", |_, _| {
            events.push("tag");
            case.tag_accepted
                .then_some(())
                .ok_or(ScanUnitRefusal::InvalidTag)
        })
        .map_err(ScanUnitRefusal::code)?;
    // open authenticates the exact bytes and only accepts the v1 codec.
    if case.request.1 != SCAN_UNIT_VERSION {
        return Err("version_mismatch");
    }
    events.push("grant");
    if !case.grant_live {
        return Err("revoked");
    }
    unit.check_evidence(Some(digest(seed["predicate_sha256"].as_str().unwrap())))
        .unwrap();
    events.push("resolve");
    // Recorded inventory facts. Resolve and origin are observations of
    // simulated calls, so this replay performs no catalog or storage I/O.
    let trusted = TrustedInventory {
        table_uuid: "ea230505-d856-4ebe-9f70-09f007f68e4c".parse().unwrap(),
        snapshot_id: 9_007_199_254_740_993,
        schema_id: 2,
        metadata_identity: &MetadataIdentity::Sha256("d2ea".repeat(16)),
        sha256: digest(seed["inventory_sha256"].as_str().unwrap()),
        tasks: 3,
    };
    unit.check_inventory(&trusted, [1, 2, 3]).unwrap();
    events.push("origin");
    Ok(())
}

#[test]
fn replay_version_examples() {
    let examples = examples();
    let mut ids = Vec::new();
    for case in &examples.cases {
        let mut events = Vec::new();
        let profile = &examples.profiles[&case.request.0];
        let result = replay(&examples, case, profile, &mut events);
        assert_eq!(result.err().unwrap_or("ready"), case.outcome, "{}", case.id);
        assert_eq!(events, case.events, "{}", case.id);
        ids.push(case.id.as_str());
    }
    assert_eq!(
        ids,
        [
            "match",
            "crossed_executor",
            "crossed_artifact",
            "wrong_route",
            "no_version_range",
            "no_qualification",
            "no_executor_support",
            "another_generation",
            "revoked",
            "tag_before_version",
            "authenticated_version_mismatch",
        ]
    );
}

#[test]
fn every_profile_dimension_is_required() {
    let examples = examples();
    let case = &examples.cases[0];
    let requested = &examples.profiles["A"];
    let mut sibling = requested.clone();
    sibling.insert("storage".into(), "route-b".into());
    assert_ne!(requested, &sibling);
    assert_eq!(sibling, examples.profiles["B"]);
    assert_eq!(requested.len(), 10);
    for field in [
        "target",
        "architecture",
        "binding",
        "operation",
        "resolver",
        "storage",
        "authorization",
        "format",
        "deletes",
        "delivery",
    ] {
        assert_ne!(requested[field], "");
        let mut altered = requested.clone();
        altered.remove(field);
        for replacement in [None, Some("other")] {
            if let Some(value) = replacement {
                altered.insert(field.into(), value.into());
            }
            let mut events = Vec::new();
            assert_eq!(
                replay(&examples, case, &altered, &mut events),
                Err("unsupported"),
                "{field}"
            );
            assert!(events.is_empty(), "{field}");
        }
    }
}
