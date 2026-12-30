//! Predicates travel to parallel workers as JSON, so their shape is contract, like the rules that decide what they mean.
use anvai_io_contracts::metadata::Schema;
use anvai_io_contracts::predicate::{
    bind, IntegerBuildDomain, IntegerComparison, IntegerCondition, IntegerPredicate, IntegerSet,
    ScanPredicate,
};
use anvai_io_contracts::read_policy::ReadWindowGrowth;
use serde_json::json;

fn set(keys: &[i64]) -> IntegerSet {
    IntegerSet::try_from(keys.to_vec()).unwrap()
}

#[test]
fn every_predicate_keeps_its_json() {
    let field = || "c".to_owned();
    let member = || ScanPredicate::IntegerIn {
        field: field(),
        keys: set(&[9, i64::MIN, 9, i64::MAX]),
    };
    for (predicate, text) in [
        (
            ScanPredicate::Eq {
                field: field(),
                value: json!("x"),
            },
            r#"{"Eq":{"field":"c","value":"x"}}"#,
        ),
        (
            ScanPredicate::Lt {
                field: field(),
                value: json!(1.5),
            },
            r#"{"Lt":{"field":"c","value":1.5}}"#,
        ),
        (
            ScanPredicate::Le {
                field: field(),
                value: json!(true),
            },
            r#"{"Le":{"field":"c","value":true}}"#,
        ),
        (
            ScanPredicate::Gt {
                field: field(),
                value: json!(-1),
            },
            r#"{"Gt":{"field":"c","value":-1}}"#,
        ),
        (
            ScanPredicate::Ge {
                field: field(),
                value: json!(i64::MAX),
            },
            r#"{"Ge":{"field":"c","value":9223372036854775807}}"#,
        ),
        (
            member(),
            r#"{"IntegerIn":{"field":"c","keys":[-9223372036854775808,9,9223372036854775807]}}"#,
        ),
        (
            ScanPredicate::PruningOnly(Box::new(ScanPredicate::And(vec![member()]))),
            r#"{"PruningOnly":{"And":[{"IntegerIn":{"field":"c","keys":[-9223372036854775808,9,9223372036854775807]}}]}}"#,
        ),
        (ScanPredicate::And(vec![]), r#"{"And":[]}"#),
    ] {
        assert_eq!(serde_json::to_string(&predicate).unwrap(), text);
        let read: ScanPredicate = serde_json::from_str(text).unwrap();
        assert_eq!(read, predicate);
    }
}

#[test]
fn only_coverage_predicates_are_pruning_only() {
    let row = || ScanPredicate::Eq {
        field: "c".into(),
        value: json!(1),
    };
    let coverage = || ScanPredicate::PruningOnly(Box::new(row()));
    let member = ScanPredicate::IntegerIn {
        field: "c".into(),
        keys: set(&[1]),
    };
    assert!(coverage().is_pruning_only() && member.is_pruning_only());
    assert!(ScanPredicate::And(vec![coverage(), member]).is_pruning_only());
    assert!(!row().is_pruning_only());
    assert!(!ScanPredicate::And(vec![coverage(), row()]).is_pruning_only());
    assert!(!ScanPredicate::And(vec![]).is_pruning_only());
}

/// Binary search needs sorted keys, also when they come from a worker's plan.
#[test]
fn a_decoded_set_is_sorted_unique_and_bounded() {
    let read = |text: &str| serde_json::from_str::<IntegerSet>(text);
    assert_eq!(read("[3,1,3,2]").unwrap().values(), [1, 2, 3]);
    assert!(read("[]").is_err());
    // The limit applies before duplicates are removed.
    let many = |count: usize| serde_json::to_string(&vec![7; count]).unwrap();
    assert_eq!(read(&many(64)).unwrap().values(), [7]);
    assert!(read(&many(65)).is_err());

    assert_eq!(IntegerSet::from_json(&json!([2, 1])), Some(set(&[1, 2])));
    for refused in [
        json!([]),
        json!(1),
        json!([1, "2"]),
        json!([1.0]),
        json!([null]),
    ] {
        assert_eq!(IntegerSet::from_json(&refused), None, "{refused}");
    }
    assert_eq!(IntegerSet::from_json(&json!(vec![7; 65])), None);
}

#[test]
fn a_set_overlaps_only_ranges_that_hold_a_key() {
    let keys = set(&[i64::MIN, 5, 9]);
    for (lo, hi, expected) in [
        (5, 5, true),
        (6, 8, false),
        (6, 9, true),
        (10, i64::MAX, false),
        (i64::MIN, i64::MIN, true),
        // Reversed bounds prove nothing, so the group is kept.
        (8, 6, true),
    ] {
        assert_eq!(keys.overlaps(lo, hi), expected, "{lo}..={hi}");
    }
}

fn domain(keys: &[i64]) -> IntegerBuildDomain {
    let mut domain = IntegerBuildDomain::default();
    for &key in keys {
        domain.include(key);
    }
    domain
}

#[test]
fn a_build_domain_names_keys_only_when_it_kept_them_all() {
    let shape = |keys: &[i64]| {
        let predicate = domain(keys).pruning_predicate("c")?;
        assert!(predicate.is_pruning_only());
        Some(serde_json::to_string(&predicate).unwrap())
    };
    let range = |lo: i64, hi: i64| {
        Some(format!(
            r#"{{"PruningOnly":{{"And":[{{"Ge":{{"field":"c","value":{lo}}}}},{{"Le":{{"field":"c","value":{hi}}}}}]}}}}"#
        ))
    };
    let sparse = |keys: &str| {
        Some(format!(
            r#"{{"IntegerIn":{{"field":"c","keys":[{keys}]}}}}"#
        ))
    };
    assert_eq!(shape(&[]), None);
    assert_eq!(shape(&[4]), range(4, 4));
    // Without a gap the range already says it all.
    assert_eq!(shape(&[4, 5]), range(4, 5));
    assert_eq!(shape(&[4, 5, 6]), range(4, 6));
    assert_eq!(shape(&[6, 4, 4]), sparse("4,6"));
    assert_eq!(
        shape(&[i64::MAX, i64::MIN]),
        sparse("-9223372036854775808,9223372036854775807")
    );
    // Larger sets travel as a disjunction of existing bounded lists.
    let spread = |count: i64| (0..count).map(|n| n * 2).collect::<Vec<_>>();
    assert!(shape(&spread(64)).unwrap().starts_with(r#"{"IntegerIn""#));
    for count in [65, 256] {
        let keys = spread(count);
        let wire = shape(&keys).unwrap();
        let ScanPredicate::Or(parts) = serde_json::from_str(&wire).unwrap() else {
            panic!("expected chunked membership for {count} keys");
        };
        let mut recovered = Vec::new();
        for part in parts {
            let ScanPredicate::IntegerIn { field, keys } = part else {
                panic!("expected membership");
            };
            assert_eq!(field, "c");
            recovered.extend_from_slice(keys.values());
        }
        assert_eq!(recovered, keys);
    }
    assert_eq!(shape(&spread(257)), range(0, 512));
    // Duplicates count towards the cap as well.
    let mut repeated = vec![1; 256];
    repeated.push(9);
    let full = domain(&repeated);
    assert_eq!((full.keys, full.bounds), (257, Some((1, 9))));
    assert_eq!(shape(&repeated), range(1, 9));
    let given = IntegerBuildDomain::range(2, 8);
    assert_eq!((given.keys, given.bounds), (0, Some((2, 8))));
    assert_eq!(
        serde_json::to_string(&given.pruning_predicate("c").unwrap()).ok(),
        range(2, 8)
    );
}

fn schema(fields: &serde_json::Value) -> Schema {
    serde_json::from_value(json!({"type":"struct","schema-id":0,"fields":fields})).unwrap()
}

#[test]
fn a_filter_binds_by_field_id_or_not_at_all() {
    let table = schema(&json!([
        {"id":1,"name":"n","required":true,"type":"int"},
        {"id":2,"name":"big","required":true,"type":"long"},
        {"id":3,"name":"text","required":true,"type":"string"}]));
    let term = |field_id, test| IntegerPredicate { field_id, test };
    let compare = |op, n| IntegerCondition::Compare(op, n);
    let json = |terms: &[IntegerPredicate]| {
        bind(&table, terms).map(|p| serde_json::to_string(&p).unwrap())
    };
    let all = [
        term(1, compare(IntegerComparison::Eq, 1)),
        term(1, compare(IntegerComparison::Lt, 2)),
        term(1, compare(IntegerComparison::Le, 3)),
        term(2, compare(IntegerComparison::Gt, 4)),
        term(2, compare(IntegerComparison::Ge, 5)),
        term(2, IntegerCondition::Between(6, i64::MAX)),
        term(1, IntegerCondition::In(set(&[8, 7]))),
    ];
    assert_eq!(
        json(&all).unwrap(),
        concat!(
            r#"{"PruningOnly":{"And":[{"Eq":{"field":"n","value":1}},"#,
            r#"{"Lt":{"field":"n","value":2}},{"Le":{"field":"n","value":3}},"#,
            r#"{"Gt":{"field":"big","value":4}},{"Ge":{"field":"big","value":5}},"#,
            r#"{"Ge":{"field":"big","value":6}},{"Le":{"field":"big","value":9223372036854775807}},"#,
            r#"{"IntegerIn":{"field":"n","keys":[7,8]}}]}}"#
        )
    );
    let wide = i64::from(i32::MAX) + 1;
    let equal = |id, n| term(id, compare(IntegerComparison::Eq, n));
    // One term that does not fit declines the whole hint.
    for refused in [
        vec![],
        vec![equal(2, 1); 65],
        vec![equal(2, 1), equal(4, 1)],
        vec![equal(2, 1), equal(3, 1)],
        vec![equal(1, wide)],
        vec![term(1, IntegerCondition::Between(0, wide))],
        vec![term(1, IntegerCondition::Between(-wide - 1, 0))],
        vec![term(1, IntegerCondition::In(set(&[1, wide])))],
    ] {
        assert_eq!(json(&refused), None, "{refused:?}");
    }
    assert!(json(&vec![equal(2, 1); 64]).is_some());
    // An ID or a name that two fields share is ambiguous.
    let field = |id: i64, name: &str| json!({"id":id,"name":name,"required":true,"type":"long"});
    for (other, name) in [(1, "m"), (2, "n")] {
        let table = schema(&json!([field(1, "n"), field(other, name)]));
        assert_eq!(bind(&table, &[equal(1, 1)]), None);
    }
}

#[test]
fn window_growth_keeps_its_names_and_choices() {
    use ReadWindowGrowth::{Auto, Budgeted, Bulk, Off, On};
    assert_eq!(ReadWindowGrowth::default(), Budgeted);
    // (footer first, continued), then (first, eligible, continued) at open.
    for (mode, name, footer, open) in [
        (Off, "off", [false, false], [false, false, false]),
        (On, "on", [false, true], [true, true, true]),
        (Auto, "auto", [false, true], [false, false, true]),
        (Budgeted, "budgeted", [false, true], [false, false, true]),
        (Bulk, "bulk", [true, true], [false, true, true]),
    ] {
        assert_eq!(serde_json::to_value(mode).unwrap(), name);
        assert_eq!(
            serde_json::from_value::<ReadWindowGrowth>(json!(name)).unwrap(),
            mode
        );
        assert_eq!(
            [false, true].map(|c| mode.prefetch_footer(c)),
            footer,
            "{name}"
        );
        let choices = [(false, false), (false, true), (true, false)];
        assert_eq!(
            choices.map(|(c, e)| mode.promote_at_open(c, e)),
            open,
            "{name}"
        );
    }
}
