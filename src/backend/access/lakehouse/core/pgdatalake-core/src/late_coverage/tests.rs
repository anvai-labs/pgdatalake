use super::*;
use anvai_io_plan::top_n::TOP_KEYS_MAX;
use serde_json::json;

fn schema() -> Schema {
    serde_json::from_value(json!({
        "schema-id": 0, "type": "struct", "fields": [
            {"id": 1, "name": "i", "required": false, "type": "int"},
            {"id": 2, "name": "l", "required": false, "type": "long"},
            {"id": 3, "name": "d", "required": false, "type": "date"},
            {"id": 4, "name": "s", "required": false, "type": "string"},
        ]
    }))
    .unwrap()
}

fn order(descending: bool, nulls_first: bool) -> KeyOrder {
    KeyOrder {
        descending,
        nulls_first,
    }
}

/// The range in a hint, and whether NULL passes too.
fn read(late: &LateCoverage) -> (Option<(serde_json::Value, serde_json::Value)>, bool) {
    use ScanPredicate::{And, Ge, IsNull, Le, Or, PruningOnly};
    fn walk(
        hint: &ScanPredicate,
        range: &mut Option<(serde_json::Value, serde_json::Value)>,
        null: &mut bool,
    ) {
        match hint {
            PruningOnly(inner) => walk(inner, range, null),
            Or(parts) => parts.iter().for_each(|part| walk(part, range, null)),
            IsNull { .. } => *null = true,
            And(parts) => {
                let [Ge { value: lo, .. }, Le { value: hi, .. }] = parts.as_slice() else {
                    panic!("not a range: {parts:?}")
                };
                *range = Some((lo.clone(), hi.clone()));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
    let (mut range, mut null) = (None, false);
    let hint = late.hint().expect("a cutoff");
    assert!(hint.is_pruning_only());
    walk(hint, &mut range, &mut null);
    (range, null)
}

#[test]
fn a_cutoff_becomes_a_range_of_its_type_and_order() {
    let schema = schema();
    let day = |days: i64| json!({"date": days});
    for (field, is_date) in [("i", false), ("l", false), ("d", true)] {
        let value = |v: i64| if is_date { day(v) } else { json!(v) };
        let (least, greatest) = if is_date {
            (i64::from(i32::MIN), i64::from(i32::MAX))
        } else {
            (i64::MIN, i64::MAX)
        };
        for nulls_first in [false, true] {
            for (descending, want) in [(false, (least, 8)), (true, (7, greatest))] {
                let mut late = LateCoverage::default();
                assert!(late.start_top(&schema, field, is_date, 2, order(descending, nulls_first)));
                assert!(late.offer_top(&[7], 0));
                assert_eq!(late.install_cutoff(&schema), CutoffChange::Unchanged);
                assert!(late.hint().is_none());
                assert!(late.offer_top(&[8], 0));
                assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
                let want = (value(want.0), value(want.1));
                assert_eq!(
                    read(&late),
                    (Some(want), nulls_first),
                    "{field} {descending}"
                );
                // A row that changes nothing leaves the snapshot alone.
                let before = late.hint().cloned().unwrap();
                assert!(late.offer_top(&[if descending { 1 } else { 90 }], 0));
                assert_eq!(late.install_cutoff(&schema), CutoffChange::Unchanged);
                assert!(Arc::ptr_eq(&before, late.hint().unwrap()));
                // NULL in every place leaves NULL alone, and only where it is first.
                assert!(late.offer_top(&[], 2));
                if nulls_first {
                    assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
                    assert_eq!(read(&late), (None, true));
                } else {
                    assert_eq!(late.install_cutoff(&schema), CutoffChange::Unchanged);
                }
            }
        }
    }
}

#[test]
fn a_newer_cutoff_replaces_the_last_and_a_new_pass_forgets_both() {
    let schema = schema();
    let mut late = LateCoverage::default();
    assert!(late.add_range(&schema, "l", (1, 2), false));
    late.clear();
    assert!(late.start_top(&schema, "i", false, 1, order(false, false)));
    assert!(late.hint().is_none());
    for key in [9, 4] {
        assert!(late.offer_top(&[key], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
        assert_eq!(read(&late), (Some((json!(i64::MIN), json!(key))), false));
    }
    assert!(late.start_top(&schema, "i", false, 1, order(false, false)));
    assert!(late.hint().is_none());
    assert_eq!(late.install_cutoff(&schema), CutoffChange::Unchanged);
    late.offer_top(&[1], 0);
    late.install_cutoff(&schema);
    late.clear();
    assert!(late.hint().is_none());
    assert!(!late.offer_top(&[1], 0));
    assert_eq!(late.install_cutoff(&schema), CutoffChange::Declined);
}

#[test]
fn a_pass_without_a_usable_column_or_bound_does_not_start() {
    let schema = schema();
    for (field, is_date, bound) in [
        ("s", false, 1),
        ("missing", false, 1),
        ("i", true, 1),
        ("d", false, 1),
        ("i", false, 0),
        ("i", false, TOP_KEYS_MAX + 1),
    ] {
        let mut late = LateCoverage::default();
        assert!(late.add_range(&schema, "l", (1, 2), false));
        let before = late.hint().cloned().unwrap();
        assert!(
            !late.start_top(&schema, field, is_date, bound, order(true, true)),
            "{field} {is_date} {bound}"
        );
        assert!(Arc::ptr_eq(&before, late.hint().unwrap()));
        assert!(!late.offer_top(&[1], 0));
    }
}

#[test]
fn a_cutoff_stands_beside_the_ranges_that_came_before_the_first_row() {
    let schema = schema();
    let mut late = LateCoverage::default();
    assert!(late.add_range(&schema, "l", (1, 90), false));
    assert!(late.start_top(&schema, "i", false, 1, order(false, false)));
    // No row, so ranges are still taken.
    assert!(late.offer_top(&[], 0));
    assert!(late.add_range(&schema, "l", (1, 80), false));
    // A row with a NULL key counts as an offer.
    for (keys, nulls) in [(&[1][..], 0), (&[], 1)] {
        let mut late = LateCoverage::default();
        assert!(late.start_top(&schema, "i", false, 1, order(false, true)));
        assert!(late.offer_top(keys, nulls));
        assert!(!late.add_range(&schema, "l", (2, 3), false));
        assert!(late.hint().is_none());
    }
    // One more key set joins the two ranges in each round.
    for parts in [3, 4] {
        let joined = late.hint().cloned().unwrap();
        assert!(late.start_top(&schema, "i", false, 1, order(false, false)));
        assert!(late.offer_top(&[7], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
        assert!(late.offer_top(&[5], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
        let both = late.hint().cloned().unwrap();
        let ScanPredicate::And(all) = &*both else {
            panic!("{both:?}")
        };
        assert_eq!(all.len(), parts);
        let mut cutoff = LateCoverage::default();
        assert!(cutoff.add_range(&schema, "i", (i64::MIN, 5), false));
        assert_eq!(&all[parts - 1], &**cutoff.hint().unwrap());
        // The rows offered were counted without this condition.
        assert!(!late.add_range(&schema, "l", (2, 3), false));
        assert!(!late.add_keys(&schema, "l", &[2]));
        assert!(Arc::ptr_eq(&both, late.hint().unwrap()));
        // A new pass keeps the ranges alone, and takes more.
        assert!(late.start_top(&schema, "i", false, 1, order(true, false)));
        assert_eq!(late.hint().unwrap(), &joined);
        assert!(late.add_keys(&schema, "l", &[2, 3]));
    }
    // A refused pass leaves the running one alone.
    assert!(late.offer_top(&[7], 0));
    for (field, bound) in [("s", 1), ("i", 0), ("i", TOP_KEYS_MAX + 1)] {
        assert!(!late.start_top(&schema, field, false, bound, order(false, false)));
    }
    assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
    // A single range and a cutoff.
    let mut one = LateCoverage::default();
    assert!(one.add_range(&schema, "l", (1, 90), false));
    assert!(one.start_top(&schema, "i", false, 1, order(false, false)));
    assert!(one.offer_top(&[7], 0));
    assert_eq!(one.install_cutoff(&schema), CutoffChange::Installed);
    assert!(matches!(&**one.hint().unwrap(), ScanPredicate::And(all) if all.len() == 2));
}

#[test]
fn a_cutoff_that_no_date_can_hold_ends_the_pass_and_keeps_the_ranges() {
    let schema = schema();
    for descending in [false, true] {
        let mut late = LateCoverage::default();
        assert!(late.add_range(&schema, "l", (1, 90), false));
        let before = late.hint().cloned().unwrap();
        assert!(late.start_top(&schema, "d", true, 1, order(descending, false)));
        assert!(late.offer_top(&[if descending { 1 } else { 90 }], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
        let beyond = if descending { 1 << 40 } else { -(1 << 40) };
        assert!(late.offer_top(&[beyond], 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Declined);
        assert_eq!(late.hint().unwrap(), &before);
        assert!(!late.offer_top(&[1], 0));
    }
}

#[test]
fn ranges_and_keys_add_up_and_a_refused_one_changes_nothing() {
    let schema = schema();
    let mut late = LateCoverage::default();
    assert!(late.add_range(&schema, "i", (1, 90), false));
    assert!(late.add_keys(&schema, "l", &[7, 50, 3, 50]));
    let before = late.hint().cloned().unwrap();
    assert!(matches!(&*before, ScanPredicate::And(parts) if parts.len() == 2));
    let mut only = IntegerBuildDomain::default();
    for key in [3, 7, 50] {
        only.include(key);
    }
    let want = crate::scan::join_domain_hint(&schema, "l", &only, false).unwrap();
    assert!(matches!(&*before, ScanPredicate::And(parts) if parts[1] == want));
    assert!(!late.add_range(&schema, "i", (2, 1), false));
    assert!(!late.add_range(&schema, "s", (1, 2), false));
    assert!(!late.add_keys(&schema, "d", &[3]));
    assert!(!late.add_keys(&schema, "i", &[]));
    assert!(Arc::ptr_eq(&before, late.hint().unwrap()));
}

/// A file left open must not take the cutoff of a later pass.
#[test]
fn a_file_follows_the_cutoff_of_its_own_pass() {
    let schema = schema();
    let key = |rows: &RowCutoff| rows.newest().map(|top| top.cutoff);
    let mut late = LateCoverage::default();
    // Opened before the pass had a row to offer.
    let first = late.rows().clone();
    let pass = |late: &mut LateCoverage, keys: &[i64]| {
        assert!(late.start_top(&schema, "i", false, 1, order(false, false)));
        assert!(late.offer_top(keys, 0));
        assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
    };
    pass(&mut late, &[7]);
    assert_eq!(key(&first), Some(Cutoff::Key(7)));
    assert!(late.offer_top(&[5], 0));
    assert_eq!(late.install_cutoff(&schema), CutoffChange::Installed);
    assert_eq!(key(&first), Some(Cutoff::Key(5)));
    first.count_skipped(3);

    pass(&mut late, &[6]);
    let second = late.rows().clone();
    assert_eq!(
        (key(&first), key(&second)),
        (Some(Cutoff::Key(5)), Some(Cutoff::Key(6)))
    );
    late.clear();
    assert!(key(late.rows()).is_none());
    pass(&mut late, &[9]);
    assert_eq!(key(&second), Some(Cutoff::Key(6)));
    // Every pass counts, also in files that outlive it.
    second.count_skipped(2);
    late.rows().count_skipped(1);
    assert_eq!(late.rows_skipped().load(Ordering::Relaxed), 6);
    #[cfg(feature = "host-integration")]
    assert_eq!((late.take_rows_skipped(), late.take_rows_skipped()), (6, 0));
}
