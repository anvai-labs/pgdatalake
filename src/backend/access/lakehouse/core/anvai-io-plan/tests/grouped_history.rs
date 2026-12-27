use anvai_io_plan::grouped_keys::{overlap, FilterPass};

fn pass(passed: u64, removed: u64) -> FilterPass {
    FilterPass { passed, removed }
}

#[test]
fn partial_scan_retains_every_possible_unread_row() {
    // One reader saw 6/10 accepted, the other stopped after eight rows.
    let p = overlap(12, 10, &[pass(6, 4), pass(5, 3)]).unwrap();
    assert_eq!(p.possible, 1..=6);
    assert_eq!(p.independent, Some(2..=4));
    // A CTE may cover only part of the catalog domain. Do not force a
    // contradictory independence hypothesis into a feasible interval.
    let locked = overlap(100, 10, &[pass(10, 0), pass(10, 0)]).unwrap();
    assert_eq!(locked.possible, 10..=10);
    assert_eq!(locked.independent, None);
}

#[test]
fn identical_marginals_do_not_prove_overlap() {
    let p = overlap(100, 100, &[pass(50, 50); 2]).unwrap();
    assert_eq!(p.possible, 0..=50);
    assert_eq!(p.independent, Some(25..=25));
    let empty = overlap(100, 100, &[pass(0, 100), pass(50, 50)]).unwrap();
    assert_eq!(empty.possible, 0..=0);
    assert_eq!(empty.independent, Some(0..=0));
}

#[test]
fn invalid_or_excessive_counts_never_wrap() {
    for (domain, groups) in [(0, 0), (9, 10), (10, 0)] {
        assert!(overlap(domain, groups, &[pass(0, 0); 2]).is_none());
    }
    assert!(overlap(10, 10, &[pass(1, 1)]).is_none());
    assert!(overlap(10, 10, &[pass(7, 4); 2]).is_none());
    assert!(overlap(10, 10, &[pass(0, 11); 2]).is_none());
    assert!(overlap(u64::MAX, u64::MAX, &[pass(u64::MAX, 1); 2]).is_none());
    let large = overlap(u64::MAX, u64::MAX, &[pass(u64::MAX, 0); 3]).unwrap();
    assert_eq!(large.possible, u64::MAX..=u64::MAX);
    assert_eq!(large.independent, None);
}

#[test]
fn small_sets_cover_every_partial_observation() {
    // Three keys, two predicates. Enumerate the true passing sets and all
    // subsets each consumer may have visited before the join stopped.
    for a in 0_u32..8 {
        for b in 0_u32..8 {
            for read_a in 0_u32..8 {
                for read_b in 0_u32..8 {
                    let observe = |keys: u32, read: u32| {
                        pass(
                            u64::from((keys & read).count_ones()),
                            u64::from((!keys & read).count_ones()),
                        )
                    };
                    let scans = [observe(a, read_a), observe(b, read_b)];
                    let p = overlap(5, 3, &scans).unwrap();
                    assert!(p.possible.contains(&u64::from((a & b).count_ones())));
                    assert_eq!(Some(p), overlap(5, 3, &[scans[1], scans[0]]));
                }
            }
        }
    }
}

fn numbers(line: &str) -> Vec<u64> {
    line.split_whitespace()
        .map(|s| s.parse().unwrap())
        .collect()
}

#[test]
fn replay_saved_consumer_counts_against_complete_key_population() {
    // The ordinal only pairs two test receipts. The kernel sees the
    // analyzed domain, producer rows and pairs of passed/removed rows.
    let mut results = Vec::new();
    for line in include_str!("grouped_history.txt").lines() {
        let row = numbers(line);
        let (id, domain, groups) = (row[0], row[1], row[2]);
        assert_eq!(row[3..].len() % 2, 0);
        let scans: Vec<_> = row[3..].chunks(2).map(|v| pass(v[0], v[1])).collect();
        let p = overlap(domain, groups, &scans).unwrap();
        let reference = include_str!("grouped_keys.txt")
            .trim()
            .split("\n\n")
            .find(|block| numbers(block.lines().next().unwrap())[0] == id)
            .unwrap();
        let mut lines = reference.lines();
        let totals = numbers(lines.next().unwrap());
        assert_eq!(groups, totals[1]);
        assert_eq!(domain, numbers(lines.next().unwrap()).iter().sum::<u64>());
        assert!(p.possible.contains(&totals[2]));

        // EXPLAIN may reorder joins. Compare sorted marginals without
        // requiring plan text, aliases or keys in the receipt.
        let mut actual = vec![0; scans.len()];
        for bucket in lines.skip(8).map(numbers) {
            assert!(bucket[8] <= 1);
            assert_eq!(bucket[10..].len(), actual.len());
            let frequency = bucket[..8].iter().sum::<u64>();
            for (value, count) in actual.iter_mut().zip(&bucket[10..]) {
                *value += frequency * count;
            }
        }
        actual.sort_unstable();
        let mut intervals: Vec<_> = scans
            .iter()
            .map(|s| (s.passed, groups - s.removed))
            .collect();
        intervals.sort_unstable();
        let mut unread = 0;
        for ((lo, hi), count) in intervals.into_iter().zip(actual) {
            assert!((lo..=hi).contains(&count));
            unread += hi - lo;
        }
        let model = p.independent.unwrap();
        results.push((id, unread, p.possible, model, totals[2]));
    }
    assert_eq!(
        results,
        [
            (4, 640, 0..=105_091, 1852..=1858, 1856),
            (11, 18, 0..=105_633, 8540..=8542, 8479),
            (78, 103, 0..=106_814, 8753..=8757, 8840),
        ]
    );
}
