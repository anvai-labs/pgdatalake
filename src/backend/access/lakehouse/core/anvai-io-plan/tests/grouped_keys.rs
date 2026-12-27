use anvai_io_plan::aggregate::{assess, Demand, HashState, Order, Pressure, Priority, Shape};
use anvai_io_plan::grouped_keys::{project, KeyBucket};

fn bucket(keys: u64, groups: u64, counts: &[u64], survivors: u64) -> KeyBucket<'_> {
    KeyBucket {
        keys,
        groups,
        counts,
        survivors,
    }
}

#[test]
fn preserve_skew_overlap_and_residuals_separately_from_group_state() {
    let distribution = [
        bucket(4, 0, &[0, 0, 0], 0),
        bucket(3, 2, &[2, 0, 1], 0),
        bucket(2, 2, &[1, 2, 2], 1),
        bucket(1, 5, &[4, 3, 5], 7),
    ];
    let prediction = project(&distribution, 10, 100).unwrap();
    assert_eq!(prediction.groups, Some(150));
    assert_eq!(prediction.filtered[0].rows, Some(120));
    assert_eq!(prediction.filtered[0].distinct, Some(60));
    assert_eq!(prediction.filtered[1].distinct, Some(30));
    assert_eq!(prediction.common_keys, Some(30));
    assert_eq!(prediction.equality_rows, Some(680));
    assert_eq!(prediction.output_rows, Some(90));
    let state = HashState {
        groups_per_instance: prediction.groups.unwrap(),
        bytes_per_group: 10,
        fixed_bytes: 0,
        instances: 1,
        instance_limit: 1000,
        remaining_bytes: 1000,
    };
    let a = assess(Shape {
        order: Order::Disposable,
        demand: Demand::Full,
        hash: Some(state),
    });
    assert_eq!(
        (a.pressure, a.priority),
        (Pressure::Both, Priority::Abstain)
    );
}

#[test]
fn equal_marginals_may_have_no_observed_overlap() {
    let aligned = [bucket(8, 1, &[1, 1], 0), bucket(8, 1, &[0, 0], 0)];
    let disjoint = [bucket(8, 1, &[1, 0], 0), bucket(8, 1, &[0, 1], 0)];
    let a = project(&aligned, 16, 32).unwrap();
    let b = project(&disjoint, 16, 32).unwrap();
    assert_eq!(a.filtered, b.filtered);
    assert_eq!(a.equality_rows, Some(16));
    assert_eq!(a.output_rows, None);
    assert_eq!(
        (b.common_keys, b.equality_rows, b.output_rows),
        (None, None, None)
    );
}

#[test]
fn reconcile_frame_and_reject_inconsistent_or_overflowing_counts() {
    let valid = bucket(1, 1, &[1, 1], 1);
    assert!(project(&[], 1, 1).is_none());
    assert!(project(&[valid], 2, 1).is_none());
    assert!(project(&[valid], 1, 0).is_none());
    for bad in [
        bucket(0, 1, &[1, 1], 1),
        bucket(1, 0, &[0, 1], 0),
        bucket(1, 1, &[1], 0),
        bucket(1, 1, &[1, 1, 1], 1),
        bucket(1, 1, &[1, 0], 1),
        bucket(1, 2, &[2, 1], 3),
        bucket(1, u64::MAX, &[u64::MAX, 2], 0),
        bucket(1, u64::MAX, &[0, 1], 0),
    ] {
        assert!(project(&[valid, bad], 2, 4).is_none());
    }
    assert!(project(&[bucket(1, 2, &[1, 1], 0)], 1, u64::MAX).is_none());
}

#[test]
fn round_once_and_keep_tiny_nonzero_estimates_visible() {
    let one = bucket(1, 1, &[1, 1], 1);
    let sparse = [one, bucket(9, 0, &[0, 0], 0)];
    assert_eq!(project(&sparse, 10, 1).unwrap().output_rows, Some(1));
    assert_eq!(project(&sparse, 10, 25).unwrap().output_rows, Some(3));
    assert_eq!(project(&[one; 3], 3, 5).unwrap().groups, Some(5));
}

#[test]
fn splitting_buckets_and_permuting_references_preserves_totals() {
    let combined = [bucket(6, 4, &[2, 4, 2, 3], 13)];
    let split = [
        bucket(4, 4, &[3, 2, 2, 4], 13),
        bucket(2, 4, &[3, 2, 2, 4], 13),
    ];
    let a = project(&combined, 6, 21).unwrap();
    let b = project(&split, 6, 21).unwrap();
    assert_eq!(a.groups, b.groups);
    assert_eq!(a.common_keys, b.common_keys);
    assert_eq!(a.equality_rows, b.equality_rows);
    assert_eq!(a.output_rows, b.output_rows);
    assert_eq!(a.filtered[3], b.filtered[0]);
    assert_eq!(a.filtered[1], b.filtered[3]);
}

#[test]
fn reject_incomplete_samples_and_invalid_first_bucket() {
    assert!(project(&[bucket(1, 1, &[1], 1)], 1, 1).is_none());
    assert!(project(&[bucket(0, 0, &[0, 0], 0), bucket(1, 1, &[1, 1], 1)], 1, 1).is_none());
    assert!(project(&[bucket(2, 1, &[1, 1], 1)], 1, 1).is_none());
    assert!(project(&[bucket(1, 1, &[1, 1], 1)], 0, 1).is_none());
    assert!(project(&[bucket(2, 1, &[1, 1], 1)], 3, 1).is_none());
}

#[test]
fn extreme_frame_counts_and_zero_factor_are_order_independent() {
    let all = bucket(u64::MAX, 1, &[1, 1], 1);
    assert_eq!(
        project(&[all], u64::MAX, u64::MAX).unwrap().groups,
        Some(u64::MAX)
    );
    for counts in [[0, u64::MAX, 2], [u64::MAX, 2, 0]] {
        let p = project(&[bucket(1, u64::MAX, &counts, 0)], 1, 1).unwrap();
        assert_eq!(p.groups, Some(u64::MAX));
        assert_eq!(p.equality_rows, None);
    }
    // No individual product overflows. Summing the weighted products does.
    assert!(project(&[bucket(2, 1 << 32, &[1 << 32, 1 << 31], 0)], 2, 1).is_none());
}

// Simulation only. Hold order, demand, aggregate instances and overhead
// constant so that only the serial group estimate varies.
fn trial(groups: u64, width: u64, budget: u64) -> (Pressure, Priority) {
    let decision = assess(Shape {
        demand: Demand::Full,
        order: Order::Disposable,
        hash: Some(HashState {
            groups_per_instance: groups,
            bytes_per_group: width,
            fixed_bytes: 0,
            instances: 1,
            instance_limit: budget,
            remaining_bytes: budget,
        }),
    });
    (decision.pressure, decision.priority)
}

// In these fixtures one key contributes at most one group. The simpler
// baseline multiplies marginal filter rates, ignoring their correlation.
fn independent(buckets: &[KeyBucket<'_>], sampled: u64, target: u64) -> f64 {
    let float = |x| f64::from(u32::try_from(x).unwrap());
    assert!(buckets.iter().all(|b| b.groups <= 1));
    (0..buckets[0].counts.len()).fold(float(target), |rows, i| {
        let present = buckets.iter().map(|b| b.keys * b.counts[i]).sum();
        rows * (float(present) / float(sampled))
    })
}

// Header = receipt label and full group, equality and survivor counts.
// Then independently counted frame sizes and one forecast per split.
// Each bucket stores a weight per split, groups, survivors and alias counts.
#[test]
fn replay_disjoint_key_samples() {
    let mut cases = 0;
    let mut independent_wins = 0;
    let mut optimistic = 0;
    let mut conservative = 0;
    for case in include_str!("grouped_keys.txt").trim().split("\n\n") {
        let mut lines = case.lines().map(|line| {
            line.split_whitespace()
                .map(|n| n.parse::<u64>().unwrap())
                .collect::<Vec<_>>()
        });
        let header = lines.next().unwrap();
        let sizes = lines.next().unwrap();
        let width = sizes.len();
        let population: u64 = sizes.iter().sum();
        let forecasts: Vec<_> = lines.by_ref().take(width).collect();
        let rows: Vec<_> = lines.collect();
        let mut full = [0; 3];
        for (i, &sampled) in sizes.iter().enumerate() {
            let buckets: Vec<_> = rows
                .iter()
                .filter(|r| r[i] != 0)
                .map(|r| bucket(r[i], r[width], &r[width + 2..], r[width + 1]))
                .collect();
            // The other splits contribute only their frame size.
            let p = project(&buckets, sampled, population - sampled).unwrap();
            let estimated = [
                p.groups.unwrap(),
                p.equality_rows.unwrap(),
                p.output_rows.unwrap(),
            ];
            assert_eq!(estimated.as_slice(), forecasts[i]);
            assert_eq!(p.common_keys, p.equality_rows);
            assert!(p.filtered.iter().all(|f| f.rows == f.distinct));
            let baseline = independent(&buckets, sampled, population - sampled);
            let mut observed = [0; 3];
            for b in &buckets {
                let counts = [b.groups, b.counts.iter().product(), b.survivors];
                for j in 0..3 {
                    full[j] += b.keys * counts[j];
                    observed[j] += b.keys * counts[j];
                }
            }
            let held_out = std::array::from_fn::<_, 3, _>(|j| header[j + 1] - observed[j]);
            let reference = f64::from(u32::try_from(held_out[1]).unwrap());
            let error = f64::from(u32::try_from(estimated[1].abs_diff(held_out[1])).unwrap());
            if (baseline - reference).abs() < error {
                independent_wins += 1;
            }
            for width in [512, 1024] {
                // Sweep both sides of the pressure boundary, in MiB.
                for mib in 64..=512 {
                    let predicted = trial(estimated[0], width, mib << 20);
                    let reference = trial(held_out[0], width, mib << 20);
                    match (predicted.1, reference.1) {
                        (Priority::TryHash, Priority::Abstain) => optimistic += 1,
                        (Priority::Abstain, Priority::TryHash) => conservative += 1,
                        _ => assert_eq!(predicted, reference),
                    }
                }
                for (limit, expected) in [
                    (64 << 20, (Pressure::Both, Priority::Abstain)),
                    (512 << 20, (Pressure::FitsEstimate, Priority::TryHash)),
                ] {
                    assert_eq!(trial(estimated[0], width, limit), expected);
                    assert_eq!(trial(held_out[0], width, limit), expected);
                }
            }
            println!(
                "{} split {i} projected {estimated:?} held out {held_out:?} independent {baseline}",
                header[0]
            );
            cases += 1;
        }
        assert_eq!(full, header[1..]);
    }
    assert_eq!((cases, independent_wins), (24, 20));
    assert_eq!((optimistic, conservative), (9, 5));
}
