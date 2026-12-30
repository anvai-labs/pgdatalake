//! Check the public API without depending on any storage, format or host.
use anvai_io_plan::{tile_from, ReadTileLimits};

#[test]
fn cover_every_suffix_without_dropping_lookahead() {
    let alphabet = [None, Some(1), Some(4), Some(7), Some(u64::MAX)];
    for mut index in 0..alphabet.len().pow(5) {
        let sizes: [_; 5] = std::array::from_fn(|_| {
            let value = alphabet[index % alphabet.len()];
            index /= alphabet.len();
            value
        });
        for cap in [1usize, 2, 5] {
            for bytes in [0, 5, u64::MAX] {
                let limits = ReadTileLimits {
                    max_files: cap.try_into().unwrap(),
                    target_file_bytes: bytes,
                };
                let mut start = 0;
                while start < sizes.len() {
                    let tile = tile_from(&sizes, start, limits, |&v| v).unwrap();
                    assert_eq!(tile.tasks.start, start);
                    let end = tile.tasks.end;
                    assert!((start + 1..=(start + cap).min(sizes.len())).contains(&end));
                    // Independently check the total and maximality with wider arithmetic.
                    let sum = |stop| {
                        sizes[start..stop]
                            .iter()
                            .map(|v| v.map(u128::from))
                            .sum::<Option<u128>>()
                    };
                    assert_eq!(tile.manifest_file_bytes.map(u128::from), sum(end));
                    assert!(end == start + 1 || sum(end).unwrap() <= u128::from(bytes));
                    if end < sizes.len() && end < start + cap {
                        assert!(sum(end + 1).is_none_or(|n| n > u128::from(bytes)));
                    }
                    start = end;
                }
            }
        }
    }
}

#[test]
fn inspect_only_the_bounded_suffix_and_treat_zero_as_unknown() {
    let sizes = [None, Some(0), Some(3), Some(4), Some(9)];
    let limits = ReadTileLimits {
        max_files: 2.try_into().unwrap(),
        ..Default::default()
    };
    let unknown = tile_from(&sizes, 1, limits, |&v| v).unwrap();
    assert_eq!((unknown.tasks, unknown.manifest_file_bytes), (1..2, None));
    let tile = tile_from(&sizes, 2, limits, |&v| {
        assert!(matches!(v, Some(3 | 4)));
        v
    })
    .unwrap();
    assert_eq!((tile.tasks, tile.manifest_file_bytes), (2..4, Some(7)));
    for start in [sizes.len(), usize::MAX] {
        assert_eq!(tile_from(&sizes, start, limits, |_| unreachable!()), None);
    }
}

#[test]
fn a_full_tile_never_inspects_the_next_file() {
    let sizes = [1, 3, 5, u64::MAX, 9];
    for (start, target, end) in [(0, 4, 2), (1, 3, 2), (2, 4, 3), (2, 0, 3), (3, u64::MAX, 4)] {
        let seen = std::cell::Cell::new(0);
        let tile = tile_from(
            &sizes,
            start,
            ReadTileLimits {
                target_file_bytes: target,
                ..Default::default()
            },
            |&bytes| {
                seen.set(seen.get() + 1);
                Some(bytes)
            },
        )
        .unwrap();
        assert_eq!(tile.tasks, start..end);
        assert_eq!(seen.get(), end - start, "start {start}, target {target}");
    }
}
