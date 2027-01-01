use crate::{select_tier, KeyRange, KeyStats, TierFile};

fn stats(nulls: Option<i64>, lower: Option<i64>, upper: Option<i64>) -> KeyStats {
    KeyStats {
        rows: 10,
        nulls,
        lower,
        upper,
    }
}

fn range(low: i64, high: i64) -> KeyRange {
    KeyRange::new(stats(Some(0), Some(low), Some(high)), false, true)
}

fn file(path: &str, bytes: u64, sequence: i64, range: KeyRange) -> TierFile<'_> {
    TierFile {
        path,
        bytes,
        sequence,
        claimed: sequence > 0,
        range,
    }
}

/// The chosen paths, which must not depend on the order of the input.
fn chosen(files: &[TierFile<'_>], target: u64) -> String {
    let pick = |files: &[TierFile<'_>]| {
        let flags = select_tier(files, target);
        let mut names = files
            .iter()
            .zip(flags)
            .filter_map(|(f, taken)| taken.then_some(f.path))
            .collect::<Vec<_>>();
        names.sort_unstable();
        names.concat()
    };
    let expected = pick(files);
    let mut turned = files.to_vec();
    for _ in 0..files.len() {
        turned.rotate_left(1);
        assert_eq!(pick(&turned), expected);
    }
    turned.reverse();
    assert_eq!(pick(&turned), expected);
    expected
}

#[test]
fn data_joins_a_run_once_it_weighs_a_quarter_of_the_overlap() {
    // Sequence 0 stands for a file without a claim. Only the overlapped
    // part of the run counts, and only that part is taken.
    let base = [
        file("a", 100, 1, range(0, 9)),
        file("b", 100, 1, range(9, 20)),
        file("c", 100, 1, range(21, 30)),
    ];
    let with = |bytes, range| [&base[..], &[file("n", bytes, 0, range)]].concat();
    assert_eq!(chosen(&with(24, range(3, 5)), 100), "n");
    assert_eq!(chosen(&with(25, range(3, 5)), 100), "an");
    assert_eq!(chosen(&with(49, range(3, 12)), 100), "n");
    assert_eq!(chosen(&with(50, range(3, 12)), 100), "abn");
    assert_eq!(chosen(&with(74, range(-5, 50)), 100), "n");
    assert_eq!(chosen(&with(75, range(-5, 50)), 100), "abcn");
}

#[test]
fn smaller_runs_join_first_and_a_large_one_ends_the_walk() {
    let all = range(0, 100);
    let files = [
        file("n", 10, 0, all),
        file("s", 40, 3, all),
        file("m", 200, 2, all),
        file("l", 1001, 1, all),
    ];
    // 10 takes 40, 50 takes 200, and 250 is below a quarter of 1001.
    assert_eq!(chosen(&files, 10), "mns");
    assert_eq!(chosen(&files[1..], 10), "");
    assert_eq!(chosen(&files[2..], 10), "");
    let mut closer = files;
    closer[3].bytes = 1000;
    assert_eq!(chosen(&closer, 10), "lmns");
    // Without unsorted data the smallest run that can join starts.
    assert_eq!(
        chosen(
            &[
                file("x", 1, 9, range(500, 600)),
                file("s", 50, 3, all),
                file("m", 200, 2, all)
            ],
            10
        ),
        "ms"
    );
}

#[test]
fn files_of_one_sort_may_share_an_end_and_stay_as_they_are() {
    let sorted = [
        file("a", 100, 1, range(0, 5)),
        file("b", 100, 1, range(5, 5)),
        file("c", 100, 1, range(5, 5)),
        file("d", 100, 1, range(5, 9)),
    ];
    assert_eq!(chosen(&sorted, 100), "");
    // The same files from four commits. Those of one key meet, the others touch.
    let mut apart = sorted;
    for (sequence, f) in (1..).zip(&mut apart) {
        f.sequence = sequence;
    }
    assert_eq!(chosen(&apart, 100), "bc");
    // Files that one commit added and that overlap were not one sort.
    assert_eq!(
        chosen(
            &[
                file("a", 100, 1, range(0, 6)),
                file("b", 100, 1, range(5, 9))
            ],
            100
        ),
        "ab"
    );
}

#[test]
fn small_neighbours_join_only_into_one_file_and_over_a_free_gap() {
    let pair = [file("a", 30, 1, range(0, 5)), file("b", 40, 2, range(7, 9))];
    assert_eq!(chosen(&pair, 70), "ab");
    assert_eq!(chosen(&pair, 69), "");
    let between = [&pair[..], &[file("w", 900, 3, range(6, 20))]].concat();
    assert_eq!(chosen(&between, 70), "");
    let heavy = [file("a", 9, 1, range(0, 5)), file("b", 40, 2, range(7, 9))];
    assert_eq!(
        chosen(&heavy, 100),
        "",
        "a quarter holds for neighbours too"
    );
}

#[test]
fn nulls_and_unknown_bounds_widen_a_range() {
    let meets =
        |a: KeyRange, b: KeyRange| chosen(&[file("a", 9, 1, a), file("b", 9, 2, b)], 1) == "ab";
    let (some, all) = (Some(1), Some(10));
    let low = |nulls, desc, first| KeyRange::new(stats(nulls, Some(0), Some(5)), desc, first);
    let high = |desc, first| KeyRange::new(stats(Some(0), Some(7), Some(9)), desc, first);
    let min = |desc, first| KeyRange::new(stats(Some(0), Some(-9), Some(-7)), desc, first);
    assert!(!meets(low(Some(0), false, true), high(false, true)));
    // NULLs stretch the range to the side where they sort, in both directions.
    assert!(!meets(low(some, false, true), high(false, true)));
    assert!(meets(low(some, false, true), min(false, true)));
    assert!(meets(low(some, false, false), high(false, false)));
    assert!(!meets(low(some, false, false), min(false, false)));
    assert!(meets(low(some, true, true), high(true, true)));
    assert!(!meets(low(some, true, true), min(true, true)));
    // A file of NULLs alone has no bounds and lies at one end.
    let only = |first| KeyRange::new(stats(all, None, None), false, first);
    assert!(meets(only(true), only(true)) && !meets(only(true), only(false)));
    assert!(!meets(only(true), range(i64::MIN, i64::MAX)));
    // It ends where a file with some NULLs begins, as two files of one sort do.
    assert!(!meets(only(true), low(some, false, true)));
    // What is missing or cannot be true is unknown, so it meets everything.
    for unknown in [
        stats(None, Some(0), Some(5)),
        stats(Some(-1), Some(0), Some(5)),
        stats(Some(11), Some(0), Some(5)),
        stats(Some(0), None, Some(5)),
        stats(Some(0), Some(0), None),
        stats(Some(0), Some(6), Some(5)),
    ] {
        let unknown = KeyRange::new(unknown, false, true);
        assert!(meets(unknown, range(i64::MIN, i64::MAX)) && meets(unknown, only(true)));
        assert!(meets(unknown, range(40, 50)));
    }
    // The limits of the type do not wrap when the direction turns them.
    let edge = |low, high| KeyRange::new(stats(Some(0), Some(low), Some(high)), true, true);
    assert!(!meets(edge(i64::MIN, 0), edge(1, i64::MAX)));
    assert!(meets(edge(i64::MIN, 1), edge(0, i64::MAX)));
}

#[test]
fn nothing_and_extreme_sizes_are_handled() {
    assert_eq!(chosen(&[], 100), "");
    assert_eq!(chosen(&[file("a", 1, 1, range(0, 1))], 100), "");
    assert_eq!(chosen(&[file("a", 1, 0, range(0, 1))], 100), "a");
    let wide = [
        file("a", u64::MAX, 1, range(0, 9)),
        file("b", u64::MAX, 2, range(0, 9)),
        file("c", 0, 3, range(0, 9)),
    ];
    assert_eq!(chosen(&wide, u64::MAX), "ab");
}

/// The bins that the rows of one step fall in.
type Keys = fn(usize) -> std::ops::Range<usize>;

const BINS: usize = 2000;
const TARGET: u64 = 1 << 20;

/// A file of the model: bytes per bin of keys.
struct Held {
    path: String,
    bins: Vec<u64>,
    sequence: i64,
}

impl Held {
    fn ends(&self) -> (usize, usize) {
        let first = self.bins.iter().position(|&b| b > 0).unwrap();
        (first, self.bins.iter().rposition(|&b| b > 0).unwrap())
    }
    fn bytes(&self) -> u64 {
        self.bins.iter().sum()
    }
}

/// Sorted output, closed near the target on a border of a bin.
fn cut(bins: &[u64], sequence: i64) -> Vec<Held> {
    let total: u64 = bins.iter().sum();
    let count = ((total + TARGET / 2) / TARGET).max(1);
    let (mut files, mut start, mut sum, mut bin) = (Vec::new(), 0, 0, 0);
    for i in 1..=count {
        while bin < BINS && (i == count || sum * count < total * i) {
            sum += bins[bin];
            bin += 1;
        }
        let mut part = vec![0; BINS];
        part[start..bin].copy_from_slice(&bins[start..bin]);
        start = bin;
        if part.iter().any(|&b| b > 0) {
            files.push(Held {
                path: format!("{sequence}-{i:04}"),
                bins: part,
                sequence,
            });
        }
    }
    files
}

fn take(files: &mut Vec<Held>, sequence: i64) -> u64 {
    let ends = files.iter().map(Held::ends).collect::<Vec<_>>();
    let view = files
        .iter()
        .zip(ends)
        .map(|(f, (low, high))| {
            let place = |v: usize| i64::try_from(v).unwrap();
            let bins = range(place(2 * low), place(2 * high + 1));
            file(&f.path, f.bytes(), f.sequence, bins)
        })
        .collect::<Vec<_>>();
    let flags = select_tier(&view, TARGET);
    let mut flags = flags.into_iter();
    let mut bins = vec![0; BINS];
    files.retain(|f| {
        let taken = flags.next().unwrap();
        if taken {
            bins.iter_mut().zip(&f.bins).for_each(|(a, b)| *a += b);
        }
        !taken
    });
    let written = bins.iter().sum();
    if written > 0 {
        files.extend(cut(&bins, sequence));
    }
    written
}

/// Files over each key: their mean now, over the keys that hold data.
fn depth(files: &[Held]) -> f64 {
    let mut cover = vec![0_u32; BINS];
    for f in files {
        let (low, high) = f.ends();
        cover[low..=high].iter_mut().for_each(|c| *c += 1);
    }
    let held = cover.iter().filter(|&&c| c > 0).count();
    f64::from(cover.iter().sum::<u32>()) / f64::from(u32::try_from(held).unwrap())
}

/// The figures of `scripts/perf/compaction/sort_selection_model.py`, which the
/// design rests on, come out of the selection itself.
#[test]
fn repeated_appends_cost_what_the_model_says() {
    let all = |_: usize| 0..BINS;
    let same = |_: usize| 1000..1100;
    let rising = |step: usize| {
        let at = 1000 + step * (BINS - 1001) / 150;
        at..at + 5
    };
    let cases: [(Keys, u64, usize, [f64; 3]); 6] = [
        (all, TARGET, BINS, [8.4, 2.72, 4.0]),
        (all, TARGET / 10, BINS, [7.5, 3.26, 5.0]),
        (same, TARGET, BINS, [7.0, 1.07, 1.1]),
        (same, TARGET / 10, BINS, [8.2, 1.08, 1.1]),
        (rising, TARGET, 1000, [1.0, 1.0, 1.0]),
        (rising, TARGET / 10, 1000, [3.6, 1.0, 1.0]),
    ];
    for (keys, amount, width, expected) in cases {
        let mut base = vec![0; BINS];
        base[..width].fill(100 * TARGET / width as u64);
        let mut files = cut(&base, 1);
        let (mut written, mut sum, mut worst) = (0, 0.0, 0.0_f64);
        for step in 0..150 {
            let keys = keys(step);
            let mut bins = vec![0; BINS];
            let count = keys.len() as u64;
            bins[keys].fill(amount / count);
            files.push(Held {
                path: format!("new-{step}"),
                bins,
                sequence: 0,
            });
            written += take(&mut files, 2 + i64::try_from(step).unwrap());
            let now = depth(&files);
            sum += now;
            worst = worst.max(now);
        }
        #[allow(clippy::cast_precision_loss)]
        let found = [written as f64 / (amount * 150) as f64, sum / 150.0, worst];
        for (found, expected) in found.iter().zip(expected) {
            assert!(
                (found - expected).abs() <= 0.06 * expected + 0.05,
                "{amount} {width}: {found} {expected}"
            );
        }
        // Without new data the calls come to an end, and soon.
        let calls = (1000..1100)
            .take_while(|&sequence| take(&mut files, sequence) > 0)
            .count();
        assert!(calls < 10, "{calls}");
    }
}
