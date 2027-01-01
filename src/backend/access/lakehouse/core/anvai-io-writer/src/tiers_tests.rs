use super::*;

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
        let flags = select_tier(files, target, &|| Ok(())).unwrap();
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
    // The same files from four commits. The first takes those of its last key
    // and leaves the one that only begins there.
    let mut apart = sorted;
    for (sequence, f) in (1..).zip(&mut apart) {
        f.sequence = sequence;
    }
    assert_eq!(chosen(&apart, 100), "abc");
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
    // A large file over one of the two leaves the gap free. One in the gap
    // blocks it, even if it holds a single key.
    let beside = [
        file("n", 30, 0, range(0, 5)),
        file("b", 40, 2, range(7, 9)),
        file("w", 900, 3, range(0, 4)),
    ];
    assert_eq!(chosen(&beside, 70), "bn");
    let single = [&beside[..], &[file("x", 900, 4, range(6, 6))]].concat();
    assert_eq!(chosen(&single, 70), "n");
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
    let flags = select_tier(&view, TARGET, &|| Ok(())).unwrap();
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

/// Files over each key that holds data: their mean, and the most for one key.
fn depth(files: &[Held]) -> (f64, u32) {
    let mut cover = vec![0_u32; BINS];
    for f in files {
        let (low, high) = f.ends();
        cover[low..=high].iter_mut().for_each(|c| *c += 1);
    }
    let held = cover.iter().filter(|&&c| c > 0).count();
    let mean = f64::from(cover.iter().sum::<u32>()) / f64::from(u32::try_from(held).unwrap());
    (mean, *cover.iter().max().unwrap())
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
        (same, TARGET, BINS, [7.0, 1.07, 4.0]),
        (same, TARGET / 10, BINS, [8.2, 1.08, 4.0]),
        (rising, TARGET, 1000, [1.0, 1.0, 1.0]),
        (rising, TARGET / 10, 1000, [3.6, 1.0, 1.0]),
    ];
    for (keys, amount, width, expected) in cases {
        let mut base = vec![0; BINS];
        base[..width].fill(100 * TARGET / width as u64);
        let mut files = cut(&base, 1);
        let (mut written, mut sum, mut worst) = (0, 0.0, 0);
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
            let (mean, most) = depth(&files);
            sum += mean;
            worst = worst.max(most);
        }
        #[allow(clippy::cast_precision_loss)]
        let found = [
            written as f64 / (amount * 150) as f64,
            sum / 150.0,
            f64::from(worst),
        ];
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

/// Sizes and places without a pattern, the same on every run.
fn random(seed: &mut u64, below: u64) -> u64 {
    *seed = seed.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
    (*seed >> 33) % below
}

/// The index finds what a look at every file finds.
#[test]
fn the_index_agrees_with_a_plain_scan() {
    let mut seed = 11;
    for _ in 0..2000 {
        let mut place = |below| random(&mut seed, below).cast_signed();
        let files = (0..place(20))
            .map(|_| {
                let low = place(30);
                file("f", 1, 1, range(low, low + place(8)))
            })
            .collect::<Vec<_>>();
        let index = Index::new(&files, &[]);
        for _ in 0..10 {
            let low = place(32);
            let asked = range(low, low + place(8));
            let mut found = Vec::new();
            index.touching(&files, asked, |f| found.push(f));
            found.sort_unstable();
            let KeyRange { low, high, .. } = asked;
            let plain = (0..files.len())
                .filter(|&f| files[f].range.low <= high && low <= files[f].range.high);
            assert_eq!(found, plain.collect::<Vec<_>>());
            let plain = files
                .iter()
                .any(|f| f.range.low < high && low < f.range.high);
            assert_eq!(index.blocked(&files, low, high), plain, "{low} {high}");
        }
    }
}

/// The written rules without an index: every step looks at every file.
fn plain(files: &[TierFile<'_>], target: u64) -> Vec<bool> {
    let runs = runs(files);
    let loose = (0..files.len()).filter(|&f| !files[f].claimed);
    let loose = loose.collect::<Vec<_>>();
    let starts = if loose.is_empty() {
        (1..).zip(runs.iter().map(|r| r.files.clone())).collect()
    } else {
        vec![(0, loose.clone())]
    };
    for (least, mut taken) in starts {
        let size = |of: &[usize]| of.iter().map(|&f| files[f].bytes).sum::<u64>();
        let hull = |of: &[usize]| {
            let ranges = of.iter().map(|&f| files[f].range);
            ranges.reduce(KeyRange::join).unwrap()
        };
        for run in &runs[least..] {
            let all = hull(&taken);
            let part = run.files.iter().copied();
            let part = part
                .filter(|&f| all.covers(files[f].range))
                .collect::<Vec<_>>();
            if size(&part) > 4 * size(&taken) {
                break;
            }
            taken.extend(part);
        }
        loop {
            let KeyRange { low, high, .. } = hull(&taken);
            let rest = (0..files.len()).filter(|f| !taken.contains(f));
            let rest = rest.collect::<Vec<_>>();
            let name = |f: usize| (files[f].sequence, files[f].path);
            let at = |f: usize| (files[f].range.low, files[f].range.high);
            let below = rest.iter().copied().filter(|&f| at(f).1 <= low);
            let below = below.max_by_key(|&f| (at(f).1, at(f).0, name(f)));
            let above = rest.iter().copied().filter(|&f| at(f).0 >= high);
            let above = above.min_by_key(|&f| (at(f), name(f)));
            let free = |from, to| !rest.iter().any(|&f| at(f).0 < to && from < at(f).1);
            let joins = |f: usize| {
                let (from, to) = if at(f).1 <= low {
                    (at(f).1, low)
                } else {
                    (high, at(f).0)
                };
                runs[least..].iter().any(|r| r.files.contains(&f))
                    && size(&taken) + files[f].bytes <= target
                    && files[f].bytes <= 4 * size(&taken)
                    && free(from, to)
            };
            let sides = [below, above].into_iter().flatten();
            let Some(next) = sides.into_iter().find(|&f| joins(f)) else {
                break;
            };
            taken.push(next);
        }
        let whole = |r: &&Run| r.files.iter().all(|f| taken.contains(f));
        // These files hold no NULLs, so a span is a difference of two keys.
        let span = |r: KeyRange| r.high - r.low;
        let spans = taken.iter().map(|&f| span(files[f].range)).sum::<i128>();
        if !loose.is_empty()
            || runs.iter().filter(whole).count() >= 2
            || 4 * spans > 5 * span(hull(&taken))
        {
            return (0..files.len()).map(|f| taken.contains(&f)).collect();
        }
    }
    vec![false; files.len()]
}

#[test]
fn the_selection_is_what_the_rules_say() {
    let (mut seed, mut counts) = (3, [0; 3]);
    let names = (0..14).map(|i| format!("{i:02}")).collect::<Vec<_>>();
    for _ in 0..30_000 {
        let keys = 1 + random(&mut seed, 30);
        let loose = random(&mut seed, 3);
        let mut files = Vec::new();
        for name in &names[..usize::try_from(random(&mut seed, 15)).unwrap()] {
            let low = random(&mut seed, keys).cast_signed();
            let wide = random(&mut seed, 1 + keys / 2);
            let high = low + random(&mut seed, 1 + wide).cast_signed();
            let scale = random(&mut seed, 9);
            let bytes = 1 + random(&mut seed, 1 << scale);
            let sequence = 1 + random(&mut seed, 6).cast_signed();
            let mut next = file(name, bytes, sequence, range(low, high));
            next.claimed = sequence.cast_unsigned() > loose;
            files.push(next);
        }
        let found = select_tier(&files, 40, &|| Ok(())).unwrap();
        assert_eq!(found, plain(&files, 40), "{files:?}");
        let taken = found.iter().filter(|&&f| f).count();
        counts[usize::from(taken > 0) + usize::from(taken > 0 && loose == 0)] += 1;
    }
    assert!(counts.iter().all(|&n| n > 1000), "{counts:?}");
}

/// Repeated calls without new data must end.
#[test]
fn calls_on_any_state_of_sorted_files_come_to_an_end() {
    let mut seed = 7;
    for round in 0..3000 {
        let mut held = (0..=random(&mut seed, 12))
            .map(|i| {
                let low = random(&mut seed, 40).cast_signed();
                let high = low + random(&mut seed, 12).cast_signed();
                let scale = random(&mut seed, 12);
                let bytes = 1 + random(&mut seed, 1 << scale);
                let sequence = 1 + random(&mut seed, 6).cast_signed();
                (format!("{round}-{i}"), bytes, sequence, low, high)
            })
            .collect::<Vec<_>>();
        let calls = (10..100)
            .take_while(|&sequence| {
                let view = held
                    .iter()
                    .map(|(path, bytes, at, low, high)| file(path, *bytes, *at, range(*low, *high)))
                    .collect::<Vec<_>>();
                let flags = select_tier(&view, 64, &|| Ok(())).unwrap();
                let mut flags = flags.into_iter();
                let (taken, kept): (Vec<_>, Vec<_>) =
                    held.drain(..).partition(|_| flags.next().unwrap());
                held = kept;
                if taken.is_empty() {
                    return false;
                }
                let low = taken.iter().map(|f| f.3).min().unwrap();
                let high = taken.iter().map(|f| f.4).max().unwrap();
                let bytes = taken.iter().map(|f| f.1).sum();
                held.push((format!("{round}-{sequence}"), bytes, sequence, low, high));
                true
            })
            .count();
        assert!(calls <= 20, "{round}: {calls}");
    }
}

/// Two commits that hold the same few keys in files of one key each. Taking
/// only what lies between the ends would give the same files again, forever.
#[test]
fn files_of_an_end_key_go_along_and_every_call_leaves_fewer_runs() {
    let point = |path, sequence, key| file(path, 30, sequence, range(key, key));
    let few = [
        point("a", 1, 0),
        point("b", 1, 2),
        point("c", 2, 0),
        point("d", 2, 1),
        point("e", 2, 2),
    ];
    assert_eq!(chosen(&few, 30), "abcde");
    // A part of a larger run alone is no gain without new data, but joins it.
    let inner = [
        file("s", 30, 1, range(3, 5)),
        file("x", 40, 2, range(0, 4)),
        file("y", 40, 2, range(6, 9)),
    ];
    assert_eq!(chosen(&inner, 30), "");
    // Files that span the range more than once are one.
    let mut wide = inner;
    wide[0] = file("s", 30, 1, range(1, 4));
    assert_eq!(chosen(&wide, 30), "sx");
    let mut new = inner;
    new[0] = file("s", 30, 0, range(3, 5));
    assert_eq!(chosen(&new, 30), "sx");
}

/// A table of few keys, as rows per file and key, with a tiered sort after
/// each append. One output file holds 32 rows, so one key can fill several.
#[test]
fn tables_of_few_keys_stay_bounded_and_calls_come_to_an_end() {
    type Rows = Vec<(i64, u64)>;
    const FULL: u64 = 32;
    fn sorted(mut rows: Rows) -> Vec<Rows> {
        rows.sort_unstable();
        let (mut files, mut room) = (vec![Rows::new()], FULL);
        for (key, mut count) in rows {
            while count > 0 {
                if room == 0 {
                    files.push(Rows::new());
                    room = FULL;
                }
                let part = count.min(room);
                files.last_mut().unwrap().push((key, part));
                (count, room) = (count - part, room - part);
            }
        }
        files
    }
    fn call(held: &mut Vec<(String, i64, Rows)>, sequence: i64) -> bool {
        let view = held
            .iter()
            .map(|(path, at, rows)| {
                let keys = range(rows[0].0, rows[rows.len() - 1].0);
                file(path, rows.iter().map(|r| r.1).sum(), *at, keys)
            })
            .collect::<Vec<_>>();
        let flags = select_tier(&view, FULL, &|| Ok(())).unwrap();
        let (loose, before) = (view.iter().any(|f| !f.claimed), runs(&view).len());
        let mut flags = flags.into_iter();
        let (taken, kept): (Vec<_>, Vec<_>) = held.drain(..).partition(|_| flags.next().unwrap());
        *held = kept;
        if taken.is_empty() {
            return false;
        }
        let rows = taken.into_iter().flat_map(|f| f.2).collect();
        for (i, rows) in sorted(rows).into_iter().enumerate() {
            held.push((format!("{sequence}-{i:03}"), sequence, rows));
        }
        let commits = held.iter().map(|f| f.1).collect::<BTreeSet<_>>();
        assert!(loose || commits.len() <= before);
        true
    }
    let (mut seed, mut deepest) = (5, 0);
    for keys in [1_i64, 2, 3, 5, 10] {
        for table in 0..60 {
            let mut held = Vec::new();
            for step in 0..60 {
                let mut rows = Rows::new();
                for key in 0..keys {
                    let count = random(&mut seed, 1 << (table % 7));
                    if count > 0 {
                        rows.push((key, count));
                    }
                }
                if rows.is_empty() {
                    continue;
                }
                held.push((format!("new-{step}"), 0, rows));
                call(&mut held, 2 * step + 2);
                for key in 0..keys {
                    let over = held
                        .iter()
                        .filter(|f| f.2.iter().any(|r| r.0 == key))
                        .map(|f| f.1)
                        .collect::<BTreeSet<_>>();
                    deepest = deepest.max(over.len());
                }
            }
            let calls = (1000..1100).take_while(|&s| call(&mut held, s)).count();
            assert!(calls <= 5, "{keys} keys, table {table}: {calls} calls");
        }
    }
    assert!(deepest <= 6, "one key in {deepest} sorted groups");
}

/// Batches of keys that rise in two areas, each sorted by itself. The files
/// between the areas all overlap, and no batch covers another one whole.
fn two_areas(batches: i64, nulls: bool) -> Vec<(String, i64, KeyRange)> {
    let mut files = Vec::new();
    for batch in 0..batches {
        let (a, b) = (10 * batch, 1_000_000 + 10 * batch);
        let first = i64::from(nulls);
        let first = KeyRange::new(stats(Some(first), Some(a), Some(a + 4)), false, true);
        for (i, keys) in [first, range(a + 4, b), range(b, b + 9)]
            .into_iter()
            .enumerate()
        {
            files.push((format!("{batch:05}-{i}"), batch + 1, keys));
        }
    }
    files
}

#[test]
fn groups_that_overlap_in_part_are_merged_until_few_are_left() {
    for (batches, nulls) in [(6, false), (40, false), (40, true)] {
        let mut held = two_areas(batches, nulls);
        let mut bytes = held.iter().map(|_| 30).collect::<Vec<u64>>();
        let mut calls = 0;
        loop {
            let view = held
                .iter()
                .zip(&bytes)
                .map(|((path, sequence, keys), &bytes)| file(path, bytes, *sequence, *keys))
                .collect::<Vec<_>>();
            let flags = select_tier(&view, 30, &|| Ok(())).unwrap();
            let taken = (0..held.len()).filter(|&i| flags[i]).collect::<Vec<_>>();
            if taken.is_empty() {
                break;
            }
            calls += 1;
            let all = taken.iter().map(|&i| held[i].2);
            let all = all.reduce(KeyRange::join).unwrap();
            let sum = taken.iter().map(|&i| bytes[i]).sum();
            for &i in taken.iter().rev() {
                held.remove(i);
                bytes.remove(i);
            }
            held.push((format!("out-{calls}"), 1000 + calls, all));
            bytes.push(sum);
        }
        let over = |at: i128| {
            held.iter()
                .filter(|f| f.2.low < at && at < f.2.high)
                .count()
        };
        let deepest = (0..batches).map(|b| over(i128::from(500_000 + b))).max();
        assert!(deepest <= Some(2) && calls <= 10, "{deepest:?} {calls}");
    }
}

/// Every start looks only at files near it. With a look at all files for each
/// start this would take minutes, and the probe can end it.
#[test]
fn many_files_with_nothing_to_do_are_passed_quickly() {
    const FILES: i64 = 200_000;
    let paths = (0..FILES).map(|i| format!("{i:06}")).collect::<Vec<_>>();
    let view = |bytes: u64, gap: i64, sequence: fn(i64) -> i64| {
        paths
            .iter()
            .zip(0..)
            .map(|(path, i)| file(path, bytes, sequence(i), range(i * gap, i * gap + 5)))
            .collect::<Vec<_>>()
    };
    let checks = std::cell::Cell::new(0);
    let probe = || {
        checks.set(checks.get() + 1);
        Ok(())
    };
    let start = std::time::Instant::now();
    let full = view(100, 10, |i| i + 1);
    assert!(!select_tier(&full, 100, &probe).unwrap().contains(&true));
    assert!(checks.get() > 100);
    // One wide new file over all of them, and tiny neighbours that all fit.
    let mut wide = full.clone();
    wide.push(file("wide", 1, 0, range(0, FILES * 10)));
    let taken = select_tier(&wide, 100, &probe).unwrap();
    assert_eq!(taken.iter().filter(|&&t| t).count(), 1);
    wide.last_mut().unwrap().bytes = 100 * FILES.unsigned_abs();
    assert!(!select_tier(&wide, 100, &probe).unwrap().contains(&false));
    let tiny = view(1, 10, |i| i + 1);
    assert!(!select_tier(&tiny, u64::MAX, &probe)
        .unwrap()
        .contains(&false));
    // The worst case for the index: small files that each overlap the same
    // many larger files, so that every start has to look at all of those. The
    // search reaches the larger ones although it cannot try every start.
    let mut stacked = view(1, 10, |i| i + 1);
    stacked.truncate(5000);
    stacked.extend(
        paths[5000..10_000]
            .iter()
            .zip(5001..)
            .map(|(path, at)| file(path, 5, at, range(0, 50_000))),
    );
    assert!(select_tier(&stacked, 1, &probe).unwrap().contains(&true));
    assert!(start.elapsed().as_secs() < 30, "{:?}", start.elapsed());
    // New files of one key beside as many tiny neighbours.
    let mut beside = (0..50_000)
        .map(|i| file(&paths[i], 1, 0, range(-9, -9)))
        .collect::<Vec<_>>();
    beside.extend(view(1, 10, |i| i + 1).into_iter().skip(50_000).take(50_000));
    assert!(!select_tier(&beside, u64::MAX, &probe)
        .unwrap()
        .contains(&false));
    // Groups that overlap in part, and groups with a file at both ends, which
    // gain nothing, however many starts are tried.
    let areas = two_areas(20_000, false);
    let areas = areas
        .iter()
        .map(|(path, sequence, keys)| file(path, 30, *sequence, *keys));
    let areas = areas.collect::<Vec<_>>();
    assert!(select_tier(&areas, 30, &probe).unwrap().contains(&true));
    let ends = areas.iter().filter(|f| !f.path.ends_with('1'));
    let ends = ends.copied().collect::<Vec<_>>();
    assert!(!select_tier(&ends, 30, &probe).unwrap().contains(&true));
    let stop = select_tier(&full, 100, &|| Err("cancelled".into()));
    assert_eq!(stop.unwrap_err(), "cancelled");
}
