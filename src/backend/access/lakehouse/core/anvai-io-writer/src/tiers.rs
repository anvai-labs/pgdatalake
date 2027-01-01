//! Which files a repeated sort takes. It works on sizes and key ranges alone
//! and opens no file. The ranges may come from any writer. A wrong one makes
//! the choice worse and never the sorted result, which is checked on its own.
use std::collections::BTreeMap;

/// Data joins a larger run once it weighs this part of what it would rewrite.
pub const TIER_RATIO: u64 = 4;

/// The places a first key can have, in the order of the sort. NULL lies
/// outside every value, and an unknown end outside of that.
const NULL: i128 = 1 << 100;
const OPEN: i128 = 1 << 101;

/// What the statistics of one file say about the first key of an order.
#[derive(Clone, Copy, Debug)]
pub struct KeyStats {
    pub rows: i64,
    pub nulls: Option<i64>,
    pub lower: Option<i64>,
    pub upper: Option<i64>,
}

/// The closed range of first keys in a file, in the order of the sort.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct KeyRange {
    low: i128,
    high: i128,
}

impl KeyRange {
    #[must_use]
    pub fn new(stats: KeyStats, descending: bool, nulls_first: bool) -> Self {
        let open = Self {
            low: -OPEN,
            high: OPEN,
        };
        let Some(nulls) = stats.nulls.filter(|n| (0..=stats.rows).contains(n)) else {
            return open;
        };
        let null = if nulls_first { -NULL } else { NULL };
        if nulls == stats.rows && nulls > 0 {
            return Self {
                low: null,
                high: null,
            };
        }
        let (Some(lower), Some(upper)) = (stats.lower, stats.upper) else {
            return open;
        };
        if lower > upper {
            return open;
        }
        let (low, high) = if descending {
            (-i128::from(upper), -i128::from(lower))
        } else {
            (lower.into(), upper.into())
        };
        if nulls == 0 {
            Self { low, high }
        } else {
            Self {
                low: low.min(null),
                high: high.max(null),
            }
        }
    }

    /// Whether the ranges share more than an end. Files of one sort may share
    /// an end, and taking such a file would pull in the next one each time.
    /// Two files of one and the same key do overlap.
    fn overlaps(self, other: Self) -> bool {
        (self.low < other.high && other.low < self.high) || self == other
    }

    fn join(self, other: Self) -> Self {
        Self {
            low: self.low.min(other.low),
            high: self.high.max(other.high),
        }
    }
}

/// One live file. `claimed` says that it carries the order's ID, and
/// `sequence` names the commit that added it.
#[derive(Clone, Copy, Debug)]
pub struct TierFile<'a> {
    pub path: &'a str,
    pub bytes: u64,
    pub sequence: i64,
    pub claimed: bool,
    pub range: KeyRange,
}

/// The files of one commit that follow each other, or one file by itself.
struct Run {
    files: Vec<usize>,
    bytes: u64,
}

struct Taken {
    chosen: Vec<bool>,
    bytes: u64,
    range: KeyRange,
}

impl Taken {
    fn start(files: &[TierFile<'_>], from: &[usize]) -> Option<Self> {
        let (first, rest) = from.split_first()?;
        let mut taken = Self {
            chosen: vec![false; files.len()],
            bytes: 0,
            range: files[*first].range,
        };
        taken.add(files, *first);
        for &file in rest {
            taken.add(files, file);
        }
        Some(taken)
    }

    fn add(&mut self, files: &[TierFile<'_>], file: usize) {
        self.chosen[file] = true;
        self.bytes = self.bytes.saturating_add(files[file].bytes);
        self.range = self.range.join(files[file].range);
    }

    fn outweighs(&self, bytes: u64) -> bool {
        self.bytes.saturating_mul(TIER_RATIO) >= bytes
    }

    /// Join these runs, then neighbours from them. Says whether anything joined.
    fn grow(&mut self, files: &[TierFile<'_>], runs: &[Run], target: u64) -> bool {
        let mut grew = false;
        for run in runs {
            let part = run
                .files
                .iter()
                .copied()
                .filter(|&f| !self.chosen[f] && files[f].range.overlaps(self.range))
                .collect::<Vec<_>>();
            let bytes = part
                .iter()
                .fold(0_u64, |n, &f| n.saturating_add(files[f].bytes));
            if part.is_empty() {
                continue;
            }
            if !self.outweighs(bytes) {
                break;
            }
            for file in part {
                self.add(files, file);
            }
            grew = true;
        }
        while let Some(file) = self.neighbour(files, runs, target) {
            self.add(files, file);
            grew = true;
        }
        grew
    }

    /// The next file on one side, if one output file can hold the result and
    /// no other file reaches into the gap.
    fn neighbour(&self, files: &[TierFile<'_>], runs: &[Run], target: u64) -> Option<usize> {
        let open = |f: &usize| !self.chosen[*f];
        let rest = || {
            runs.iter()
                .flat_map(|r| r.files.iter().copied().filter(open))
        };
        let name = |f: usize| (files[f].sequence, files[f].path);
        let below = rest()
            .filter(|&f| files[f].range.high <= self.range.low)
            .max_by_key(|&f| (files[f].range.high, files[f].range.low, name(f)));
        let above = rest()
            .filter(|&f| files[f].range.low >= self.range.high)
            .min_by_key(|&f| (files[f].range.low, files[f].range.high, name(f)));
        below.into_iter().chain(above).find(|&f| {
            let joined = self.range.join(files[f].range);
            self.bytes.saturating_add(files[f].bytes) <= target
                && self.outweighs(files[f].bytes)
                && !(0..files.len())
                    .filter(open)
                    .any(|g| g != f && files[g].range.overlaps(joined))
        })
    }
}

/// Files with a claim form one run where one commit added them and none
/// overlaps another. Any other file is a run of its own. Smallest first.
fn runs(files: &[TierFile<'_>]) -> Vec<Run> {
    let mut commits = BTreeMap::<i64, Vec<usize>>::new();
    for (index, file) in files.iter().enumerate().filter(|(_, f)| f.claimed) {
        commits.entry(file.sequence).or_default().push(index);
    }
    let mut runs = Vec::new();
    for mut added in commits.into_values() {
        added.sort_unstable_by_key(|&f| (files[f].range.low, files[f].range.high, files[f].path));
        if added
            .windows(2)
            .all(|pair| files[pair[0]].range.high <= files[pair[1]].range.low)
        {
            runs.push(added);
        } else {
            runs.extend(added.into_iter().map(|f| vec![f]));
        }
    }
    let mut runs = runs
        .into_iter()
        .map(|members| Run {
            bytes: members
                .iter()
                .fold(0, |n, &f| files[f].bytes.saturating_add(n)),
            files: members,
        })
        .collect::<Vec<_>>();
    runs.sort_by_key(|run| {
        let first = files[run.files[0]];
        (run.bytes, first.sequence, first.path)
    });
    runs
}

/// Choose the files of one sorted rewrite, as one flag per file. None is
/// chosen if there is nothing to gain. `target` is the size of an output file.
///
/// Files without a claim are always taken. Without any, the smallest run that
/// some larger run can join is taken with what joins it. It never starts from
/// the larger side, which would rewrite much for little.
#[must_use]
pub fn select_tier(files: &[TierFile<'_>], target: u64) -> Vec<bool> {
    let runs = runs(files);
    let loose = (0..files.len())
        .filter(|&f| !files[f].claimed)
        .collect::<Vec<_>>();
    if let Some(mut taken) = Taken::start(files, &loose) {
        taken.grow(files, &runs, target);
        return taken.chosen;
    }
    (0..runs.len())
        .find_map(|at| {
            let mut taken = Taken::start(files, &runs[at].files)?;
            let grew = taken.grow(files, &runs[at + 1..], target);
            grew.then_some(taken.chosen)
        })
        .unwrap_or_else(|| vec![false; files.len()])
}
