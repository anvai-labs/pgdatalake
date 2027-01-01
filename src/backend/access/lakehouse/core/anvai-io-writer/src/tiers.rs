//! Which files a repeated sort takes. It works on sizes and key ranges alone
//! and opens no file. The ranges may come from any writer. A wrong one makes
//! the choice worse and never the sorted result, which is checked on its own.
use crate::Probe;
use std::collections::{BTreeMap, BTreeSet};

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

/// Finds files by place without looking at all of them.
struct Index {
    /// All files by the low end of their range, and by the high end.
    by_low: Vec<usize>,
    by_high: Vec<usize>,
    /// The highest end under each node of a binary tree over `by_low`.
    highest: Vec<i128>,
    /// The run of each file, where smaller runs come first.
    run: Vec<usize>,
}

impl Index {
    fn new(files: &[TierFile<'_>], runs: &[Run]) -> Self {
        let name = |f: usize| (files[f].sequence, files[f].path);
        let mut by_low = (0..files.len()).collect::<Vec<_>>();
        let mut by_high = by_low.clone();
        by_low.sort_unstable_by_key(|&f| (files[f].range.low, files[f].range.high, name(f)));
        by_high.sort_unstable_by_key(|&f| (files[f].range.high, files[f].range.low, name(f)));
        let width = files.len().next_power_of_two();
        let mut highest = vec![-OPEN - 1; 2 * width];
        for (leaf, &file) in by_low.iter().enumerate() {
            highest[width + leaf] = files[file].range.high;
        }
        for node in (1..width).rev() {
            highest[node] = highest[2 * node].max(highest[2 * node + 1]);
        }
        let mut run = vec![usize::MAX; files.len()];
        for (at, members) in runs.iter().enumerate() {
            for &file in &members.files {
                run[file] = at;
            }
        }
        Self {
            by_low,
            by_high,
            highest,
            run,
        }
    }

    /// How many files begin below `place`.
    fn begin_below(&self, files: &[TierFile<'_>], place: i128) -> usize {
        self.by_low.partition_point(|&f| files[f].range.low < place)
    }

    /// Visit the files that overlap `range`, in any order.
    fn overlapping(&self, files: &[TierFile<'_>], range: KeyRange, mut visit: impl FnMut(usize)) {
        let end = self
            .by_low
            .partition_point(|&f| files[f].range.low <= range.high);
        let width = self.highest.len() / 2;
        // Each node with its first leaf and the number of leaves below it.
        let mut open = vec![(1, 0, width)];
        while let Some((node, first, leaves)) = open.pop() {
            if first >= end || self.highest[node] < range.low {
                continue;
            }
            if leaves > 1 {
                let half = leaves / 2;
                open.push((2 * node, first, half));
                open.push((2 * node + 1, first + half, half));
            } else if files[self.by_low[first]].range.overlaps(range) {
                visit(self.by_low[first]);
            }
        }
    }

    /// Whether a file reaches into the open gap between two places. The
    /// files that border the gap do not.
    fn blocked(&self, files: &[TierFile<'_>], low: i128, high: i128) -> bool {
        // Cover the leaves of all files that begin below the gap's high end.
        let (mut left, mut right) = (
            self.highest.len() / 2,
            self.highest.len() / 2 + self.begin_below(files, high),
        );
        let mut reach = -OPEN - 1;
        while left < right {
            if left % 2 == 1 {
                reach = reach.max(self.highest[left]);
                left += 1;
            }
            if right % 2 == 1 {
                right -= 1;
                reach = reach.max(self.highest[right]);
            }
            left /= 2;
            right /= 2;
        }
        reach > low
    }
}

struct Taken {
    chosen: BTreeSet<usize>,
    bytes: u64,
    range: KeyRange,
}

impl Taken {
    fn start(files: &[TierFile<'_>], from: &[usize]) -> Option<Self> {
        let mut taken = Self {
            chosen: BTreeSet::new(),
            bytes: 0,
            range: files[*from.first()?].range,
        };
        for &file in from {
            taken.add(files, file);
        }
        Some(taken)
    }

    fn add(&mut self, files: &[TierFile<'_>], file: usize) {
        self.chosen.insert(file);
        self.bytes = self.bytes.saturating_add(files[file].bytes);
        self.range = self.range.join(files[file].range);
    }

    fn outweighs(&self, bytes: u64) -> bool {
        self.bytes.saturating_mul(TIER_RATIO) >= bytes
    }

    /// Whether the smallest run from `least` on that overlaps may join. It
    /// looks only at files that overlap, so a start that joins nothing is cheap.
    fn meets(&self, files: &[TierFile<'_>], index: &Index, least: usize) -> bool {
        let (mut first, mut bytes) = (usize::MAX, 0_u64);
        index.overlapping(files, self.range, |f| {
            let run = index.run[f];
            if run >= least && run <= first && !self.chosen.contains(&f) {
                let before = if run == first { bytes } else { 0 };
                (first, bytes) = (run, before.saturating_add(files[f].bytes));
            }
        });
        first < usize::MAX && self.outweighs(bytes)
    }

    /// Join runs from `least` on, smallest first, then neighbours from them.
    /// Says whether anything joined.
    fn grow(
        &mut self,
        files: &[TierFile<'_>],
        (runs, index): (&[Run], &Index),
        least: usize,
        target: u64,
        probe: &Probe<'_>,
    ) -> Result<bool, String> {
        let mut grew = self.meets(files, index, least);
        for run in if grew { &runs[least..] } else { &[] } {
            let part = run
                .files
                .iter()
                .copied()
                .filter(|&f| !self.chosen.contains(&f) && files[f].range.overlaps(self.range))
                .collect::<Vec<_>>();
            let bytes = part
                .iter()
                .fold(0_u64, |n, &f| n.saturating_add(files[f].bytes));
            if !self.outweighs(bytes) {
                break;
            }
            for file in part {
                self.add(files, file);
            }
        }
        while let Some(file) = self.neighbour(files, index, least, target) {
            if self.chosen.len().is_multiple_of(1024) {
                probe()?;
            }
            self.add(files, file);
            grew = true;
        }
        Ok(grew)
    }

    /// The next file on one side, if its run may join, one output file can
    /// hold the result and no other file reaches into the gap.
    fn neighbour(
        &self,
        files: &[TierFile<'_>],
        index: &Index,
        least: usize,
        target: u64,
    ) -> Option<usize> {
        let free = |f: &usize| !self.chosen.contains(f);
        let KeyRange { low, high } = self.range;
        let ended = index
            .by_high
            .partition_point(|&f| files[f].range.high <= low);
        let below = index.by_high[..ended].iter().rev().copied().find(free);
        let above = index.by_low[index.begin_below(files, high)..]
            .iter()
            .copied()
            .find(free);
        let fits = |f: usize| {
            index.run[f] >= least
                && self.bytes.saturating_add(files[f].bytes) <= target
                && self.outweighs(files[f].bytes)
        };
        below
            .filter(|&f| fits(f) && !index.blocked(files, files[f].range.high, low))
            .or_else(|| {
                above.filter(|&f| fits(f) && !index.blocked(files, high, files[f].range.low))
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
/// chosen if there is nothing to gain. `target` is the size of an output file,
/// and `probe` ends the search when it fails.
///
/// Files without a claim are always taken. Without any, the smallest run that
/// some larger run can join is taken with what joins it. It never starts from
/// the larger side, which would rewrite much for little.
///
/// # Errors
/// Returns the error of `probe`, and no other.
pub fn select_tier(
    files: &[TierFile<'_>],
    target: u64,
    probe: &Probe<'_>,
) -> Result<Vec<bool>, String> {
    let runs = runs(files);
    let index = Index::new(files, &runs);
    let flags = |chosen: BTreeSet<usize>| {
        let mut flags = vec![false; files.len()];
        for file in chosen {
            flags[file] = true;
        }
        flags
    };
    let loose = (0..files.len())
        .filter(|&f| !files[f].claimed)
        .collect::<Vec<_>>();
    if let Some(mut taken) = Taken::start(files, &loose) {
        taken.grow(files, (&runs, &index), 0, target, probe)?;
        return Ok(flags(taken.chosen));
    }
    for (at, run) in runs.iter().enumerate() {
        if at.is_multiple_of(64) {
            probe()?;
        }
        if let Some(mut taken) = Taken::start(files, &run.files) {
            if taken.grow(files, (&runs, &index), at + 1, target, probe)? {
                return Ok(flags(taken.chosen));
            }
        }
    }
    Ok(flags(BTreeSet::new()))
}

#[cfg(test)]
#[path = "tiers_tests.rs"]
mod tests;
