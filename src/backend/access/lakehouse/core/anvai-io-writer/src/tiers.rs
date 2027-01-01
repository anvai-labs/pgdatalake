//! Which files a repeated sort takes. It works on sizes and key ranges alone
//! and opens no file. The ranges may come from any writer. A wrong one makes
//! the choice worse and never the sorted result, which is checked on its own.
use crate::Probe;
use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};

/// Data joins a larger run once it weighs this part of what it would rewrite.
pub const TIER_RATIO: u64 = 4;

/// How many places of the index a search without new data may look at before
/// it leaves out starts. Tables of a thousand files stay below this whatever
/// their layout. Beyond it each step is twice as long as the one before.
const SEARCH: usize = 1 << 21;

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
    /// The ends without NULLs, or `NO_VALUES`.
    values: (i128, i128),
}

const NO_VALUES: (i128, i128) = (OPEN, -OPEN);

impl KeyRange {
    #[must_use]
    pub fn new(stats: KeyStats, descending: bool, nulls_first: bool) -> Self {
        let open = Self {
            low: -OPEN,
            high: OPEN,
            values: NO_VALUES,
        };
        let Some(nulls) = stats.nulls.filter(|n| (0..=stats.rows).contains(n)) else {
            return open;
        };
        let null = if nulls_first { -NULL } else { NULL };
        if nulls == stats.rows && nulls > 0 {
            return Self {
                low: null,
                high: null,
                values: NO_VALUES,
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
        let values = (low, high);
        let (low, high) = if nulls == 0 {
            values
        } else {
            (low.min(null), high.max(null))
        };
        Self { low, high, values }
    }

    /// Whether a file belongs to what is taken: it shares more than an end
    /// with this range or lies within it. A file that only begins where the
    /// range ends stays, or each call would pull in the next one. A file that
    /// holds just the key at an end goes along. Left behind, such files would
    /// pile up with every append.
    fn covers(self, file: Self) -> bool {
        (self.low < file.high && file.low < self.high)
            || (self.low <= file.low && file.high <= self.high)
    }

    fn join(self, other: Self) -> Self {
        Self {
            low: self.low.min(other.low),
            high: self.high.max(other.high),
            values: (
                self.values.0.min(other.values.0),
                self.values.1.max(other.values.1),
            ),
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
    /// The values of the whole table.
    values: (i128, i128),
    /// The places looked at so far.
    looked: Cell<usize>,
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
            values: files.iter().fold(NO_VALUES, |(low, high), f| {
                (low.min(f.range.values.0), high.max(f.range.values.1))
            }),
            looked: Cell::new(0),
        }
    }

    /// How many files begin below `place`.
    fn begin_below(&self, files: &[TierFile<'_>], place: i128) -> usize {
        self.by_low.partition_point(|&f| files[f].range.low < place)
    }

    /// Visit the files that share at least an end with `range`, in any order.
    fn touching(&self, files: &[TierFile<'_>], range: KeyRange, mut visit: impl FnMut(usize)) {
        let end = self
            .by_low
            .partition_point(|&f| files[f].range.low <= range.high);
        let width = self.highest.len() / 2;
        // Each node with its first leaf and the number of leaves below it.
        let mut open = vec![(1, 0, width)];
        while let Some((node, first, leaves)) = open.pop() {
            self.looked.set(self.looked.get() + 1);
            if first >= end || self.highest[node] < range.low {
                continue;
            }
            if leaves > 1 {
                let half = leaves / 2;
                open.push((2 * node, first, half));
                open.push((2 * node + 1, first + half, half));
            } else {
                visit(self.by_low[first]);
            }
        }
    }

    /// The files that `after` may cover and `before` did not. They begin at or
    /// above its high end, or end at or below its low end.
    fn beyond(
        &self,
        files: &[TierFile<'_>],
        before: KeyRange,
        after: KeyRange,
        near: &mut Vec<usize>,
    ) {
        if after.high > before.high {
            let first = self.begin_below(files, before.high);
            let begin = self.by_low[first..].iter().copied();
            near.extend(begin.take_while(|&f| files[f].range.low <= after.high));
        }
        if after.low < before.low {
            let first = self
                .by_high
                .partition_point(|&f| files[f].range.high < after.low);
            let end = self.by_high[first..].iter().copied();
            near.extend(end.take_while(|&f| files[f].range.high <= before.low));
        }
        self.looked.set(self.looked.get() + near.len());
    }

    /// How many keys a range spans. NULLs count as the next key beyond the
    /// values of the table. A rewrite changes those only where it replaces a
    /// file with wrong or missing statistics, and each such file goes once.
    fn width(&self, range: KeyRange) -> i128 {
        let (low, high) = self.values;
        if low > high {
            return 0;
        }
        let place = |at: i128| at.clamp(low - 1, high + 1);
        place(range.high) - place(range.low)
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

    /// Whether the smallest run from `least` on that is covered may join. It
    /// looks only at files nearby, so a start that joins nothing is cheap.
    fn meets(&self, files: &[TierFile<'_>], index: &Index, least: usize) -> bool {
        let (mut first, mut bytes) = (usize::MAX, 0_u64);
        index.touching(files, self.range, |f| {
            let run = index.run[f];
            if run >= least
                && run <= first
                && !self.chosen.contains(&f)
                && self.range.covers(files[f].range)
            {
                let before = if run == first { bytes } else { 0 };
                (first, bytes) = (run, before.saturating_add(files[f].bytes));
            }
        });
        first < usize::MAX && self.outweighs(bytes)
    }

    /// Join runs from `least` on, smallest first, then neighbours from them.
    fn grow(
        &mut self,
        files: &[TierFile<'_>],
        index: &Index,
        least: usize,
        target: u64,
        probe: &Probe<'_>,
    ) -> Result<(), String> {
        if self.meets(files, index, least) {
            self.join_runs(files, index, least, probe)?;
        }
        let mut next = Neighbours {
            below: files.len(),
            above: 0,
        };
        while let Some(file) = next.find(self, files, index, least, target) {
            if self.chosen.len().is_multiple_of(1024) {
                probe()?;
            }
            self.add(files, file);
        }
        Ok(())
    }

    fn join_runs(
        &mut self,
        files: &[TierFile<'_>],
        index: &Index,
        mut least: usize,
        probe: &Probe<'_>,
    ) -> Result<(), String> {
        // The covered files by run.
        let mut covered = BTreeSet::new();
        let mut near = Vec::new();
        index.touching(files, self.range, |f| near.push(f));
        loop {
            probe()?;
            for f in near.drain(..) {
                let run = index.run[f];
                if run >= least
                    && run < usize::MAX
                    && !self.chosen.contains(&f)
                    && self.range.covers(files[f].range)
                {
                    covered.insert((run, f));
                }
            }
            let Some((run, file)) = covered.pop_first() else {
                return Ok(());
            };
            let mut part = vec![file];
            while covered.first().is_some_and(|next| next.0 == run) {
                part.extend(covered.pop_first().map(|next| next.1));
            }
            let bytes = part
                .iter()
                .fold(0_u64, |n, &f| n.saturating_add(files[f].bytes));
            if !self.outweighs(bytes) {
                return Ok(());
            }
            let before = self.range;
            for file in part {
                self.add(files, file);
            }
            least = run + 1;
            index.beyond(files, before, self.range, &mut near);
        }
    }

    /// Whether a rewrite of sorted files alone is worth it. Either way such
    /// rewrites come to an end. The start is used up and the output is one
    /// run, so there are never more runs than before.
    ///
    /// - With a second run taken whole, there are fewer.
    /// - The output spans the taken range at most once. If the files together
    ///   span a quarter more, the sum over the table falls.
    fn gains(&self, files: &[TierFile<'_>], runs: &[Run], index: &Index) -> bool {
        let spans = self.chosen.iter().map(|&f| index.width(files[f].range));
        4 * spans.sum::<i128>() > 5 * index.width(self.range) || self.saves_a_run(runs, index)
    }

    fn saves_a_run(&self, runs: &[Run], index: &Index) -> bool {
        let mut taken = BTreeMap::<usize, usize>::new();
        for &file in &self.chosen {
            *taken.entry(index.run[file]).or_default() += 1;
        }
        let whole = |&(&run, &count): &(&usize, &usize)| runs[run].files.len() == count;
        taken.iter().filter(whole).count() >= 2
    }
}

/// How far the files on both sides are known to be taken, as places in
/// `by_high` and `by_low`. What is taken only grows, so these only move on.
struct Neighbours {
    below: usize,
    above: usize,
}

impl Neighbours {
    /// The next file on one side, if its run may join, one output file can
    /// hold the result and no other file reaches into the gap.
    fn find(
        &mut self,
        taken: &Taken,
        files: &[TierFile<'_>],
        index: &Index,
        least: usize,
        target: u64,
    ) -> Option<usize> {
        let KeyRange { low, high, .. } = taken.range;
        let ended = index
            .by_high
            .partition_point(|&f| files[f].range.high <= low);
        self.below = self.below.min(ended);
        while self.below > 0 && taken.chosen.contains(&index.by_high[self.below - 1]) {
            self.below -= 1;
        }
        self.above = self.above.max(index.begin_below(files, high));
        while self.above < files.len() && taken.chosen.contains(&index.by_low[self.above]) {
            self.above += 1;
        }
        let fits = |f: usize| {
            index.run[f] >= least
                && taken.bytes.saturating_add(files[f].bytes) <= target
                && taken.outweighs(files[f].bytes)
        };
        let below = self.below.checked_sub(1).map(|at| index.by_high[at]);
        below
            .filter(|&f| fits(f) && !index.blocked(files, files[f].range.high, low))
            .or_else(|| {
                let above = index.by_low.get(self.above).copied();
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
/// gains from a larger one is taken with what joins it. It never starts from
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
        taken.grow(files, &index, 0, target, probe)?;
        return Ok(flags(taken.chosen));
    }
    let (mut at, mut step) = (0, 1);
    while let Some(run) = runs.get(at) {
        if at.is_multiple_of(64) || step > 1 {
            probe()?;
        }
        if let Some(mut taken) = Taken::start(files, &run.files) {
            taken.grow(files, &index, at + 1, target, probe)?;
            if taken.gains(files, &runs, &index) {
                return Ok(flags(taken.chosen));
            }
        }
        if index.looked.get() > SEARCH {
            step *= 2;
        }
        at += step;
    }
    Ok(flags(BTreeSet::new()))
}

#[cfg(test)]
#[path = "tiers_tests.rs"]
mod tests;
