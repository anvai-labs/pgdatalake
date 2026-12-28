//! When to decode the other columns for the matching rows alone.
//!
//! The filter columns of a row group are decoded first. Reading the others by
//! a selection saves the pages between the matches, and costs a restart at each
//! run of them. So the number of separate runs decides, not the share of rows
//! that match: a tenth of the rows in a few runs pays, and as many scattered
//! rows do not.

/// Rows of a group for each run of matching rows, at least. In 96 cases of
/// 262,144 rows (1 to 8 other columns, runs of 1 to 1,024 rows, 0.1% to 40% of
/// the rows) every one of the 60 below this many runs was faster by the
/// selection, by 2% at least; the first loss came near 6 runs in 1,000 rows.
pub const MIN_ROWS_PER_RUN: u64 = 500;

/// Whether to decode the other columns of a group of `rows` rows by a selection
/// of `runs` separate runs with `matches` rows. No run at all always pays:
/// nothing is left to read. More than half of the rows leave too little to skip.
#[must_use]
pub fn selection_pays(rows: u64, runs: u64, matches: u64) -> bool {
    let few = runs.checked_mul(MIN_ROWS_PER_RUN);
    few.is_some_and(|needed| needed <= rows) && matches <= rows / 2
}

/// Rows for each run of matching rows, at least, while a group is looked through
/// whose first batch was handed over. A judgement, not a measurement.
const MIN_ROWS_TO_LOOK_ON: u64 = 5_000;

/// Whether to look on for the last match of such a group after `seen` more rows
/// with `runs` runs. What lies behind it need not be read. The host may still
/// want a few rows only, and runs that come often go on to the end of the group
/// as a rule. The first two say nothing yet.
#[must_use]
pub fn looking_on_pays(seen: u64, runs: u64) -> bool {
    let few = runs.saturating_sub(2).checked_mul(MIN_ROWS_TO_LOOK_ON);
    few.is_some_and(|needed| needed <= seen)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn few_runs_pay_and_many_do_not() {
        // Runs in a group of 262,144 rows, as measured, and the gain.
        for (runs, gain) in [(0, 116.0), (5, 5.24), (260, 1.06), (472, 1.02)] {
            assert!(
                selection_pays(262_144, runs, runs),
                "{runs} runs gained {gain}"
            );
        }
        for (runs, gain) in [(2_621, 0.92), (13_104, 0.49), (30_301, 0.83)] {
            assert!(
                !selection_pays(262_144, runs, runs),
                "{runs} runs gained {gain}"
            );
        }
    }

    #[test]
    fn small_groups_and_extreme_counts_are_decided() {
        assert!(selection_pays(0, 0, 0));
        assert!(!selection_pays(499, 1, 1));
        assert!(selection_pays(500, 1, 1));
        assert!(!selection_pays(u64::MAX, u64::MAX, u64::MAX));
    }

    #[test]
    fn a_group_that_mostly_matches_is_read_whole() {
        assert!(selection_pays(262_144, 1, 131_072));
        assert!(!selection_pays(262_144, 1, 131_073));
    }

    #[test]
    fn runs_that_come_often_end_the_look_ahead() {
        assert!(looking_on_pays(0, 0));
        // Two runs at once are no pattern, three are.
        assert!(looking_on_pays(0, 2));
        assert!(!looking_on_pays(4_999, 3));
        assert!(looking_on_pays(5_000, 3));
        assert!(looking_on_pays(250_000, 52));
        assert!(!looking_on_pays(250_000, 53));
        assert!(!looking_on_pays(u64::MAX, u64::MAX));
    }
}
