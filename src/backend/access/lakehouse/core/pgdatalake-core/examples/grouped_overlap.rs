//! Offline numeric bridge for the stock grouped execution profiler.
//! Arguments are domain, group count and pairs of passed and removed rows.
//! Output contains feasible endpoints followed by model endpoints or dashes.
//!
//! With --equality, supply groups then expression, class, passed and
//! removed per reference. Only feasible endpoints are returned.
//! With --covered, supply keys, covered keys, common covered keys,
//! then total and covered memberships per predicate.

#![forbid(unsafe_code)]

#[path = "../tests/grouped/grouped_keys.rs"]
pub mod grouped_keys;

use grouped_keys::{
    covered_overlap, equality_overlap, overlap, EqualityFilter, FilterPass, Membership,
};
use std::process::ExitCode;

fn estimate(row: &[u64]) -> Option<String> {
    let &[domain, groups, ref pairs @ ..] = row else {
        return None;
    };
    let (pairs, remainder) = pairs.as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    let scans: Vec<_> = pairs
        .iter()
        .map(|&[passed, removed]| FilterPass { passed, removed })
        .collect();
    let p = overlap(domain, groups, &scans)?;
    let model = p.independent.map_or_else(
        || "- -".to_owned(),
        |r| format!("{} {}", r.start(), r.end()),
    );
    Some(format!(
        "{} {} {model}",
        p.possible.start(),
        p.possible.end()
    ))
}

fn equality(row: &[u64]) -> Option<String> {
    let (&groups, rest) = row.split_first()?;
    let (filters, remainder) = rest.as_chunks::<4>();
    if !remainder.is_empty() {
        return None;
    }
    let mut evidence = filters
        .iter()
        .map(|&[expr, class, passed, removed]| {
            Some(EqualityFilter {
                expression: u32::try_from(expr).ok()?,
                class: u32::try_from(class).ok()?,
                rows: FilterPass { passed, removed },
            })
        })
        .collect::<Option<Vec<_>>>()?;
    let bounds = equality_overlap(groups, &mut evidence)?;
    Some(format!("{} {}", bounds.start(), bounds.end()))
}

fn covered(row: &[u64]) -> Option<String> {
    let (&[keys, subset, common], rest) = row.split_first_chunk::<3>()?;
    let (pairs, remainder) = rest.as_chunks::<2>();
    if !remainder.is_empty() {
        return None;
    }
    let filters: Vec<_> = pairs
        .iter()
        .map(|&[total, covered]| Membership { total, covered })
        .collect();
    let bounds = covered_overlap(keys, subset, common, &filters)?;
    Some(format!("{} {}", bounds.start(), bounds.end()))
}

fn main() -> ExitCode {
    let mut args = std::env::args().skip(1).peekable();
    let model = if args.next_if(|a| a == "--equality").is_some() {
        equality
    } else if args.next_if(|a| a == "--covered").is_some() {
        covered
    } else {
        estimate
    };
    let row = args.map(|v| v.parse()).collect::<Result<Vec<_>, _>>();
    let Some(output) = row.ok().and_then(|v| model(&v)) else {
        return ExitCode::FAILURE;
    };
    println!("{output}");
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::{covered, equality, estimate};

    #[test]
    fn covered_inputs_require_complete_pairs_and_one_common_frame() {
        assert_eq!(covered(&[10, 6, 1, 5, 2, 6, 3]).as_deref(), Some("3 4"));
        assert_eq!(covered(&[10, 6, 1, 5, 2, 6]), None);
        assert_eq!(covered(&[10, 6, 3, 5, 2, 6, 3]), None);
    }

    #[test]
    fn equality_inputs_preserve_token_width_and_arity() {
        assert_eq!(
            equality(&[10, 1, 2, 3, 7, 1, 2, 3, 7]).as_deref(),
            Some("3 3")
        );
        assert_eq!(equality(&[10, 1, 2, 3, 7, 1, 2, 3]), None);
        assert_eq!(equality(&[10, 1, 2, 3, 7, 1, (1 << 32) + 2, 3, 7]), None);
    }

    #[test]
    fn receipt_requires_complete_counter_pairs() {
        assert_eq!(estimate(&[10, 10, 5, 5, 5, 5]).as_deref(), Some("0 5 2 3"));
        assert_eq!(
            estimate(&[100, 10, 10, 0, 10, 0]).as_deref(),
            Some("10 10 - -")
        );
        for row in [
            &[][..],
            &[10, 10],
            &[10, 10, 4, 6, 4],
            &[10, 10, 4, 7, 3, 4],
        ] {
            assert_eq!(estimate(row), None);
        }
    }
}
