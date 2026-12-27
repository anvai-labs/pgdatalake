//! Offline cardinality projection for a grouped producer consumed by a
//! strict inner equijoin of filtered references on the same non-null key.
//! The host certifies equivalence, scope and complete observations for a
//! representative key sample. No identifiers, expressions or raw keys enter.

/// A run of interchangeable keys in the sample. All counts except `keys`
/// are **per key**. Retain frame keys with no groups as all-zero buckets.
#[derive(Debug, Clone, Copy)]
pub struct KeyBucket<'a> {
    pub keys: u64,
    /// Full producer groups, before filtering the references.
    pub groups: u64,
    /// Rows left by each reference's own filters, in a stable order.
    pub counts: &'a [u64],
    /// Tuples left after all join residuals, before LIMIT or DISTINCT.
    pub survivors: u64,
}

/// No sample support means unknown, never a proof of an empty result.
#[derive(Debug, Clone, Copy, Eq, PartialEq)]
pub struct Filtered {
    pub rows: Option<u64>,
    pub distinct: Option<u64>,
}

#[derive(Debug, Eq, PartialEq)]
pub struct Projection {
    /// Estimated producer groups before any consumer predicates. Use
    /// only for a complete single-instance [hash state](anvai_io_plan::aggregate::HashState).
    pub groups: Option<u64>,
    pub filtered: Vec<Filtered>,
    /// Distinct keys present in every filtered reference.
    pub common_keys: Option<u64>,
    /// Tuples for the complete equality join before residuals.
    pub equality_rows: Option<u64>,
    /// After residuals, before any projection that removes duplicates.
    pub output_rows: Option<u64>,
}

fn accumulate(total: &mut u64, keys: u64, count: u64) -> Option<()> {
    *total = total.checked_add(keys.checked_mul(count)?)?;
    Some(())
}

/// Estimate for a target frame of `target_keys` distinct keys. An
/// independently known sample size catches incomplete accounting, but
/// cannot establish that the keys are unique, comparable or representative.
/// Apply the expansion once, after summing the per-key products. Reject
/// inconsistent observations and overflow. Scratch space is linear in
/// reference count, independent of frame size and join fanout.
#[must_use]
pub fn project(
    buckets: &[KeyBucket<'_>],
    sample_keys: u64,
    target_keys: u64,
) -> Option<Projection> {
    let arity = buckets.first()?.counts.len();
    if arity < 2 || sample_keys == 0 || target_keys == 0 {
        return None;
    }
    let mut counts = Vec::new();
    counts.try_reserve_exact(arity).ok()?;
    counts.resize(arity, (0_u64, 0_u64));
    let mut remaining = sample_keys;
    let mut groups = 0;
    let mut common_keys = 0;
    let mut equality_rows = 0;
    let mut output_rows = 0;
    for b in buckets {
        if b.keys == 0 || b.counts.len() != arity {
            return None;
        }
        // Bounds every running distinct count by sample_keys.
        remaining = remaining.checked_sub(b.keys)?;
        accumulate(&mut groups, b.keys, b.groups)?;
        // A missing reference makes the entire product zero regardless
        // of order, even when an intermediate product would overflow.
        let mut product = u64::from(!b.counts.contains(&0));
        for (&count, (rows, distinct)) in b.counts.iter().zip(&mut counts) {
            if count > b.groups {
                return None;
            }
            product = product.checked_mul(count)?;
            accumulate(rows, b.keys, count)?;
            if count != 0 {
                *distinct += b.keys;
            }
        }
        if b.survivors > product {
            return None;
        }
        if product != 0 {
            common_keys += b.keys;
        }
        accumulate(&mut equality_rows, b.keys, product)?;
        accumulate(&mut output_rows, b.keys, b.survivors)?;
    }
    if remaining != 0 {
        return None;
    }

    // The product of two u64 values plus half a u64 fits u128.
    let scale = |count: u64| -> Option<Option<u64>> {
        if count == 0 {
            return Some(None);
        }
        let denominator = u128::from(sample_keys);
        let numerator = u128::from(count) * u128::from(target_keys);
        let rounded = (numerator + denominator / 2) / denominator;
        Some(Some(u64::try_from(rounded.max(1)).ok()?))
    };
    let mut filtered = Vec::new();
    filtered.try_reserve_exact(arity).ok()?;
    for (rows, distinct) in counts {
        filtered.push(Filtered {
            rows: scale(rows)?,
            distinct: scale(distinct)?,
        });
    }
    Some(Projection {
        groups: scale(groups)?,
        filtered,
        common_keys: scale(common_keys)?,
        equality_rows: scale(equality_rows)?,
        output_rows: scale(output_rows)?,
    })
}

/// One forward pass over a complete grouped result. A consumer may
/// stop early, so passed plus removed need not equal the group count.
#[derive(Clone, Copy, Debug)]
pub struct FilterPass {
    pub passed: u64,
    pub removed: u64,
}

#[derive(Debug, Eq, PartialEq)]
pub struct KeyOverlap {
    /// Feasible common keys for these observations, independent of a model.
    pub possible: std::ops::RangeInclusive<u64>,
    /// Outward-rounded expectation under independent membership of keys
    /// drawn from the host's estimated domain. This is not a confidence
    /// interval. Suppress arithmetic overflow or contradictory estimates.
    pub independent: Option<std::ops::RangeInclusive<u64>>,
}

/// Offline alternative to sampling whole keys. The host must establish
/// one group per active non-null key, a common unfiltered key domain,
/// comparable permissions and pins, and simple inner equality joins.
/// This estimates overlap before residuals, never final output or memory.
#[must_use]
pub fn overlap(domain: u64, groups: u64, scans: &[FilterPass]) -> Option<KeyOverlap> {
    if groups == 0 || groups > domain || scans.len() < 2 {
        return None;
    }
    let (mut least, mut most) = (groups, groups);
    let mut products = Some((1_u128, 1_u128, 1_u128));
    for (i, scan) in scans.iter().enumerate() {
        // The unvisited suffix can pass in its entirety or fail in its entirety.
        let upper = groups.checked_sub(scan.removed)?;
        if scan.passed > upper {
            return None;
        }
        // Subtract the maximum union of the complements, stopping at zero.
        least = least.saturating_sub(groups - scan.passed);
        most = most.min(upper);
        // D * product(count / D). Round once after combining all references.
        products = products.and_then(|(low, high, denominator)| {
            Some((
                low.checked_mul(u128::from(scan.passed))?,
                high.checked_mul(u128::from(upper))?,
                denominator.checked_mul(if i == 0 { 1 } else { u128::from(domain) })?,
            ))
        });
    }
    let independent = products.and_then(|(low, high, d)| {
        if high / d < u128::from(least) || low.div_ceil(d) > u128::from(most) {
            return None;
        }
        Some(u64::try_from(low / d).ok()?..=u64::try_from(high.div_ceil(d)).ok()?)
    });
    Some(KeyOverlap {
        possible: least..=most,
        independent,
    })
}

/// An entire reference filter certified by the host as strict scalar
/// equality. Positive, statement-local ordinals identify a producer
/// expression and the equivalence class of its non-null bound value.
/// Different classes on one expression must be mutually exclusive.
#[derive(Clone, Copy, Debug)]
pub struct EqualityFilter {
    pub expression: u32,
    pub class: u32,
    pub rows: FilterPass,
}

/// Offline bounds before residuals for the same one-group-per-key shape
/// as [overlap]. The host verifies scope and comparison semantics first.
/// Sorts the caller's scratch slice in place. Never use this for pruning.
#[must_use]
pub fn equality_overlap(
    groups: u64,
    filters: &mut [EqualityFilter],
) -> Option<std::ops::RangeInclusive<u64>> {
    if groups == 0 || filters.len() < 2 {
        return None;
    }
    filters.sort_unstable_by_key(|f| (f.expression, f.class));
    let (mut least, mut most) = (groups, groups);
    for column in filters.chunk_by(|a, b| a.expression == b.expression) {
        let mut remaining = groups;
        for copies in column.chunk_by(|a, b| a.class == b.class) {
            // All copies describe the same passing set, even if their
            // readers stopped at different positions.
            let (mut low, mut high) = (0, groups);
            for filter in copies {
                if filter.expression == 0 || filter.class == 0 {
                    return None;
                }
                low = low.max(filter.rows.passed);
                high = high.min(groups.checked_sub(filter.rows.removed)?);
            }
            if low > high {
                return None;
            }
            remaining = remaining.checked_sub(low)?;
            least = least.saturating_sub(groups - low);
            most = most.min(high);
        }
        // Distinct equality classes imply an empty intersection. Still
        // validate every subsequent count before accepting that result.
        if column.first()?.class != column.last()?.class {
            least = 0;
            most = 0;
        }
    }
    Some(least..=most)
}

/// Exact passing key counts for one predicate on the entire frame and
/// on a host-certified common subset. No key or bitmap leaves the host.
#[derive(Clone, Copy, Debug)]
pub struct Membership {
    pub total: u64,
    pub covered: u64,
}

/// Bounds for the number of keys passing every predicate before residuals.
/// The host establishes identical authorized key ordinals, scope and
/// deterministic predicates. Each key has at most one row per reference.
/// `common` counts the intersection on exactly the same `covered` keys
/// in every reference. The complement need not resemble that subset.
/// This offline diagnostic cannot certify identity or authorize pruning.
#[must_use]
pub fn covered_overlap(
    keys: u64,
    covered: u64,
    common: u64,
    filters: &[Membership],
) -> Option<std::ops::RangeInclusive<u64>> {
    if keys == 0 || filters.len() < 2 {
        return None;
    }
    let remaining = keys.checked_sub(covered)?;
    let (mut minimum, mut maximum) = (covered, covered);
    let (mut low, mut high) = (remaining, remaining);
    for filter in filters {
        // Minimum intersection = population minus at most the sum of
        // complements. Subtract one at a time to avoid summation overflow.
        minimum = minimum.saturating_sub(covered.checked_sub(filter.covered)?);
        maximum = maximum.min(filter.covered);
        let unseen = filter.total.checked_sub(filter.covered)?;
        low = low.saturating_sub(remaining.checked_sub(unseen)?);
        high = high.min(unseen);
    }
    if !(minimum..=maximum).contains(&common) {
        return None;
    }
    Some(common.checked_add(low)?..=common.checked_add(high)?)
}
