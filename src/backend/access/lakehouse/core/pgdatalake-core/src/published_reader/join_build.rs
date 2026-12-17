//! Execution-local completion tracking for the published reader. Interpretation
//! of file metrics, field IDs and deletes stays in the admitted probe plan.
use super::{IntegerBuildDomain, ReadCancellation, VisibleReadError};
use arrow::array::Int64Array;
use std::num::NonZeroU16;

/// Events for one authorized build. Partition IDs are dense and zero-based.
/// A partition must finish exactly once, including when it supplied no rows.
pub enum IntegerBuildEvent {
    Batch { partition: u16, keys: Int64Array },
    Complete(u16),
}

/// One trusted host's post-filter keys for a single strict i64 equality edge.
/// The host fixes membership, rejects stale producers, and reports producer
/// errors through the iterator. It must unblock a waiting iterator on cancel.
pub struct PartitionedIntegerBuild<I> {
    pub probe_field_id: i64,
    pub partitions: NonZeroU16,
    pub events: I,
}

impl<I> PartitionedIntegerBuild<I>
where
    I: IntoIterator<Item = Result<IntegerBuildEvent, VisibleReadError>>,
{
    pub(super) fn reduce(
        self,
        token: &ReadCancellation,
    ) -> Result<IntegerBuildDomain, VisibleReadError> {
        let mut domain = IntegerBuildDomain::default();
        let mut completed = vec![false; usize::from(self.partitions.get())];
        let mut events = self.events.into_iter();
        loop {
            token.check()?;
            let event = events.next();
            token.check()?;
            let Some(event) = event else { break };
            let event = event?;
            let partition = match event {
                IntegerBuildEvent::Batch { partition, .. }
                | IntegerBuildEvent::Complete(partition) => partition,
            };
            let done = completed.get_mut(usize::from(partition)).ok_or_else(|| {
                VisibleReadError::Unsupported("unknown join build partition".into())
            })?;
            if *done {
                return Err(VisibleReadError::Unsupported(
                    "join build event after partition completion".into(),
                ));
            }
            match event {
                IntegerBuildEvent::Complete(_) => *done = true,
                IntegerBuildEvent::Batch { keys, .. } => {
                    for key in keys.iter().flatten() {
                        domain.include(key);
                    }
                }
            }
        }
        if completed.contains(&false) {
            return Err(VisibleReadError::Unavailable(
                "join build ended before every partition completed".into(),
            ));
        }
        Ok(domain)
    }
}

#[cfg(test)]
mod tests {
    use super::IntegerBuildDomain;
    use crate::scan::ScanPredicate;

    #[test]
    fn sparse_only_for_complete_bounded_domains_with_gaps() {
        let mut domain = IntegerBuildDomain::default();
        assert!(domain.pruning_predicate("k").is_none());
        for key in [-1, 0, 1, 1, -1] {
            domain.include(key);
            assert!(matches!(
                domain.pruning_predicate("k"),
                Some(ScanPredicate::PruningOnly(_))
            ));
        }
        let mut domain = IntegerBuildDomain::default();
        for _ in 0..63 {
            domain.include(i64::MAX);
        }
        domain.include(i64::MIN);
        let Some(ScanPredicate::IntegerIn { keys, .. }) = domain.pruning_predicate("k") else {
            panic!("expected sparse membership at the cap");
        };
        assert_eq!(keys.values(), [i64::MIN, i64::MAX]);
        domain.include(0);
        assert!(matches!(
            domain.pruning_predicate("k"),
            Some(ScanPredicate::PruningOnly(_))
        ));
        assert_eq!(domain.keys, 65);
        assert_eq!(domain.retained.len(), 64);
    }
}
