//! Shadow comparison of two host-qualified grouping paths.
//!
//! The host proves equivalent grouping semantics, supplies a common input
//! and fixes the consumer. No plan, admission or memory grant is produced.

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Demand {
    Full,
    /// The result may stop early. Do not scale hash state by the row limit.
    MayStop,
    Unknown,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Order {
    /// The input supplies the complete grouping order without a sort.
    Presorted,
    /// A sort is needed, but its order is usable by a downstream consumer.
    Useful,
    /// A sort is needed only for grouping.
    Disposable,
    Unknown,
}

#[derive(Clone, Copy, Debug)]
pub struct HashState {
    /// Full groups in the largest instance. Include skew and duplicate
    /// groups across partial aggregates when estimating parallel work.
    pub groups_per_instance: u64,
    /// Include key, transition state, allocator and hash table overhead.
    /// Output width alone is insufficient.
    pub bytes_per_group: u64,
    /// Per-instance costs independent of the group count.
    pub fixed_bytes: u64,
    /// Simultaneously live instances including any participating leader.
    pub instances: u64,
    /// Byte limit on one hash aggregate.
    pub instance_limit: u64,
    /// Shared bytes left after reserving other live operators and work.
    pub remaining_bytes: u64,
}

impl HashState {
    fn footprint(self) -> Option<(u64, u64)> {
        if self.instances == 0 || self.groups_per_instance == 0 || self.bytes_per_group == 0 {
            return None;
        }
        let single = self
            .groups_per_instance
            .checked_mul(self.bytes_per_group)?
            .checked_add(self.fixed_bytes)?;
        Some((single, single.checked_mul(self.instances)?))
    }
}

#[derive(Clone, Copy, Debug)]
pub struct Shape {
    pub demand: Demand,
    pub order: Order,
    /// Omit when estimates, concurrency or either budget are unavailable.
    pub hash: Option<HashState>,
}

/// Which budgets the estimated hash footprint exceeds. A fit does not
/// guarantee that an execution will avoid spilling.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Pressure {
    Unknown,
    FitsEstimate,
    Instance,
    Concurrent,
    Both,
}

/// Which experiment to prioritize. Neither choice predicts a latency win.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Priority {
    Abstain,
    TryHash,
    TrySorted,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Assessment {
    pub pressure: Pressure,
    pub priority: Priority,
    pub instance_bytes: Option<u64>,
    pub total_bytes: Option<u64>,
}

#[must_use]
pub fn assess(shape: Shape) -> Assessment {
    let Some((state, (single, total))) = shape.hash.and_then(|h| Some((h, h.footprint()?))) else {
        return Assessment {
            pressure: Pressure::Unknown,
            priority: Priority::Abstain,
            instance_bytes: None,
            total_bytes: None,
        };
    };
    let pressure = match (single > state.instance_limit, total > state.remaining_bytes) {
        (true, true) => Pressure::Both,
        (true, false) => Pressure::Instance,
        (false, true) => Pressure::Concurrent,
        (false, false) => Pressure::FitsEstimate,
    };
    // A spill warning alone says nothing about the cost of sorting.
    let priority = match (shape.demand, shape.order, pressure) {
        (Demand::Full, Order::Disposable, Pressure::FitsEstimate) => Priority::TryHash,
        (Demand::Full | Demand::MayStop, Order::Presorted, _)
        | (Demand::MayStop, Order::Useful, _) => Priority::TrySorted,
        _ => Priority::Abstain,
    };
    Assessment {
        pressure,
        priority,
        instance_bytes: Some(single),
        total_bytes: Some(total),
    }
}
