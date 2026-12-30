//! Worked examples from 21e. Pure byte arithmetic, no allocator.
const MIB: u64 = 1 << 20;
const GIB: u64 = 1024 * MIB;

#[test]
fn total_does_not_resize_a_fixed_owner() {
    for t in [8 * GIB, 16 * GIB] {
        let (r, _) = room(t, t / 4, 0, 0);
        assert_eq!(r.min(512 * MIB), 512 * MIB);
    }
}

#[test]
fn debt_can_block_even_execution() {
    assert_eq!(
        room(8 * GIB, 2 * GIB, 5 * GIB, 2560 * MIB),
        (512 * MIB, 512 * MIB)
    );
    assert_eq!(room(8 * GIB, 4 * GIB, 5 * GIB, GIB), (0, 0));
    assert_eq!(room(8 * GIB, 4 * GIB, 4 * GIB, GIB), (0, 3 * GIB));
    assert_eq!(room(0, 0, 0, 0), (0, 0));
}

#[test]
fn scale_aggregate_reusable_demand_after_fixed_charges() {
    let demand = [8 * GIB, 4 * GIB, 2 * GIB, 2 * GIB];
    assert_eq!(
        targets(6 * GIB, GIB, demand),
        [2560 * MIB, 1280 * MIB, 640 * MIB, 640 * MIB]
    );
    assert_eq!(
        targets(12 * GIB, GIB, demand),
        [5632 * MIB, 2816 * MIB, 1408 * MIB, 1408 * MIB]
    );
    assert_eq!(
        targets(6 * GIB, GIB, [8 * GIB, 0, 0, 0]),
        [5 * GIB, 0, 0, 0]
    );
}

#[test]
fn idle_capacity_and_integer_rounding_do_not_mint_credit() {
    assert_eq!(targets(10, 11, [10, 10]), [0, 0]);
    assert_eq!(targets(10, 0, [0, 0]), [0, 0]);
    assert_eq!(targets(10, 0, [2, 3]), [2, 3]);
    assert_eq!(targets(10, 0, [6, 6, 6]), [3, 3, 3]);
    assert_eq!(targets(u64::MAX, 0, [u64::MAX; 2]), [u64::MAX / 2; 2]);
}

// Enabled ledger, byte limits before reclamation. Slot and owner gates
// can still refuse. Inputs are bytes including an already rounded reserve.
fn room(total: u64, reserve: u64, retained: u64, executing: u64) -> (u64, u64) {
    let cap = total.checked_sub(reserve).unwrap();
    if retained > cap {
        return (0, 0);
    }
    let free = total.saturating_sub(retained).saturating_sub(executing);
    ((cap - retained).min(free), free)
}

// The proposed targets cover additional reclaimable demand only. They
// are neither grants nor the operator's explicit hard ceilings.
fn targets<const N: usize>(cap: u64, fixed: u64, demand: [u64; N]) -> [u64; N] {
    let available = u128::from(cap.saturating_sub(fixed));
    let sum: u128 = demand.iter().copied().map(u128::from).sum();
    if sum <= available {
        return demand;
    }
    demand.map(|bytes| u64::try_from(u128::from(bytes) * available / sum).unwrap())
}

#[test]
fn record_limit_binds_with_gibibytes_free() {
    let occupied = 330 * 3 + 1;
    assert!(room(8 * GIB, 2 * GIB, 330 * 2049, MIB).0 > 5 * GIB);
    assert_eq!(slots_left(occupied), (0, 32, 33));
    assert_eq!(slots_left(990), (1, 33, 34));
    assert_eq!(slots_left(1023), (0, 0, 1));
    assert_eq!(slots_left(1024), (0, 0, 0));
}

// Free positions for retention, ordinary execution, and the whole table.
// The last figure includes reserved positions. Ordinary execution leaves
// one position for drain. Drain replay is scoped to each holder generation.
fn slots_left(occupied: u64) -> (u64, u64, u64) {
    let free = 1024_u64.checked_sub(occupied).unwrap();
    let execution = free.saturating_sub(1);
    (execution.saturating_sub(32), execution, free)
}
