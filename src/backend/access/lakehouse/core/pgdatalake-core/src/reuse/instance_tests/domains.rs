//! Two socket ledgers. Both peers have the test process's credentials.
//! A receipt belongs to its socket even when the numeric IDs coincide.
#[path = "domains/restart.rs"]
mod restart;
#[path = "domains/status.rs"]
mod status;

use super::{table_bytes, Budget, GrantClass, Limits, ReleaseOutcome, Server, Table, SLOTS};

pub(in crate::reuse::ranges) struct Domains {
    pub(in crate::reuse::ranges) private: Server,
    pub(in crate::reuse::ranges) group: Server,
    private_table: Table,
    group_table: Table,
}

impl Domains {
    // Fixed grant ceilings include each execution reserve. Count each
    // Table::new buffer once. This is no bound on process memory.
    fn required(private: Limits, group: Limits) -> Option<(u64, usize)> {
        // Server::start treats zero as an owner without a budget.
        if private.total() == 0 || group.total() == 0 {
            return None;
        }
        let tables = u64::try_from(table_bytes(SLOTS)?).ok()?.checked_mul(2)?;
        let grants = private.total().checked_add(group.total())?;
        Some((tables.checked_add(grants)?, SLOTS.checked_mul(2)?))
    }

    pub(in crate::reuse::ranges) fn fixed(
        private_total: u64,
        private_reserve: u64,
        group_total: u64,
        group_reserve: u64,
    ) -> Self {
        let private = Limits::new(private_total, private_reserve).unwrap();
        let group = Limits::new(group_total, group_reserve).unwrap();
        let (bytes, slots) = Self::required(private, group).unwrap();
        Self::checked(bytes, slots, private, group, |limits| {
            let table = Table::new();
            let server = Server::start(
                1,
                limits.total(),
                limits.execution_reserve(),
                table.bytes(),
                &table,
            );
            (server, table)
        })
        .unwrap()
    }

    fn checked(
        bytes: u64,
        slots: usize,
        private: Limits,
        group: Limits,
        start: impl Fn(Limits) -> (Server, Table),
    ) -> Option<Self> {
        let (needed, records) = Self::required(private, group)?;
        if bytes < needed || slots < records {
            return None;
        }
        let (private, private_table) = start(private);
        let (group, group_table) = start(group);
        Some(Self {
            private,
            group,
            private_table,
            group_table,
        })
    }
}

#[test]
fn short_common_allowance_starts_neither_owner() {
    let private = Limits::new(8192, 2048).unwrap();
    let group = Limits::new(4096, 1024).unwrap();
    let bytes = 8192 + 4096 + 2 * u64::try_from(table_bytes(16).unwrap()).unwrap();
    assert_eq!(Domains::required(private, group), Some((bytes, 32)));
    for (cap, slots) in [(bytes - 1, 32), (bytes, 31)] {
        assert!(Domains::checked(cap, slots, private, group, |_| {
            panic!("started an owner without both allocations")
        })
        .is_none());
    }
    for total in [0, u64::MAX - group.total(), u64::MAX] {
        let invalid = Limits::new(total, 0).unwrap();
        assert!(Domains::checked(u64::MAX, 32, invalid, group, |_| {
            panic!("started an owner with a disabled budget or an overflowing sum")
        })
        .is_none());
    }
}

#[test]
fn exhausted_group_slots_leave_private_credit_intact() {
    let domains = Domains::fixed(8192, 2048, 4096, 1024);
    assert_ne!(domains.private.path, domains.group.path);
    for (server, total, reserve) in [(&domains.private, 8192, 2048), (&domains.group, 4096, 1024)] {
        assert_eq!(server.client().register(), Some(Budget::On));
        let memory = server.memory();
        assert_eq!(memory["slots"], 16);
        assert_eq!(memory["total_bytes"], total);
        assert_eq!(memory["execution_reserve_bytes"], reserve);
        assert_eq!(memory["records"], 0);
    }
    let peer = domains.group.client();
    let mut grants = Vec::new();
    for _ in 0..14 {
        grants.push(peer.reserve(GrantClass::Retention, 1).unwrap());
    }
    assert!(peer.reserve(GrantClass::Retention, 1).is_none());
    grants.push(peer.reserve(GrantClass::Execution, 1).unwrap());
    assert!(peer.reserve(GrantClass::Execution, 1).is_none());
    grants.push(peer.reserve(GrantClass::Drain, 1).unwrap());
    let full = domains.group.memory();
    assert_eq!(full["records"], 16);
    assert_eq!(full["retention_bytes"], 14);
    assert_eq!(full["execution_bytes"], 2);
    assert_eq!(full["refused"], 2);

    let client = domains.private.client();
    let grant = client.reserve(GrantClass::Retention, 6144).unwrap();
    assert_eq!(grant.id, grants[0].id);
    assert!(client.reserve(GrantClass::Retention, 1).is_none());
    let booked = domains.private.memory();
    assert_eq!(booked["retention_bytes"], 6144);
    assert_eq!(booked["holders"][0]["pid"], std::process::id());
    assert_eq!(booked["holders"][0]["pid"], full["holders"][0]["pid"]);
    assert_eq!(client.release(grant.id), Some(ReleaseOutcome::Released));
    assert_eq!(domains.private.memory()["records"], 0);
    assert_eq!(domains.group.memory(), full);
    for grant in grants {
        assert_eq!(peer.release(grant.id), Some(ReleaseOutcome::Released));
    }
    assert_eq!(domains.group.memory()["records"], 0);
    assert!(client.reserve(GrantClass::Retention, 6145).is_none());
}

#[test]
fn execution_can_reclaim_only_the_resident_on_its_own_socket() {
    const ID: [u8; 32] = [7; 32];
    const TAG: &str = r#""12345678901234567890123456789012""#;
    let domains = Domains::fixed(8192, 2048, 4096, 1024);
    let private = domains.private.client();
    let group = domains.group.client();
    for client in [&private, &group] {
        client.publish(ID, 4, TAG, 0, b"data");
        assert!(client.candidate(ID).is_some());
    }
    let before = domains.private.memory();
    assert_eq!(before["retention_bytes"], 2052);
    assert_eq!(domains.group.memory()["retention_bytes"], 2052);
    let held = group.reserve(GrantClass::Execution, 4096).unwrap();
    assert!(group.candidate(ID).is_none());
    assert_eq!(domains.group.memory()["retention_bytes"], 0);
    assert_eq!(domains.private.memory(), before);
    assert!(private.candidate(ID).is_some());
    let grant = private.reserve(GrantClass::Execution, 8192).unwrap();
    assert!(private.candidate(ID).is_none());
    assert_eq!(domains.private.memory()["retention_bytes"], 0);
    assert_eq!(private.release(grant.id), Some(ReleaseOutcome::Released));
    assert_eq!(domains.private.memory()["records"], 0);
    assert_eq!(domains.group.memory()["execution_bytes"], 4096);
    assert_eq!(group.release(held.id), Some(ReleaseOutcome::Released));
    assert_eq!(domains.group.memory()["records"], 0);
}
