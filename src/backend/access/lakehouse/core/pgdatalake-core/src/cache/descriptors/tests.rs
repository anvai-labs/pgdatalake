use super::*;
use parquet::file::metadata::FileMetaData;
use parquet::schema::{parser::parse_message_type, types::SchemaDescriptor};

const INPUT: &[u8] = b"footer";

struct Fixture {
    cache: BlockCache,
    io: StorageIo,
    footer: Arc<ParquetMetaData>,
}

impl Fixture {
    fn new() -> Self {
        let cache = BlockCache::new(1 << 20);
        cache.set_metadata_mode(MetadataMode::Full);
        let io = StorageIo::test_handle(Box::new(object_store::memory::InMemory::new()), "local");
        let message = parse_message_type("message m { REQUIRED INT32 x; }").unwrap();
        let schema = Arc::new(SchemaDescriptor::new(Arc::new(message)));
        let file = FileMetaData::new(2, 0, None, None, schema, None);
        let footer = Arc::new(ParquetMetaData::new(file, vec![]));
        Self { cache, io, footer }
    }

    fn lookup(&self, path: &str) -> Lookup {
        self.cache.lookup_footer(&self.io, path, 128, INPUT)
    }

    fn section(&self, start: u64, bytes: &[u8]) -> Lookup {
        let section = Section {
            group: 0,
            leaf: 1,
            start,
            kind: Kind::Bloom,
        };
        self.cache.lookup_descriptor(
            || OpenIdentity::new(&self.io, "a", 128),
            bytes,
            Some(section),
        )
    }

    fn miss(&self, path: &str) -> Miss {
        let Lookup::Load(miss) = self.lookup(path) else {
            panic!("expected a miss for {path}");
        };
        miss
    }

    fn insert(&self, path: &str) -> Arc<Entry> {
        self.cache
            .publish_footer(&self.io, self.miss(path), INPUT, self.footer.clone())
            .unwrap()
    }

    fn limit_to_residents(&self) {
        let cost = self.cache.metadata_stats().resident;
        self.cache
            .set_max_bytes((100 * cost).div_ceil(super::super::METADATA_PERCENT));
        assert_eq!(self.cache.lock().metadata_limit(), cost);
    }

    fn expect_no_credit_request(&self, miss: Miss) {
        assert!(self
            .cache
            .publish_with(
                &self.io,
                miss,
                INPUT,
                Physical::Footer(self.footer.clone()),
                |_| panic!("unnecessary credit request")
            )
            .is_none());
    }
}

#[test]
fn only_verified_bytes_promote_a_candidate() {
    for (probe, victim) in [
        (b"FOOTER".as_slice(), "a"),
        (&INPUT[1..], "a"),
        (INPUT, "b"),
    ] {
        let f = Fixture::new();
        drop(f.insert("a"));
        drop(f.insert("b"));
        f.limit_to_residents();
        let result = f.cache.lookup_footer(&f.io, "a", 128, probe);
        assert_eq!(matches!(result, Lookup::Hit(_)), probe == INPUT);
        drop(result);
        drop(f.insert("c"));
        assert!(
            matches!(f.lookup(victim), Lookup::Load(_)),
            "wrong victim after {probe:?}"
        );
        assert_eq!(f.cache.metadata_stats().entries, 2);
    }
}

#[test]
fn already_lost_publications_skip_credit() {
    let f = Fixture::new();
    let stale = f.miss("old");
    f.cache.set_metadata_mode(MetadataMode::Footer);
    f.expect_no_credit_request(stale);
    let duplicate = f.miss("a");
    let pin = f.insert("a");
    crate::read_profile::set_enabled(true);
    let before = crate::read_profile::metadata_work().duplicate_loads;
    f.expect_no_credit_request(duplicate);
    assert_eq!(
        crate::read_profile::metadata_work().duplicate_loads,
        before + 1
    );
    crate::read_profile::set_enabled(false);
    f.limit_to_residents();
    f.expect_no_credit_request(f.miss("b"));
    f.cache.set_metadata_mode(MetadataMode::Full);
    // Retirement removes every possible victim, but the reader still
    // holds the charge. Decline before sizing until it drops.
    assert!(matches!(f.lookup("b"), Lookup::Parse));
    drop(pin);
    drop(f.insert("b"));
}

#[test]
fn grant_cannot_override_a_new_pin_or_epoch() {
    let f = Fixture::new();
    drop(f.insert("a"));
    f.limit_to_residents();
    let mut pin = None;
    let publish = |reserve| {
        f.cache.publish_with(
            &f.io,
            f.miss("b"),
            INPUT,
            Physical::Footer(f.footer.clone()),
            reserve,
        )
    };
    let result = publish(|_| {
        let Lookup::Hit(entry) = f.lookup("a") else {
            panic!("evicted before funding")
        };
        pin = Some(entry);
        Credit::Unbudgeted
    });
    assert!(result.is_none());
    assert_eq!(f.cache.metadata_stats().entries, 1);
    drop(pin.unwrap());
    let result = f.cache.publish_with(
        &f.io,
        f.miss("b"),
        INPUT,
        Physical::Footer(f.footer.clone()),
        |_| {
            f.cache.set_metadata_mode(MetadataMode::Off);
            Credit::Unbudgeted
        },
    );
    assert!(result.is_none());
    assert_eq!(f.cache.metadata_stats().charged, 0);
}

#[test]
fn insufficient_capacity_fences_in_flight_misses_even_in_an_empty_cache() {
    for capacity in [0, 8 * 1024] {
        let f = Fixture::new();
        let stale = f.miss("old");
        f.cache.set_max_bytes(capacity);
        assert!(matches!(f.lookup("new"), Lookup::Parse));
        f.cache.set_max_bytes(1 << 20);
        f.expect_no_credit_request(stale);
        drop(f.insert("new"));
    }
}

#[test]
fn optional_sections_cannot_spend_a_footer_and_refusal_preserves_it() {
    let f = Fixture::new();
    drop(f.insert("a"));
    let bytes = [0u8; 32];
    let Lookup::Load(miss) = f.section(32, &bytes) else {
        panic!("expected an empty section directory");
    };
    // New misses skip retention altogether. A miss obtained before
    // the resize still hits the original publication check.
    f.limit_to_residents();
    assert!(matches!(f.section(32, &bytes), Lookup::Parse));
    let bloom = Physical::Bloom(parquet::bloom_filter::Sbbf::new_with_num_of_bytes(32));
    assert!(
        miss.key
            .cost(bytes.len(), bloom.heap(bytes.len()).unwrap())
            .unwrap()
            <= f.cache.metadata_stats().resident
    );
    assert!(f
        .cache
        .publish_with(&f.io, miss, &bytes, bloom, |_| panic!(
            "no eligible section victim"
        ))
        .is_none());

    let mut requested = false;
    assert!(f
        .cache
        .publish_with(
            &f.io,
            f.miss("b"),
            INPUT,
            Physical::Footer(f.footer.clone()),
            |_| {
                requested = true;
                Credit::Refused
            }
        )
        .is_none());
    assert!(requested);
    assert!(matches!(f.lookup("a"), Lookup::Hit(_)));
}

#[test]
fn live_footers_can_rule_out_section_lookups_until_the_last_pin_drops() {
    let f = Fixture::new();
    let bytes = [0; 32];
    let pin = f.insert("a");
    let resize = |room: u64| {
        let cap = pin.charge.cost + room;
        f.cache
            .set_max_bytes((100 * cap).div_ceil(super::super::METADATA_PERCENT));
        assert_eq!(f.cache.lock().metadata_limit(), cap);
    };
    let expect_bypass = || {
        crate::read_profile::set_enabled(true);
        let before = crate::read_profile::metadata_work();
        assert!(matches!(f.section(32, &bytes), Lookup::Parse));
        let after = crate::read_profile::metadata_work();
        crate::read_profile::set_enabled(false);
        assert_eq!(after.identities, before.identities);
        assert_eq!(after.lookup_locks, before.lookup_locks);
    };

    let Lookup::Load(miss) = f.section(32, &bytes) else {
        panic!("expected an empty section directory");
    };
    resize(ENTRY_OVERHEAD as u64 - 1);
    assert!(matches!(f.lookup("a"), Lookup::Hit(_)));
    expect_bypass();
    // Growth permits a candidate at the exact minimum for its key and input.
    resize(miss.key.cost(bytes.len(), 0).unwrap());
    assert!(matches!(f.section(32, &bytes), Lookup::Load(_)));
    resize(ENTRY_OVERHEAD as u64 - 1);

    // Across a reset the charge follows the readers, not the directory.
    let other = pin.clone();
    f.cache.set_metadata_mode(MetadataMode::Off);
    f.cache.set_metadata_mode(MetadataMode::Full);
    assert_eq!(f.cache.metadata_stats().resident, 0);
    drop(pin);
    expect_bypass();
    std::thread::spawn(move || drop(other)).join().unwrap();
    assert!(matches!(f.section(32, &bytes), Lookup::Load(_)));
}

#[test]
fn only_resident_sections_can_make_room_for_another_section() {
    let f = Fixture::new();
    let bytes = [0u8; 32];
    let publish = |start| {
        let Lookup::Load(miss) = f.section(start, &bytes) else {
            panic!("missing reclaimable section budget");
        };
        let bloom = Physical::Bloom(parquet::bloom_filter::Sbbf::new_with_num_of_bytes(32));
        f.cache.publish(&f.io, miss, &bytes, bloom).unwrap()
    };
    drop(f.insert("a"));
    drop(publish(32));
    f.limit_to_residents();
    // Replacing an idle section leaves the footer and the same budget.
    let pin = publish(64);
    let cost = pin.charge.cost;
    assert_eq!(f.cache.lock().metadata.resident_sections, cost);
    assert!(matches!(f.lookup("a"), Lookup::Hit(_)));
    assert!(matches!(f.section(64, &bytes), Lookup::Hit(_)));

    // Scope retirement hides both entries. The retired section cannot
    // fund a new one until its last pin is released.
    let retired = f.cache.lock().metadata.retire(&f.io.scope_id);
    drop(retired);
    assert_eq!(f.cache.lock().metadata.resident_sections, 0);
    assert_eq!(f.cache.metadata_stats().charged, cost);
    drop(f.insert("a"));
    assert!(matches!(f.section(32, &bytes), Lookup::Parse));
    drop(pin);
    drop(publish(32));
    f.cache.set_metadata_mode(MetadataMode::Off);
    assert_eq!(f.cache.lock().metadata.resident_sections, 0);
    assert_eq!(f.cache.metadata_stats().charged, 0);
}

#[test]
fn replacement_during_funding_wins_without_losing_another_victim() {
    let f = Fixture::new();
    drop(f.insert("a"));
    drop(f.insert("b"));
    f.limit_to_residents();
    let mut winner = None;
    let result = f.cache.publish_with(
        &f.io,
        f.miss("c"),
        INPUT,
        Physical::Footer(f.footer.clone()),
        |_| {
            winner = Some(f.insert("c"));
            Credit::Unbudgeted
        },
    );
    assert!(result.is_none());
    assert!(matches!(f.lookup("b"), Lookup::Hit(_)));
    let Lookup::Hit(entry) = f.lookup("c") else {
        panic!("lost winner")
    };
    assert!(Arc::ptr_eq(&entry, &winner.unwrap()));
}

#[test]
fn a_late_confirmation_cannot_promote_a_replacement_under_the_same_key() {
    let f = Fixture::new();
    let key = f.miss("a").key;
    let original = f.insert("a");
    f.cache.set_metadata_mode(MetadataMode::Footer);
    drop(f.insert("a"));
    drop(f.insert("b"));
    assert!(!f.cache.lock().metadata.confirm(&key, &original));
    drop(original);
    f.limit_to_residents();
    drop(f.insert("c"));
    assert!(matches!(f.lookup("a"), Lookup::Load(_)));
    assert!(matches!(f.lookup("b"), Lookup::Hit(_)));
}

#[test]
fn a_spare_byte_budget_cannot_replace_a_pinned_slot() {
    let f = Fixture::new();
    f.cache.set_max_bytes(256 << 20);
    let mut pins: Vec<_> = (0..MAX_ENTRIES).map(|i| f.insert(&i.to_string())).collect();
    let before = f.cache.metadata_stats();
    assert_eq!(before.entries, MAX_ENTRIES);
    assert!(before.charged + pins[0].charge.cost <= f.cache.lock().metadata_limit());
    assert!(matches!(f.section(32, &[0; 32]), Lookup::Parse));
    f.expect_no_credit_request(f.miss("extra"));
    drop(pins.pop().unwrap());
    drop(f.insert("extra"));
    let after = f.cache.metadata_stats();
    assert_eq!(after.entries, before.entries);
    assert_eq!(after.charged, before.charged);
    assert!(matches!(f.lookup("0"), Lookup::Hit(_)));
    assert!(matches!(
        f.lookup(&(MAX_ENTRIES - 1).to_string()),
        Lookup::Load(_)
    ));
}

#[test]
fn a_miss_that_cannot_fit_its_input_skips_sizing() {
    let f = Fixture::new();
    let key = f.miss("data").key;
    let minimum = key.cost(INPUT.len(), 0).unwrap();
    let resize = |cap: u64| {
        f.cache
            .set_max_bytes((100 * cap).div_ceil(super::super::METADATA_PERCENT));
        assert_eq!(f.cache.lock().metadata_limit(), cap);
    };
    for mode in [
        MetadataMode::Shadow,
        MetadataMode::Footer,
        MetadataMode::Full,
    ] {
        f.cache.set_metadata_mode(mode);
        resize(minimum - 1);
        assert!(matches!(f.lookup("data"), Lookup::Parse));
        resize(minimum);
        // Only the decoded size can decide at this boundary.
        f.expect_no_credit_request(f.miss("data"));
        assert_eq!(f.cache.metadata_stats().charged, 0);
    }
    f.cache.set_max_bytes(1 << 20);
    drop(f.insert("data"));
    assert!(matches!(f.lookup("data"), Lookup::Hit(_)));
}

#[test]
fn tiny_positive_budgets_skip_identity_and_recover_the_selected_mode() {
    let f = Fixture::new();
    for mode in [
        MetadataMode::Shadow,
        MetadataMode::Footer,
        MetadataMode::Full,
    ] {
        f.cache.set_max_bytes(8 * 1024);
        f.cache.set_metadata_mode(mode);
        assert!(!f.cache.retain_sections());
        assert!(matches!(
            f.cache
                .lookup_descriptor(|| panic!("unnecessary identity"), INPUT, None),
            Lookup::Parse
        ));
        f.cache.set_max_bytes(1 << 20);
        assert_eq!(f.cache.retain_sections(), mode == MetadataMode::Full);
        drop(f.insert("data"));
        assert_eq!(
            matches!(f.lookup("data"), Lookup::Hit(_)),
            mode != MetadataMode::Shadow
        );
        f.cache.set_max_bytes(8 * 1024);
        assert_eq!(f.cache.metadata_stats().charged, 0);
        assert!(!f.cache.retain_sections());
    }
}
