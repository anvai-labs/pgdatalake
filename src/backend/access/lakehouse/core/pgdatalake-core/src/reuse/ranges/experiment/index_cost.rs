//! Census of occupied directory keys and values. No assumption about B-tree
//! node fanout, empty cells, allocator rounding or storage behind pointers.
use super::*;
use std::mem::size_of_val;

fn occupied<K, V>(map: &BTreeMap<K, V>) -> usize {
    map.iter()
        .map(|(key, value)| size_of_val(key) + size_of_val(value))
        .sum()
}

fn audit(owner: &Owner, staged: Option<&Pending>, files: usize, extents: usize, retired: usize) {
    let directory = occupied(&owner.files);
    let ranges = owner
        .files
        .values()
        .map(|file| occupied(&file.extents))
        .sum::<usize>()
        + staged.map_or(0, |plan| occupied(&plan.extents));
    let file_layout = size_of::<u8>() + size_of::<File>();
    let extent_layout = size_of::<u64>() + size_of::<Extent>();
    assert_eq!(directory, files * file_layout);
    assert_eq!(ranges, extents * extent_layout);
    assert!(file_layout.max(extent_layout) as u64 <= OVERHEAD);

    // A new file already owns a header receipt before its directory entry
    // exists. A retired one can still await acknowledgement after unlink.
    let header = usize::from(staged.is_some_and(|plan| !owner.files.contains_key(&plan.scope)));
    let metadata = |charges: &[u64]| charges.iter().filter(|&&n| n == OVERHEAD).count();
    let expected = files + extents + header + retired;
    for book in [&owner.logical, &owner.physical] {
        // Bodies and comparisons in this trace total at most 32 bytes.
        let retention = book.stats().1.retention;
        assert_eq!(retention / OVERHEAD, expected as u64);
        assert_eq!(metadata(&book.receipts()), expected);
        assert_eq!(metadata(&book.pending()), retired);
    }
}

#[test]
fn directory_and_staged_ranges_retire_before_delayed_refunds_and_pinned_bytes() {
    for limit in [0, 16] {
        let mut owner = Owner::hosted(131_072, 128, 0).unwrap();
        owner.set_limit(limit);
        let binding = Binding::approved();
        let first = owner.stage(1, &binding, 0, b"a").unwrap();
        audit(&owner, Some(&first), 0, 1, 0);
        owner.commit(first.compare()).unwrap();
        for scope in 2..=16 {
            fill(&mut owner, scope, 0, b"a").unwrap();
        }
        audit(&owner, None, 16, 16, 0);
        for start in (2..16).step_by(2) {
            fill(&mut owner, 1, start, b"a").unwrap();
        }
        audit(&owner, None, 16, 23, 0);

        // Eight odd offsets remain private to the plan until publication.
        let pending = owner.stage(1, &binding, 0, &[b'a'; 16]).unwrap();
        assert_eq!(pending.extents.len(), 8);
        assert!(owner.hold(1, 0, 16).is_none());
        audit(&owner, Some(&pending), 16, 31, 0);
        owner.commit(pending.compare()).unwrap();
        audit(&owner, None, 16, 31, 0);
        let pin = owner.hold(1, 0, 16).unwrap();
        owner.physical.delay_releases(true);
        owner.discard(1);
        audit(&owner, None, 15, 15, 17);
        for scope in 2..=16 {
            assert_eq!(owner.evict_oldest(), Some(scope));
        }
        audit(&owner, None, 0, 0, 47);
        owner.physical.delay_releases(false);
        // The peers each drop another body only in the independent arm.
        let peers = if limit == 0 { 15 } else { 0 };
        assert_eq!(owner.physical.retry_releases(), 47 + peers);
        audit(&owner, None, 0, 0, 0);
        for book in [&owner.logical, &owner.physical] {
            assert_eq!(book.stats().1.retention, 16);
        }
        assert_eq!(owner.deliver(pin).unwrap(), [b'a'; 16]);
        for book in [&owner.logical, &owner.physical] {
            assert_eq!(book.snapshot(), Vec::new());
        }
    }
}
