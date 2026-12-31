//! Measure the existing private index separately from the linked owner.
use super::super::{Arc, Fill, Index, Insert, RetentionReservation, TrimReason, OVERHEAD};
use crate::ffi::allocation_probe::{measure, Sample};

pub(super) fn populate_private(index: &mut Index, files: u8, width: u64) {
    for file in 0..files {
        let tag: Arc<str> = "v1".into();
        for offset in 0..width {
            let fill = Fill::new([file; 32], width, &tag, offset, b"x").unwrap();
            let reservation = RetentionReservation {
                id: 1 + u64::from(file) * width + offset,
                bytes: if offset == 0 {
                    fill.whole_charge()
                } else {
                    OVERHEAD + 1
                },
            };
            assert!(matches!(
                index.insert(&fill, Some(reservation)),
                Insert::Retained
            ));
        }
    }
}

fn insert_and_resize(files: u8, width: u64, shrink: bool) -> Sample {
    let blocks = u64::from(files) * width;
    let debit = (u64::from(files) + blocks) * OVERHEAD + blocks;
    // Start after creation of the pool and its cold-tier handle. Use
    // the real insert and trim paths with synthetic receipt IDs.
    let mut index = Index {
        capacity: debit,
        ..Index::default()
    };
    let ((), sample) = measure(|| {
        populate_private(&mut index, files, width);
        assert_eq!(index.used, debit);
        assert_eq!(index.files.len(), usize::from(files));
        if shrink {
            index.capacity = 0;
            index.trim(0, TrimReason::CapacityChange);
        }
        std::hint::black_box(&index);
    });
    assert!(index.evicted.is_empty());
    assert_eq!(index.order.len(), index.files.len());
    if shrink {
        assert!(index.files.is_empty());
        assert_eq!(index.used, 0);
        assert_eq!(index.released_bytes, debit);
        assert_eq!(index.reservations.len() as u64, blocks);
    } else {
        for file in index.files.values() {
            assert_eq!(
                file.covered(0, width).unwrap(),
                vec![b'x'; usize::try_from(width).unwrap()]
            );
        }
    }
    eprintln!(
        "private files={files} blocks_per_file={width} shrink={shrink} used={} {sample:?}",
        index.used
    );
    assert!(sample.live >= usize::try_from(blocks).unwrap() * size_of::<u64>());
    assert!(sample.peak >= sample.live);
    sample
}

#[test]
fn private_pool_shape_and_zero_capacity() {
    let single = insert_and_resize(1, 1, false);
    let dense = insert_and_resize(1, 16, false);
    let sparse = insert_and_resize(16, 1, false);
    let shrunk = insert_and_resize(16, 1, true);
    assert!(single.live < dense.live);
    assert!(dense.live < sparse.live);
    assert!(shrunk.peak >= sparse.live);
    assert!(shrunk.live < sparse.live);
}
