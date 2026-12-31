//! Isolate Rust allocation requests for the two directory levels. Keep
//! bodies, grants and their trace indexes alive outside the measured trees.
use super::{fill, Extent, File, Owner, OVERHEAD};
use crate::ffi::allocation_probe::{measure, Sample};
use std::mem::{size_of, take};

// Keep the directory itself, including any empty root retained after the
// last removal. Retire the nested trees with their files. Move the values
// out first so the probe never counts frees of externally funded payloads.
fn unlink(owner: &mut Owner, files: &mut Vec<(u8, File)>, extents: &mut Vec<(u8, u64, Extent)>) {
    while let Some((scope, mut file)) = owner.files.pop_first() {
        for (start, extent) in take(&mut file.extents) {
            extents.push((scope, start, extent));
        }
        files.push((scope, file));
    }
}

fn directory(scopes: u8, width: u64, retire: bool) -> Sample {
    let mut owner = Owner::hosted(131_072, 128, 0).unwrap();
    for scope in 0..scopes {
        for start in 0..width {
            fill(&mut owner, scope, start, b"x").unwrap();
        }
    }
    let mut files = Vec::new();
    let mut extents = Vec::new();
    unlink(&mut owner, &mut files, &mut extents);
    drop(take(&mut owner.files));
    assert_eq!(files.len(), usize::from(scopes));
    assert_eq!(extents.len() as u64, u64::from(scopes) * width);
    let occupied = files.len() * (size_of::<u8>() + size_of::<File>())
        + extents.len() * (size_of::<u64>() + size_of::<Extent>());
    let debit = (files.len() + extents.len()) as u64 * OVERHEAD;
    let charged = debit + extents.len() as u64;

    // Both staging vectors retain enough capacity for unlink. Only the
    // rebuilt maps allocate, starting with an empty directory per trace.
    let ((), sample) = measure(|| {
        for (scope, file) in files.drain(..) {
            owner.files.insert(scope, file);
        }
        for (scope, start, extent) in extents.drain(..) {
            let file = owner.files.get_mut(&scope).unwrap();
            file.extents.insert(start, extent);
        }
        std::hint::black_box(&owner.files);
        if retire {
            unlink(&mut owner, &mut files, &mut extents);
        }
    });
    for book in [&owner.logical, &owner.physical] {
        assert_eq!(book.stats().1.retention, charged);
    }
    let shortfall = (sample.peak as u64).saturating_sub(debit);
    eprintln!(
        "files={scopes} extents_per_file={width} retire={retire} \
         occupied_before={occupied} debit={debit} peak_shortfall={shortfall} {sample:?}"
    );
    assert!(sample.allocations > usize::from(scopes));
    assert!(sample.peak >= sample.live);
    if retire {
        assert!(sample.live < sample.peak);
    } else {
        assert!(sample.live > occupied);
    }
    drop((files, extents));
    if !retire {
        drop(take(&mut owner.files));
    }
    // In the retirement trace the directory outlives final settlement.
    // Its empty root, if any, still belongs to this owner.
    for book in [&owner.logical, &owner.physical] {
        assert_eq!(book.stats().1.retention, 0);
    }
    sample
}

#[test]
fn requested_nodes_depend_on_directory_shape_and_retirement() {
    let single = directory(1, 1, false);
    let dense = directory(1, 16, false);
    let sparse = directory(16, 1, false);
    assert!(single.live < dense.live);
    assert!(dense.live < sparse.live);
    let retired = directory(16, 1, true);
    assert!(retired.peak >= sparse.live);
    assert!(retired.live < sparse.live);
}
