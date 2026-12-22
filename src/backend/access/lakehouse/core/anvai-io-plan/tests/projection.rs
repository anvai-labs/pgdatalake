use anvai_io_plan::parquet::projection::{DecodeBatchRows, WindowClass};
use anvai_io_plan::parquet::MAX_BYTES;

#[test]
fn decoded_roots_never_expand_a_request_or_wrap_widths() {
    let rows = DecodeBatchRows::new(131_072).unwrap();
    assert_eq!(rows.for_widths(false, [Some(4), Some(16)]), rows);
    for width in [1, 8, 16, 32] {
        let widths = std::iter::repeat_n(Some(width), 64);
        let expected = (8 << 20) / (4 + 64 * (width.max(8) + 1));
        assert_eq!(rows.for_widths(false, widths).get(), expected);
    }
    let floor = DecodeBatchRows::default();
    assert_eq!(rows.for_widths(false, [Some(usize::MAX)]), floor);
    assert_eq!(rows.for_widths(false, [Some(8), None]), floor);
    assert_eq!(rows.for_widths(true, [Some(8)]), floor);
    let small = DecodeBatchRows::new(2048).unwrap();
    assert_eq!(small.for_widths(false, [Some(4)]), small);
}

#[test]
fn range_ceiling_clips_each_slot_after_projected_leaf_sizing() {
    use WindowClass::{Narrow, Scaled};
    for class in [Narrow, Scaled] {
        for leaves in 0..=65 {
            for cap in [0, 1, 65535, 224 << 10, u64::MAX] {
                let layout = class.layout(leaves, cap);
                let limit = if class == Narrow { 4 } else { 64 };
                if cap == 0 || !(1..=limit).contains(&leaves) {
                    assert!(layout.is_none());
                    continue;
                }
                let layout = layout.unwrap();
                let expected = match leaves {
                    1..=4 => 1 << 20,
                    5..=8 => 512 << 10,
                    _ => (512 / leaves as u64) * 8192,
                };
                assert_eq!(layout.slots, leaves.max(4));
                assert_eq!(layout.bytes_per_slot, cap.min(expected));
                assert!(layout.slots as u64 * layout.bytes_per_slot <= MAX_BYTES);
            }
        }
    }
    assert!(Scaled.layout(usize::MAX, u64::MAX).is_none());
}
