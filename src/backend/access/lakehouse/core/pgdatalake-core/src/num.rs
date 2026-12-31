//! Numeric conversions that the `as` operator would make without a word.

use crate::storage::StorageError;

/// `value` as a count of bytes or rows in this process's memory. `quantity`
/// names it in the error, which only a target with pointers narrower than
/// 64 bits can meet.
pub(crate) fn addressable(value: u64, quantity: &str) -> Result<usize, StorageError> {
    usize::try_from(value)
        .map_err(|_| StorageError::Decode(format!("{quantity} exceeds the address space")))
}

/// The `f32` nearest to `value`, a tie going to the even significand: the
/// result of `value as f32`. A magnitude past the `f32` range gives an
/// infinity and one below half the least subnormal gives a zero, each with
/// the sign of `value`. A NaN gives a quiet NaN of that sign with the 23
/// leading bits of its payload.
pub(crate) fn f32_from_f64(value: f64) -> f32 {
    const FRACTION: u64 = (1 << 52) - 1;
    const HIDDEN: u64 = 1 << 52;
    // An `f64` exponent field of 897 is 2^-126, the least normal `f32`,
    // whose own field is 1.
    const LEAST_NORMAL: u64 = 897;
    const INFINITY: u64 = 255 << 23;

    let bits = value.to_bits();
    let exponent = (bits >> 52) & 0x7ff;
    let fraction = bits & FRACTION;
    let magnitude = if exponent == 0x7ff {
        if fraction == 0 {
            INFINITY
        } else {
            // Quiet, with the 23 leading bits of the payload.
            INFINITY | (1 << 22) | (fraction >> 29)
        }
    } else if exponent > LEAST_NORMAL + 253 {
        INFINITY
    } else {
        // Keep 24 bits of a normal result. A smaller value keeps fewer, down
        // to none, and no `f64` subnormal comes near the least `f32`.
        let (field, shift) = if exponent >= LEAST_NORMAL {
            (exponent - LEAST_NORMAL, 29)
        } else {
            (0, 29 + LEAST_NORMAL - exponent)
        };
        if exponent == 0 || shift > 54 {
            0
        } else {
            let significand = fraction | HIDDEN;
            let kept = significand >> shift;
            let rest = significand & ((1 << shift) - 1);
            let half = 1 << (shift - 1);
            let up = u64::from(rest > half || (rest == half && kept & 1 == 1));
            // The hidden bit raises the field by one, and so does a carry
            // out of the significand, as far as the infinity.
            (field << 23) + kept + up
        }
    };
    let [b0, b1, b2, b3, ..] = magnitude.to_le_bytes();
    let sign = if value.is_sign_negative() { 1 << 31 } else { 0 };
    f32::from_bits(sign | u32::from_le_bytes([b0, b1, b2, b3]))
}

#[cfg(test)]
mod tests {
    use super::{addressable, f32_from_f64};

    #[test]
    fn a_count_that_fits_a_pointer_is_addressable() {
        assert_eq!(addressable(0, "length").unwrap(), 0);
        assert_eq!(addressable(1, "length").unwrap(), 1);
        let most = u64::try_from(usize::MAX).unwrap();
        assert_eq!(addressable(most, "length").unwrap(), usize::MAX);
    }

    #[cfg(not(target_pointer_width = "64"))]
    #[test]
    fn a_count_past_the_address_space_is_refused() {
        let past = u64::try_from(usize::MAX).unwrap() + 1;
        let error = addressable(past, "length").unwrap_err();
        assert!(error
            .to_string()
            .contains("length exceeds the address space"));
    }

    /// Bit patterns over every exponent, with the significands at each end
    /// and some between.
    fn patterns() -> impl Iterator<Item = u32> {
        const FRACTIONS: [u32; 8] = [0, 1, 2, 3, 0x2a_aaaa, 0x40_0000, 0x7f_fffe, 0x7f_ffff];
        let mut state = 0x9e37_79b9_u32;
        let mixed = std::iter::repeat_with(move || {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state & 0x7fff_ffff
        })
        .take(200_000);
        (0..=254_u32)
            .flat_map(|exponent| FRACTIONS.map(|fraction| (exponent << 23) | fraction))
            .chain(mixed)
            .filter(|bits| bits >> 23 != 255)
    }

    fn same(found: f32, expected: f32) {
        assert_eq!(
            found.to_bits(),
            expected.to_bits(),
            "{found:e} {expected:e}"
        );
    }

    #[test]
    fn a_value_an_f32_holds_is_kept() {
        for bits in patterns() {
            let value = f32::from_bits(bits);
            same(f32_from_f64(f64::from(value)), value);
            same(f32_from_f64(f64::from(-value)), -value);
        }
        for value in [0.0, 1.0, f32::MIN_POSITIVE, f32::MAX, f32::from_bits(1)] {
            same(f32_from_f64(f64::from(value)), value);
            same(f32_from_f64(f64::from(-value)), -value);
        }
        same(f32_from_f64(f64::INFINITY), f32::INFINITY);
        same(f32_from_f64(f64::NEG_INFINITY), f32::NEG_INFINITY);
    }

    #[test]
    fn a_value_between_two_goes_to_the_nearer_and_a_tie_to_the_even() {
        for bits in patterns() {
            let below = f32::from_bits(bits);
            // Past the greatest `f32` the next step would be 2^128.
            let above = if bits == f32::MAX.to_bits() {
                2.0_f64.powi(128)
            } else {
                f64::from(f32::from_bits(bits + 1))
            };
            let rounded_up = f32::from_bits(bits + 1);
            let middle = f64::midpoint(f64::from(below), above);
            let even = if bits & 1 == 0 { below } else { rounded_up };
            same(f32_from_f64(middle), even);
            same(f32_from_f64(-middle), -even);
            same(f32_from_f64(middle.next_down()), below);
            same(f32_from_f64(-middle.next_down()), -below);
            same(f32_from_f64(middle.next_up()), rounded_up);
            same(f32_from_f64(-middle.next_up()), -rounded_up);
            same(f32_from_f64(f64::from(below).next_up()), below);
            same(f32_from_f64(above.next_down()), rounded_up);
        }
    }

    #[test]
    fn a_value_out_of_range_gives_infinity_zero_or_nan() {
        same(f32_from_f64(f64::MAX), f32::INFINITY);
        same(f32_from_f64(f64::MIN), f32::NEG_INFINITY);
        same(f32_from_f64(3.5e38), f32::INFINITY);
        same(f32_from_f64(2.0_f64.powi(128)), f32::INFINITY);
        same(f32_from_f64(2.0_f64.powi(128).next_down()), f32::INFINITY);
        // Half the least subnormal is a tie with zero, the even one.
        same(f32_from_f64(2.0_f64.powi(-150)), 0.0);
        same(f32_from_f64(-(2.0_f64.powi(-150))), -0.0);
        same(
            f32_from_f64(2.0_f64.powi(-150).next_up()),
            f32::from_bits(1),
        );
        same(f32_from_f64(2.0_f64.powi(-151)), 0.0);
        same(f32_from_f64(f64::MIN_POSITIVE), 0.0);
        same(f32_from_f64(-f64::MIN_POSITIVE), -0.0);
        same(f32_from_f64(f64::from_bits(1)), 0.0);
        same(f32_from_f64(1e-300), 0.0);
        assert!(f32_from_f64(f64::NAN).is_nan());
        assert!(f32_from_f64(-f64::NAN).is_nan());
        assert!(f32_from_f64(-f64::NAN).is_sign_negative());
    }

    /// A rewrite reads a `float` as `f64` and writes it back through this
    /// function, so the bits of a NaN must survive the round trip.
    #[test]
    fn a_nan_keeps_its_sign_and_the_leading_bits_of_its_payload() {
        for bits in [
            0x7fc0_0000_u32,
            0xffc0_0000,
            0xffc1_2345,
            0x7fc0_0001,
            0x7fff_ffff,
            0xffe0_0000,
        ] {
            let narrowed = f32_from_f64(f64::from(f32::from_bits(bits)));
            assert_eq!(narrowed.to_bits(), bits, "{bits:#x}");
        }
        // Payload bits below the 23 an `f32` holds are dropped, and a
        // signalling NaN comes out quiet, as the cast gives them.
        let low = f32_from_f64(f64::from_bits(0x7ff8_0000_0000_0001));
        assert_eq!(low.to_bits(), 0x7fc0_0000);
        let signalling = f32_from_f64(f64::from_bits(0xfff4_0000_0000_0000));
        assert_eq!(signalling.to_bits(), 0xffe0_0000);
    }
}

/// `value`, a count of bytes or rows in this process, as the `i64` that a
/// manifest, a catalog or the host records. `quantity` names it in the
/// error, which only a count of 2^63 or more can meet.
#[cfg(feature = "host-integration")]
pub(crate) fn recorded(value: usize, quantity: &str) -> Result<i64, StorageError> {
    i64::try_from(value)
        .map_err(|_| StorageError::Decode(format!("{quantity} exceeds a signed 64-bit count")))
}

#[cfg(all(test, feature = "host-integration"))]
mod recorded_tests {
    use super::recorded;

    #[test]
    fn a_count_below_two_to_the_63_is_recorded() {
        assert_eq!(recorded(0, "length").unwrap(), 0);
        assert_eq!(recorded(1, "length").unwrap(), 1);
        assert_eq!(recorded(1 << 40, "length").unwrap(), 1 << 40);
        let most = usize::try_from(i64::MAX).unwrap();
        assert_eq!(recorded(most, "length").unwrap(), i64::MAX);
    }

    #[cfg(target_pointer_width = "64")]
    #[test]
    fn a_count_from_two_to_the_63_is_refused() {
        for past in [usize::try_from(i64::MAX).unwrap() + 1, usize::MAX] {
            let error = recorded(past, "length").unwrap_err();
            assert!(error
                .to_string()
                .contains("length exceeds a signed 64-bit count"));
        }
    }
}

/// The low 32 bits of `value`, the result of `value as i32`: where a wider
/// number is cut on purpose, or where its range has no proof yet.
pub(crate) fn low_32(value: i64) -> i32 {
    let [b0, b1, b2, b3, ..] = value.to_le_bytes();
    i32::from_le_bytes([b0, b1, b2, b3])
}

#[cfg(test)]
mod low_32_tests {
    use super::low_32;

    #[test]
    fn a_number_within_32_bits_is_kept() {
        for value in [0, 1, -1, 1000, -1000, i32::MAX, i32::MIN] {
            assert_eq!(low_32(i64::from(value)), value);
        }
    }

    #[test]
    fn a_number_past_32_bits_keeps_its_low_bits() {
        assert_eq!(low_32(i64::from(i32::MAX) + 1), i32::MIN);
        assert_eq!(low_32(i64::from(i32::MIN) - 1), i32::MAX);
        assert_eq!(low_32(1 << 32), 0);
        assert_eq!(low_32((1 << 32) + 7), 7);
        assert_eq!(low_32(-(1 << 32) - 7), -7);
        assert_eq!(low_32(0x1234_5678_9abc_def0), 0x9abc_def0_u32.cast_signed());
        assert_eq!(low_32(i64::MAX), -1);
        assert_eq!(low_32(i64::MIN), 0);
    }
}
