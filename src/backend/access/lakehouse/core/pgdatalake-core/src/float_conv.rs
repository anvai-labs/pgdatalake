//! Integer to `f64` conversions that round to nearest, ties to even: the
//! value an `as f64` cast gives, for every input, without the cast.
//!
//! The reader-only build converts `u64` counts alone, so the wider sources
//! are compiled for the host build and for the tests.

/// 2^32, exactly.
const TWO_POW_32: f64 = 4_294_967_296.0;

/// `x` as the nearest `f64`, ties to even.
///
/// Each half converts exactly, and so does the high half times 2^32. Their
/// exact sum is `x`, and one IEEE 754 addition rounds an exact sum correctly.
pub(crate) fn u64_to_f64(x: u64) -> f64 {
    let [b0, b1, b2, b3, b4, b5, b6, b7] = x.to_be_bytes();
    let high = u32::from_be_bytes([b0, b1, b2, b3]);
    let low = u32::from_be_bytes([b4, b5, b6, b7]);
    f64::from(high) * TWO_POW_32 + f64::from(low)
}

/// `x` as the nearest `f64`, ties to even. `u128::MAX` gives 2^128.
///
/// A value beyond 64 bits is first cut to its 64 leading bits. The lowest of
/// them also records whether any bit that was cut off is set. Rounding 64
/// bits to the 53 of an `f64` looks at the 54th bit and at whether anything
/// below it is set, so it decides as it would with all the bits. Scaling
/// back by a power of two is exact.
#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn u128_to_f64(x: u128) -> f64 {
    if let Ok(narrow) = u64::try_from(x) {
        return u64_to_f64(narrow);
    }
    let bytes = x.to_be_bytes();
    let (mut high, mut low) = ([0_u8; 8], [0_u8; 8]);
    high.copy_from_slice(&bytes[..8]);
    low.copy_from_slice(&bytes[8..]);
    let (high, low) = (u64::from_be_bytes(high), u64::from_be_bytes(low));
    // `high` is not zero here, so there are at most 63 leading zeros.
    let zeros = high.leading_zeros();
    let cut = 64 - zeros;
    let leading = (high << zeros) | low.checked_shr(cut).unwrap_or(0);
    let rest = u64::from(low << zeros != 0);
    // 2^cut: a zero fraction under the exponent `cut`.
    let scale = f64::from_bits((1023 + u64::from(cut)) << 52);
    u64_to_f64(leading | rest) * scale
}

/// `x` as the nearest `f64`, ties to even. Rounding to nearest is the same
/// on both sides of zero, so the magnitude is converted and the sign put back.
#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn i128_to_f64(x: i128) -> f64 {
    let magnitude = u128_to_f64(x.unsigned_abs());
    if x < 0 {
        -magnitude
    } else {
        magnitude
    }
}

/// `x` as the nearest `f64`, ties to even. The bytes of a `usize` are read
/// into a `u128`, which holds every `usize` of up to 128 bits.
#[cfg(any(test, feature = "host-integration"))]
pub(crate) fn usize_to_f64(x: usize) -> f64 {
    let wide = x
        .to_be_bytes()
        .iter()
        .fold(0_u128, |sum, &byte| (sum << 8) | u128::from(byte));
    u128_to_f64(wide)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The correctly rounded value by another road: Rust parses a decimal
    /// string to the nearest `f64`, ties to even.
    fn parsed(decimal: &str) -> u64 {
        decimal.parse::<f64>().unwrap().to_bits()
    }

    /// `SplitMix64` from a fixed seed.
    struct Dice(u64);

    impl Dice {
        fn roll(&mut self) -> u64 {
            self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = self.0;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        }

        fn wide(&mut self) -> u128 {
            (u128::from(self.roll()) << 64) | u128::from(self.roll())
        }
    }

    fn check_u64(x: u64) {
        assert_eq!(u64_to_f64(x).to_bits(), parsed(&x.to_string()), "{x}");
        check_u128(u128::from(x));
    }

    fn check_u128(x: u128) {
        assert_eq!(u128_to_f64(x).to_bits(), parsed(&x.to_string()), "{x}");
        for signed in i128::try_from(x).into_iter().flat_map(|v| [v, -v]) {
            let found = i128_to_f64(signed).to_bits();
            assert_eq!(found, parsed(&signed.to_string()), "{signed}");
        }
        if let Ok(sized) = usize::try_from(x) {
            assert_eq!(usize_to_f64(sized).to_bits(), parsed(&x.to_string()));
        }
    }

    #[test]
    fn known_values_convert_as_a_cast_does() {
        let two_53 = 1_u64 << 53;
        for (x, bits) in [
            (0, 0.0_f64.to_bits()),
            (1, 1.0_f64.to_bits()),
            (two_53 - 1, 9_007_199_254_740_991.0_f64.to_bits()),
            (two_53, 9_007_199_254_740_992.0_f64.to_bits()),
            // A tie goes to the even neighbour: down here, up below.
            (two_53 + 1, 9_007_199_254_740_992.0_f64.to_bits()),
            (two_53 + 3, 9_007_199_254_740_996.0_f64.to_bits()),
            (u64::MAX, 18_446_744_073_709_551_616.0_f64.to_bits()),
        ] {
            assert_eq!(u64_to_f64(x).to_bits(), bits, "{x}");
            check_u64(x);
        }
        // 2^128, 2^127 and its negation, as IEEE 754 bit patterns.
        assert_eq!(u128_to_f64(u128::MAX).to_bits(), 0x47F0_0000_0000_0000);
        assert_eq!(i128_to_f64(i128::MAX).to_bits(), 0x47E0_0000_0000_0000);
        assert_eq!(i128_to_f64(i128::MIN).to_bits(), 0xC7E0_0000_0000_0000);
        assert_eq!(i128_to_f64(0).to_bits(), 0);
        assert_eq!(i128_to_f64(-1).to_bits(), (-1.0_f64).to_bits());
        assert_eq!(parsed(&i128::MIN.to_string()), 0xC7E0_0000_0000_0000);
        assert_eq!(
            usize_to_f64(usize::MAX).to_bits(),
            parsed(&usize::MAX.to_string())
        );
        for x in [u128::MAX, u128::MAX - 1, 1 << 64, (1 << 64) + 1, 1 << 127] {
            check_u128(x);
        }
    }

    #[test]
    fn every_width_rounds_at_its_ties() {
        // 53 kept bits, then the bit that decides, then what breaks a tie:
        // nothing, the lowest bit, a bit far below, or one less than a tie.
        let mut dice = Dice(0x5EED_F00D);
        for shift in 0..=73_u32 {
            for _ in 0..24 {
                let kept = (dice.roll() >> 11) | (1 << 52);
                let tie = ((u128::from(kept) << 1) | 1) << shift;
                check_u128(tie);
                check_u128(tie + 1);
                check_u128(tie - 1);
                check_u128(tie | (1 << (shift / 2)));
                check_u128(tie << 1);
            }
        }
    }

    #[test]
    fn random_values_of_every_width_convert_as_a_cast_does() {
        let mut dice = Dice(0x0D1C_E5EE);
        for round in 0..6_000_u32 {
            check_u64(dice.roll() >> (round % 64));
            check_u128(dice.wide() >> (round % 128));
        }
    }
}
