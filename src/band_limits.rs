/// UK amateur bands in Hz, edges included. Keep in step with
/// AMATEUR_BANDS_HZ and FORBIDDEN_RANGES_HZ in wlrigctl's src/cat.rs. The
/// non-contiguous 5 MHz channels are left out there, and so here.
const AMATEUR_BANDS_HZ: &[(i64, i64)] = &[
    (1_810_000, 2_000_000),     // 160m
    (3_500_000, 3_800_000),     // 80m
    (7_000_000, 7_200_000),     // 40m
    (10_100_000, 10_150_000),   // 30m
    (14_000_000, 14_350_000),   // 20m
    (18_068_000, 18_168_000),   // 17m
    (21_000_000, 21_450_000),   // 15m
    (24_890_000, 24_990_000),   // 12m
    (28_000_000, 29_700_000),   // 10m
    (50_000_000, 52_000_000),   // 6m
    (70_000_000, 70_500_000),   // 4m
    (144_000_000, 146_000_000), // 2m
    (430_000_000, 430_999_999), // 70cm, below the forbidden 431-432 MHz
    (432_000_001, 440_000_000), // 70cm, above it
];

/// Whether the dial frequency is in an amateur band. This says nothing about
/// whether a transmission there would fit inside the band: that depends on
/// the mode, and is for the operator to judge.
pub fn is_in_amateur_band(freq_hz: i64) -> bool {
    AMATEUR_BANDS_HZ
        .iter()
        .any(|&(low, high)| (low..=high).contains(&freq_hz))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn band_edges_are_in_and_one_hz_beyond_is_out() {
        for &(low, high) in AMATEUR_BANDS_HZ {
            assert!(is_in_amateur_band(low), "{low}");
            assert!(is_in_amateur_band(high), "{high}");
            assert!(!is_in_amateur_band(low - 1), "{}", low - 1);
            assert!(!is_in_amateur_band(high + 1), "{}", high + 1);
        }
    }

    #[test]
    fn rejects_frequencies_outside_every_band() {
        for hz in [i64::MIN, -7_100_000, 0, 27_914_999, 431_500_000, i64::MAX] {
            assert!(!is_in_amateur_band(hz), "{hz}");
        }
    }
}
