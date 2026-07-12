// Port of the Python script's LO-recenter math. When the tuned frequency
// leaves ~80% of the visible span, recenter the SDR's LO so the freq sits at
// +25% of span from the new center (keeping it off the DC spike).
pub fn maybe_recenter(
    current_center: Option<i64>,
    freq: i64,
    span: Option<f64>,
    recenter_enabled: bool,
) -> Option<i64> {
    if !recenter_enabled {
        return None;
    }
    // Python's `if RECENTER_LO and span:` treats span=0.0 as falsy too.
    let span = span.filter(|s| *s != 0.0)?;

    let should_recenter = match current_center {
        None => true,
        Some(center) => ((freq - center).abs() as f64) > span * 0.4,
    };

    should_recenter.then(|| freq - (span * 0.25) as i64)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn no_span_never_recenters() {
        assert_eq!(maybe_recenter(None, 14_070_000, None, true), None);
    }

    #[test]
    fn zero_span_never_recenters() {
        assert_eq!(maybe_recenter(None, 14_070_000, Some(0.0), true), None);
    }

    #[test]
    fn disabled_never_recenters() {
        assert_eq!(
            maybe_recenter(None, 14_070_000, Some(2_000_000.0), false),
            None
        );
    }

    #[test]
    fn first_recenter_when_no_center_yet() {
        assert_eq!(
            maybe_recenter(None, 14_070_000, Some(2_000_000.0), true),
            Some(13_570_000)
        );
    }

    #[test]
    fn in_range_is_a_no_op() {
        // center=13,570,000 span=2,000,000 -> threshold is 800,000 Hz.
        assert_eq!(
            maybe_recenter(Some(13_570_000), 13_800_000, Some(2_000_000.0), true),
            None
        );
    }

    #[test]
    fn out_of_range_recenters() {
        assert_eq!(
            maybe_recenter(Some(13_570_000), 15_000_000, Some(2_000_000.0), true),
            Some(14_500_000)
        );
    }
}
