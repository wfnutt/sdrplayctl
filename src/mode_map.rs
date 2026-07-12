// Port of the Python script's MODE_MAP dict. FLRig reports rig-specific mode
// strings; SDRconnect's demodulator enum is AM / USB / LSB / CW / SAM / NFM / WFM.
// Map best-effort; unmapped modes return None and are left as-is by the caller.
pub fn map_mode(rig_mode: &str) -> Option<&'static str> {
    match rig_mode.trim().to_uppercase().as_str() {
        "USB" => Some("USB"),
        "LSB" => Some("LSB"),
        "CW" | "CWR" | "CW-U" | "CW-L" => Some("CW"),
        "AM" => Some("AM"),
        "SAM" => Some("SAM"),
        "FM" | "NFM" | "FM-N" => Some("NFM"),
        "WFM" => Some("WFM"),
        "USB-D" | "DATA-U" | "PKT-U" | "DIGU" | "RTTY" => Some("USB"),
        "LSB-D" | "DATA-L" | "PKT-L" | "DIGL" => Some("LSB"),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn maps_every_table_entry() {
        let cases = [
            ("USB", "USB"),
            ("LSB", "LSB"),
            ("CW", "CW"),
            ("CWR", "CW"),
            ("CW-U", "CW"),
            ("CW-L", "CW"),
            ("AM", "AM"),
            ("SAM", "SAM"),
            ("FM", "NFM"),
            ("NFM", "NFM"),
            ("FM-N", "NFM"),
            ("WFM", "WFM"),
            ("USB-D", "USB"),
            ("LSB-D", "LSB"),
            ("DATA-U", "USB"),
            ("DATA-L", "LSB"),
            ("PKT-U", "USB"),
            ("PKT-L", "LSB"),
            ("DIGU", "USB"),
            ("DIGL", "LSB"),
            ("RTTY", "USB"),
        ];
        for (input, expected) in cases {
            assert_eq!(map_mode(input), Some(expected), "input {input}");
        }
    }

    #[test]
    fn is_case_insensitive_and_trims_whitespace() {
        assert_eq!(map_mode("usb"), Some("USB"));
        assert_eq!(map_mode("  Usb-D  "), Some("USB"));
    }

    #[test]
    fn unmapped_mode_returns_none() {
        assert_eq!(map_mode("DSB"), None);
        assert_eq!(map_mode(""), None);
    }
}
