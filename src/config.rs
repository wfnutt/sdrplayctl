use anyhow::{Context, Result};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(default)]
pub struct Config {
    pub sdrconnect_ws: String,
    pub flrig_host: String,
    pub flrig_port: u16,
    pub device: String,
    pub poll_interval_ms: u64,
    pub follow_mode: bool,
    pub recenter_lo: bool,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            sdrconnect_ws: "ws://127.0.0.1:5454".to_string(),
            flrig_host: "127.0.0.1".to_string(),
            flrig_port: 12345,
            device: "primary".to_string(),
            poll_interval_ms: 100,
            follow_mode: true,
            recenter_lo: true,
        }
    }
}

impl Config {
    /// Reads and parses a TOML config file. Fields absent from the file fall
    /// back to `Config::default()` (via `#[serde(default)]` above), so a
    /// user's file only needs to list what they want to override.
    pub fn load(path: &Path) -> Result<Self> {
        let text = std::fs::read_to_string(path)
            .with_context(|| format!("reading config file {}", path.display()))?;
        toml::from_str(&text).with_context(|| format!("parsing config file {}", path.display()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_fields_fall_back_to_defaults() {
        let cfg: Config = toml::from_str(r#"flrig_port = 9999"#).unwrap();
        assert_eq!(cfg.flrig_port, 9999);
        assert_eq!(cfg.sdrconnect_ws, Config::default().sdrconnect_ws);
        assert_eq!(cfg.follow_mode, Config::default().follow_mode);
    }
}
