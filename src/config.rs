use anyhow::{Context, Result};
use serde::Deserialize;
use std::ffi::OsString;
use std::path::{Path, PathBuf};

/// Which side wins the frequency conflict when the rig comes back online after
/// a period in which SDRConnect was the active control surface.
///
/// - `Sdrconnect` (default): push SDRConnect's last-known frequency into FLRig.
///   Use this when you were tuning with SDRPlay standalone and want the rig to
///   QSY to where you are.
/// - `Rig`: push FLRig's reported frequency into SDRConnect.
///   Use this when the rig was deliberately powered on to a chosen frequency
///   and the SDR should slave to it.
#[derive(Debug, Clone, PartialEq, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum RecoveryAuthority {
    #[default]
    Sdrconnect,
    Rig,
}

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
    pub follow_sdrconnect_vfo: bool,
    /// Let SDRconnect move the rig outside the UK amateur bands.
    pub allow_out_of_band: bool,
    /// SDRconnect's band buttons make it ignore LO moves over its API.
    /// Restarting its stream releases that, at the cost of a short dropout.
    pub restart_stream_if_lo_blocked: bool,
    /// How long (ms) of consecutive FLRig failures before the bridge declares
    /// the rig offline and switches to SDRConnect-primary mode.  The same value
    /// is reused as the probe interval once in that mode — i.e. FLRig is
    /// re-tried once per this many ms until it responds again.  Both semantics
    /// are intentional: a single knob means the operator waits at most
    /// `rig_timeout_ms` to notice a rig going offline *and* at most
    /// `rig_timeout_ms` to notice it coming back online.
    pub rig_timeout_ms: u64,
    /// Which frequency wins when the rig comes back online after a period of
    /// SDRConnect-primary operation.  See [`RecoveryAuthority`].
    pub recovery_authority: RecoveryAuthority,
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
            follow_sdrconnect_vfo: true,
            allow_out_of_band: false,
            restart_stream_if_lo_blocked: true,
            rig_timeout_ms: 5000,
            recovery_authority: RecoveryAuthority::Sdrconnect,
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

/// Where the user's config file lives, given the values of $XDG_CONFIG_HOME
/// and $HOME. None if neither says. As the XDG specification requires, an
/// $XDG_CONFIG_HOME that is empty or relative is ignored.
pub fn user_config_path(xdg_config_home: Option<OsString>, home: Option<OsString>) -> Option<PathBuf> {
    let absolute = |value: Option<OsString>| value.map(PathBuf::from).filter(|p| p.is_absolute());
    let config_dir = match absolute(xdg_config_home) {
        Some(dir) => dir,
        None => absolute(home)?.join(".config"),
    };
    Some(config_dir.join("sdrplayctl").join("config.toml"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn user_config_path_prefers_absolute_xdg_then_home() {
        let path = |xdg: Option<&str>, home: Option<&str>| {
            user_config_path(xdg.map(OsString::from), home.map(OsString::from))
        };
        let in_home = Some(PathBuf::from("/home/u/.config/sdrplayctl/config.toml"));
        assert_eq!(path(None, Some("/home/u")), in_home);
        assert_eq!(path(Some(""), Some("/home/u")), in_home);
        assert_eq!(path(Some("relative"), Some("/home/u")), in_home);
        let in_xdg = Some(PathBuf::from("/x/sdrplayctl/config.toml"));
        assert_eq!(path(Some("/x"), Some("/home/u")), in_xdg);
        assert_eq!(path(Some("/x"), None), in_xdg);
        assert_eq!(path(None, None), None);
        assert_eq!(path(None, Some("")), None);
    }

    #[test]
    fn missing_fields_fall_back_to_defaults() {
        let cfg: Config = toml::from_str(r#"flrig_port = 9999"#).unwrap();
        assert_eq!(cfg.flrig_port, 9999);
        assert_eq!(cfg.sdrconnect_ws, Config::default().sdrconnect_ws);
        assert_eq!(cfg.follow_mode, Config::default().follow_mode);
        assert_eq!(cfg.rig_timeout_ms, 5000);
        assert_eq!(cfg.recovery_authority, RecoveryAuthority::Sdrconnect);
    }

    #[test]
    fn recovery_authority_parses_from_toml() {
        let cfg: Config = toml::from_str(r#"recovery_authority = "rig""#).unwrap();
        assert_eq!(cfg.recovery_authority, RecoveryAuthority::Rig);

        let cfg: Config = toml::from_str(r#"recovery_authority = "sdrconnect""#).unwrap();
        assert_eq!(cfg.recovery_authority, RecoveryAuthority::Sdrconnect);
    }

    #[test]
    fn allow_out_of_band_defaults_off_and_can_be_enabled() {
        let cfg: Config = toml::from_str("").unwrap();
        assert!(!cfg.allow_out_of_band);
        let cfg: Config = toml::from_str("allow_out_of_band = true").unwrap();
        assert!(cfg.allow_out_of_band);
    }

    #[test]
    fn restart_stream_if_lo_blocked_defaults_on_and_can_be_disabled() {
        let cfg: Config = toml::from_str("").unwrap();
        assert!(cfg.restart_stream_if_lo_blocked);
        let cfg: Config = toml::from_str("restart_stream_if_lo_blocked = false").unwrap();
        assert!(!cfg.restart_stream_if_lo_blocked);
    }

    #[test]
    fn rig_timeout_ms_parses_from_toml() {
        let cfg: Config = toml::from_str(r#"rig_timeout_ms = 10000"#).unwrap();
        assert_eq!(cfg.rig_timeout_ms, 10000);
    }
}
