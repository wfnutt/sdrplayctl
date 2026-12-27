//! Runs the real program to check which config file it uses. Each config names
//! a port nothing listens on, so the program reports it and exits.

use std::path::{Path, PathBuf};
use std::process::Command;

/// An empty directory of its own for each test.
fn fresh_dir(test: &str) -> PathBuf {
    let dir = Path::new(env!("CARGO_TARGET_TMPDIR"))
        .join("config_location")
        .join(test);
    if dir.exists() {
        std::fs::remove_dir_all(&dir).unwrap();
    }
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn write_config(path: &Path, port: u16) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, format!("sdrconnect_ws = \"ws://127.0.0.1:{port}\"\n")).unwrap();
}

/// Runs sdrplayctl and returns everything it printed.
fn run(home: &Path, xdg_config_home: Option<&Path>, args: &[&str]) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_sdrplayctl"));
    command
        .args(args)
        .env("HOME", home)
        .env_remove("XDG_CONFIG_HOME");
    if let Some(dir) = xdg_config_home {
        command.env("XDG_CONFIG_HOME", dir);
    }
    let output = command.output().expect("run sdrplayctl");
    String::from_utf8_lossy(&output.stdout).into_owned() + &String::from_utf8_lossy(&output.stderr)
}

#[test]
fn uses_and_names_config_in_home() {
    let home = fresh_dir("home");
    let path = home.join(".config/sdrplayctl/config.toml");
    write_config(&path, 1);
    let printed = run(&home, None, &[]);
    assert!(printed.contains("ws://127.0.0.1:1 "), "{printed}");
    assert!(printed.contains(path.to_str().unwrap()), "{printed}");
}

#[test]
fn xdg_config_home_wins_over_home() {
    let home = fresh_dir("xdg");
    write_config(&home.join(".config/sdrplayctl/config.toml"), 1);
    let xdg = home.join("elsewhere");
    write_config(&xdg.join("sdrplayctl/config.toml"), 2);
    let printed = run(&home, Some(&xdg), &[]);
    assert!(printed.contains("ws://127.0.0.1:2 "), "{printed}");
}

#[test]
fn explicit_config_wins_over_home() {
    let home = fresh_dir("explicit");
    write_config(&home.join(".config/sdrplayctl/config.toml"), 1);
    let explicit = home.join("mine.toml");
    write_config(&explicit, 3);
    let printed = run(&home, None, &["--config", explicit.to_str().unwrap()]);
    assert!(printed.contains("ws://127.0.0.1:3 "), "{printed}");
}

/// A mistake in the file must stop the program, not fall back to defaults.
#[test]
fn unreadable_config_is_an_error() {
    let home = fresh_dir("broken");
    let path = home.join(".config/sdrplayctl/config.toml");
    write_config(&path, 1);
    std::fs::write(&path, "poll_interval_ms = \"soon\"\n").unwrap();
    let printed = run(&home, None, &[]);
    assert!(printed.contains("parsing config file"), "{printed}");
    assert!(!printed.contains("Connecting"), "{printed}");
}
