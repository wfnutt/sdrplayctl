use anyhow::{Context, Result};
use sdrplayctl::config::{Config, user_config_path};
use sdrplayctl::{bridge, flrig, sdrconnect};
use std::path::PathBuf;

fn parse_args() -> Result<Option<PathBuf>> {
    let mut args = std::env::args().skip(1);
    let mut config_path = None;
    while let Some(arg) = args.next() {
        match arg.as_str() {
            "--config" | "-c" => {
                let path = args.next().context("--config requires a path argument")?;
                config_path = Some(PathBuf::from(path));
            }
            "-h" | "--help" => {
                println!("Usage: sdrplayctl [--config <path>]");
                std::process::exit(0);
            }
            other => anyhow::bail!("unrecognized argument: {other}"),
        }
    }
    Ok(config_path)
}

/// An explicitly named file must exist; the user's own one is optional.
fn load_config(explicit_path: Option<PathBuf>) -> Result<Config> {
    let path = explicit_path.or_else(|| {
        user_config_path(
            std::env::var_os("XDG_CONFIG_HOME"),
            std::env::var_os("HOME"),
        )
        .filter(|path| path.exists())
    });
    match path {
        Some(path) => {
            println!("Using config {}", path.display());
            Config::load(&path)
        }
        None => {
            println!("No config file; using defaults");
            Ok(Config::default())
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let explicit_path = parse_args()?;
    let cfg = load_config(explicit_path)?;

    let flrig = flrig::FlrigClient::new(&cfg.flrig_host, cfg.flrig_port)?;

    println!("Connecting to SDRconnect at {} ...", cfg.sdrconnect_ws);
    let sdr = sdrconnect::SdrConnectClient::connect(&cfg.sdrconnect_ws).await?;
    println!("Connected. Following FLRig -- Ctrl-C to stop.");

    tokio::select! {
        result = bridge::run(&cfg, &flrig, sdr, bridge::Iterations::Forever, None) => result,
        _ = tokio::signal::ctrl_c() => {
            println!("\nStopped.");
            Ok(())
        }
    }
}
