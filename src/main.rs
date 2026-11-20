use anyhow::{Context, Result};
use sdrplayctl::config::Config;
use sdrplayctl::{bridge, flrig, sdrconnect};
use std::path::{Path, PathBuf};

const DEFAULT_CONFIG_PATH: &str = "/etc/sdrplayctl/config.toml";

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

fn load_config(explicit_path: Option<PathBuf>) -> Result<Config> {
    match explicit_path {
        Some(path) => Config::load(&path),
        None => {
            let default_path = Path::new(DEFAULT_CONFIG_PATH);
            if default_path.exists() {
                Config::load(default_path)
            } else {
                Ok(Config::default())
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let explicit_path = parse_args()?;
    let cfg = load_config(explicit_path)?;

    let flrig = flrig::FlrigClient::new(&cfg.flrig_host, cfg.flrig_port);

    println!("Connecting to SDRconnect at {} ...", cfg.sdrconnect_ws);
    let mut sdr = sdrconnect::SdrConnectClient::connect(&cfg.sdrconnect_ws).await?;
    println!("Connected. Following FLRig -- Ctrl-C to stop.");

    tokio::select! {
        result = bridge::run(&cfg, &flrig, &mut sdr, bridge::Iterations::Forever, None) => result,
        _ = tokio::signal::ctrl_c() => {
            println!("\nStopped.");
            Ok(())
        }
    }
}
