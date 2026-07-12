use crate::config::Config;
use crate::flrig::FlrigClient;
use crate::mode_map::map_mode;
use crate::recenter::maybe_recenter;
use crate::sdrconnect::SdrConnectClient;
use anyhow::Result;
use std::time::Duration;

/// How many poll cycles `run` should perform before returning.
/// `Forever` is what production uses; `Count` lets tests stop deterministically
/// instead of relying on timing-based shutdown signals.
pub enum Iterations {
    Forever,
    Count(u64),
}

impl Iterations {
    fn should_continue(&self, done: u64) -> bool {
        match self {
            Iterations::Forever => true,
            Iterations::Count(n) => done < *n,
        }
    }
}

pub async fn run(
    cfg: &Config,
    flrig: &FlrigClient,
    sdr: &mut SdrConnectClient,
    iterations: Iterations,
) -> Result<()> {
    let span: Option<f64> = if cfg.recenter_lo {
        sdr.get_prop("device_sample_rate", &cfg.device, Duration::from_secs(2))
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok())
    } else {
        None
    };

    let mut center: Option<i64> = None;
    let mut last_freq: Option<i64> = None;
    let mut last_mode: Option<String> = None;

    let mut done = 0u64;
    while iterations.should_continue(done) {
        let freq = match flrig.get_vfo().await {
            Ok(freq) => freq,
            Err(e) => {
                println!("FLRig read failed ({e}); retrying...");
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
        };

        if Some(freq) != last_freq {
            if let Some(new_center) = maybe_recenter(center, freq, span, cfg.recenter_lo) {
                center = Some(new_center);
                sdr.set_prop("device_center_frequency", new_center, &cfg.device)
                    .await?;
            }
            sdr.set_prop("device_vfo_frequency", freq, &cfg.device)
                .await?;
            last_freq = Some(freq);
            println!("VFO -> {:.6} MHz", freq as f64 / 1e6);
        }

        if cfg.follow_mode {
            if let Ok(mode) = flrig.get_mode().await {
                if !mode.is_empty() && Some(&mode) != last_mode.as_ref() {
                    match map_mode(&mode) {
                        Some(target) => {
                            sdr.set_prop("demodulator", target, &cfg.device).await?;
                            println!("Mode {mode} -> {target}");
                        }
                        None => {
                            println!("Mode {mode}: no SDRconnect equivalent, leaving as-is");
                        }
                    }
                    last_mode = Some(mode);
                }
            }
        }

        sdr.drain().await;
        tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
        done += 1;
    }

    Ok(())
}
