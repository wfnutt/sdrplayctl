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

/// Which phase of operation the bridge is currently in.
enum BridgeState {
    /// No successful FLRig contact yet.  The bridge withholds all pushes to
    /// SDRConnect until it has a confirmed VFO reading to use as a baseline.
    Initialising,
    /// FLRig is reachable and authoritative.  Frequency and mode changes flow
    /// FLRig → SDRConnect; SDRConnect retuning flows back when
    /// `follow_sdrconnect_vfo` is set.
    RigPrimary,
}

/// Last-known frequency on each side of the bridge.
///
/// Keeping the two values together makes the relationship explicit: whenever
/// the bridge drives a frequency change, both sides are updated as a unit so
/// that each side's echo-prevention comparison is always against the value
/// that was last pushed to it.
struct FreqSync {
    flrig: Option<i64>,
    sdr: Option<i64>,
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

    let mut state = BridgeState::Initialising;
    let mut sync = FreqSync { flrig: None, sdr: None };
    let mut last_mode: Option<String> = None;
    let mut center: Option<i64> = None;

    let mut done = 0u64;
    while iterations.should_continue(done) {
        // --- Initialising: wait for first successful FLRig contact ---
        if matches!(state, BridgeState::Initialising) {
            match flrig.get_vfo().await {
                Ok(_) => {
                    // sync.flrig intentionally left as None so the first
                    // RigPrimary cycle detects a "change" and pushes the
                    // baseline frequency to SDRConnect.
                    state = BridgeState::RigPrimary;
                }
                Err(e) => {
                    println!("FLRig unreachable during initialisation ({e}); retrying...");
                }
            }
            // Drain every cycle regardless — invariant: the WebSocket buffer
            // must never be allowed to grow unbounded.
            sdr.drain(&cfg.device).await;
            tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
            done += 1;
            continue;
        }

        // --- RigPrimary: FLRig is authoritative ---
        let freq = match flrig.get_vfo().await {
            Ok(freq) => freq,
            Err(e) => {
                println!("FLRig read failed ({e}); retrying...");
                sdr.drain(&cfg.device).await;
                tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
                done += 1;
                continue;
            }
        };

        if Some(freq) != sync.flrig {
            if let Some(new_center) = maybe_recenter(center, freq, span, cfg.recenter_lo) {
                center = Some(new_center);
                sdr.set_prop("device_center_frequency", new_center, &cfg.device)
                    .await?;
            }
            sdr.set_prop("device_vfo_frequency", freq, &cfg.device)
                .await?;
            sync.flrig = Some(freq);
            sync.sdr = Some(freq);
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

        if let Some(sdr_freq) = sdr.drain(&cfg.device).await {
            if cfg.follow_sdrconnect_vfo && Some(sdr_freq) != sync.sdr {
                flrig.set_vfo(sdr_freq).await?;
                sync.flrig = Some(sdr_freq);
                sync.sdr = Some(sdr_freq);
                println!("SDRconnect VFO -> {:.6} MHz (rig)", sdr_freq as f64 / 1e6);
            }
        }

        tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
        done += 1;
    }

    Ok(())
}
