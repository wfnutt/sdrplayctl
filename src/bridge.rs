use crate::config::{Config, RecoveryAuthority};
use crate::flrig::FlrigClient;
use crate::mode_map::map_mode;
use crate::recenter::maybe_recenter;
use crate::sdrconnect::SdrConnectClient;
use anyhow::Result;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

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

/// Observable state tag emitted on each transition.  Carries just the state
/// name — no internal bookkeeping — so tests can wait for a specific
/// transition instead of guessing with sleeps.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateTag {
    Initialising,
    RigPrimary,
    SdrPrimary,
}

/// Which phase of operation the bridge is currently in.
enum BridgeState {
    /// No successful FLRig contact yet.  The bridge withholds all pushes to
    /// SDRConnect until it has a confirmed VFO reading to use as a baseline.
    Initialising { failing_since: Option<Instant> },
    /// FLRig is reachable and authoritative.  Frequency and mode changes flow
    /// FLRig → SDRConnect; SDRConnect retuning flows back when
    /// `follow_sdrconnect_vfo` is set.
    RigPrimary { failing_since: Option<Instant> },
    /// FLRig has been unreachable for at least `rig_timeout_ms`.  SDRConnect
    /// is the active control surface; the rig is probed once per
    /// `rig_timeout_ms` to detect when it comes back online.
    SdrPrimary { next_probe: Instant },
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

/// Returns true if FLRig reports a connected transceiver (non-empty
/// `rig.get_xcvr` response).  Returns false if the response is empty
/// (FLRig running but rig hardware powered off) or if the call fails.
async fn rig_is_live(flrig: &FlrigClient) -> bool {
    match flrig.get_xcvr().await {
        Ok(name) => !name.is_empty(),
        Err(_) => false,
    }
}

pub async fn run(
    cfg: &Config,
    flrig: &FlrigClient,
    sdr: &mut SdrConnectClient,
    iterations: Iterations,
    state_tx: Option<mpsc::UnboundedSender<StateTag>>,
) -> Result<()> {
    let notify = |tag: StateTag| {
        if let Some(tx) = &state_tx {
            let _ = tx.send(tag);
        }
    };

    let timeout = Duration::from_millis(cfg.rig_timeout_ms);

    let span: Option<f64> = if cfg.recenter_lo {
        sdr.get_prop("device_sample_rate", &cfg.device, Duration::from_secs(2))
            .await
            .ok()
            .flatten()
            .and_then(|s| s.parse().ok())
    } else {
        None
    };

    let mut state = BridgeState::Initialising { failing_since: None };
    let mut sync = FreqSync { flrig: None, sdr: None };
    let mut last_mode: Option<String> = None;
    let mut center: Option<i64> = None;

    let mut done = 0u64;
    while iterations.should_continue(done) {
        // Drain every cycle regardless of state — invariant: the WebSocket
        // buffer must never be allowed to grow unbounded.  sync.sdr is updated
        // unconditionally so recovery reconciliation always has the most recent
        // SDRConnect frequency regardless of which state the bridge is in.
        let drained = sdr.drain(&cfg.device).await;
        if let Some(sdr_freq) = drained {
            sync.sdr = Some(sdr_freq);
        }

        match state {
            // -----------------------------------------------------------------
            // Initialising: wait for first successful FLRig contact before
            // pushing anything to SDRConnect.
            // -----------------------------------------------------------------
            BridgeState::Initialising { failing_since } => {
                match flrig.get_vfo().await {
                    Ok(freq) if rig_is_live(flrig).await => {
                        // Push the baseline to SDRConnect immediately rather
                        // than waiting for the first RigPrimary cycle, so
                        // SDRConnect is synchronised as soon as FLRig first
                        // responds.
                        if let Some(new_center) =
                            maybe_recenter(center, freq, span, cfg.recenter_lo)
                        {
                            center = Some(new_center);
                            sdr.set_prop("device_center_frequency", new_center, &cfg.device)
                                .await?;
                        }
                        sdr.set_prop("device_vfo_frequency", freq, &cfg.device)
                            .await?;
                        sync.flrig = Some(freq);
                        sync.sdr = Some(freq);
                        println!("VFO -> {:.6} MHz (initial)", freq as f64 / 1e6);
                        state = BridgeState::RigPrimary { failing_since: None };
                        notify(StateTag::RigPrimary);
                    }
                    Ok(_) | Err(_) => {
                        // Either FLRig is unreachable (Err) or it responded
                        // but no rig hardware is connected (Ok + empty xcvr).
                        let since = failing_since.unwrap_or_else(Instant::now);
                        if since.elapsed() >= timeout {
                            println!("Rig not available for {:.1}s; entering SDRConnect-primary mode",
                                timeout.as_secs_f32());
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                            notify(StateTag::SdrPrimary);
                        } else {
                            println!("Rig not available during initialisation; retrying...");
                            state = BridgeState::Initialising { failing_since: Some(since) };
                        }
                    }
                }
            }

            // -----------------------------------------------------------------
            // RigPrimary: FLRig is authoritative.
            // -----------------------------------------------------------------
            BridgeState::RigPrimary { failing_since } => {
                match flrig.get_vfo().await {
                    Ok(freq) if rig_is_live(flrig).await => {
                        state = BridgeState::RigPrimary { failing_since: None };

                        if Some(freq) != sync.flrig {
                            if let Some(new_center) =
                                maybe_recenter(center, freq, span, cfg.recenter_lo)
                            {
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
                                            sdr.set_prop("demodulator", target, &cfg.device)
                                                .await?;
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

                        if let Some(sdr_freq) = drained {
                            // Compare against sync.flrig (what FLRig last reported),
                            // not sync.sdr: a genuine user retune differs from the
                            // rig's current frequency, while an echo from SDRConnect
                            // of a bridge-driven push will match it.
                            if cfg.follow_sdrconnect_vfo && Some(sdr_freq) != sync.flrig {
                                flrig.set_vfo(sdr_freq).await?;
                                sync.flrig = Some(sdr_freq);
                                println!(
                                    "SDRconnect VFO -> {:.6} MHz (rig)",
                                    sdr_freq as f64 / 1e6
                                );
                            }
                        }
                    }
                    Ok(_) | Err(_) => {
                        // Either FLRig is unreachable (Err) or it responded
                        // but no rig hardware is connected (Ok + empty xcvr).
                        let since = failing_since.unwrap_or_else(Instant::now);
                        if since.elapsed() >= timeout {
                            println!("Rig not available for {:.1}s; entering SDRConnect-primary mode",
                                timeout.as_secs_f32());
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                            notify(StateTag::SdrPrimary);
                        } else {
                            println!("Rig not available; retrying...");
                            state = BridgeState::RigPrimary { failing_since: Some(since) };
                        }
                    }
                }
            }

            // -----------------------------------------------------------------
            // SdrPrimary: rig is offline; SDRConnect is the active surface.
            // Track its frequency in sync.sdr for use when the rig returns.
            // Probe FLRig once per timeout interval.
            // -----------------------------------------------------------------
            BridgeState::SdrPrimary { next_probe } => {
                if let Some(sdr_freq) = drained {
                    println!(
                        "SDRconnect VFO = {:.6} MHz (rig offline)",
                        sdr_freq as f64 / 1e6
                    );
                }

                if Instant::now() >= next_probe {
                    // Probe: get_vfo must succeed AND the rig must be live.
                    let probe_result = match flrig.get_vfo().await {
                        Ok(freq) if rig_is_live(flrig).await => Some(freq),
                        _ => None,
                    };

                    match probe_result {
                        None => {
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                        }
                        Some(rig_freq) => {
                            println!("Rig back online; reconciling frequencies");
                            match cfg.recovery_authority {
                                RecoveryAuthority::Sdrconnect => {
                                    if let Some(sdr_freq) = sync.sdr {
                                        flrig.set_vfo(sdr_freq).await?;
                                        sync.flrig = Some(sdr_freq);
                                        println!(
                                            "Recovery (sdrconnect authority): rig QSY -> {:.6} MHz",
                                            sdr_freq as f64 / 1e6
                                        );
                                    } else {
                                        sync.flrig = Some(rig_freq);
                                        sync.sdr = Some(rig_freq);
                                    }
                                }
                                RecoveryAuthority::Rig => {
                                    sdr.set_prop("device_vfo_frequency", rig_freq, &cfg.device)
                                        .await?;
                                    sync.flrig = Some(rig_freq);
                                    sync.sdr = Some(rig_freq);
                                    println!(
                                        "Recovery (rig authority): SDRconnect -> {:.6} MHz",
                                        rig_freq as f64 / 1e6
                                    );
                                }
                            }
                            state = BridgeState::RigPrimary { failing_since: None };
                            notify(StateTag::RigPrimary);
                        }
                    }
                } else {
                    state = BridgeState::SdrPrimary { next_probe };
                }
            }
        }

        tokio::time::sleep(Duration::from_millis(cfg.poll_interval_ms)).await;
        done += 1;
    }

    Ok(())
}
