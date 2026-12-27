use crate::band_limits::is_in_amateur_band;
use crate::config::{Config, RecoveryAuthority};
use crate::flrig::FlrigClient;
use crate::mode_map::map_mode;
use crate::recenter::maybe_recenter;
use crate::sdrconnect::{SdrConnectClient, VFO_PROPERTY};
use crate::settle::{Outcome, SETTLE_TIME, Settle};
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

/// SDRconnect counts as having followed a push if it ends up this close, so
/// that rounding to a tuning step never triggers a retry.
const FOLLOW_TOLERANCE_HZ: i64 = 100;

/// The two programs being bridged and what is known about each. Every
/// frequency sent to either one goes through the methods below.
struct Link {
    cfg: Config,
    flrig: FlrigClient,
    sdr: SdrConnectClient,
    /// What FLRig last reported, or was last told.
    rig_freq: Option<i64>,
    /// A user retune in SDRconnect that the rig has not been told about yet,
    /// kept while FLRig is unavailable. Dropped if the rig moves first.
    pending_retune: Option<i64>,
    settle: Settle,
    /// Until then, FLRig may still report the frequency from before our last
    /// set_vfo.
    rig_settles_at: Option<Instant>,
    span: Option<f64>,
    center: Option<i64>,
    /// What to try if SDRconnect does not follow the latest push.
    next_remedy: Remedy,
    /// The rig mode SDRconnect was last given. None means send it again.
    last_mode: Option<String>,
}

/// Ways to make SDRconnect follow, mildest first. Each is tried at most once
/// per rig frequency change.
#[derive(Clone, Copy)]
enum Remedy {
    ResendLo,
    RestartStream,
    GiveUp,
}

impl Link {
    /// Reads SDRconnect's pending messages; returns a genuine user retune.
    async fn read_sdr(&mut self) -> Result<Option<i64>> {
        let drained = self.sdr.drain(&self.cfg.device).await;
        let outcome = self.settle.on_drained(&drained);
        if self.settle.take_query_due(Instant::now()) {
            self.sdr.request_vfo(&self.cfg.device).await?;
        }
        match outcome {
            Outcome::Nothing => Ok(None),
            Outcome::Followed(freq) => {
                if !matches!(self.next_remedy, Remedy::ResendLo) {
                    println!("SDRconnect now following on {:.6} MHz", freq as f64 / 1e6);
                }
                Ok(None)
            }
            Outcome::Retune(freq) => {
                self.pending_retune = Some(freq);
                Ok(Some(freq))
            }
            Outcome::DidNotFollow { asked_for, settled } => {
                if (asked_for - settled).abs() > FOLLOW_TOLERANCE_HZ {
                    println!(
                        "SDRconnect did not follow: asked for {:.6} MHz, it is on {:.6} MHz; leaving rig alone",
                        asked_for as f64 / 1e6,
                        settled as f64 / 1e6
                    );
                    self.retry_push(asked_for).await?;
                }
                Ok(None)
            }
        }
    }

    /// Makes SDRconnect follow the rig, moving its LO first if need be.
    async fn push_rig_freq(&mut self, freq: i64) -> Result<()> {
        self.next_remedy = Remedy::ResendLo;
        self.set_sdr_lo_and_vfo(freq).await
    }

    /// Called when SDRconnect settled somewhere other than `freq`.
    async fn retry_push(&mut self, freq: i64) -> Result<()> {
        if !self.cfg.recenter_lo {
            return Ok(()); // the remedies all rely on moving the LO
        }
        match self.next_remedy {
            Remedy::ResendLo => {
                println!("Resending LO and VFO to SDRconnect");
                self.next_remedy = Remedy::RestartStream;
            }
            Remedy::RestartStream if self.cfg.restart_stream_if_lo_blocked => {
                println!(
                    "SDRconnect's LO seems blocked, perhaps by a band button; restarting its stream"
                );
                self.next_remedy = Remedy::GiveUp;
                let began = Instant::now();
                if self.sdr.restart_stream(&self.cfg.device).await? {
                    println!("Stream restarted in {:.1}s", began.elapsed().as_secs_f32());
                } else {
                    println!("SDRconnect did not confirm that its stream restarted");
                }
            }
            Remedy::RestartStream | Remedy::GiveUp => {
                println!(
                    "Giving up until the rig's frequency changes; a band button in SDRconnect may be holding its LO"
                );
                return Ok(());
            }
        }
        if self.span.is_none() {
            self.span = read_span(&mut self.sdr, &self.cfg).await;
        }
        self.center = None; // where we think the LO is may be wrong: send it anyway
        self.set_sdr_lo_and_vfo(freq).await
    }

    async fn set_sdr_lo_and_vfo(&mut self, freq: i64) -> Result<()> {
        if let Some(new_center) = maybe_recenter(self.center, freq, self.span, self.cfg.recenter_lo)
        {
            self.center = Some(new_center);
            // SDRconnect may have changed mode itself, e.g. by band button.
            self.last_mode = None;
            self.sdr
                .set_prop("device_center_frequency", new_center, &self.cfg.device)
                .await?;
        }
        self.set_sdr_vfo(freq).await
    }

    async fn set_sdr_vfo(&mut self, freq: i64) -> Result<()> {
        self.settle.on_push(freq, Instant::now());
        self.sdr
            .set_prop(VFO_PROPERTY, freq, &self.cfg.device)
            .await?;
        self.rig_freq = Some(freq);
        self.pending_retune = None;
        Ok(())
    }

    /// The only place that moves the rig. Returns false, leaving the rig
    /// alone, if SDRconnect has not settled since our last push to it, or if
    /// `freq` is outside the amateur bands and that is not allowed.
    async fn command_rig(&mut self, freq: i64) -> Result<bool> {
        if !self.settle.is_following() {
            println!("SDRconnect has not settled; leaving rig alone");
            return Ok(false);
        }
        if !self.cfg.allow_out_of_band && !is_in_amateur_band(freq) {
            println!(
                "{:.6} MHz is outside the amateur bands; leaving rig alone",
                freq as f64 / 1e6
            );
            return Ok(false);
        }
        self.flrig.set_vfo(freq).await?;
        self.rig_freq = Some(freq);
        self.rig_settles_at = Some(Instant::now() + SETTLE_TIME);
        Ok(true)
    }

    /// Moves the rig to where the user last retuned SDRconnect, if they have
    /// and that is allowed. Returns whether the rig was moved.
    async fn apply_pending_retune(&mut self) -> Result<bool> {
        let Some(freq) = self.pending_retune.take() else {
            return Ok(false);
        };
        if !self.cfg.follow_sdrconnect_vfo || Some(freq) == self.rig_freq {
            return Ok(false);
        }
        match self.command_rig(freq).await {
            Ok(true) => {
                println!("SDRconnect VFO -> {:.6} MHz (rig)", freq as f64 / 1e6);
                Ok(true)
            }
            Ok(false) => Ok(false),
            Err(e) => {
                println!("Could not move the rig, will retry: {e:#}");
                self.pending_retune = Some(freq);
                Ok(false)
            }
        }
    }

    /// Brings both sides together when the rig, now on `rig_freq`, is back
    /// after an outage. SDRconnect may move it only if it was retuned during
    /// the outage and the rig was not. A rig not seen before counts as unmoved.
    async fn reconcile(&mut self, rig_freq: i64) -> Result<()> {
        let rig_moved = self.rig_freq.is_some_and(|known| known != rig_freq);
        let sdr_may_win = self.cfg.recovery_authority == RecoveryAuthority::Sdrconnect;
        if sdr_may_win && !rig_moved {
            self.rig_freq = Some(rig_freq);
            let moved = self.apply_pending_retune().await?;
            // Still pending means FLRig refused it: leave it to be retried.
            if moved || self.pending_retune.is_some() {
                return Ok(());
            }
        }
        self.push_rig_freq(rig_freq).await?;
        println!("VFO -> {:.6} MHz (rig back online)", rig_freq as f64 / 1e6);
        Ok(())
    }

    /// True if `freq`, as just read from FLRig, means the rig has been moved.
    /// Shortly after command_rig a different reading is taken to be out of
    /// date. A real QSY is only delayed by this: FLRig is polled again.
    fn rig_has_moved(&mut self, freq: i64) -> bool {
        if Some(freq) == self.rig_freq {
            self.rig_settles_at = None;
            return false;
        }
        self.rig_settles_at.is_none_or(|at| Instant::now() >= at)
    }
}

/// SDRconnect's sample rate, which is the width of spectrum around its LO.
async fn read_span(sdr: &mut SdrConnectClient, cfg: &Config) -> Option<f64> {
    if !cfg.recenter_lo {
        return None;
    }
    let span = sdr
        .get_prop("device_sample_rate", &cfg.device, Duration::from_secs(2))
        .await
        .ok()
        .flatten()
        .and_then(|s| s.parse().ok());
    if span.is_none() {
        println!("SDRconnect did not report its sample rate; cannot move its LO");
    }
    span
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

/// The rig's frequency, or None if FLRig or the rig is unavailable. With no
/// rig connected FLRig reports a made-up 14.070 MHz, so the rig must be live
/// both before and after the reading for it to be believed.
async fn read_rig_freq(flrig: &FlrigClient) -> Option<i64> {
    if !rig_is_live(flrig).await {
        return None;
    }
    let freq = flrig.get_vfo().await.ok()?;
    if !rig_is_live(flrig).await {
        return None;
    }
    Some(freq)
}

pub async fn run(
    cfg: &Config,
    flrig: &FlrigClient,
    mut sdr: SdrConnectClient,
    iterations: Iterations,
    state_tx: Option<mpsc::UnboundedSender<StateTag>>,
) -> Result<()> {
    let notify = |tag: StateTag| {
        if let Some(tx) = &state_tx {
            let _ = tx.send(tag);
        }
    };

    let timeout = Duration::from_millis(cfg.rig_timeout_ms);

    let span = read_span(&mut sdr, cfg).await;

    let mut state = BridgeState::Initialising {
        failing_since: None,
    };
    let mut link = Link {
        cfg: cfg.clone(),
        flrig: flrig.clone(),
        sdr,
        rig_freq: None,
        pending_retune: None,
        settle: Settle::new(),
        rig_settles_at: None,
        span,
        center: None,
        next_remedy: Remedy::ResendLo,
        last_mode: None,
    };

    let mut done = 0u64;
    while iterations.should_continue(done) {
        // Read SDRconnect every cycle regardless of state — invariant: the
        // WebSocket buffer must never be allowed to grow unbounded, and
        // no retune may be missed while the rig is offline.
        let retune = link.read_sdr().await?;

        match state {
            // -----------------------------------------------------------------
            // Initialising: wait for first successful FLRig contact before
            // pushing anything to SDRConnect.
            // -----------------------------------------------------------------
            BridgeState::Initialising { failing_since } => {
                match read_rig_freq(flrig).await {
                    Some(freq) => {
                        // Push the baseline to SDRConnect immediately rather
                        // than waiting for the first RigPrimary cycle, so
                        // SDRConnect is synchronised as soon as FLRig first
                        // responds.
                        link.push_rig_freq(freq).await?;
                        println!("VFO -> {:.6} MHz (initial)", freq as f64 / 1e6);
                        state = BridgeState::RigPrimary {
                            failing_since: None,
                        };
                        notify(StateTag::RigPrimary);
                    }
                    None => {
                        let since = failing_since.unwrap_or_else(Instant::now);
                        if since.elapsed() >= timeout {
                            println!(
                                "Rig not available for {:.1}s; entering SDRConnect-primary mode",
                                timeout.as_secs_f32()
                            );
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                            notify(StateTag::SdrPrimary);
                        } else {
                            println!("Rig not available during initialisation; retrying...");
                            state = BridgeState::Initialising {
                                failing_since: Some(since),
                            };
                        }
                    }
                }
            }

            // -----------------------------------------------------------------
            // RigPrimary: FLRig is authoritative.
            // -----------------------------------------------------------------
            BridgeState::RigPrimary { failing_since } => {
                match read_rig_freq(flrig).await {
                    Some(freq) => {
                        state = BridgeState::RigPrimary {
                            failing_since: None,
                        };

                        // If both sides moved since the last cycle, the rig wins.
                        if link.rig_has_moved(freq) {
                            link.push_rig_freq(freq).await?;
                            println!("VFO -> {:.6} MHz", freq as f64 / 1e6);
                        } else {
                            link.apply_pending_retune().await?;
                        }

                        if cfg.follow_mode {
                            if let Ok(mode) = flrig.get_mode().await {
                                if !mode.is_empty() && Some(&mode) != link.last_mode.as_ref() {
                                    match map_mode(&mode) {
                                        Some(target) => {
                                            link.sdr
                                                .set_prop("demodulator", target, &cfg.device)
                                                .await?;
                                            println!("Mode {mode} -> {target}");
                                        }
                                        None => {
                                            println!(
                                                "Mode {mode}: no SDRconnect equivalent, leaving as-is"
                                            );
                                        }
                                    }
                                    link.last_mode = Some(mode);
                                }
                            }
                        }
                    }
                    None => {
                        let since = failing_since.unwrap_or_else(Instant::now);
                        if since.elapsed() >= timeout {
                            println!(
                                "Rig not available for {:.1}s; entering SDRConnect-primary mode",
                                timeout.as_secs_f32()
                            );
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                            notify(StateTag::SdrPrimary);
                        } else {
                            println!("Rig not available; retrying...");
                            state = BridgeState::RigPrimary {
                                failing_since: Some(since),
                            };
                        }
                    }
                }
            }

            // -----------------------------------------------------------------
            // SdrPrimary: rig is offline; SDRConnect is the active surface.
            // read_sdr remembers its last retune for when the rig returns.
            // Probe FLRig once per timeout interval.
            // -----------------------------------------------------------------
            BridgeState::SdrPrimary { next_probe } => {
                if let Some(sdr_freq) = retune {
                    println!(
                        "SDRconnect VFO = {:.6} MHz (rig offline)",
                        sdr_freq as f64 / 1e6
                    );
                }

                if Instant::now() >= next_probe {
                    match read_rig_freq(flrig).await {
                        None => {
                            state = BridgeState::SdrPrimary {
                                next_probe: Instant::now() + timeout,
                            };
                        }
                        Some(rig_freq) => {
                            println!("Rig back online; reconciling frequencies");
                            link.reconcile(rig_freq).await?;
                            state = BridgeState::RigPrimary {
                                failing_since: None,
                            };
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
