//! SDRconnect may be tuned anywhere, but by default may only move the rig to
//! frequencies inside an amateur band.

mod common;

use common::{FakeRig, FakeSdr, RigOptions, RunningBridge, SETTLED, SdrOptions, wait_until};
use sdrplayctl::config::Config;

const START: i64 = 7_100_000;
const BROADCAST: i64 = 7_300_000;
const IN_BAND: i64 = 7_150_000;

#[tokio::test]
async fn out_of_band_retune_is_refused_then_in_band_retune_followed() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.click(BROADCAST);
    bridge.run_for(SETTLED).await;
    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
    assert_eq!(sdr.vfo(), BROADCAST, "the user may still listen there");

    sdr.click(IN_BAND);
    wait_until("rig follows in-band click", || rig.vfo() == IN_BAND).await;
    assert_eq!(rig.set_vfo_calls(), [IN_BAND]);
}

#[tokio::test]
async fn out_of_band_retune_is_followed_when_allowed_in_config() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let cfg = Config {
        allow_out_of_band: true,
        ..Config::default()
    };
    let bridge = RunningBridge::start_with(&rig, &sdr, cfg).await;
    bridge.run_for(SETTLED).await;

    sdr.click(BROADCAST);
    wait_until("rig follows", || rig.vfo() == BROADCAST).await;
    bridge.run_for(SETTLED).await;
    assert_eq!(rig.set_vfo_calls(), [BROADCAST]);
}

/// Recovery is the other way SDRconnect can move the rig.
#[tokio::test]
async fn recovery_does_not_take_rig_out_of_band() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let cfg = Config {
        rig_timeout_ms: 200,
        ..Config::default()
    };
    let bridge = RunningBridge::start_with(&rig, &sdr, cfg).await;
    bridge.run_for(SETTLED).await;

    rig.set_powered(false);
    bridge.run_for(SETTLED).await;
    sdr.click(BROADCAST);
    bridge.run_for(SETTLED).await;
    rig.set_powered(true);
    wait_until("SDRconnect rejoins the rig", || sdr.vfo() == START).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
}
