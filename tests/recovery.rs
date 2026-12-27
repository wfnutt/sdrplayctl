//! When the rig comes back after an outage, SDRconnect may move it only if the
//! user retuned SDRconnect meanwhile and the rig itself has not been moved.
//!
//! That needs FLRig to know that the rig is gone, which is what `set_online`
//! arranges. Switching the radio off is not enough: see the last test.

mod common;

use common::{FakeRig, FakeSdr, RigOptions, RunningBridge, SETTLED, SdrOptions, wait_until};
use sdrplayctl::config::Config;
use std::time::Duration;

const START: i64 = 14_100_000;
const RIG_QSY: i64 = 7_018_800;
const CLICK: i64 = 14_250_000;
const NO_CALLS: [i64; 0] = [];

fn short_timeout() -> Config {
    Config {
        rig_timeout_ms: 200,
        ..Config::default()
    }
}

#[tokio::test]
async fn rig_moved_during_outage_keeps_its_frequency() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start_with(&rig, &sdr, short_timeout()).await;
    bridge.run_for(SETTLED).await;

    rig.set_online(false);
    bridge.run_for(SETTLED).await;
    rig.qsy(RIG_QSY);
    rig.set_online(true);
    wait_until("SDRconnect follows rig", || sdr.vfo() == RIG_QSY).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), NO_CALLS);
}

#[tokio::test]
async fn rig_wins_if_both_moved_during_outage() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start_with(&rig, &sdr, short_timeout()).await;
    bridge.run_for(SETTLED).await;

    rig.set_online(false);
    bridge.run_for(SETTLED).await;
    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;
    rig.qsy(RIG_QSY);
    rig.set_online(true);
    wait_until("SDRconnect follows rig", || sdr.vfo() == RIG_QSY).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), NO_CALLS);
}

#[tokio::test]
async fn sdrconnect_wins_if_only_it_was_retuned_during_outage() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start_with(&rig, &sdr, short_timeout()).await;
    bridge.run_for(SETTLED).await;

    rig.set_online(false);
    bridge.run_for(SETTLED).await;
    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;
    rig.set_online(true);
    wait_until("rig follows SDRconnect", || rig.vfo() == CLICK).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [CLICK]);
    assert_eq!(sdr.vfo(), CLICK);
}

/// Too short an outage to count as the rig being offline.
#[tokio::test]
async fn click_during_brief_dropout_is_not_lost() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.set_online(false);
    bridge.run_for(Duration::from_millis(200)).await;
    sdr.click(CLICK);
    bridge.run_for(Duration::from_millis(300)).await;
    rig.set_online(true);
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [CLICK]);
}

#[tokio::test]
async fn recovery_never_moves_rig_when_following_sdrconnect_is_off() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let cfg = Config {
        follow_sdrconnect_vfo: false,
        ..short_timeout()
    };
    let bridge = RunningBridge::start_with(&rig, &sdr, cfg).await;
    bridge.run_for(SETTLED).await;

    rig.set_online(false);
    bridge.run_for(SETTLED).await;
    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;
    rig.set_online(true);
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), NO_CALLS);
}

#[tokio::test]
async fn sdrconnect_joins_a_rig_switched_on_after_startup() {
    let rig = FakeRig::start(START, RigOptions::default());
    rig.set_online(false);
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::launch(&rig, &sdr, short_timeout());
    bridge.run_for(SETTLED).await;
    assert_eq!(sdr.vfo_pushes(), NO_CALLS);

    rig.set_online(true);
    wait_until("SDRconnect follows rig", || sdr.vfo() == START).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), NO_CALLS);
}

/// KNOWN LIMITATION, not what we want: the retune ought to move the radio when
/// it comes back. FLRig does not notice that the radio is off, so the bridge
/// cannot either, and the radio's return looks like the operator moving it.
/// Seen with a TS-590SG on 2026-12-27, though there the retune was to 40m.
#[tokio::test]
async fn retune_is_lost_if_flrig_does_not_notice_radio_is_off() {
    const RADIO: i64 = 28_048_980;
    const RETUNE: i64 = 28_200_000;
    let rig = FakeRig::start(RADIO, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start_with(&rig, &sdr, short_timeout()).await;
    bridge.run_for(SETTLED).await;

    rig.switch_off();
    bridge.run_for(SETTLED).await;
    sdr.click(RETUNE);
    bridge.run_for(SETTLED).await;
    assert_eq!(
        rig.set_vfo_calls(),
        [RETUNE],
        "sent, as if the radio were on"
    );
    assert_eq!(rig.vfo(), RADIO, "but it did not reach the radio");
    assert_eq!(sdr.vfo(), RETUNE);

    rig.switch_on();
    wait_until("SDRconnect jumps to the radio", || sdr.vfo() == RADIO).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [RETUNE], "not sent again");
    assert_eq!(rig.vfo(), RADIO);
}
