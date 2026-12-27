//! FLRig may report a made-up frequency when no rig is connected, may stop
//! answering, and may refuse a command. None of these may mislead or stop the
//! bridge.

mod common;

use common::{
    FakeRig, FakeSdr, MADE_UP_VFO, RigOptions, RunningBridge, SETTLED, SdrOptions, wait_until,
};
use sdrplayctl::config::Config;
use sdrplayctl::flrig::FlrigClient;
use std::time::{Duration, Instant};

const START: i64 = 14_100_000;
const CLICK: i64 = 14_250_000;

/// The rig connects between FLRig giving a frequency and being asked whether
/// a rig is connected.
#[tokio::test]
async fn made_up_frequency_is_ignored_as_rig_connects() {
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
    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;
    rig.power_on_after_next_get_vfo();
    // A bridge that asks for the frequency only once connected never springs
    // the trap, so connect the rig regardless after a few probes.
    bridge.run_for(SETTLED).await;
    rig.set_powered(true);
    bridge.run_for(SETTLED).await;

    assert!(
        !sdr.vfo_pushes().contains(&MADE_UP_VFO),
        "{:?}",
        sdr.vfo_pushes()
    );
    assert_eq!(rig.set_vfo_calls(), [CLICK], "the click must not be lost");
}

#[tokio::test]
async fn made_up_frequency_is_ignored_as_rig_disconnects() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.power_off_before_next_get_vfo();
    bridge.run_for(SETTLED).await;

    assert_eq!(sdr.vfo_pushes(), [START]);
}

#[tokio::test]
async fn hung_flrig_is_given_up_on_after_two_seconds() {
    let rig = FakeRig::start(START, RigOptions::default());
    let client =
        FlrigClient::new(&rig.addr.ip().to_string(), rig.addr.port()).expect("valid address");
    assert_eq!(client.get_vfo().await.expect("FLRig answers"), START);

    rig.set_hung(true);
    let began = Instant::now();
    let result = tokio::time::timeout(Duration::from_secs(4), client.get_vfo()).await;
    rig.set_hung(false);

    assert!(result.expect("still waiting after 4 s").is_err());
    assert!(
        began.elapsed() >= Duration::from_millis(1900),
        "gave up too early"
    );
}

#[tokio::test]
async fn failed_set_vfo_is_retried_and_does_not_stop_bridge() {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.fail_next_set_vfo();
    sdr.click(CLICK);
    wait_until("rig follows click", || rig.vfo() == CLICK).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [CLICK]);
}

#[tokio::test]
async fn set_vfo_failing_during_recovery_does_not_lose_the_click() {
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
    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;
    rig.fail_next_set_vfo();
    rig.set_powered(true);
    wait_until("rig follows click", || rig.vfo() == CLICK).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [CLICK]);
    assert_eq!(sdr.vfo(), CLICK);
}
