//! When SDRconnect goes away, the bridge must stop with an error, so that
//! systemd (Restart=on-failure) starts it again and it reconnects. It must not
//! matter whether the bridge has anything to send at the time.

mod common;

use common::{Disconnect, FakeRig, FakeSdr, RigOptions, RunningBridge, SETTLED, SdrOptions};
use sdrplayctl::config::Config;
use std::time::Duration;

const START: i64 = 14_100_000;
const RIG_QSY: i64 = 14_200_000;

/// 200 times the poll interval these tests use.
const LIMIT: Duration = Duration::from_secs(2);

async fn assert_stops_with_error(bridge: &mut RunningBridge, situation: &str) {
    let result = bridge.result_within(LIMIT).await;
    let Some(result) = result else {
        panic!("{situation}: bridge still running {LIMIT:?} after SDRconnect went away");
    };
    assert!(
        result.is_err(),
        "{situation}: bridge must report an error, or systemd will not restart it"
    );
}

/// The rig is on and nothing is changing, so the bridge has nothing to send.
async fn check_idle(how: Disconnect) {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let mut bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.disconnect(how);
    assert_stops_with_error(&mut bridge, "idle").await;
}

/// The bridge sends SDRconnect nothing until it has heard from the rig.
async fn check_rig_never_seen(how: Disconnect) {
    let rig = FakeRig::start(START, RigOptions::default());
    rig.set_online(false);
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let mut bridge = RunningBridge::launch(&rig, &sdr, Config::default());
    bridge.run_for(SETTLED).await;

    sdr.disconnect(how);
    assert_stops_with_error(&mut bridge, "rig never seen").await;
}

/// The bridge has given up on the rig and is waiting for it to come back.
async fn check_rig_offline(how: Disconnect) {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let cfg = Config {
        rig_timeout_ms: 200,
        ..Config::default()
    };
    let mut bridge = RunningBridge::start_with(&rig, &sdr, cfg).await;
    bridge.run_for(SETTLED).await;
    rig.set_online(false);
    bridge.run_for(SETTLED).await;

    sdr.disconnect(how);
    assert_stops_with_error(&mut bridge, "rig offline").await;
}

/// The rig moves, so the bridge does have something to send.
async fn check_rig_moves(how: Disconnect) {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let mut bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.disconnect(how);
    rig.qsy(RIG_QSY);
    assert_stops_with_error(&mut bridge, "rig moves").await;
}

#[tokio::test]
async fn idle_bridge_stops_when_sdrconnect_closes() {
    check_idle(Disconnect::Close).await;
}

#[tokio::test]
async fn idle_bridge_stops_when_connection_drops() {
    check_idle(Disconnect::Drop).await;
}

#[tokio::test]
async fn bridge_that_never_saw_rig_stops_when_sdrconnect_closes() {
    check_rig_never_seen(Disconnect::Close).await;
}

#[tokio::test]
async fn bridge_that_never_saw_rig_stops_when_connection_drops() {
    check_rig_never_seen(Disconnect::Drop).await;
}

#[tokio::test]
async fn bridge_with_rig_offline_stops_when_sdrconnect_closes() {
    check_rig_offline(Disconnect::Close).await;
}

#[tokio::test]
async fn bridge_with_rig_offline_stops_when_connection_drops() {
    check_rig_offline(Disconnect::Drop).await;
}

#[tokio::test]
async fn bridge_stops_when_rig_moves_after_sdrconnect_closes() {
    check_rig_moves(Disconnect::Close).await;
}

#[tokio::test]
async fn bridge_stops_when_rig_moves_after_connection_drops() {
    check_rig_moves(Disconnect::Drop).await;
}
