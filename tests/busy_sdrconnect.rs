//! The bridge must keep working however often SDRconnect sends it messages.
//! `drain` reads until none has arrived for 10 ms, or for 100 ms in all, so
//! gaps both longer and shorter than 10 ms are tested.

mod common;

use common::{FakeRig, FakeSdr, RigOptions, RunningBridge, SETTLED, SdrOptions, wait_until};
use std::time::{Duration, Instant};

const START: i64 = 14_100_000;
const RIG_QSY: i64 = 14_200_000;
const CLICK: i64 = 14_250_000;

/// Well below 10 ms, so that a late message does not make a long enough gap.
const NO_PAUSES: Duration = Duration::from_millis(1);
const WITH_PAUSES: Duration = Duration::from_millis(50);

async fn check_follows_rig(gap: Duration) {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.chatter(gap);
    bridge.run_for(SETTLED).await;
    rig.qsy(RIG_QSY);
    wait_until("SDRconnect follows rig", || sdr.vfo() == RIG_QSY).await;
}

async fn check_follows_click(gap: Duration) {
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.chatter(gap);
    bridge.run_for(SETTLED).await;
    sdr.click(CLICK);
    wait_until("rig follows click", || rig.vfo() == CLICK).await;
}

#[tokio::test]
async fn sdrconnect_follows_rig_despite_messages_with_pauses() {
    check_follows_rig(WITH_PAUSES).await;
}

#[tokio::test]
async fn rig_follows_click_despite_messages_with_pauses() {
    check_follows_click(WITH_PAUSES).await;
}

#[tokio::test]
async fn sdrconnect_follows_rig_despite_messages_without_pauses() {
    check_follows_rig(NO_PAUSES).await;
}

#[tokio::test]
async fn rig_follows_click_despite_messages_without_pauses() {
    check_follows_click(NO_PAUSES).await;
}

/// If the bridge read more slowly than messages arrive, they would queue up
/// and it would learn of a click later and later.
#[tokio::test]
async fn click_is_followed_promptly_after_long_spell_without_pauses() {
    const LONG_SPELL: Duration = Duration::from_secs(8);
    const PROMPTLY: Duration = Duration::from_secs(1);
    let rig = FakeRig::start(START, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.chatter(NO_PAUSES);
    bridge.run_for(LONG_SPELL).await;
    let clicked = Instant::now();
    sdr.click(CLICK);
    wait_until("rig follows click", || rig.vfo() == CLICK).await;

    let took = clicked.elapsed();
    println!("rig followed after {took:?}");
    assert!(took < PROMPTLY, "rig followed only after {took:?}");
}
