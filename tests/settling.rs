//! After the bridge pushes a frequency to SDRconnect, nothing SDRconnect says
//! may move the rig until it has settled. Once settled, a genuine retune in
//! SDRconnect must still move the rig.

mod common;

use common::{FakeRig, FakeSdr, RigOptions, RunningBridge, SdrOptions, wait_until};
use std::time::Duration;

/// Comfortably longer than the agreed 500 ms settling time.
const SETTLED: Duration = Duration::from_millis(1200);

// Frequencies from the journal of 2026-12-25.
const BAND_10M_CENTRE: i64 = 28_850_000;
const BAND_10M_HALF_WIDTH: i64 = 850_000;
const ON_10M: i64 = 28_407_100;
const ON_40M: i64 = 7_018_800;
const CLAMPED: i64 = 27_914_999;

/// Band button pressed, tuned within 10m in SDRconnect, then a logger moves
/// the rig to 40m. Returns once SDRconnect has clamped the bridge's push.
async fn qsy_to_40m_while_band_locked(rig: &FakeRig, sdr: &FakeSdr) {
    sdr.press_band_button(BAND_10M_CENTRE, BAND_10M_HALF_WIDTH);
    wait_until("rig follows band button", || rig.vfo() == BAND_10M_CENTRE).await;
    sdr.click(ON_10M);
    wait_until("rig follows click", || rig.vfo() == ON_10M).await;
    rig.qsy(ON_40M);
    wait_until("SDRconnect clamps the push", || sdr.announced().contains(&CLAMPED)).await;
}

#[tokio::test]
async fn clamped_reply_does_not_move_rig() {
    let rig = FakeRig::start(28_348_300, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [BAND_10M_CENTRE, ON_10M]);
    assert_eq!(rig.vfo(), ON_40M);
}

#[tokio::test]
async fn late_clamped_reply_does_not_move_rig() {
    let rig = FakeRig::start(28_348_300, RigOptions::default());
    let options = SdrOptions { reply_delay: Duration::from_millis(300), ..Default::default() };
    let sdr = FakeSdr::start(options).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [BAND_10M_CENTRE, ON_10M]);
}

/// FLRig blocks for longer than the settling time just after the push, so the
/// reply is read late although it arrived promptly. A timer alone fails this.
#[tokio::test]
async fn reply_buffered_during_flrig_stall_does_not_move_rig() {
    let stall = Duration::from_millis(700);
    let rig = FakeRig::start(28_348_300, RigOptions { get_mode_stall: stall, ..Default::default() });
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED + 2 * stall).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    bridge.run_for(SETTLED + 2 * stall).await;

    assert_eq!(rig.set_vfo_calls(), [BAND_10M_CENTRE, ON_10M]);
}

/// If SDRconnect never says where it settled, the bridge must not guess: the
/// rig stays put, even for what looks like a click.
#[tokio::test]
async fn without_an_answer_sdrconnect_never_moves_rig() {
    const START: i64 = 14_100_000;
    let rig = FakeRig::start(START, RigOptions::default());
    let options = SdrOptions { answers_vfo_query: false, ..Default::default() };
    let sdr = FakeSdr::start(options).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.click(14_200_000);
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
    assert_eq!(rig.vfo(), START);
}

/// The reply to the first QSY arrives after the second has been made.
#[tokio::test]
async fn reply_to_first_of_two_quick_qsys_does_not_move_rig() {
    const FIRST: i64 = 21_200_000;
    let rig = FakeRig::start(14_100_000, RigOptions::default());
    let options = SdrOptions { reply_delay: Duration::from_millis(200), ..Default::default() };
    let sdr = FakeSdr::start(options).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.qsy(FIRST);
    wait_until("first QSY pushed", || sdr.vfo_pushes().contains(&FIRST)).await;
    rig.qsy(ON_40M);
    wait_until("second QSY pushed", || sdr.vfo_pushes().contains(&ON_40M)).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
    assert_eq!(rig.vfo(), ON_40M);
}

/// Agreed trade-off: a click this soon after a rig change is ignored.
#[tokio::test]
async fn click_while_settling_does_not_move_rig() {
    const QSY: i64 = 14_200_000;
    let rig = FakeRig::start(14_100_000, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.qsy(QSY);
    wait_until("QSY pushed", || sdr.vfo_pushes().contains(&QSY)).await;
    sdr.click(14_250_000);
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
    assert_eq!(rig.vfo(), QSY);
}

/// Guards against over-correcting: SDRconnect must still be able to tune the rig.
#[tokio::test]
async fn click_after_settling_moves_rig_once() {
    const QSY: i64 = 14_200_000;
    const CLICK: i64 = 14_250_000;
    let rig = FakeRig::start(14_100_000, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    rig.qsy(QSY);
    wait_until("QSY pushed", || sdr.vfo_pushes().contains(&QSY)).await;
    bridge.run_for(SETTLED).await;

    sdr.click(CLICK);
    bridge.run_for(SETTLED).await;

    assert_eq!(rig.set_vfo_calls(), [CLICK]);
    assert_eq!(rig.vfo(), CLICK);
}

/// The mirror image. ASSUMES FLRig can briefly report the old frequency after
/// set_vfo; that must not be taken for a QSY and pushed back to SDRconnect.
#[tokio::test]
async fn stale_flrig_reading_after_click_is_not_pushed_to_sdrconnect() {
    const START: i64 = 14_100_000;
    const CLICK: i64 = 14_250_000;
    let lag = Duration::from_millis(200);
    let rig = FakeRig::start(START, RigOptions { read_lag: lag, ..Default::default() });
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;
    assert_eq!(sdr.vfo_pushes(), [START]);

    sdr.click(CLICK);
    wait_until("rig follows click", || rig.vfo() == CLICK).await;
    bridge.run_for(SETTLED).await;

    let after_click = &sdr.vfo_pushes()[1..];
    assert!(!after_click.contains(&START), "old rig frequency pushed back: {after_click:?}");
    assert_eq!(rig.set_vfo_calls(), [CLICK]);
}
