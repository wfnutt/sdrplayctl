//! SDRconnect must end up where the rig is, even when it does not follow the
//! first push. Its stream is only restarted when nothing gentler works.

mod common;

use common::{
    BAND_10M_CENTRE, CLAMPED, FakeRig, FakeSdr, ON_10M, ON_40M, RigOptions, RunningBridge, SETTLED,
    SdrOptions, qsy_to_40m_while_band_locked, wait_until,
};
use sdrplayctl::config::Config;

#[tokio::test]
async fn band_lock_is_released_so_sdrconnect_follows_rig() {
    let rig = FakeRig::start(28_348_300, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    wait_until("SDRconnect follows to 40m", || sdr.vfo() == ON_40M).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(sdr.vfo(), ON_40M);
    assert_eq!(sdr.stream_stops(), 1);
    assert!(sdr.is_streaming());
    assert_eq!(rig.set_vfo_calls(), [BAND_10M_CENTRE, ON_10M]);
}

#[tokio::test]
async fn stream_is_not_restarted_when_disabled_in_config() {
    let rig = FakeRig::start(28_348_300, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let cfg = Config {
        restart_stream_if_lo_blocked: false,
        ..Config::default()
    };
    let bridge = RunningBridge::start_with(&rig, &sdr, cfg).await;
    bridge.run_for(SETTLED).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    bridge.run_for(3 * SETTLED).await;

    assert_eq!(sdr.stream_stops(), 0);
    assert_eq!(sdr.vfo(), CLAMPED);
    assert_eq!(rig.vfo(), ON_40M);
}

/// One restart per rig frequency change, never a restart loop.
#[tokio::test]
async fn unsuccessful_restart_is_not_repeated_until_rig_moves_again() {
    let rig = FakeRig::start(28_348_300, RigOptions::default());
    let options = SdrOptions {
        restart_releases_band: false,
        ..Default::default()
    };
    let sdr = FakeSdr::start(options).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    wait_until("first restart", || sdr.stream_stops() == 1).await;
    bridge.run_for(3 * SETTLED).await;
    assert_eq!(sdr.stream_stops(), 1);
    assert!(sdr.is_streaming());

    rig.qsy(3_573_000);
    wait_until("second restart", || sdr.stream_stops() == 2).await;
    bridge.run_for(3 * SETTLED).await;
    assert_eq!(sdr.stream_stops(), 2);
    assert_eq!(rig.set_vfo_calls(), [BAND_10M_CENTRE, ON_10M]);
}

/// The user has moved SDRconnect's LO, so the bridge wrongly believes it is
/// still near 40m. Resending the LO is enough.
#[tokio::test]
async fn lo_moved_by_user_is_corrected_without_restart() {
    let rig = FakeRig::start(7_100_000, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.drag_to(28_600_000, ON_10M);
    wait_until("rig follows drag", || rig.vfo() == ON_10M).await;
    bridge.run_for(SETTLED).await;
    rig.qsy(ON_40M);
    wait_until("SDRconnect follows to 40m", || sdr.vfo() == ON_40M).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(sdr.stream_stops(), 0);
    assert_eq!(rig.set_vfo_calls(), [ON_10M]);
}

/// A click just after a QSY loses to the rig, and SDRconnect is put back.
#[tokio::test]
async fn click_while_settling_is_undone_without_restart() {
    const QSY: i64 = 14_200_000;
    let rig = FakeRig::start(14_100_000, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    rig.qsy(QSY);
    wait_until("QSY pushed", || sdr.vfo_pushes().contains(&QSY)).await;
    sdr.click(14_250_000);
    bridge.run_for(2 * SETTLED).await;

    assert_eq!(sdr.vfo(), QSY);
    assert_eq!(sdr.stream_stops(), 0);
    assert_eq!(rig.set_vfo_calls(), Vec::<i64>::new());
}

/// The rig was on CW all along, so its mode never changes; but SDRconnect's
/// has, and must be put right when it follows the rig to another band.
#[tokio::test]
async fn sdrconnect_gets_rig_mode_when_it_follows_to_another_band() {
    let options = RigOptions {
        mode: "CW".to_string(),
        ..Default::default()
    };
    let rig = FakeRig::start(28_348_300, options);
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;
    assert_eq!(sdr.demodulator(), "CW");

    qsy_to_40m_while_band_locked(&rig, &sdr).await;
    wait_until("SDRconnect follows to 40m", || sdr.vfo() == ON_40M).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(sdr.demodulator(), "CW");
}

/// Tuning the rig a little must not undo a mode chosen in SDRconnect.
#[tokio::test]
async fn small_rig_move_keeps_mode_chosen_in_sdrconnect() {
    const NEARBY: i64 = 14_101_000;
    let rig = FakeRig::start(14_100_000, RigOptions::default());
    let sdr = FakeSdr::start(SdrOptions::default()).await;
    let bridge = RunningBridge::start(&rig, &sdr).await;
    bridge.run_for(SETTLED).await;

    sdr.choose_mode("AM");
    rig.qsy(NEARBY);
    wait_until("SDRconnect follows", || sdr.vfo() == NEARBY).await;
    bridge.run_for(SETTLED).await;

    assert_eq!(sdr.demodulator(), "AM");
}
