//! Exercises the real bridge::run loop against two local fake servers: a
//! synchronous HTTP server standing in for FLRig's XML-RPC endpoint, and a
//! WebSocket server standing in for SDRconnect. No mocking/trait indirection
//! -- this runs the actual production clients over real loopback sockets.

use futures_util::{SinkExt, StreamExt};
use sdrplayctl::bridge::{self, Iterations, StateTag};
use sdrplayctl::config::{Config, RecoveryAuthority};
use sdrplayctl::flrig::FlrigClient;
use sdrplayctl::sdrconnect::SdrConnectClient;
use serde_json::{Value as JsonValue, json};
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

const SPAN: f64 = 2_000_000.0;

/// Starts a fake FLRig XML-RPC server on a loopback ephemeral port. Returns
/// each scripted request through the sample rate `sample_rate`. `vfo_script`
/// and `mode_script` are consumed in order, one entry per call; once
/// exhausted, the last entry repeats.
fn spawn_fake_flrig(vfo_script: Vec<i64>, mode_script: Vec<&'static str>) -> std::net::SocketAddr {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig server");
    let addr = server
        .server_addr()
        .to_ip()
        .expect("fake FLRig server has an IP address");

    std::thread::spawn(move || {
        let vfo_idx = AtomicUsize::new(0);
        let mode_idx = AtomicUsize::new(0);
        for mut request in server.incoming_requests() {
            let mut body = String::new();
            request
                .as_reader()
                .read_to_string(&mut body)
                .expect("read FLRig request body");

            let inner = if body.contains("rig.get_xcvr") {
                "<value><string>FAKE-RIG</string></value>".to_string()
            } else if body.contains("rig.get_vfo") {
                let i = vfo_idx
                    .fetch_add(1, Ordering::SeqCst)
                    .min(vfo_script.len() - 1);
                format!("<value><string>{}</string></value>", vfo_script[i])
            } else if body.contains("rig.get_mode") {
                let i = mode_idx
                    .fetch_add(1, Ordering::SeqCst)
                    .min(mode_script.len() - 1);
                format!("<value><string>{}</string></value>", mode_script[i])
            } else {
                panic!("unexpected FLRig XML-RPC call: {body}");
            };

            let response_xml = format!(
                "<?xml version=\"1.0\"?><methodResponse><params><param>{inner}</param></params></methodResponse>"
            );
            let header: tiny_http::Header = "Content-Type: text/xml".parse().unwrap();
            let response = tiny_http::Response::from_string(response_xml).with_header(header);
            request.respond(response).expect("respond to FLRig request");
        }
    });

    addr
}

/// Starts a fake SDRconnect WebSocket server on a loopback ephemeral port.
/// Answers `get_property(device_sample_rate)` with `SPAN` and records every
/// other message it receives into the returned Vec (behind a Mutex, since
/// the server runs on its own spawned task). The returned sender lets a test
/// push arbitrary unsolicited messages (e.g. a `property_changed` retune) to
/// the connected client at a chosen time, simulating a user interacting with
/// SDRconnect's UI.
async fn spawn_fake_sdrconnect() -> (
    std::net::SocketAddr,
    Arc<Mutex<Vec<JsonValue>>>,
    mpsc::UnboundedSender<JsonValue>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake SDRconnect server");
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let received_task = Arc::clone(&received);
    let (push_tx, mut push_rx) = mpsc::unbounded_channel::<JsonValue>();

    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept SDRconnect client");
        let mut ws = tokio_tungstenite::accept_async(tcp)
            .await
            .expect("complete SDRconnect handshake");
        let mut vfo = JsonValue::from("0");

        loop {
            tokio::select! {
                incoming = ws.next() => {
                    let Some(Ok(msg)) = incoming else { break };
                    if !msg.is_text() {
                        continue;
                    }
                    let data: JsonValue = serde_json::from_str(msg.to_text().unwrap()).unwrap();
                    if data["event_type"] == "get_property" {
                        let value = match data["property"].as_str() {
                            Some("device_sample_rate") => JsonValue::from(SPAN.to_string()),
                            Some("device_vfo_frequency") => vfo.clone(),
                            other => panic!("unexpected get_property: {other:?}"),
                        };
                        let response = json!({
                            "event_type": "get_property_response",
                            "property": data["property"],
                            "device": data.get("device").cloned().unwrap_or(JsonValue::Null),
                            "value": value,
                        });
                        ws.send(Message::text(response.to_string())).await.unwrap();
                        continue;
                    }
                    if data["property"] == "device_vfo_frequency" {
                        vfo = data["value"].clone();
                    }
                    received_task.lock().unwrap().push(data);
                }
                Some(push) = push_rx.recv() => {
                    if push["property"] == "device_vfo_frequency" {
                        vfo = push["value"].clone();
                    }
                    ws.send(Message::text(push.to_string())).await.unwrap();
                }
            }
        }
    });

    (addr, received, push_tx)
}

/// Starts a fake FLRig XML-RPC server whose liveness is controlled at runtime
/// via an `Arc<AtomicBool>`. When `is_online` is `false` the server responds
/// with HTTP 500, causing `FlrigClient` methods to return `Err`. When `true`
/// it behaves like `spawn_fake_flrig_stateful`: `get_vfo` returns the current
/// VFO, `set_vfo` updates it and records the call. The test holds the
/// `Arc<AtomicBool>` and flips it to simulate rig power-on/off.
fn spawn_fake_flrig_controllable(
    initial_vfo_hz: i64,
    is_online: Arc<AtomicBool>,
    rig_connected: Arc<AtomicBool>,
) -> (std::net::SocketAddr, Arc<Mutex<Vec<i64>>>) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig server");
    let addr = server
        .server_addr()
        .to_ip()
        .expect("fake FLRig server has an IP address");
    let set_vfo_calls = Arc::new(Mutex::new(Vec::new()));
    let set_vfo_calls_task = Arc::clone(&set_vfo_calls);

    std::thread::spawn(move || {
        let current_vfo = AtomicI64::new(initial_vfo_hz);
        for mut request in server.incoming_requests() {
            if !is_online.load(Ordering::SeqCst) {
                request
                    .respond(tiny_http::Response::empty(500))
                    .expect("respond with HTTP 500");
                continue;
            }

            let mut body = String::new();
            request
                .as_reader()
                .read_to_string(&mut body)
                .expect("read FLRig request body");

            let inner = if body.contains("rig.get_xcvr") {
                if rig_connected.load(Ordering::SeqCst) {
                    "<value><string>FAKE-RIG</string></value>".to_string()
                } else {
                    "<value><string></string></value>".to_string()
                }
            } else if body.contains("rig.get_vfo") {
                format!(
                    "<value><string>{}</string></value>",
                    current_vfo.load(Ordering::SeqCst)
                )
            } else if body.contains("rig.get_mode") {
                "<value><string>USB</string></value>".to_string()
            } else if body.contains("rig.set_vfo") {
                let freq: f64 = body
                    .split("<double>")
                    .nth(1)
                    .and_then(|s| s.split("</double>").next())
                    .expect("rig.set_vfo missing <double> argument")
                    .parse()
                    .expect("rig.set_vfo argument not a valid double");
                current_vfo.store(freq as i64, Ordering::SeqCst);
                set_vfo_calls_task.lock().unwrap().push(freq as i64);
                format!("<value><double>{freq}</double></value>")
            } else {
                panic!("unexpected FLRig XML-RPC call: {body}");
            };

            let response_xml = format!(
                "<?xml version=\"1.0\"?><methodResponse><params><param>{inner}</param></params></methodResponse>"
            );
            let header: tiny_http::Header = "Content-Type: text/xml".parse().unwrap();
            let response = tiny_http::Response::from_string(response_xml).with_header(header);
            request.respond(response).expect("respond to FLRig request");
        }
    });

    (addr, set_vfo_calls)
}

#[tokio::test]
async fn bridge_follows_frequency_and_mode_changes() {
    // iter1: first frequency seen -> initial recenter + vfo push; mode USB is mapped.
    // iter2: frequency unchanged, mode changes to an unmapped rig mode -> no messages.
    // iter3: frequency jumps past the recenter threshold -> recenter + vfo push again;
    //        mode unchanged -> no mode message.
    let vfo_script = vec![14_070_000, 14_070_000, 17_000_000];
    let mode_script = vec!["USB", "DSB", "DSB"];

    let flrig_addr = spawn_fake_flrig(vfo_script, mode_script);
    let (sdr_addr, received, _push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: true,
        recenter_lo: true,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 5000,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect server");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(3), None)
        .await
        .expect("bridge::run should complete cleanly");

    // Give the server task a moment to finish processing the last messages.
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let messages = received.lock().unwrap().clone();
    let expected = vec![
        json!({"event_type": "set_property", "property": "device_center_frequency", "device": "primary", "value": "13570000"}),
        json!({"event_type": "set_property", "property": "device_vfo_frequency", "device": "primary", "value": "14070000"}),
        json!({"event_type": "set_property", "property": "demodulator", "device": "primary", "value": "USB"}),
        json!({"event_type": "set_property", "property": "device_center_frequency", "device": "primary", "value": "16500000"}),
        json!({"event_type": "set_property", "property": "device_vfo_frequency", "device": "primary", "value": "17000000"}),
    ];

    assert_eq!(messages, expected);
}

/// Starts a fake FLRig XML-RPC server that behaves like a real rig: it holds
/// a `current_vfo` value, seeded to `initial_vfo_hz`, that `rig.get_vfo`
/// reports and `rig.set_vfo` updates. Every `rig.set_vfo` call's argument is
/// also recorded into the returned Vec, so a test can assert on what the
/// bridge told the rig to do. `mode` is a fixed `rig.get_mode` response.
fn spawn_fake_flrig_stateful(
    initial_vfo_hz: i64,
    mode: &'static str,
) -> (std::net::SocketAddr, Arc<Mutex<Vec<i64>>>) {
    let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig server");
    let addr = server
        .server_addr()
        .to_ip()
        .expect("fake FLRig server has an IP address");
    let set_vfo_calls = Arc::new(Mutex::new(Vec::new()));
    let set_vfo_calls_task = Arc::clone(&set_vfo_calls);

    std::thread::spawn(move || {
        let current_vfo = AtomicI64::new(initial_vfo_hz);
        for mut request in server.incoming_requests() {
            let mut body = String::new();
            request
                .as_reader()
                .read_to_string(&mut body)
                .expect("read FLRig request body");

            let inner = if body.contains("rig.get_xcvr") {
                "<value><string>FAKE-RIG</string></value>".to_string()
            } else if body.contains("rig.get_vfo") {
                format!(
                    "<value><string>{}</string></value>",
                    current_vfo.load(Ordering::SeqCst)
                )
            } else if body.contains("rig.get_mode") {
                format!("<value><string>{mode}</string></value>")
            } else if body.contains("rig.set_vfo") {
                let freq: f64 = body
                    .split("<double>")
                    .nth(1)
                    .and_then(|s| s.split("</double>").next())
                    .expect("rig.set_vfo call missing a <double> argument")
                    .parse()
                    .expect("rig.set_vfo argument was not a valid double");
                current_vfo.store(freq as i64, Ordering::SeqCst);
                set_vfo_calls_task.lock().unwrap().push(freq as i64);
                format!("<value><double>{freq}</double></value>")
            } else {
                panic!("unexpected FLRig XML-RPC call: {body}");
            };

            let response_xml = format!(
                "<?xml version=\"1.0\"?><methodResponse><params><param>{inner}</param></params></methodResponse>"
            );
            let header: tiny_http::Header = "Content-Type: text/xml".parse().unwrap();
            let response = tiny_http::Response::from_string(response_xml).with_header(header);
            request.respond(response).expect("respond to FLRig request");
        }
    });

    (addr, set_vfo_calls)
}

#[tokio::test]
async fn bridge_forwards_sdrconnect_retune_to_flrig() {
    // The rig starts at 7.1 MHz. Once the bridge's initial poll has pushed
    // that into SDRconnect, we simulate two unsolicited pushes from
    // SDRconnect: an echo of that same frequency (as SDRconnect would send
    // back after applying our own set_property -- must NOT be forwarded to
    // FLRig, or every FLRig-driven change would ping-pong forever) and then
    // a genuinely different frequency, as if the user clicked the waterfall
    // (must be forwarded to FLRig via rig.set_vfo, exactly once).
    const INITIAL_HZ: i64 = 7_100_000;
    const RETUNED_HZ: i64 = 10_136_000;

    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_stateful(INITIAL_HZ, "USB");
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: true,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 5000,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect server");

    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": INITIAL_HZ.to_string(),
            }))
            .unwrap();

        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": RETUNED_HZ.to_string(),
            }))
            .unwrap();
    });

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(200), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    assert_eq!(
        *set_vfo_calls.lock().unwrap(),
        vec![RETUNED_HZ],
        "the echoed frequency must not be forwarded, only the genuine retune"
    );

    let vfo_pushes_to_sdr = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .count();
    assert_eq!(
        vfo_pushes_to_sdr, 1,
        "only the initial FLRig-driven push should reach SDRconnect; the \
         SDRconnect-driven retune must not bounce back as a set_property"
    );
}

// ---------------------------------------------------------------------------
// FSM: Initialising state
// ---------------------------------------------------------------------------

/// Pre-condition: the bridge must not push anything to SDRConnect until it has
/// received at least one successful VFO reading from FLRig.
/// Post-condition: on the first successful FLRig response the bridge immediately
/// pushes the baseline VFO to SDRConnect.
#[tokio::test]
async fn initialising_does_not_push_until_flrig_responds() {
    const RIG_HZ: i64 = 14_200_000;

    let is_online = Arc::new(AtomicBool::new(false));
    let (flrig_addr, _set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, _push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: false,
        rig_timeout_ms: 5000,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        // Stay offline for 50 ms, then come online.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        is_online_task.store(true, Ordering::SeqCst);
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    // Run long enough for the online transition to occur and one RigPrimary
    // cycle to complete.
    bridge::run(&cfg, &flrig, sdr, Iterations::Count(200), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    let messages = received.lock().unwrap().clone();

    // Post-condition: at least one VFO push reached SDRConnect (baseline set).
    let vfo_pushes: Vec<_> = messages
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .collect();
    assert!(
        !vfo_pushes.is_empty(),
        "expected at least one VFO push to SDRConnect after FLRig came online"
    );

    // All VFO pushes must carry the rig's actual frequency, not a default/zero.
    for push in &vfo_pushes {
        assert_eq!(
            push.get("value").and_then(JsonValue::as_str),
            Some(RIG_HZ.to_string().as_str()),
            "VFO push must carry the rig's actual frequency"
        );
    }
}

// ---------------------------------------------------------------------------
// FSM: pre-condition — single failure must not trigger SdrPrimary
// ---------------------------------------------------------------------------

/// A single transient FLRig failure within rig_timeout_ms must not trigger the
/// RigPrimary → SdrPrimary transition.  SDRConnect retuning must still flow
/// through to FLRig after the rig recovers, confirming the bridge stayed in
/// RigPrimary throughout.
#[tokio::test]
async fn single_flrig_failure_does_not_trigger_sdrprimary() {
    const RIG_HZ: i64 = 14_200_000;
    const RETUNED_HZ: i64 = 7_100_000;

    let is_online = Arc::new(AtomicBool::new(true));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, _received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        // Timeout long enough that one brief offline window cannot span it.
        rig_timeout_ms: 10_000,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        // Go offline briefly (10 ms), then come back.
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        is_online_task.store(false, Ordering::SeqCst);
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        is_online_task.store(true, Ordering::SeqCst);

        // After recovery, push a SDRConnect retune.
        tokio::time::sleep(std::time::Duration::from_millis(1000)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": RETUNED_HZ.to_string(),
            }))
            .unwrap();
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(400), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: the SDRConnect retune reached FLRig — the bridge stayed
    // in RigPrimary and kept following SDRConnect retuning.
    assert!(
        set_vfo_calls.lock().unwrap().contains(&RETUNED_HZ),
        "SDRConnect retune must reach FLRig; bridge must have stayed in RigPrimary"
    );
}

// ---------------------------------------------------------------------------
// FSM: SdrPrimary — no rubber-banding when rig offline from boot
// ---------------------------------------------------------------------------

/// When FLRig is offline from startup, SDRConnect must be free to tune without
/// the bridge pushing any stale rig frequency back to it (rubber-banding).
#[tokio::test]
async fn rig_offline_at_startup_no_rubber_banding() {
    let is_online = Arc::new(AtomicBool::new(false));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        14_200_000,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    tokio::spawn(async move {
        // Wait for the bridge to enter SdrPrimary, then push two SDRConnect
        // VFO changes simulating tuning across a band boundary.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": "21_100_000",
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": "28_500_000",
            }))
            .unwrap();
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(400), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: no set_vfo calls to FLRig (rig was offline the whole time).
    assert!(
        set_vfo_calls.lock().unwrap().is_empty(),
        "bridge must not call set_vfo on an offline rig"
    );

    // Invariant: bridge must not push any device_vfo_frequency to SDRConnect
    // (no rubber-banding from a stale rig value).
    let vfo_pushes = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .count();
    assert_eq!(
        vfo_pushes, 0,
        "bridge must not push any VFO to SDRConnect while rig is offline"
    );
}

// ---------------------------------------------------------------------------
// FSM: SdrPrimary — transition mid-session stops rubber-banding
// ---------------------------------------------------------------------------

/// When the rig powers off during a live session the bridge must stop pushing
/// FLRig's last-known frequency to SDRConnect, and must not forward SDRConnect
/// retuning to the offline rig.
#[tokio::test]
async fn rig_powers_off_mid_session_no_rubber_banding() {
    const RIG_HZ: i64 = 14_200_000;
    const SDR_HZ: i64 = 21_100_000;

    let is_online = Arc::new(AtomicBool::new(true));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let (state_tx, mut state_rx) = mpsc::unbounded_channel::<StateTag>();

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        // Wait for the bridge to reach RigPrimary, confirming the initial
        // FLRig poll succeeded and the baseline was pushed to SDRConnect.
        while let Some(tag) = state_rx.recv().await {
            if tag == StateTag::RigPrimary {
                break;
            }
        }
        is_online_task.store(false, Ordering::SeqCst);

        // After transition to SdrPrimary, push an SDRConnect retune.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": SDR_HZ.to_string(),
            }))
            .unwrap();
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(400), Some(state_tx))
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: the rig's initial frequency reached SDRConnect (RigPrimary worked).
    let vfo_pushes_to_sdr: Vec<_> = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .cloned()
        .collect();
    assert!(
        vfo_pushes_to_sdr
            .iter()
            .any(|m| m.get("value").and_then(JsonValue::as_str) == Some(&RIG_HZ.to_string())),
        "initial rig frequency must have been pushed to SDRConnect before rig went offline"
    );

    // Post-condition: SDRConnect retune was NOT forwarded to the offline rig.
    assert!(
        !set_vfo_calls.lock().unwrap().contains(&SDR_HZ),
        "SDRConnect retune must not be forwarded to an offline rig"
    );

    // Invariant: no VFO pushes to SDRConnect after the rig went offline
    // (no rubber-banding from stale rig value).
    let vfo_pushes_after_offline = vfo_pushes_to_sdr
        .iter()
        .filter(|m| m.get("value").and_then(JsonValue::as_str) != Some(&RIG_HZ.to_string()))
        .count();
    assert_eq!(
        vfo_pushes_after_offline, 0,
        "bridge must not push any VFO to SDRConnect after rig goes offline"
    );
}

// ---------------------------------------------------------------------------
// FSM: recovery — SDRConnect authority
// ---------------------------------------------------------------------------

/// When the rig comes back online and recovery_authority = "sdrconnect",
/// SDRConnect's last frequency must be pushed into FLRig (SDRConnect wins),
/// and SDRConnect must NOT receive a push of the rig's stale frequency.
#[tokio::test]
async fn recovery_sdrconnect_authority_pushes_sdr_freq_into_rig() {
    const RIG_HZ: i64 = 14_200_000;
    const SDR_HZ: i64 = 21_100_000;

    let is_online = Arc::new(AtomicBool::new(false));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        // Send SDRConnect retune while rig is offline, then bring rig online.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": SDR_HZ.to_string(),
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        is_online_task.store(true, Ordering::SeqCst);
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(600), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: SDRConnect's frequency was pushed into FLRig on recovery.
    assert!(
        set_vfo_calls.lock().unwrap().contains(&SDR_HZ),
        "SDRConnect freq must be pushed into FLRig on recovery (sdrconnect authority)"
    );

    // Post-condition: FLRig's stale frequency was NOT pushed to SDRConnect.
    let rig_hz_pushed_to_sdr = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| {
            m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency")
                && m.get("value").and_then(JsonValue::as_str) == Some(&RIG_HZ.to_string())
        })
        .count();
    assert_eq!(
        rig_hz_pushed_to_sdr, 0,
        "rig's stale frequency must not be pushed to SDRConnect when sdrconnect authority wins"
    );
}

// ---------------------------------------------------------------------------
// FSM: recovery — rig authority
// ---------------------------------------------------------------------------

/// When the rig comes back online and recovery_authority = "rig", FLRig's
/// frequency must be pushed into SDRConnect (rig wins), and FLRig must NOT
/// receive a set_vfo for SDRConnect's offline frequency.
#[tokio::test]
async fn recovery_rig_authority_pushes_rig_freq_into_sdrconnect() {
    const RIG_HZ: i64 = 14_200_000;
    const SDR_HZ: i64 = 21_100_000;

    let is_online = Arc::new(AtomicBool::new(false));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Rig,
        ..Config::default()
    };

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": SDR_HZ.to_string(),
            }))
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        is_online_task.store(true, Ordering::SeqCst);
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(600), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: rig's frequency was pushed to SDRConnect on recovery.
    let rig_hz_pushed_to_sdr = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| {
            m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency")
                && m.get("value").and_then(JsonValue::as_str) == Some(&RIG_HZ.to_string())
        })
        .count();
    assert!(
        rig_hz_pushed_to_sdr > 0,
        "rig freq must be pushed to SDRConnect on recovery (rig authority)"
    );

    // Post-condition: SDRConnect's offline frequency was NOT pushed into FLRig.
    assert!(
        !set_vfo_calls.lock().unwrap().contains(&SDR_HZ),
        "SDRConnect offline freq must not be pushed into FLRig when rig authority wins"
    );
}

// ---------------------------------------------------------------------------
// Invariant: drain() runs every cycle regardless of FLRig state
// ---------------------------------------------------------------------------

/// Invariant: sdr.drain() is called on every poll cycle regardless of FLRig
/// liveness, so the WebSocket buffer never grows unbounded and sync.sdr always
/// reflects the most recent SDRConnect frequency.
///
/// Verified by: sending three successive SDRConnect VFO changes while FLRig
/// is offline, then bringing FLRig online with sdrconnect recovery authority.
/// The recovery set_vfo call must carry the LAST of the three values, proving
/// that all three were drained and sync.sdr stayed current.
#[tokio::test]
async fn invariant_drain_always_runs_regardless_of_flrig_state() {
    const RIG_HZ: i64 = 14_200_000;
    const SDR_HZ_1: i64 = 7_100_000;
    const SDR_HZ_2: i64 = 14_225_000;
    const SDR_HZ_3: i64 = 21_100_000; // last — this is what recovery must use

    let is_online = Arc::new(AtomicBool::new(false));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        RIG_HZ,
        Arc::clone(&is_online),
        Arc::new(AtomicBool::new(true)),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    let is_online_task = Arc::clone(&is_online);
    tokio::spawn(async move {
        // Send three successive VFO changes while rig is offline.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        for hz in [SDR_HZ_1, SDR_HZ_2, SDR_HZ_3] {
            push_tx
                .send(json!({
                    "event_type": "property_changed",
                    "property": "device_vfo_frequency",
                    "device": "primary",
                    "value": hz.to_string(),
                }))
                .unwrap();
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        // Then bring the rig online.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        is_online_task.store(true, Ordering::SeqCst);
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(600), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Invariant: recovery used the LAST SDRConnect frequency, proving drain()
    // ran on every cycle and kept sync.sdr current.
    assert!(
        set_vfo_calls.lock().unwrap().contains(&SDR_HZ_3),
        "recovery must use the last SDRConnect frequency ({SDR_HZ_3}), not an earlier one"
    );

    // Invariant: no VFO pushes from bridge to SDRConnect while rig was offline.
    let vfo_pushes = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .count();
    assert_eq!(
        vfo_pushes, 0,
        "bridge must not push VFO to SDRConnect while rig is offline"
    );
}

// ---------------------------------------------------------------------------
// FSM: FLRig reachable but rig hardware powered off
// ---------------------------------------------------------------------------

/// When FLRig is running but no rig hardware is connected (get_xcvr returns
/// an empty string), the bridge must treat this the same as "rig offline":
/// transition to SdrPrimary and not rubber-band SDRConnect's VFO.
#[tokio::test]
async fn flrig_reachable_but_rig_hardware_off_no_rubber_banding() {
    const SDR_HZ: i64 = 21_100_000;

    // FLRig is reachable (is_online=true) but no rig hardware (rig_connected=false).
    let is_online = Arc::new(AtomicBool::new(true));
    let rig_connected = Arc::new(AtomicBool::new(false));
    let (flrig_addr, set_vfo_calls) = spawn_fake_flrig_controllable(
        14_200_000,
        Arc::clone(&is_online),
        Arc::clone(&rig_connected),
    );
    let (sdr_addr, received, push_tx) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: false,
        recenter_lo: false,
        follow_sdrconnect_vfo: true,
        rig_timeout_ms: 50,
        recovery_authority: RecoveryAuthority::Sdrconnect,
        ..Config::default()
    };

    tokio::spawn(async move {
        // Wait for the bridge to enter SdrPrimary, then push an SDRConnect
        // VFO change simulating normal tuning.
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        push_tx
            .send(json!({
                "event_type": "property_changed",
                "property": "device_vfo_frequency",
                "device": "primary",
                "value": SDR_HZ.to_string(),
            }))
            .unwrap();
    });

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
    let sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect");

    bridge::run(&cfg, &flrig, sdr, Iterations::Count(400), None)
        .await
        .expect("bridge::run should complete cleanly");

    tokio::time::sleep(std::time::Duration::from_millis(50)).await;

    // Post-condition: no set_vfo calls to FLRig (rig hardware is off).
    assert!(
        set_vfo_calls.lock().unwrap().is_empty(),
        "bridge must not call set_vfo when rig hardware is off"
    );

    // Invariant: bridge must not push any VFO to SDRConnect (no rubber-banding).
    let vfo_pushes = received
        .lock()
        .unwrap()
        .iter()
        .filter(|m| m.get("property").and_then(JsonValue::as_str) == Some("device_vfo_frequency"))
        .count();
    assert_eq!(
        vfo_pushes, 0,
        "bridge must not push VFO to SDRConnect when rig hardware is off"
    );
}
