//! Exercises the real bridge::run loop against two local fake servers: a
//! synchronous HTTP server standing in for FLRig's XML-RPC endpoint, and a
//! WebSocket server standing in for SDRconnect. No mocking/trait indirection
//! -- this runs the actual production clients over real loopback sockets.

use futures_util::{SinkExt, StreamExt};
use sdrplayctl::bridge::{self, Iterations};
use sdrplayctl::config::Config;
use sdrplayctl::flrig::FlrigClient;
use sdrplayctl::sdrconnect::SdrConnectClient;
use serde_json::{json, Value as JsonValue};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use tokio::net::TcpListener;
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

            let inner = if body.contains("rig.get_vfo") {
                let i = vfo_idx.fetch_add(1, Ordering::SeqCst).min(vfo_script.len() - 1);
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
/// the server runs on its own spawned task).
async fn spawn_fake_sdrconnect() -> (std::net::SocketAddr, Arc<Mutex<Vec<JsonValue>>>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake SDRconnect server");
    let addr = listener.local_addr().unwrap();
    let received = Arc::new(Mutex::new(Vec::new()));
    let received_task = Arc::clone(&received);

    tokio::spawn(async move {
        let (tcp, _) = listener.accept().await.expect("accept SDRconnect client");
        let mut ws = tokio_tungstenite::accept_async(tcp)
            .await
            .expect("complete SDRconnect handshake");

        while let Some(Ok(msg)) = ws.next().await {
            if !msg.is_text() {
                continue;
            }
            let data: JsonValue = serde_json::from_str(msg.to_text().unwrap()).unwrap();
            if data.get("event_type").and_then(JsonValue::as_str) == Some("get_property")
                && data.get("property").and_then(JsonValue::as_str) == Some("device_sample_rate")
            {
                let response = json!({
                    "event_type": "get_property_response",
                    "property": "device_sample_rate",
                    "device": data.get("device").cloned().unwrap_or(JsonValue::Null),
                    "value": SPAN.to_string(),
                });
                ws.send(Message::text(response.to_string())).await.unwrap();
                continue;
            }
            received_task.lock().unwrap().push(data);
        }
    });

    (addr, received)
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
    let (sdr_addr, received) = spawn_fake_sdrconnect().await;

    let cfg = Config {
        sdrconnect_ws: format!("ws://{sdr_addr}"),
        flrig_host: flrig_addr.ip().to_string(),
        flrig_port: flrig_addr.port(),
        device: "primary".to_string(),
        poll_interval_ms: 1,
        follow_mode: true,
        recenter_lo: true,
    };

    let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port);
    let mut sdr = SdrConnectClient::connect(&cfg.sdrconnect_ws)
        .await
        .expect("connect to fake SDRconnect server");

    bridge::run(&cfg, &flrig, &mut sdr, Iterations::Count(3))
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
