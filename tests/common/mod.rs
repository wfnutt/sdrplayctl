//! Stateful fakes for the two programs the bridge sits between. Unlike the
//! scripted fakes in integration_bridge.rs, these react to what they are sent.

use futures_util::{SinkExt, StreamExt};
use sdrplayctl::bridge::{self, Iterations};
use sdrplayctl::config::Config;
use sdrplayctl::flrig::FlrigClient;
use sdrplayctl::sdrconnect::SdrConnectClient;
use serde_json::{Value as JsonValue, json};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;
use tokio_tungstenite::tungstenite::Message;

const SAMPLE_RATE_HZ: i64 = 2_000_000;

/// Polls `condition` until it holds; panics with `what` after five seconds.
pub async fn wait_until(what: &str, condition: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !condition() {
        assert!(Instant::now() < deadline, "timed out waiting for: {what}");
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
}

// ---------------------------------------------------------------------------
// FLRig
// ---------------------------------------------------------------------------

struct RigState {
    vfo: i64,
    /// Until this instant, get_vfo still reports the older frequency.
    stale_read: Option<(Instant, i64)>,
    set_vfo_calls: Vec<i64>,
}

#[derive(Clone)]
pub struct FakeRig {
    pub addr: SocketAddr,
    state: Arc<Mutex<RigState>>,
}

#[derive(Default)]
pub struct RigOptions {
    /// How long get_vfo keeps reporting the old frequency after a set_vfo.
    pub read_lag: Duration,
    /// How long every get_mode call blocks. The bridge calls it straight after
    /// pushing to SDRconnect, so this leaves the reply waiting in the socket.
    pub get_mode_stall: Duration,
}

impl FakeRig {
    pub fn start(vfo: i64, options: RigOptions) -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig");
        let addr = server.server_addr().to_ip().expect("fake FLRig IP address");
        let state = Arc::new(Mutex::new(RigState {
            vfo,
            stale_read: None,
            set_vfo_calls: Vec::new(),
        }));
        let rig = FakeRig { addr, state: Arc::clone(&state) };

        std::thread::spawn(move || {
            for mut request in server.incoming_requests() {
                let mut body = String::new();
                request.as_reader().read_to_string(&mut body).expect("read FLRig request");
                let answer = answer_rig_call(&body, &state, &options);
                let xml = format!(
                    "<?xml version=\"1.0\"?><methodResponse><params><param><value><string>{answer}</string></value></param></params></methodResponse>"
                );
                let header: tiny_http::Header = "Content-Type: text/xml".parse().unwrap();
                // The bridge may be aborted mid-call at the end of a test.
                let _ = request.respond(tiny_http::Response::from_string(xml).with_header(header));
            }
        });
        rig
    }

    /// The operator, or a logger such as wlrigctl, moves the rig.
    pub fn qsy(&self, hz: i64) {
        self.state.lock().unwrap().vfo = hz;
    }

    pub fn vfo(&self) -> i64 {
        self.state.lock().unwrap().vfo
    }

    /// Every frequency the bridge has commanded, in order.
    pub fn set_vfo_calls(&self) -> Vec<i64> {
        self.state.lock().unwrap().set_vfo_calls.clone()
    }
}

fn answer_rig_call(body: &str, state: &Mutex<RigState>, options: &RigOptions) -> String {
    if body.contains("rig.get_xcvr") {
        return "FAKE-RIG".to_string();
    }
    if body.contains("rig.get_mode") {
        std::thread::sleep(options.get_mode_stall);
        return "USB".to_string();
    }
    let mut rig = state.lock().unwrap();
    if body.contains("rig.get_vfo") {
        return match rig.stale_read {
            Some((until, old)) if Instant::now() < until => old.to_string(),
            _ => rig.vfo.to_string(),
        };
    }
    assert!(body.contains("rig.set_vfo"), "unexpected FLRig call: {body}");
    let hz = body
        .split("<double>")
        .nth(1)
        .and_then(|rest| rest.split("</double>").next())
        .and_then(|number| number.parse::<f64>().ok())
        .expect("rig.set_vfo needs a <double> argument") as i64;
    rig.stale_read = Some((Instant::now() + options.read_lag, rig.vfo));
    rig.vfo = hz;
    rig.set_vfo_calls.push(hz);
    String::new()
}

// ---------------------------------------------------------------------------
// SDRconnect
// ---------------------------------------------------------------------------

struct SdrState {
    lo: i64,
    vfo: i64,
    /// Centre and half-width of the band selected with a band button.
    band: Option<(i64, i64)>,
    vfo_pushes: Vec<i64>,
    announced: Vec<i64>,
}

impl SdrState {
    /// Observed on SDRconnect 1.0.8: a band button limits the VFO to the band
    /// plus 10%, and the lower limit reads back 1 Hz below that. Without one,
    /// this fake ASSUMES the limit is the edge of the sampled spectrum.
    fn clamp_vfo(&self, hz: i64) -> i64 {
        let (centre, reach) = match self.band {
            Some((centre, half_width)) => (centre, half_width * 11 / 10),
            None => (self.lo, SAMPLE_RATE_HZ / 2),
        };
        hz.clamp(centre - reach - 1, centre + reach)
    }
}

#[derive(Clone)]
pub struct FakeSdr {
    pub addr: SocketAddr,
    state: Arc<Mutex<SdrState>>,
    outgoing: mpsc::UnboundedSender<JsonValue>,
}

pub struct SdrOptions {
    /// Delay between a VFO set and its property_changed (about 1 ms observed).
    pub reply_delay: Duration,
    /// When false, get_property(device_vfo_frequency) is never answered.
    pub answers_vfo_query: bool,
}

impl Default for SdrOptions {
    fn default() -> Self {
        SdrOptions { reply_delay: Duration::from_millis(1), answers_vfo_query: true }
    }
}

impl FakeSdr {
    pub async fn start(options: SdrOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind fake SDRconnect");
        let addr = listener.local_addr().unwrap();
        let (outgoing, mut outgoing_rx) = mpsc::unbounded_channel::<JsonValue>();
        let state = Arc::new(Mutex::new(SdrState {
            lo: 0,
            vfo: 0,
            band: None,
            vfo_pushes: Vec::new(),
            announced: Vec::new(),
        }));
        let sdr = FakeSdr { addr, state, outgoing };

        let server = sdr.clone();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept bridge");
            let mut ws = tokio_tungstenite::accept_async(tcp).await.expect("handshake");
            loop {
                tokio::select! {
                    incoming = ws.next() => {
                        let Some(Ok(message)) = incoming else { break };
                        if message.is_text() {
                            let request = serde_json::from_str(message.to_text().unwrap()).unwrap();
                            server.handle(&request, &options);
                        }
                    }
                    Some(event) = outgoing_rx.recv() => {
                        if ws.send(Message::text(event.to_string())).await.is_err() {
                            break;
                        }
                    }
                }
            }
        });
        sdr
    }

    fn handle(&self, request: &JsonValue, options: &SdrOptions) {
        let property = request["property"].as_str().unwrap_or_default();
        let mut state = self.state.lock().unwrap();
        match (request["event_type"].as_str().unwrap_or_default(), property) {
            ("get_property", "device_vfo_frequency") if !options.answers_vfo_query => {}
            ("get_property", _) => {
                let value = match property {
                    "device_sample_rate" => SAMPLE_RATE_HZ,
                    "device_center_frequency" => state.lo,
                    "device_vfo_frequency" => state.vfo,
                    other => panic!("fake SDRconnect cannot answer {other}"),
                };
                let _ = self.outgoing.send(message("get_property_response", property, value));
            }
            ("set_property", "device_center_frequency") => {
                // Observed on 1.0.8: silently ignored after a band button.
                if state.band.is_none() {
                    state.lo = value_hz(request);
                }
            }
            ("set_property", "device_vfo_frequency") => {
                let asked = value_hz(request);
                state.vfo_pushes.push(asked);
                state.vfo = state.clamp_vfo(asked);
                self.announce(&mut state, options.reply_delay);
            }
            _ => {}
        }
    }

    /// Observed: sent after every VFO set, even if the VFO did not change.
    fn announce(&self, state: &mut SdrState, delay: Duration) {
        state.announced.push(state.vfo);
        let event = message("property_changed", "device_vfo_frequency", state.vfo);
        let outgoing = self.outgoing.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = outgoing.send(event);
        });
    }

    /// The user presses a band button: LO and VFO jump to the band centre.
    pub fn press_band_button(&self, centre: i64, half_width: i64) {
        let mut state = self.state.lock().unwrap();
        state.band = Some((centre, half_width));
        state.lo = centre;
        state.vfo = centre;
        self.announce(&mut state, Duration::ZERO);
    }

    /// The user clicks the waterfall.
    pub fn click(&self, hz: i64) {
        let mut state = self.state.lock().unwrap();
        state.vfo = state.clamp_vfo(hz);
        assert_eq!(state.vfo, hz, "test error: click is outside the tunable range");
        self.announce(&mut state, Duration::ZERO);
    }

    /// Every VFO frequency the bridge has asked for, in order.
    pub fn vfo_pushes(&self) -> Vec<i64> {
        self.state.lock().unwrap().vfo_pushes.clone()
    }

    /// Every VFO frequency announced to the bridge, in order.
    pub fn announced(&self) -> Vec<i64> {
        self.state.lock().unwrap().announced.clone()
    }
}

fn value_hz(request: &JsonValue) -> i64 {
    // Observed on 1.0.8: only string values are accepted.
    request["value"].as_str().and_then(|v| v.parse().ok()).expect("value must be a string in Hz")
}

fn message(event_type: &str, property: &str, value: i64) -> JsonValue {
    json!({
        "event_type": event_type,
        "property": property,
        "device": "primary",
        "value": value.to_string(),
    })
}

// ---------------------------------------------------------------------------
// The real bridge, running between the two
// ---------------------------------------------------------------------------

pub struct RunningBridge(JoinHandle<()>);

impl RunningBridge {
    /// Starts the bridge and waits until it has pushed the rig's frequency.
    pub async fn start(rig: &FakeRig, sdr: &FakeSdr) -> Self {
        let cfg = Config {
            sdrconnect_ws: format!("ws://{}", sdr.addr),
            flrig_host: rig.addr.ip().to_string(),
            flrig_port: rig.addr.port(),
            poll_interval_ms: 10,
            ..Config::default()
        };
        let task = tokio::spawn(async move {
            let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port);
            let mut client = SdrConnectClient::connect(&cfg.sdrconnect_ws).await.expect("connect");
            bridge::run(&cfg, &flrig, &mut client, Iterations::Forever, None)
                .await
                .expect("bridge failed");
        });
        wait_until("initial push to SDRconnect", || !sdr.vfo_pushes().is_empty()).await;
        RunningBridge(task)
    }

    /// Lets the bridge run on, then checks it is still running: a dead bridge
    /// would satisfy any "the rig was not moved" assertion.
    pub async fn run_for(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
        assert!(!self.0.is_finished(), "bridge stopped during the test");
    }
}

impl Drop for RunningBridge {
    fn drop(&mut self) {
        self.0.abort();
    }
}
