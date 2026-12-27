//! Stateful fakes for the two programs the bridge sits between. Unlike the
//! scripted fakes in integration_bridge.rs, these react to what they are sent.

// Each test binary compiles its own copy of this module and uses part of it.
#![allow(dead_code)]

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

pub const MADE_UP_VFO: i64 = 14_070_000;

struct RigState {
    /// What the radio itself is tuned to.
    vfo: i64,
    /// FLRig's own idea of whether it has a radio (its xcvr_online). Switching
    /// the radio off does not change it: see `switch_off`.
    online: bool,
    /// Some while the radio is switched off: the frequency FLRig goes on
    /// reporting.
    reported_while_off: Option<i64>,
    /// Set `online` to this just before or after answering get_vfo.
    online_before_get_vfo: Option<bool>,
    online_after_get_vfo: Option<bool>,
    /// While true, requests are accepted but not answered.
    hung: bool,
    set_vfo_failures: usize,
    /// Until this instant, get_vfo still reports the older frequency.
    stale_read: Option<(Instant, i64)>,
    set_vfo_calls: Vec<i64>,
}

#[derive(Clone)]
pub struct FakeRig {
    pub addr: SocketAddr,
    state: Arc<Mutex<RigState>>,
}

pub struct RigOptions {
    pub mode: String,
    /// How long get_vfo keeps reporting the old frequency after a set_vfo.
    pub read_lag: Duration,
    /// How long every get_mode call blocks. The bridge calls it straight after
    /// pushing to SDRconnect, so this leaves the reply waiting in the socket.
    pub get_mode_stall: Duration,
}

impl Default for RigOptions {
    fn default() -> Self {
        RigOptions {
            mode: "USB".to_string(),
            read_lag: Duration::ZERO,
            get_mode_stall: Duration::ZERO,
        }
    }
}

impl FakeRig {
    pub fn start(vfo: i64, options: RigOptions) -> Self {
        let server = tiny_http::Server::http("127.0.0.1:0").expect("bind fake FLRig");
        let addr = server.server_addr().to_ip().expect("fake FLRig IP address");
        let state = Arc::new(Mutex::new(RigState {
            vfo,
            online: true,
            reported_while_off: None,
            online_before_get_vfo: None,
            online_after_get_vfo: None,
            hung: false,
            set_vfo_failures: 0,
            stale_read: None,
            set_vfo_calls: Vec::new(),
        }));
        let rig = FakeRig {
            addr,
            state: Arc::clone(&state),
        };

        std::thread::spawn(move || {
            for mut request in server.incoming_requests() {
                let mut body = String::new();
                request
                    .as_reader()
                    .read_to_string(&mut body)
                    .expect("read FLRig request");
                while state.lock().unwrap().hung {
                    std::thread::sleep(Duration::from_millis(5));
                }
                if body.contains("rig.set_vfo") && take_failure(&state) {
                    let _ = request.respond(tiny_http::Response::empty(500));
                    continue;
                }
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

    /// The rig connects just after FLRig next reports a frequency.
    pub fn online_after_next_get_vfo(&self) {
        self.state.lock().unwrap().online_after_get_vfo = Some(true);
    }

    /// The rig disconnects just before FLRig next reports a frequency.
    pub fn offline_before_next_get_vfo(&self) {
        self.state.lock().unwrap().online_before_get_vfo = Some(false);
    }

    pub fn set_hung(&self, hung: bool) {
        self.state.lock().unwrap().hung = hung;
    }

    pub fn fail_next_set_vfo(&self) {
        self.state.lock().unwrap().set_vfo_failures = 1;
    }

    /// Whether FLRig knows it has a radio. It goes offline if it fails to
    /// initialise the radio, or closes it.
    pub fn set_online(&self, online: bool) {
        self.state.lock().unwrap().online = online;
    }

    /// The radio is switched off while FLRig is running. Seen with a TS-590SG,
    /// and in the source of FLRig 2.1.0: FLRig does not notice. It accepts
    /// set_vfo, which never reaches the radio, and reports that frequency.
    pub fn switch_off(&self) {
        let mut rig = self.state.lock().unwrap();
        rig.reported_while_off = Some(rig.vfo);
    }

    /// The radio comes back on the frequency it was switched off on.
    pub fn switch_on(&self) {
        self.state.lock().unwrap().reported_while_off = None;
    }

    /// What the radio itself is tuned to, whatever FLRig reports.
    pub fn vfo(&self) -> i64 {
        self.state.lock().unwrap().vfo
    }

    /// Every frequency the bridge has commanded, in order.
    pub fn set_vfo_calls(&self) -> Vec<i64> {
        self.state.lock().unwrap().set_vfo_calls.clone()
    }
}

fn take_failure(state: &Mutex<RigState>) -> bool {
    let mut rig = state.lock().unwrap();
    let fail = rig.set_vfo_failures > 0;
    rig.set_vfo_failures = rig.set_vfo_failures.saturating_sub(1);
    fail
}

fn answer_rig_call(body: &str, state: &Mutex<RigState>, options: &RigOptions) -> String {
    if body.contains("rig.get_xcvr") {
        // FLRig reports an empty name when it knows it has no radio.
        let online = state.lock().unwrap().online;
        return if online {
            "FAKE-RIG".to_string()
        } else {
            String::new()
        };
    }
    if body.contains("rig.get_mode") {
        std::thread::sleep(options.get_mode_stall);
        return options.mode.clone();
    }
    let mut rig = state.lock().unwrap();
    if body.contains("rig.get_vfo") {
        rig.online = rig.online_before_get_vfo.take().unwrap_or(rig.online);
        let answer = match (rig.reported_while_off, rig.stale_read) {
            // From FLRig's source: what it reports when it knows of no radio.
            _ if !rig.online => MADE_UP_VFO,
            (Some(reported), _) => reported,
            (None, Some((until, old))) if Instant::now() < until => old,
            _ => rig.vfo,
        };
        rig.online = rig.online_after_get_vfo.take().unwrap_or(rig.online);
        return answer.to_string();
    }
    assert!(
        body.contains("rig.set_vfo"),
        "unexpected FLRig call: {body}"
    );
    let hz = body
        .split("<double>")
        .nth(1)
        .and_then(|rest| rest.split("</double>").next())
        .and_then(|number| number.parse::<f64>().ok())
        .expect("rig.set_vfo needs a <double> argument") as i64;
    rig.set_vfo_calls.push(hz);
    if rig.reported_while_off.is_some() {
        rig.reported_while_off = Some(hz);
        return String::new();
    }
    rig.stale_read = Some((Instant::now() + options.read_lag, rig.vfo));
    rig.vfo = hz;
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
    demodulator: String,
    started: bool,
    stream_stops: usize,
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

/// Ways for SDRconnect to go away.
#[derive(Clone, Copy, Debug)]
pub enum Disconnect {
    /// It says goodbye with a WebSocket close message.
    Close,
    /// The connection just ends, as when a program is killed.
    Drop,
}

#[derive(Clone)]
pub struct FakeSdr {
    pub addr: SocketAddr,
    state: Arc<Mutex<SdrState>>,
    outgoing: mpsc::UnboundedSender<JsonValue>,
    disconnects: mpsc::UnboundedSender<Disconnect>,
}

pub struct SdrOptions {
    /// Delay between a VFO set and its property_changed (about 1 ms observed).
    pub reply_delay: Duration,
    /// When false, get_property(device_vfo_frequency) is never answered.
    pub answers_vfo_query: bool,
    /// Whether restarting the stream clears the band lock, as on 1.0.8.
    pub restart_releases_band: bool,
}

impl Default for SdrOptions {
    fn default() -> Self {
        SdrOptions {
            reply_delay: Duration::from_millis(1),
            answers_vfo_query: true,
            restart_releases_band: true,
        }
    }
}

impl FakeSdr {
    pub async fn start(options: SdrOptions) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake SDRconnect");
        let addr = listener.local_addr().unwrap();
        let (outgoing, mut outgoing_rx) = mpsc::unbounded_channel::<JsonValue>();
        let (disconnects, mut disconnects_rx) = mpsc::unbounded_channel::<Disconnect>();
        let state = Arc::new(Mutex::new(SdrState {
            lo: 0,
            vfo: 0,
            band: None,
            demodulator: String::new(),
            started: true,
            stream_stops: 0,
            vfo_pushes: Vec::new(),
            announced: Vec::new(),
        }));
        let sdr = FakeSdr {
            addr,
            state,
            outgoing,
            disconnects,
        };

        let server = sdr.clone();
        tokio::spawn(async move {
            let (tcp, _) = listener.accept().await.expect("accept bridge");
            let mut ws = tokio_tungstenite::accept_async(tcp)
                .await
                .expect("handshake");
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
                    Some(how) = disconnects_rx.recv() => {
                        if matches!(how, Disconnect::Close) {
                            ws.close(None).await.expect("send close message");
                        }
                        break; // ends the connection by dropping `ws`
                    }
                }
            }
        });
        sdr
    }

    /// From now on, sends a message the bridge has no use for every `gap`.
    /// The property is made up: what SDRconnect really sends, and how often,
    /// has not been measured.
    pub fn chatter(&self, gap: Duration) {
        let outgoing = self.outgoing.clone();
        tokio::spawn(async move {
            let event = message("property_changed", "made_up_property", "0".to_string());
            while outgoing.send(event.clone()).is_ok() {
                tokio::time::sleep(gap).await;
            }
        });
    }

    /// SDRconnect goes away, and does not come back.
    pub fn disconnect(&self, how: Disconnect) {
        self.disconnects
            .send(how)
            .expect("fake SDRconnect is running");
    }

    fn handle(&self, request: &JsonValue, options: &SdrOptions) {
        let property = request["property"].as_str().unwrap_or_default();
        let mut state = self.state.lock().unwrap();
        match (request["event_type"].as_str().unwrap_or_default(), property) {
            ("get_property", "device_vfo_frequency") if !options.answers_vfo_query => {}
            ("get_property", _) => {
                let value = match property {
                    "device_sample_rate" => SAMPLE_RATE_HZ.to_string(),
                    "started" => state.started.to_string(),
                    "device_center_frequency" => state.lo.to_string(),
                    "device_vfo_frequency" => state.vfo.to_string(),
                    other => panic!("fake SDRconnect cannot answer {other}"),
                };
                let _ = self
                    .outgoing
                    .send(message("get_property_response", property, value));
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
            ("set_property", "demodulator") => {
                state.demodulator = request["value"].as_str().unwrap().to_string();
            }
            ("device_stream_enable", _) => {
                let enable = request["value"] == "true";
                if state.started && !enable {
                    state.stream_stops += 1;
                }
                if !state.started && enable && options.restart_releases_band {
                    state.band = None;
                }
                state.started = enable;
            }
            other => panic!("fake SDRconnect does not know {other:?}"),
        }
    }

    /// Observed: sent after every VFO set, even if the VFO did not change.
    fn announce(&self, state: &mut SdrState, delay: Duration) {
        state.announced.push(state.vfo);
        let event = message(
            "property_changed",
            "device_vfo_frequency",
            state.vfo.to_string(),
        );
        let outgoing = self.outgoing.clone();
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = outgoing.send(event);
        });
    }

    /// The user presses a band button: LO and VFO jump to the band centre.
    /// ASSUMES it also selects the band's usual mode, USB on 10m.
    pub fn press_band_button(&self, centre: i64, half_width: i64) {
        let mut state = self.state.lock().unwrap();
        state.band = Some((centre, half_width));
        state.lo = centre;
        state.vfo = centre;
        state.demodulator = "USB".to_string();
        self.announce(&mut state, Duration::ZERO);
    }

    /// The user drags the frequency scale, moving the LO and VFO together.
    pub fn drag_to(&self, lo: i64, vfo: i64) {
        self.state.lock().unwrap().lo = lo;
        self.click(vfo);
    }

    /// The user clicks the waterfall.
    pub fn click(&self, hz: i64) {
        let mut state = self.state.lock().unwrap();
        state.vfo = state.clamp_vfo(hz);
        assert_eq!(
            state.vfo, hz,
            "test error: click is outside the tunable range"
        );
        self.announce(&mut state, Duration::ZERO);
    }

    pub fn vfo(&self) -> i64 {
        self.state.lock().unwrap().vfo
    }

    /// The user picks a mode in SDRconnect.
    pub fn choose_mode(&self, mode: &str) {
        self.state.lock().unwrap().demodulator = mode.to_string();
    }

    pub fn demodulator(&self) -> String {
        self.state.lock().unwrap().demodulator.clone()
    }

    pub fn is_streaming(&self) -> bool {
        self.state.lock().unwrap().started
    }

    pub fn stream_stops(&self) -> usize {
        self.state.lock().unwrap().stream_stops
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
    request["value"]
        .as_str()
        .and_then(|v| v.parse().ok())
        .expect("value must be a string in Hz")
}

fn message(event_type: &str, property: &str, value: String) -> JsonValue {
    json!({
        "event_type": event_type,
        "property": property,
        "device": "primary",
        "value": value,
    })
}

// ---------------------------------------------------------------------------
// The real bridge, running between the two
// ---------------------------------------------------------------------------

pub struct RunningBridge(JoinHandle<anyhow::Result<()>>);

impl RunningBridge {
    /// Starts the bridge and waits until it has pushed the rig's frequency.
    pub async fn start(rig: &FakeRig, sdr: &FakeSdr) -> Self {
        Self::start_with(rig, sdr, Config::default()).await
    }

    /// As `start`; the addresses and poll interval in `cfg` are replaced.
    pub async fn start_with(rig: &FakeRig, sdr: &FakeSdr, cfg: Config) -> Self {
        let bridge = Self::launch(rig, sdr, cfg);
        wait_until("initial push to SDRconnect", || {
            !sdr.vfo_pushes().is_empty()
        })
        .await;
        bridge
    }

    /// As `start_with`, without waiting: for a rig that is off at first.
    pub fn launch(rig: &FakeRig, sdr: &FakeSdr, cfg: Config) -> Self {
        let cfg = Config {
            sdrconnect_ws: format!("ws://{}", sdr.addr),
            flrig_host: rig.addr.ip().to_string(),
            flrig_port: rig.addr.port(),
            poll_interval_ms: 10,
            ..cfg
        };
        let task = tokio::spawn(async move {
            let flrig = FlrigClient::new(&cfg.flrig_host, cfg.flrig_port).expect("valid address");
            let client = SdrConnectClient::connect(&cfg.sdrconnect_ws)
                .await
                .expect("connect");
            let result = bridge::run(&cfg, &flrig, client, Iterations::Forever, None).await;
            if let Err(e) = &result {
                eprintln!("bridge failed: {e:#}");
            }
            result
        });
        RunningBridge(task)
    }

    /// Lets the bridge run on, then checks it is still running: a dead bridge
    /// would satisfy any "the rig was not moved" assertion.
    pub async fn run_for(&self, duration: Duration) {
        tokio::time::sleep(duration).await;
        assert!(!self.0.is_finished(), "bridge stopped during the test");
    }

    /// What the bridge returned, or None if it is still running after `limit`.
    pub async fn result_within(&mut self, limit: Duration) -> Option<anyhow::Result<()>> {
        let joined = tokio::time::timeout(limit, &mut self.0).await.ok()?;
        Some(joined.expect("bridge panicked"))
    }
}

impl Drop for RunningBridge {
    fn drop(&mut self) {
        self.0.abort();
    }
}

// ---------------------------------------------------------------------------
// The failure seen on 2026-12-25
// ---------------------------------------------------------------------------

/// Comfortably longer than the agreed 500 ms settling time.
pub const SETTLED: Duration = Duration::from_millis(1200);

// Frequencies from the journal of 2026-12-25.
pub const BAND_10M_CENTRE: i64 = 28_850_000;
pub const BAND_10M_HALF_WIDTH: i64 = 850_000;
pub const ON_10M: i64 = 28_407_100;
pub const ON_40M: i64 = 7_018_800;
pub const CLAMPED: i64 = 27_914_999;

/// Band button pressed, tuned within 10m in SDRconnect, then a logger moves
/// the rig to 40m. Returns once SDRconnect has clamped the bridge's push.
pub async fn qsy_to_40m_while_band_locked(rig: &FakeRig, sdr: &FakeSdr) {
    sdr.press_band_button(BAND_10M_CENTRE, BAND_10M_HALF_WIDTH);
    wait_until("rig follows band button", || rig.vfo() == BAND_10M_CENTRE).await;
    sdr.click(ON_10M);
    wait_until("rig follows click", || rig.vfo() == ON_10M).await;
    rig.qsy(ON_40M);
    wait_until("SDRconnect clamps the push", || {
        sdr.announced().contains(&CLAMPED)
    })
    .await;
}
