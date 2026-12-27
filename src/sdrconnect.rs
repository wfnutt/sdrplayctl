use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value as JsonValue, json};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

pub const VFO_PROPERTY: &str = "device_vfo_frequency";

/// How long to wait for the stream to stop, or to start.
const STREAM_CHANGE_TIMEOUT: Duration = Duration::from_secs(5);

/// `drain` stops once no message has arrived for this long...
const DRAIN_QUIET: Duration = Duration::from_millis(10);
/// ...or after this long in all, so that a busy SDRconnect cannot hold up the
/// bridge. Unread messages wait for the next call.
const DRAIN_LIMIT: Duration = Duration::from_millis(100);

/// What `drain` learned about the VFO, in the order SDRconnect sent it.
#[derive(Debug, Default)]
pub struct Drained {
    /// How many answers to `request_vfo` arrived, and the last one's value.
    pub answers: usize,
    pub last_answer: Option<i64>,
    /// The last VFO change announced, if any came after the last answer.
    pub vfo_change: Option<i64>,
}

/// Talks to SDRconnect's WebSocket control API (default port 5454).
pub struct SdrConnectClient {
    stream: WebSocketStream<MaybeTlsStream<TcpStream>>,
}

impl SdrConnectClient {
    pub async fn connect(url: &str) -> Result<Self> {
        let (stream, _response) = connect_async(url)
            .await
            .with_context(|| format!("connecting to SDRconnect at {url}"))?;
        Ok(SdrConnectClient { stream })
    }

    pub async fn set_prop(
        &mut self,
        prop: &str,
        value: impl std::fmt::Display,
        device: &str,
    ) -> Result<()> {
        let payload = json!({
            "event_type": "set_property",
            "property": prop,
            "device": device,
            "value": value.to_string(),
        });
        self.stream
            .send(Message::text(payload.to_string()))
            .await
            .context("sending set_property to SDRconnect")
    }

    /// Stops and restarts the stream, waiting for each step to take effect.
    /// Returns false if SDRconnect does not report that it started again.
    pub async fn restart_stream(&mut self, device: &str) -> Result<bool> {
        self.set_streaming(false, device).await?;
        // Always start it again, even if the stop was never confirmed.
        self.set_streaming(true, device).await
    }

    /// Returns whether SDRconnect confirmed the change in time.
    async fn set_streaming(&mut self, enable: bool, device: &str) -> Result<bool> {
        let wanted = enable.to_string();
        let payload = json!({
            "event_type": "device_stream_enable",
            "property": "",
            "device": device,
            "value": wanted,
        });
        self.stream
            .send(Message::text(payload.to_string()))
            .await
            .context("sending device_stream_enable to SDRconnect")?;

        let deadline = Instant::now() + STREAM_CHANGE_TIMEOUT;
        while Instant::now() < deadline {
            let started = self
                .get_prop("started", device, Duration::from_secs(1))
                .await?;
            if started.as_deref() == Some(wanted.as_str()) {
                return Ok(true);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        Ok(false)
    }

    async fn send_get_property(&mut self, prop: &str, device: &str) -> Result<()> {
        let payload = json!({
            "event_type": "get_property",
            "property": prop,
            "device": device,
            "value": "",
        });
        self.stream
            .send(Message::text(payload.to_string()))
            .await
            .context("sending get_property to SDRconnect")
    }

    /// Sends a get_property and waits for the matching response, ignoring
    /// unrelated pushes (property updates for other props, binary IQ/audio/
    /// spectrum frames) until `timeout` elapses.
    pub async fn get_prop(
        &mut self,
        prop: &str,
        device: &str,
        timeout: Duration,
    ) -> Result<Option<String>> {
        self.send_get_property(prop, device).await?;

        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Ok(None);
            }
            let Ok(next) = tokio::time::timeout(remaining, self.stream.next()).await else {
                return Ok(None);
            };
            let Some(msg) = next else {
                return Ok(None);
            };
            let msg = msg.context("reading from SDRconnect websocket")?;
            if !msg.is_text() {
                continue; // binary IQ/audio/spectrum frame
            }
            let Ok(data) = serde_json::from_str::<JsonValue>(msg.to_text().unwrap_or_default())
            else {
                continue;
            };
            if data.get("event_type").and_then(JsonValue::as_str) == Some("get_property_response")
                && data.get("property").and_then(JsonValue::as_str) == Some(prop)
            {
                return Ok(data
                    .get("value")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned));
            }
        }
    }

    /// Asks for the current VFO without waiting; `drain` picks up the answer.
    pub async fn request_vfo(&mut self, device: &str) -> Result<()> {
        self.send_get_property(VFO_PROPERTY, device).await
    }

    /// Discards any already-buffered pushed frames so the socket doesn't
    /// grow unbounded between polls, keeping only what it learns about the
    /// VFO on `device`. SDRconnect pushes `property_changed` for every VFO
    /// change regardless of what caused it, so this includes replies to our
    /// own pushes as well as the user clicking the waterfall/spectrum.
    ///
    /// Fails if the connection has ended, discarding anything read just before.
    pub async fn drain(&mut self, device: &str) -> Result<Drained> {
        let mut drained = Drained::default();
        let deadline = Instant::now() + DRAIN_LIMIT;
        while Instant::now() < deadline {
            let Ok(next) = tokio::time::timeout(DRAIN_QUIET, self.stream.next()).await else {
                break; // nothing more for now
            };
            let msg = next
                .context("SDRconnect closed the connection")?
                .context("reading from SDRconnect websocket")?;
            if !msg.is_text() {
                continue; // binary IQ/audio/spectrum frame
            }
            let Ok(data) = serde_json::from_str::<JsonValue>(msg.to_text().unwrap_or_default())
            else {
                continue;
            };
            let field = |name: &str| data.get(name).and_then(JsonValue::as_str);
            if field("property") != Some(VFO_PROPERTY) || field("device") != Some(device) {
                continue;
            }
            let Some(freq) = field("value").and_then(|v| v.parse().ok()) else {
                continue;
            };
            match field("event_type") {
                Some("property_changed") => drained.vfo_change = Some(freq),
                Some("get_property_response") => {
                    drained.answers += 1;
                    drained.last_answer = Some(freq);
                    drained.vfo_change = None; // came before the answer
                }
                _ => {}
            }
        }
        Ok(drained)
    }
}
