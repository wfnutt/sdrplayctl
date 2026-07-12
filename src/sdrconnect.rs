use anyhow::{Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value as JsonValue};
use std::time::Duration;
use tokio::net::TcpStream;
use tokio::time::Instant;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{connect_async, MaybeTlsStream, WebSocketStream};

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

    /// Sends a get_property and waits for the matching response, ignoring
    /// unrelated pushes (property updates for other props, binary IQ/audio/
    /// spectrum frames) until `timeout` elapses.
    pub async fn get_prop(
        &mut self,
        prop: &str,
        device: &str,
        timeout: Duration,
    ) -> Result<Option<String>> {
        let payload = json!({
            "event_type": "get_property",
            "property": prop,
            "device": device,
            "value": "",
        });
        self.stream
            .send(Message::text(payload.to_string()))
            .await
            .context("sending get_property to SDRconnect")?;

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
            if data.get("event_type").and_then(JsonValue::as_str)
                == Some("get_property_response")
                && data.get("property").and_then(JsonValue::as_str) == Some(prop)
            {
                return Ok(data
                    .get("value")
                    .and_then(JsonValue::as_str)
                    .map(str::to_owned));
            }
        }
    }

    /// Discards any already-buffered pushed frames so the socket doesn't
    /// grow unbounded between polls.
    pub async fn drain(&mut self) {
        while let Ok(Some(Ok(_))) =
            tokio::time::timeout(Duration::from_millis(10), self.stream.next()).await
        {}
    }
}
