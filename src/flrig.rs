use anyhow::{Context, Result};
use dxr::{TryFromValue, TryToParams, Value};
use reqwest::header::{CONTENT_TYPE, HeaderMap, HeaderValue};
use std::sync::Arc;
use std::time::Duration;

/// A request that takes longer than this counts as FLRig being unavailable.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Talks to FLRig's XML-RPC server (default port 12345).
#[derive(Clone)]
pub struct FlrigClient {
    url: String,
    // dxr_client::Client cannot be cloned, so clones of FlrigClient share one.
    client: Arc<dxr_client::Client>,
}

impl FlrigClient {
    /// Fails if `host` cannot be part of a URL. Does not contact FLRig.
    pub fn new(host: &str, port: u16) -> Result<Self> {
        let url = format!("http://{host}:{port}");
        let parsed_url =
            reqwest::Url::parse(&url).with_context(|| format!("invalid FLRig address {url}"))?;
        // dxr_client's own builder sets this header but offers no time limit.
        let headers = HeaderMap::from_iter([(CONTENT_TYPE, HeaderValue::from_static("text/xml"))]);
        let http_client = reqwest::Client::builder()
            .default_headers(headers)
            .timeout(REQUEST_TIMEOUT)
            .build()
            .context("creating HTTP client")?;
        let client = Arc::new(dxr_client::Client::with_client(parsed_url, http_client));
        Ok(FlrigClient { url, client })
    }

    /// Active VFO frequency in Hz.
    pub async fn get_vfo(&self) -> Result<i64> {
        let s: String = self.call("rig.get_vfo", ()).await?;
        let freq: f64 = s
            .parse()
            .with_context(|| format!("parsing VFO frequency {s:?}"))?;
        Ok(freq as i64)
    }

    pub async fn get_mode(&self) -> Result<String> {
        self.call("rig.get_mode", ()).await
    }

    /// Returns the transceiver name (e.g. "TS-590SG") when a rig is
    /// connected, or an empty string when FLRig is running but no rig
    /// hardware is present.  Used by the bridge to distinguish "FLRig
    /// reachable, rig live" from "FLRig reachable, rig powered off".
    pub async fn get_xcvr(&self) -> Result<String> {
        self.call("rig.get_xcvr", ()).await
    }

    /// Sets the active VFO frequency, in Hz. Used to push a retune that
    /// originated in SDRconnect (e.g. a waterfall/spectrum click) back to
    /// the rig via FLRig.
    pub async fn set_vfo(&self, freq_hz: i64) -> Result<()> {
        // The answer says nothing useful, so accept a value of any type.
        let _answer: Value = self.call("rig.set_vfo", freq_hz as f64).await?;
        Ok(())
    }

    /// `R` is the type the answer must have: any other is an error.
    async fn call<P: TryToParams, R: TryFromValue>(&self, method: &str, params: P) -> Result<R> {
        self.client
            .call(method, params)
            .await
            .with_context(|| format!("calling FLRig method {method} at {}", self.url))
    }
}
