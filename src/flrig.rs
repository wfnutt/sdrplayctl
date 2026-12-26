use anyhow::{Context, Result};
use std::time::Duration;
use xmlrpc::{Request, Value};

/// A request that takes longer than this counts as FLRig being unavailable.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);

/// Talks to FLRig's XML-RPC server (default port 12345).
#[derive(Clone)]
pub struct FlrigClient {
    url: String,
}

impl FlrigClient {
    pub fn new(host: &str, port: u16) -> Self {
        FlrigClient {
            url: format!("http://{host}:{port}"),
        }
    }

    /// Active VFO frequency in Hz.
    pub async fn get_vfo(&self) -> Result<i64> {
        let value = self.call("rig.get_vfo", None).await?;
        let s = value
            .as_str()
            .context("rig.get_vfo did not return a string")?;
        let freq: f64 = s
            .parse()
            .with_context(|| format!("parsing VFO frequency {s:?}"))?;
        Ok(freq as i64)
    }

    pub async fn get_mode(&self) -> Result<String> {
        let value = self.call("rig.get_mode", None).await?;
        value
            .as_str()
            .map(str::to_owned)
            .context("rig.get_mode did not return a string")
    }

    /// Returns the transceiver name (e.g. "TS-590SG") when a rig is
    /// connected, or an empty string when FLRig is running but no rig
    /// hardware is present.  Used by the bridge to distinguish "FLRig
    /// reachable, rig live" from "FLRig reachable, rig powered off".
    pub async fn get_xcvr(&self) -> Result<String> {
        let value = self.call("rig.get_xcvr", None).await?;
        value
            .as_str()
            .map(str::to_owned)
            .context("rig.get_xcvr did not return a string")
    }

    /// Sets the active VFO frequency, in Hz. Used to push a retune that
    /// originated in SDRconnect (e.g. a waterfall/spectrum click) back to
    /// the rig via FLRig.
    pub async fn set_vfo(&self, freq_hz: i64) -> Result<()> {
        self.call("rig.set_vfo", Some(freq_hz as f64)).await?;
        Ok(())
    }

    // The `xmlrpc` crate's HTTP transport is synchronous (backed by
    // reqwest::blocking), so each call is handed to a tokio blocking-pool
    // thread rather than run on an async runtime worker thread. That's the
    // standard way to use a blocking library from async code: fine here
    // since FLRig calls are tiny and infrequent (~4 per 100ms).
    async fn call(&self, method: &'static str, arg: Option<f64>) -> Result<Value> {
        let url = self.url.clone();
        tokio::task::spawn_blocking(move || {
            let request = match arg {
                Some(v) => Request::new(method).arg(v),
                None => Request::new(method),
            };
            let client = reqwest::blocking::Client::builder()
                .timeout(REQUEST_TIMEOUT)
                .build()
                .context("creating HTTP client")?;
            request
                .call(client.post(&url))
                .with_context(|| format!("calling FLRig method {method} at {url}"))
        })
        .await
        .context("FLRig call task panicked")?
    }
}
