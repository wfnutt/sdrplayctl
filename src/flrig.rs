use anyhow::{Context, Result};
use xmlrpc::{Request, Value};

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
        let value = self.call("rig.get_vfo").await?;
        let s = value
            .as_str()
            .context("rig.get_vfo did not return a string")?;
        let freq: f64 = s
            .parse()
            .with_context(|| format!("parsing VFO frequency {s:?}"))?;
        Ok(freq as i64)
    }

    pub async fn get_mode(&self) -> Result<String> {
        let value = self.call("rig.get_mode").await?;
        value
            .as_str()
            .map(str::to_owned)
            .context("rig.get_mode did not return a string")
    }

    // The `xmlrpc` crate's HTTP transport is synchronous (backed by
    // reqwest::blocking), so each call is handed to a tokio blocking-pool
    // thread rather than run on an async runtime worker thread. That's the
    // standard way to use a blocking library from async code: fine here
    // since FLRig calls are tiny and infrequent (~2 per 100ms).
    async fn call(&self, method: &'static str) -> Result<Value> {
        let url = self.url.clone();
        tokio::task::spawn_blocking(move || {
            Request::new(method)
                .call_url(&url)
                .with_context(|| format!("calling FLRig method {method} at {url}"))
        })
        .await
        .context("FLRig call task panicked")?
    }
}
