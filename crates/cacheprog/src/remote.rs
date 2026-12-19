//! HTTP build-cache client helpers and telemetry header constants.

pub use flywheel_common::headers::{
    REQUEST_PREFETCH_CONCURRENCY_HEADER, REQUEST_PURPOSE_HEADER, REQUEST_PURPOSE_PREFETCH,
    REQUEST_SESSION_HEADER,
};

pub(crate) fn go_action_key(action: &str) -> String {
    format!("go-{action}")
}

pub(crate) async fn send_put(
    client: &reqwest::Client,
    base: &reqwest::Url,
    key: &str,
    body: Vec<u8>,
) -> anyhow::Result<()> {
    let response = client.put(base.join(key)?).body(body).send().await?;
    anyhow::ensure!(
        response.status().is_success(),
        "cache PUT returned {}",
        response.status()
    );
    Ok(())
}

pub(crate) async fn send_get(
    client: &reqwest::Client,
    base: &reqwest::Url,
    key: &str,
) -> anyhow::Result<Option<reqwest::Response>> {
    send_get_request(client.get(base.join(key)?), "cache GET").await
}

pub(crate) async fn send_get_request(
    request: reqwest::RequestBuilder,
    label: &str,
) -> anyhow::Result<Option<reqwest::Response>> {
    let response = request.send().await?;
    if response.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    anyhow::ensure!(
        response.status().is_success(),
        "{label} returned {}",
        response.status()
    );
    Ok(Some(response))
}
