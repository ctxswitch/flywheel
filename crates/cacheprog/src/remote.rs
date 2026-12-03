//! HTTP build-cache client helpers and telemetry header constants.

/// Telemetry-only header naming why a request was sent. The shard and routing agent
/// count speculative prefetch traffic separately from foreground traffic; the header
/// never changes routing, admission, or the response.
///
/// Mirrored in `flywheel::telemetry` to keep `cacheprog` independent of the server
/// crate; parity is enforced by `cacheprog_prefetch_headers_match_flywheel_telemetry`.
pub const REQUEST_PURPOSE_HEADER: &str = "x-flywheel-request-purpose";
pub const REQUEST_PURPOSE_PREFETCH: &str = "prefetch";
pub const REQUEST_PREFETCH_CONCURRENCY_HEADER: &str = "x-flywheel-prefetch-concurrency";
/// Telemetry-only correlation label attached to prefetch object requests. The
/// value is the manifest key of the session being prefetched and never affects
/// routing or cache identity.
pub const REQUEST_SESSION_HEADER: &str = "x-flywheel-session";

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
