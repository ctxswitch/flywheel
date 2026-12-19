#[cfg(test)]
mod cacheprog_test;
#[cfg(test)]
mod fuzz_test;
#[cfg(test)]
mod session_test;

pub mod cli;
pub mod manifest;
mod protocol;
mod remote;
mod session;
mod store;
#[doc(hidden)]
pub mod testing;

pub use remote::{
    REQUEST_PREFETCH_CONCURRENCY_HEADER, REQUEST_PURPOSE_HEADER, REQUEST_PURPOSE_PREFETCH,
    REQUEST_SESSION_HEADER,
};

use crate::{
    cli::Options,
    protocol::{ProtocolMessage, ProtocolReader, Request, Response, write_response},
    session::SessionState,
};
use base64::{Engine as _, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, stream::FuturesUnordered};
use sha2::{Digest as _, Sha256};
use std::{
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::io::{AsyncBufRead, AsyncWrite, BufReader};

pub async fn run(options: Options) -> anyhow::Result<()> {
    let reader = BufReader::new(tokio::io::stdin());
    let writer = tokio::io::stdout();
    run_with_shutdown(options, reader, writer, shutdown_signal()).await
}

async fn shutdown_signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::debug!(%error, "SIGINT handler failed");
            std::future::pending::<()>().await;
        }
    };

    #[cfg(unix)]
    let terminate = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut signal) => {
                signal.recv().await;
            }
            Err(error) => {
                tracing::debug!(%error, "SIGTERM handler failed");
                std::future::pending::<()>().await;
            }
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    let signal = tokio::select! {
        () = ctrl_c => "SIGINT",
        () = terminate => "SIGTERM",
    };
    tracing::debug!(component = "cacheprog", signal, "shutdown requested");
}

/// The protocol loop over arbitrary IO: `run` binds it to stdio; integration
/// tests drive it through in-memory pipes.
pub async fn run_with_io<R, W>(options: Options, reader: R, mut writer: W) -> anyhow::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
{
    run_with_shutdown(options, reader, &mut writer, std::future::pending()).await
}

async fn run_with_shutdown<R, W, S>(
    options: Options,
    reader: R,
    mut writer: W,
    shutdown: S,
) -> anyhow::Result<()>
where
    R: AsyncBufRead + Unpin,
    W: AsyncWrite + Unpin,
    S: Future<Output = ()>,
{
    let base = reqwest::Url::parse(&options.url)?;
    anyhow::ensure!(
        base.path().ends_with('/'),
        "cacheprog URL must end with '/'"
    );
    let directory =
        store::cache_directory(options.cache_dir.as_deref(), options.ephemeral_cache).await?;
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .read_timeout(Duration::from_secs(60))
        .build()?;

    let session_state = Arc::new(SessionState::default());
    let label = session::session_label(
        options.session.as_deref(),
        &std::env::current_dir().unwrap_or_else(|_| PathBuf::from(".")),
    );
    let manifest_key = manifest::manifest_key(&label);
    // Always fetch the manifest — one GET that powers zero-elision and local
    // answering. Concurrency 0 disables only the parallel object downloads.
    let mut prefetch_task = Some(tokio::spawn(session::run_prefetch(
        client.clone(),
        base.clone(),
        directory.clone(),
        manifest_key.clone(),
        options.prefetch_concurrency,
        Arc::clone(&session_state),
    )));
    write_response(
        &mut writer,
        &Response {
            known_commands: vec!["get".into(), "put".into(), "close".into()],
            ..Response::default()
        },
    )
    .await?;

    enum Event {
        Input(Option<ProtocolMessage>),
        Response(Response),
        Shutdown,
    }

    let mut reader = ProtocolReader::new(reader);
    let mut in_flight = FuturesUnordered::new();
    let mut close_id = None;
    tokio::pin!(shutdown);
    loop {
        if let Some(id) = close_id
            && in_flight.is_empty()
        {
            finish_session(
                &mut prefetch_task,
                &client,
                &base,
                &manifest_key,
                &session_state,
            )
            .await;
            write_response(
                &mut writer,
                &Response {
                    id,
                    ..Response::default()
                },
            )
            .await?;
            break;
        }

        // Shutdown first, then input, then completions: a `close` stops the helper
        // reading further requests, and an empty `FuturesUnordered` would otherwise
        // report completion immediately and spin.
        let event = tokio::select! {
            biased;
            () = &mut shutdown => Event::Shutdown,
            message = reader.next_message(), if close_id.is_none() => Event::Input(message?),
            response = in_flight.next(), if !in_flight.is_empty() => {
                Event::Response(response.expect("in-flight request was checked"))
            },
        };

        match event {
            Event::Response(response) => write_response(&mut writer, &response).await?,
            Event::Input(None) | Event::Shutdown => {
                in_flight.clear();
                break;
            }
            Event::Input(Some(ProtocolMessage::Invalid(error))) => {
                write_response(
                    &mut writer,
                    &Response {
                        err: error,
                        ..Response::default()
                    },
                )
                .await?;
            }
            Event::Input(Some(ProtocolMessage::Request {
                request,
                encoded_body,
            })) => {
                if request.command == "close" {
                    close_id = Some(request.id);
                } else {
                    in_flight.push(execute_request(
                        &client,
                        &base,
                        &directory,
                        &session_state,
                        request,
                        encoded_body,
                    ));
                }
            }
        }
    }
    finish_session(
        &mut prefetch_task,
        &client,
        &base,
        &manifest_key,
        &session_state,
    )
    .await;
    if options.ephemeral_cache {
        // Best-effort, like `prune_stale_files`: a cleanup failure after a successful
        // build would otherwise exit non-zero, which Go reports as a cache error.
        let _ = tokio::fs::remove_dir_all(&directory).await;
    } else {
        let object_max_age = (options.prune_days > 0)
            .then(|| Duration::from_secs(options.prune_days * 24 * 60 * 60));
        store::prune_stale_files(&directory, std::time::SystemTime::now(), object_max_age).await;
    }
    Ok(())
}

/// Ends the session: stop predicting, then persist what this build used so the next
/// one can prefetch it. Both halves are idempotent — the join handle is taken out of
/// the option and `finalize` drains the usage map — so the close path calling this and
/// then falling through to the same call after the loop costs nothing.
async fn finish_session(
    task: &mut Option<tokio::task::JoinHandle<()>>,
    client: &reqwest::Client,
    base: &reqwest::Url,
    manifest_key: &str,
    state: &SessionState,
) {
    if let Some(task) = task.take() {
        task.abort();
        let _ = task.await;
    }
    session::finalize(client, base, manifest_key, state).await;
}

async fn execute_request(
    client: &reqwest::Client,
    base: &reqwest::Url,
    directory: &Path,
    session: &SessionState,
    request: Request,
    encoded_body: Vec<u8>,
) -> Response {
    let id = request.id;
    let response = match request.command.as_str() {
        "put" => put(client, base, directory, session, request, &encoded_body).await,
        "get" => get(client, base, directory, session, request).await,
        command => Err(anyhow::anyhow!("unsupported command {command}")),
    };
    response.unwrap_or_else(|error| Response {
        id,
        err: error.to_string(),
        ..Response::default()
    })
}

async fn put(
    client: &reqwest::Client,
    base: &reqwest::Url,
    directory: &Path,
    session: &SessionState,
    request: Request,
    encoded_body: &[u8],
) -> anyhow::Result<Response> {
    let body: String = if request.body_size == 0 {
        String::new()
    } else {
        serde_json::from_slice(encoded_body)?
    };
    let body = STANDARD.decode(body)?;
    anyhow::ensure!(
        body.len() as u64 == request.body_size,
        "cacheprog body size mismatch"
    );
    anyhow::ensure!(
        Sha256::digest(&body).as_slice() == request.output_id,
        "cacheprog output digest mismatch"
    );
    let output = hex::encode(&request.output_id);
    let disk_path = store::write_disk_file(directory, &output, &body).await?;
    let action = hex::encode(&request.action_id);
    // One upload per object: the body lives directly under the per-action key, and
    // server-side content addressing preserves dedup across actions. Remote cache
    // failures degrade gracefully so transient server blips never abort `go build`.
    if let Err(error) = remote::send_put(client, base, &remote::go_action_key(&action), body).await
    {
        tracing::debug!(%error, "remote cache PUT failed; continuing with local object");
    }
    session.record_used(action, output, request.body_size);
    Ok(Response {
        id: request.id,
        disk_path,
        ..Response::default()
    })
}

async fn get(
    client: &reqwest::Client,
    base: &reqwest::Url,
    directory: &Path,
    session: &SessionState,
    request: Request,
) -> anyhow::Result<Response> {
    let action = hex::encode(&request.action_id);
    // A manifest-known action whose verified body already sits in the local cache
    // answers with zero requests. The file only exists if something verified it.
    if let Some(entry) = session.manifest_entry(&action) {
        let path = directory.join(&entry.output);
        // If a prefetch worker is actively downloading this exact object right
        // now, wait for it instead of fetching the same bytes twice. Queued but
        // unstarted entries are not marked in-flight so foreground gets never
        // suffer head-of-line blocking behind thousands of speculative prefetches.
        let mut present = store::file_has_size(&path, entry.size).await;
        if !present && let Some(mut pending) = session.download_in_progress(&entry.output) {
            let _ = pending.changed().await;
            present = store::file_has_size(&path, entry.size).await;
        }
        if present {
            store::touch(&path).await;
            // A local answer is still a use: without this the manifest retains the
            // entry against its stale `last_seen`, so the best-predicted actions
            // are the first to age out and the first evicted at the entry cap.
            session.record_used(action, entry.output.clone(), entry.size);
            return Ok(Response {
                id: request.id,
                output_id: hex::decode(&entry.output)?,
                size: entry.size,
                disk_path: store::canonical_path(&path).await?,
                ..Response::default()
            });
        }
    }
    // Remote cache errors degrade to an ordinary cache miss rather than aborting
    // the Go build.
    let response = match remote::send_get(client, base, &remote::go_action_key(&action)).await {
        Ok(Some(response)) => response,
        Ok(None) => {
            return Ok(Response {
                id: request.id,
                miss: true,
                ..Response::default()
            });
        }
        Err(error) => {
            tracing::debug!(%error, "remote cache GET failed; degrading to miss");
            return Ok(Response {
                id: request.id,
                miss: true,
                ..Response::default()
            });
        }
    };
    let etag = response
        .headers()
        .get(reqwest::header::ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let body = match response.bytes().await {
        Ok(body) => body,
        Err(error) => {
            tracing::debug!(%error, "remote cache GET body failed; degrading to miss");
            return Ok(Response {
                id: request.id,
                miss: true,
                ..Response::default()
            });
        }
    };
    // The put-side check guarantees the stored body's hash IS the output ID.
    let output = hex::encode(Sha256::digest(&body));
    if let Some(expected) = etag
        .as_deref()
        .and_then(|etag| etag.trim_matches('"').strip_prefix("sha256:"))
        && expected != output
    {
        // Corruption tripwire: the server's ETag carries the content digest.
        return Ok(Response {
            id: request.id,
            miss: true,
            ..Response::default()
        });
    }
    let disk_path = store::write_disk_file(directory, &output, &body).await?;
    let size = body.len() as u64;
    session.record_used(action, output.clone(), size);
    Ok(Response {
        id: request.id,
        output_id: hex::decode(output)?,
        size,
        disk_path,
        ..Response::default()
    })
}
