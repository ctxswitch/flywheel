//! Local content-addressed object directory for `cacheprog`.

use std::{
    path::{Path, PathBuf},
    time::{Duration, SystemTime},
};
use tokio::io::AsyncWriteExt;
use ulid::Ulid;

pub(crate) const TEMPORARY_MAX_AGE: Duration = Duration::from_secs(60 * 60);

pub(crate) async fn cache_directory(
    parent: Option<&Path>,
    ephemeral: bool,
) -> anyhow::Result<PathBuf> {
    let parent = parent
        .map(Path::to_path_buf)
        .unwrap_or_else(std::env::temp_dir);
    let directory = if ephemeral {
        parent.join(format!("flywheel-cacheprog-{}", Ulid::new()))
    } else {
        parent.join("flywheel-cacheprog")
    };
    tokio::fs::create_dir_all(&directory).await?;
    Ok(directory)
}

pub(crate) async fn write_disk_file(
    directory: &Path,
    name: &str,
    body: &[u8],
) -> anyhow::Result<String> {
    let path = directory.join(name);
    if file_has_size(&path, body.len() as u64).await {
        touch(&path).await;
        return canonical_path(&path).await;
    }
    write_atomic(&path, body).await?;
    canonical_path(&path).await
}

/// A fresh temporary path in `parent`, named so `prune_stale_files` recognizes and
/// eventually removes abandoned ones from crashed sessions.
pub(crate) fn temporary_path(parent: &Path) -> PathBuf {
    parent.join(format!(".{}.{}.tmp", Ulid::new(), std::process::id()))
}

async fn write_atomic(path: &Path, body: &[u8]) -> anyhow::Result<()> {
    let parent = path
        .parent()
        .ok_or_else(|| anyhow::anyhow!("cache path has no parent"))?;
    let temporary = temporary_path(parent);
    let mut file = tokio::fs::File::create(&temporary).await?;
    if let Err(error) = file.write_all(body).await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(error.into());
    }
    // `tokio::fs::File::write_all` dispatches writes on the blocking pool; flush
    // before dropping and renaming so the renamed file cannot be truncated.
    if let Err(error) = file.flush().await {
        let _ = tokio::fs::remove_file(&temporary).await;
        return Err(error.into());
    }
    drop(file);
    publish_temporary(&temporary, path).await
}

/// Moves a fully written temporary file into its final place. Losing the rename to a
/// concurrent writer of the same content-addressed object is not a failure: the
/// temporary is dropped and the file that won stands.
pub(crate) async fn publish_temporary(temporary: &Path, path: &Path) -> anyhow::Result<()> {
    if let Err(error) = tokio::fs::rename(temporary, path).await {
        let _ = tokio::fs::remove_file(temporary).await;
        if !tokio::fs::try_exists(path).await? {
            return Err(error.into());
        }
    }
    Ok(())
}

pub(crate) async fn file_has_size(path: &Path, size: u64) -> bool {
    tokio::fs::metadata(path)
        .await
        .is_ok_and(|metadata| metadata.is_file() && metadata.len() == size)
}

pub(crate) async fn canonical_path(path: &Path) -> anyhow::Result<String> {
    Ok(tokio::fs::canonicalize(path)
        .await?
        .to_string_lossy()
        .into_owned())
}

/// Best-effort cleanup at close. `object_max_age` is operator policy (`--prune-days`;
/// `None` keeps objects forever for deployments whose volume lifecycle already
/// bounds growth). Abandoned temp files from crashed sessions are always removed —
/// they are garbage in every deployment.
pub(crate) async fn prune_stale_files(
    directory: &Path,
    now: SystemTime,
    object_max_age: Option<Duration>,
) {
    let Ok(mut entries) = tokio::fs::read_dir(directory).await else {
        return;
    };
    while let Ok(Some(entry)) = entries.next_entry().await {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        let max_age = if name.starts_with('.') && name.ends_with(".tmp") {
            Some(TEMPORARY_MAX_AGE)
        } else {
            object_max_age
        };
        let Some(max_age) = max_age else {
            continue;
        };
        let stale = entry.metadata().await.is_ok_and(|metadata| {
            metadata.is_file()
                && metadata
                    .modified()
                    .ok()
                    .and_then(|modified| now.duration_since(modified).ok())
                    .is_some_and(|age| age > max_age)
        });
        if stale {
            let _ = tokio::fs::remove_file(entry.path()).await;
        }
    }
}

/// Marks a reused object file as live so pruning keeps it, off the async worker
/// thread because `set_modified` is synchronous filesystem I/O.
pub(crate) async fn touch(path: &Path) {
    let path = path.to_path_buf();
    let _ = tokio::task::spawn_blocking(move || {
        if let Ok(file) = std::fs::File::options().write(true).open(path) {
            let _ = file.set_modified(SystemTime::now());
        }
    })
    .await;
}
