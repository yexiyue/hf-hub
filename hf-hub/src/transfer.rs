//! HTTP and Xet ranges with durable checkpoints. The Hub cache lock
//! remains owned by the caller. No paths, credentials or signed URLs are persisted.
use std::fs::File;
use std::io::Read;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use futures::{StreamExt, TryStreamExt};
use sha2::{Digest, Sha256};

use crate::error::{HFError, HFResult};
use crate::progress::Progress;
use crate::repository::pinned::Attempt;

mod http;
pub(crate) use http::{Source as HttpSource, body_url};
mod checkpoint;
mod coverage;
use checkpoint::{Journal, Plan, Writer, checkpoint_path};
#[cfg(test)]
mod tests;
mod xet;
pub(crate) use xet::{Source as XetSource, can_fallback as can_fallback_from_xet, timeout as xet_timeout};

pub(crate) type ChunkStream = std::pin::Pin<Box<dyn futures::Stream<Item = HFResult<(u64, bytes::Bytes)>> + Send>>;

pub(crate) trait RangeSource: Sync {
    fn client(&self) -> &crate::HFClient;
    fn total(&self) -> u64;
    fn etag(&self) -> &str;
    fn payload(&self) -> Option<u64> {
        None
    }
    fn ranges_per_request(&self) -> usize {
        1
    }
    fn stream(&self, start: u64, end: u64)
    -> impl std::future::Future<Output = Result<ChunkStream, RangeError>> + Send;
}

const CHUNK: u64 = 4 * 1024 * 1024;
const CHECKPOINT_BYTES: u64 = 1024 * 1024;
const MAX_CHUNKS: u64 = 262_144;
static CONNECTIONS: OnceLock<Arc<tokio::sync::Semaphore>> = OnceLock::new();
pub(crate) async fn permit() -> HFResult<tokio::sync::OwnedSemaphorePermit> {
    CONNECTIONS
        .get_or_init(|| Arc::new(tokio::sync::Semaphore::new(4)))
        .clone()
        .acquire_owned()
        .await
        .map_err(|_| HFError::malformed_response("download scheduler unavailable"))
}

pub(crate) enum RangeError {
    Unsupported,
    Hub(HFError),
}
impl From<HFError> for RangeError {
    fn from(e: HFError) -> Self {
        Self::Hub(e)
    }
}
impl From<reqwest::Error> for RangeError {
    fn from(e: reqwest::Error) -> Self {
        Self::Hub(e.into())
    }
}

/// Returns false if the server ignores ranges; the caller then uses its normal
/// sequential stream. Every in-flight range is dropped before returning false.
pub(crate) async fn download(
    source: &impl RangeSource,
    path: &Path,
    filename: &str,
    progress: &Option<Progress>,
    force: bool,
) -> HFResult<bool> {
    download_observed(source, path, filename, progress, force, None).await
}
pub(crate) async fn download_observed(
    source: &impl RangeSource,
    path: &Path,
    filename: &str,
    progress: &Option<Progress>,
    force: bool,
    attempt: Option<Attempt>,
) -> HFResult<bool> {
    let total = source.total();
    let etag = attempt.as_ref().map_or_else(|| source.etag(), |a| a.digest.as_str());
    let version = if attempt.is_some() { 2 } else { 1 };
    let saved_path = checkpoint_path(path);
    if force {
        if saved_path.exists() {
            std::fs::remove_file(&saved_path)?;
        }
        File::create(path)?.sync_all()?;
    }
    let count = total.div_ceil(CHUNK);
    if count > MAX_CHUNKS {
        return Err(HFError::InvalidParameter("model has too many download ranges".into()));
    }
    let scope = attempt.as_ref().map(|a| a.identity.clone());
    let existing = if saved_path.try_exists()? {
        let parsed = if std::fs::metadata(&saved_path)?.len() <= 4 * 1024 * 1024 {
            serde_json::from_reader::<_, Plan>(File::open(&saved_path)?).ok()
        } else {
            None
        };
        let file_len = if path.try_exists()? {
            Some(std::fs::metadata(path)?.len())
        } else {
            None
        };
        let valid = parsed.filter(|plan| {
            let Some(len) = file_len else {
                return false;
            };
            (plan.version == version && plan.scope == scope
                || (version == 2 && plan.version == 1 && plan.scope.is_none()))
                && len <= total
                && plan.total == total
                && plan.etag == etag
                && plan.chunk == CHUNK
                && plan.completed.len() == count as usize
                && plan
                    .completed
                    .iter()
                    .enumerate()
                    .all(|(i, &n)| n <= plan.length(i) && (n == 0 || i as u64 * CHUNK + n <= len))
        });
        if valid.is_none() {
            if attempt.is_none() {
                return Err(HFError::malformed_response("invalid download range checkpoint"));
            }
            let quarantine = tempfile::Builder::new()
                .prefix(".unrecognized-")
                .tempdir_in(
                    saved_path
                        .parent()
                        .ok_or_else(|| HFError::malformed_response("missing cache root"))?,
                )?
                .keep();
            std::fs::rename(&saved_path, quarantine.join("checkpoint"))?;
            if file_len.is_some() {
                std::fs::rename(path, quarantine.join("partial"))?;
            }
        }
        valid
    } else {
        None
    };
    let plan = if let Some(mut plan) = existing {
        if plan.version != version {
            plan.version = version;
            plan.scope = scope;
            plan.save(&saved_path)?;
        }
        plan
    } else {
        // An unmarked file may have sparse gaps left by an older Xet writer.
        File::create(path)?.sync_all()?;
        let completed = vec![0; count as usize];
        let plan = Plan {
            version,
            scope,
            total,
            chunk: CHUNK,
            etag: etag.into(),
            completed,
        };
        plan.save(&saved_path)?;
        plan
    };
    let initial: u64 = plan.completed.iter().sum();
    let pending = batches(&plan, source.ranges_per_request());
    let journal = Arc::new(Journal {
        path: saved_path,
        plan: Mutex::new(plan),
        attempt,
        durable: AtomicU64::new(initial),
        observed: AtomicU64::new(initial),
        total,
        progress: progress.clone(),
        filename: filename.into(),
        checkpoint_failed: source.client().inner.checkpoint_failed.clone(),
    });
    journal.emit();
    let mut transfers = futures::stream::iter(pending.into_iter().map(|indices| {
        let journal = journal.clone();
        async move {
            let mut attempt = 0;
            loop {
                match range(source, path, &indices, journal.clone()).await {
                    Err(RangeError::Hub(e))
                        if e.is_transient()
                            && !matches!(&e, HFError::Request { source, .. } if source.is_timeout())
                            && attempt < 2 =>
                    {
                        tokio::time::sleep(Duration::from_millis(250 * (1 << attempt))).await;
                        attempt += 1;
                    },
                    result => return result,
                }
            }
        }
    }))
    .buffer_unordered(source.client().inner.download_connections);
    let observed = journal.attempt.as_ref().filter(|_| source.payload().is_some());
    while let Some(result) = if let Some(attempt) = observed {
        sample_while(transfers.next(), || {
            if source.payload().is_some_and(|n| attempt.update_payload(n)) {
                journal.emit();
            }
        })
        .await
    } else {
        transfers.next().await
    } {
        match result {
            Ok(()) => {},
            Err(RangeError::Unsupported) => {
                drop(transfers);
                // Invalidate recorded prefixes before truncation so a crash cannot leave
                // saved offsets pointing past the new file length.
                {
                    let mut plan = journal.locked()?;
                    plan.completed.fill(0);
                    plan.save(&journal.path)?;
                }
                File::create(path)?.sync_all()?;
                return Ok(false);
            },
            Err(RangeError::Hub(e)) => return Err(e),
        }
    }
    Ok(true)
}

// Keep sampling while reconstruction is pending. Dropping this future
// cancels the timer along with the active streams.
async fn sample_while<T>(next: impl std::future::Future<Output = T>, mut sample: impl FnMut()) -> T {
    tokio::pin!(next);
    loop {
        tokio::select! {
            result = &mut next => {sample();return result},
            () = tokio::time::sleep(Duration::from_millis(100)) => sample(),
        }
    }
}

fn batches(plan: &Plan, maximum: usize) -> Vec<Vec<usize>> {
    let mut batches: Vec<Vec<usize>> = Vec::new();
    for index in 0..plan.completed.len() {
        if plan.completed[index] == plan.length(index) {
            continue;
        }
        if let Some(batch) = batches.last_mut()
            && batch.len() < maximum.max(1)
            && batch.last().is_some_and(|last| *last + 1 == index)
            && plan.completed[index] == 0
        {
            batch.push(index);
        } else {
            batches.push(vec![index]);
        }
    }
    batches
}

async fn range(
    source: &impl RangeSource,
    path: &Path,
    indices: &[usize],
    journal: Arc<Journal>,
) -> Result<(), RangeError> {
    let _permit = permit().await?;
    let (remaining, offset, end) = {
        let plan = journal.locked()?;
        let remaining: Vec<_> = indices
            .iter()
            .copied()
            .filter(|&index| plan.completed[index] != plan.length(index))
            .collect();
        let (Some(&first), Some(&last)) = (remaining.first(), remaining.last()) else {
            return Ok(());
        };
        let offset = first as u64 * plan.chunk + plan.completed[first];
        let end = last as u64 * plan.chunk + plan.length(last) - 1;
        (remaining, offset, end)
    };
    let mut stream = source.stream(offset, end).await?;
    let mut writer = Writer::open(path, &remaining, journal.clone())?;
    let mut received = 0;
    while let Some((position, bytes)) = stream.try_next().await? {
        let chunk_end = position
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| HFError::malformed_response("download fragment offset overflow"))?;
        received += bytes.len() as u64;
        if position < offset || chunk_end > end + 1 || received > end - offset + 1 {
            return Err(HFError::malformed_response("download range exceeded expected length").into());
        }
        if let Some(a) = journal.attempt.as_ref() {
            a.received(bytes.len() as u64);
        }
        writer.write(position, &bytes)?;
    }
    if received != end - offset + 1 || !writer.complete()? {
        return Err(HFError::malformed_response("truncated download range").into());
    }
    writer.save()?;
    Ok(())
}
/// Validate content-addressed large weights before publication. Dropping the
/// future cancels the background hash at the next bounded read.
pub(crate) async fn verify(path: &Path, etag: &str) -> HFResult<()> {
    if etag.len() != 64 || !etag.bytes().all(|c| c.is_ascii_hexdigit()) {
        return Ok(());
    }
    struct Cancel(Arc<AtomicBool>);
    impl Drop for Cancel {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Relaxed);
        }
    }
    let cancel = Cancel(Arc::new(AtomicBool::new(false)));
    let signal = cancel.0.clone();
    let path = path.to_owned();
    let expected = etag.to_ascii_lowercase();
    tokio::task::spawn_blocking(move || {
        let mut f = File::open(path)?;
        let mut hash = Sha256::new();
        let mut bytes = vec![0; 1024 * 1024];
        loop {
            if signal.load(Ordering::Relaxed) {
                return Err(HFError::malformed_response("download verification cancelled"));
            }
            let count = f.read(&mut bytes)?;
            if count == 0 {
                break;
            }
            hash.update(&bytes[..count]);
        }
        if hash.finalize().iter().map(|b| format!("{b:02x}")).collect::<String>() != expected {
            return Err(HFError::malformed_response("download SHA-256 mismatch"));
        }
        Ok(())
    })
    .await
    .map_err(|_| HFError::malformed_response("download verification task failed"))?
}
pub(crate) fn clear_checkpoint(path: &Path) -> HFResult<()> {
    let path = checkpoint_path(path);
    if path.exists() {
        std::fs::remove_file(path)?;
    }
    Ok(())
}
