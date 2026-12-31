use std::sync::Arc;
use std::time::Duration;

use xet::error::XetError;
use xet::xet_session::{UniqueId, XetFileInfo};
use xet_data::processing::{FileDownloadSession, UnorderedDownloadStream};

use super::{ChunkStream, RangeError, RangeSource};
use crate::HFClient;
use crate::error::{HFError, XetOperation};

pub(crate) struct Source {
    client: HFClient,
    group: Arc<FileDownloadSession>,
    hash: String,
    total: u64,
    etag: String,
}

impl Source {
    pub(crate) fn new(
        client: HFClient,
        group: Arc<FileDownloadSession>,
        hash: String,
        total: u64,
        etag: String,
    ) -> Self {
        Self {
            client,
            group,
            hash,
            total,
            etag,
        }
    }
}

impl Drop for Source {
    fn drop(&mut self) {
        self.group.abort_active_streams();
    }
}

struct Stream {
    inner: UnorderedDownloadStream,
    group: Arc<FileDownloadSession>,
    id: UniqueId,
    first_deadline: Option<tokio::time::Instant>,
}
impl Drop for Stream {
    fn drop(&mut self) {
        self.inner.cancel();
        self.group.unregister_stream_abort_callback(self.id);
    }
}

impl RangeSource for Source {
    fn payload(&self) -> Option<u64> {
        Some(self.group.report().total_transfer_bytes_completed)
    }
    fn ranges_per_request(&self) -> usize {
        usize::MAX
    }
    fn client(&self) -> &HFClient {
        &self.client
    }
    fn total(&self) -> u64 {
        self.total
    }
    fn etag(&self) -> &str {
        &self.etag
    }
    async fn stream(&self, start: u64, end: u64) -> Result<ChunkStream, RangeError> {
        let first_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let (id, stream) = tokio::time::timeout_at(
            first_deadline,
            self.group
                .download_unordered_stream(&XetFileInfo::new(self.hash.clone(), self.total), Some(start..end + 1)),
        )
        .await
        .map_err(|_| HFError::OutputDeadline)?
        .map_err(|e| HFError::xet(XetOperation::StreamDownload, XetError::from(e)))?;
        let stream = Stream {
            inner: stream,
            id,
            group: self.group.clone(),
            first_deadline: Some(first_deadline),
        };
        Ok(Box::pin(futures::stream::try_unfold(stream, move |mut stream| async move {
            let deadline = stream
                .first_deadline
                .take()
                .unwrap_or_else(|| tokio::time::Instant::now() + Duration::from_secs(90));
            let next = wait_for_output(deadline, stream.inner.next())
                .await?
                .map_err(|e| HFError::xet(XetOperation::StreamDownload, XetError::from(e)))?;
            let next = next
                .map(|(offset, bytes)| {
                    // Xet offsets are relative to the requested range, unlike HTTP offsets.
                    let offset = start
                        .checked_add(offset)
                        .ok_or_else(|| HFError::malformed_response("Xet fragment offset overflow"))?;
                    Ok::<_, HFError>(((offset, bytes), stream))
                })
                .transpose()?;
            Ok(next)
        })))
    }
}

pub(crate) fn timeout() -> HFError {
    HFError::xet(XetOperation::StreamDownload, XetError::Timeout("Xet request timed out".into()))
}

pub(crate) fn can_fallback(error: &HFError) -> bool {
    match error {
        HFError::OutputDeadline => true,
        HFError::Xet { source, .. } => source.downcast_ref::<XetError>().is_some_and(|error| {
            matches!(
                error,
                XetError::Network(_)
                    | XetError::Timeout(_)
                    | XetError::NotFound(_)
                    | XetError::Configuration(_)
                    | XetError::Authentication(_)
            )
        }),
        HFError::RepoNotFound { .. } | HFError::EntryNotFound { .. } | HFError::Json(_) => true,
        HFError::Http { context } => matches!(context.status.as_u16(), 404 | 405 | 410 | 501) || error.is_transient(),
        _ => error.is_transient(),
    }
}

async fn wait_for_output<T>(
    deadline: tokio::time::Instant,
    next: impl std::future::Future<Output = T>,
) -> Result<T, HFError> {
    tokio::time::timeout_at(deadline, next)
        .await
        .map_err(|_| HFError::OutputDeadline)
}

#[cfg(test)]
mod tests {
    use super::{can_fallback, wait_for_output};
    use crate::error::HFError;

    #[tokio::test(start_paused = true)]
    async fn output_deadline_is_distinct_from_network_timeout() {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(90);
        let error = wait_for_output(deadline, std::future::pending::<()>()).await.unwrap_err();
        assert!(matches!(error, HFError::OutputDeadline));
        assert!(can_fallback(&error));
        assert!(!can_fallback(&HFError::IntegrityMismatch));
    }

    #[tokio::test(start_paused = true)]
    async fn transfer_samples_do_not_extend_the_output_deadline() {
        use tokio::time::{Duration, Instant};
        let start = Instant::now();
        let deadline = start + Duration::from_secs(30);
        let mut observed = Vec::new();
        let result = crate::transfer::sample_while(wait_for_output(deadline, std::future::pending::<()>()), || {
            observed.push(start.elapsed().as_millis());
        })
        .await;
        assert!(matches!(result, Err(HFError::OutputDeadline)));
        assert!(observed.len() > 200);
        assert!(observed[0] < 1000);
        assert_eq!(observed.last(), Some(&30000));
        assert!(observed.windows(2).all(|pair| pair[0] <= pair[1]));
        assert!(can_fallback(&super::timeout()));
        assert!(!matches!(super::timeout(), HFError::OutputDeadline));
    }
}
