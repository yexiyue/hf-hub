use std::collections::HashMap;
use std::fs::{File, OpenOptions};
use std::io::{Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};

use super::CHECKPOINT_BYTES;
use super::coverage::Coverage;
use crate::error::{HFError, HFResult};
use crate::progress::{DownloadEvent, EmitEvent, FileProgress, FileStatus, Progress};

pub(super) fn checkpoint_path(path: &Path) -> PathBuf {
    PathBuf::from(format!("{}.ranges.json", path.display()))
}
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Plan {
    pub(super) version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) scope: Option<String>,
    pub(super) total: u64,
    pub(super) chunk: u64,
    pub(super) etag: String,
    pub(super) completed: Vec<u64>,
}
impl Plan {
    pub(super) fn length(&self, index: usize) -> u64 {
        self.chunk.min(self.total - index as u64 * self.chunk)
    }
    pub(super) fn save(&self, path: &Path) -> HFResult<()> {
        let mut temp = tempfile::NamedTempFile::new_in(path.parent().unwrap_or(Path::new(".")))?;
        serde_json::to_writer(&mut temp, self)?;
        temp.as_file_mut().sync_all()?;
        temp.persist(path).map_err(|e| e.error)?;
        #[cfg(unix)]
        File::open(path.parent().unwrap_or(Path::new(".")))?.sync_all()?;
        Ok(())
    }
}
pub(super) struct Journal {
    pub(super) path: PathBuf,
    pub(super) plan: Mutex<Plan>,
    pub(super) attempt: Option<super::Attempt>,
    pub(super) durable: AtomicU64,
    pub(super) observed: AtomicU64,
    pub(super) total: u64,
    pub(super) progress: Option<Progress>,
    pub(super) filename: String,
    pub(super) checkpoint_failed: Arc<AtomicBool>,
}
impl Journal {
    pub(super) fn locked(&self) -> HFResult<std::sync::MutexGuard<'_, Plan>> {
        self.plan
            .lock()
            .map_err(|_| HFError::Io(std::io::Error::other("download checkpoint unavailable")))
    }
    pub(super) fn emit(&self) {
        if let Some(a) = &self.attempt {
            a.emit(self.observed.load(Ordering::Relaxed), self.durable.load(Ordering::Relaxed));
        }
        self.progress.emit(DownloadEvent::Progress {
            files: vec![FileProgress {
                filename: self.filename.clone(),
                bytes_completed: self.observed.load(Ordering::Relaxed),
                total_bytes: self.total,
                status: FileStatus::InProgress,
            }],
        });
    }
}
pub(super) struct Writer {
    file: File,
    coverage: HashMap<usize, Coverage>,
    journal: Arc<Journal>,
    written: u64,
    last_save: Instant,
}
impl Writer {
    pub(super) fn open(path: &Path, indices: &[usize], journal: Arc<Journal>) -> HFResult<Self> {
        let plan = journal.locked()?;
        let coverage = indices
            .iter()
            .map(|&index| (index, Coverage::new(plan.completed[index])))
            .collect();
        let file = OpenOptions::new().create(true).truncate(false).write(true).open(path)?;
        drop(plan);
        Ok(Self {
            file,
            coverage,
            journal,
            written: 0,
            last_save: Instant::now(),
        })
    }
    pub(super) fn save(&mut self) -> HFResult<()> {
        if self.written == 0 {
            return Ok(());
        }
        self.file.sync_data()?;
        let mut plan = self.journal.locked()?;
        for (&index, coverage) in &self.coverage {
            plan.completed[index] = coverage.prefix();
        }
        plan.save(&self.journal.path)?;
        self.journal.durable.store(plan.completed.iter().sum(), Ordering::Relaxed);
        drop(plan);
        if self.journal.attempt.is_some() {
            self.journal.emit();
        }
        self.written = 0;
        self.last_save = Instant::now();
        Ok(())
    }
    pub(super) fn complete(&self) -> HFResult<bool> {
        let plan = self.journal.locked()?;
        Ok(self
            .coverage
            .iter()
            .all(|(&index, coverage)| coverage.prefix() == plan.length(index)))
    }
    pub(super) fn write(&mut self, mut offset: u64, mut bytes: &[u8]) -> HFResult<()> {
        self.file.seek(SeekFrom::Start(offset))?;
        self.file.write_all(bytes)?;
        self.written += bytes.len() as u64;
        while !bytes.is_empty() {
            let index = (offset / super::CHUNK) as usize;
            let start = offset % super::CHUNK;
            let count = bytes.len().min((super::CHUNK - start) as usize);
            let coverage = self
                .coverage
                .get_mut(&index)
                .ok_or_else(|| HFError::malformed_response("download fragment outside its planned range"))?;
            let increment = coverage.insert(start, start + count as u64)?;
            self.journal.observed.fetch_add(increment, Ordering::Relaxed);
            bytes = &bytes[count..];
            offset += count as u64;
        }
        self.journal.emit();
        if self.written >= CHECKPOINT_BYTES || self.last_save.elapsed() >= Duration::from_secs(1) {
            self.save()?;
        }
        Ok(())
    }
}
impl Drop for Writer {
    fn drop(&mut self) {
        if let Err(error) = self.save() {
            self.journal.checkpoint_failed.store(true, Ordering::Relaxed);
            tracing::error!(%error, "range checkpoint failed");
        }
    }
}
