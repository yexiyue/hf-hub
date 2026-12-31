//! Manifest-bound native transfers. Only verified content may become visible in the Hub cache.
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use reqwest::{StatusCode, Url};
use sha1::Sha1;
use sha2::{Digest, Sha256};
use tokio::io::AsyncReadExt;

use super::files::{extract_commit_hash, extract_etag, extract_file_size, extract_xet_hash};
use super::{HFRepository, RepoType};
use crate::cache::storage as cache;
use crate::error::{HFError, HFResult, NotFoundContext};
use crate::transfer::{self, HttpSource};

mod platform;
pub use platform::{Platform, PlatformFile};

/// A trusted immutable model file. The optional Git object id is for ordinary
/// Git blobs. LFS weights use the manifest SHA-256 as the content address.
#[derive(Clone, Copy)]
pub struct PinnedFile<'a> {
    pub revision: &'a str,
    pub filename: &'a str,
    pub size: u64,
    pub sha256: &'a str,
    pub git_blob: Option<&'a str>,
}

#[derive(Clone, Copy, Default)]
pub struct PinnedOptions {
    pub allow_plain_http: bool,
    pub use_xet: bool,
    pub http_fallback: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Phase {
    Connecting,
    Xet,
    Http,
    Verifying,
    Publishing,
    Complete,
}

/// Absolute per-file counters. Network counts HTTP body bytes or the Xet
/// session's reported transfer payload, excluding headers and protocol overhead.
/// This is not wire usage and can differ from reconstructed length.
#[derive(Clone, Copy, Debug)]
pub struct Sample {
    /// Named platform for the current payload, absent for the configured Hub.
    pub platform: Option<Platform>,
    pub phase: Phase,
    pub attempt: u32,
    pub network: Option<u64>,
    pub covered: u64,
    pub durable: u64,
    pub verified: u64,
    pub output_timeout: bool,
}

#[derive(Clone)]
pub(crate) struct Attempt {
    pub(crate) digest: String,
    pub(crate) identity: String,
    network: Arc<AtomicU64>,
    sample: Sample,
    observe: Arc<dyn Fn(Sample) + Send + Sync>,
}
impl Attempt {
    fn begin(&self, phase: Phase, output_timeout: bool) -> Self {
        Self {
            digest: self.digest.clone(),
            identity: self.identity.clone(),
            network: Arc::new(AtomicU64::new(0)),
            observe: self.observe.clone(),
            sample: Sample {
                phase,
                platform: None,
                attempt: self.sample.attempt + 1,
                output_timeout,
                network: (phase == Phase::Http).then_some(0),
                ..self.sample
            },
        }
    }
    pub(crate) fn update_payload(&self, bytes: u64) -> bool {
        self.network.fetch_max(bytes, Ordering::Relaxed) < bytes
    }
    fn payload(&self) -> Option<u64> {
        self.sample.network.map(|_| self.network.load(Ordering::Relaxed))
    }
    pub(crate) fn received(&self, count: u64) {
        if self.sample.phase == Phase::Http {
            self.network.fetch_add(count, Ordering::Relaxed);
        }
    }
    pub(crate) fn emit(&self, covered: u64, durable: u64) {
        (self.observe)(Sample {
            covered,
            durable,
            network: self.payload(),
            ..self.sample
        });
    }
}

struct Resolved {
    body: String,
    etag: String,
    plain: bool,
    xet: Option<String>,
}

fn hex(digest: &[u8]) -> String {
    digest.iter().map(|b| format!("{b:02x}")).collect()
}

fn validate(file: PinnedFile<'_>, owner: &str, name: &str, endpoint: &str) -> HFResult<()> {
    let base = Url::parse(endpoint)?;
    if ![owner, name]
        .iter()
        .all(|s| !matches!(*s, "" | "." | "..") && s.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c)))
        || !cache::is_commit_hash(file.revision)
        || file
            .filename
            .split('/')
            .any(|s| matches!(s, "" | "." | "..") || s.contains(['\\', ':', '\0']))
        || file.size == 0
        || file.sha256.len() != 64
        || !file.sha256.bytes().all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
        || file.git_blob.is_some_and(|id| !cache::is_commit_hash(id))
        || !matches!(base.scheme(), "http" | "https")
        || !base.username().is_empty()
        || base.password().is_some()
        || base.fragment().is_some()
        || base.query().is_some()
    {
        return Err(HFError::InvalidParameter("invalid pinned file or endpoint".into()));
    }
    Ok(())
}

impl<T: RepoType> HFRepository<T> {
    async fn pinned_source(&self, file: PinnedFile<'_>, url: &str, compat: bool) -> HFResult<Resolved> {
        let client = &self.hf_client;
        let response = if compat {
            let mut current = Url::parse(url)?;
            let mut hops = 0;
            loop {
                let response = client
                    .no_redirect_client()
                    .head(current.clone())
                    .header(reqwest::header::ACCEPT_ENCODING, "identity")
                    .send()
                    .await?;
                if !response.status().is_redirection()
                    || (extract_commit_hash(&response).is_some() && extract_etag(&response).is_some())
                {
                    break response;
                }
                let next = Url::parse(&transfer::body_url(&response)?)?;
                if next.origin() != current.origin() || hops >= 10 {
                    return Err(HFError::malformed_response("unsupported file redirect"));
                }
                current = next;
                hops += 1;
            }
        } else {
            client.head_with_metadata_redirects(url, &client.auth_headers()).await?
        };
        let status = response.status();
        let no_head = compat && matches!(status, StatusCode::METHOD_NOT_ALLOWED | StatusCode::NOT_IMPLEMENTED);
        if !no_head && !status.is_success() && !status.is_redirection() {
            client.check_response(response, None, NotFoundContext::Generic).await?;
            return Err(HFError::malformed_response("invalid file response"));
        }
        let commit = extract_commit_hash(&response);
        let etag = extract_etag(&response);
        if !no_head
            && (commit.as_deref().is_some_and(|s| s != file.revision)
                || ((!status.is_redirection() || response.headers().contains_key("x-linked-size"))
                    && extract_file_size(&response).is_some_and(|n| n != file.size)))
        {
            return Err(HFError::IntegrityMismatch);
        }
        if no_head || commit.is_none() || etag.is_none() {
            if !compat {
                return Err(HFError::malformed_response("missing pinned Hub metadata"));
            }
            return Ok(Resolved {
                body: response.url().to_string(),
                etag: file.git_blob.unwrap_or(file.sha256).into(),
                plain: true,
                xet: None,
            });
        }
        let etag = etag.ok_or_else(|| HFError::malformed_response("missing pinned etag"))?;
        if etag != file.sha256 && !cache::is_commit_hash(&etag) || file.git_blob.is_some_and(|v| v != etag) {
            return Err(HFError::IntegrityMismatch);
        }
        Ok(Resolved {
            body: transfer::body_url(&response)?,
            etag,
            plain: false,
            xet: extract_xet_hash(&response),
        })
    }

    /// Fetch a pinned file using a synchronous nonblocking observer. Generic Hub
    /// downloads retain their original metadata requirements.
    pub async fn download_pinned(
        &self,
        file: PinnedFile<'_>,
        options: PinnedOptions,
        observe: impl Fn(Sample) + Send + Sync + 'static,
    ) -> HFResult<PathBuf> {
        self.download_pinned_with_platforms(file, options, &[], observe).await
    }

    /// Race vetted anonymous weight routes, retaining the original Hub identity and
    /// resuming from the same journal on another route or the configured Hub.
    pub async fn download_pinned_with_platforms(
        &self,
        file: PinnedFile<'_>,
        options: PinnedOptions,
        routes: &[PlatformFile<'_>],
        observe: impl Fn(Sample) + Send + Sync + 'static,
    ) -> HFResult<PathBuf> {
        let routed = !routes.is_empty();
        let client = &self.hf_client;
        validate(file, &self.owner, &self.name, client.endpoint())?;
        if !client.cache_enabled()
            || ((routed || options.allow_plain_http) && !client.inner.explicit_anonymous)
            || (routed && file.git_blob.is_some())
        {
            return Err(HFError::InvalidParameter("pinned file requires cache and anonymous compatibility".into()));
        }
        let mut attempt = Attempt {
            digest: file.sha256.into(),
            identity: hex(&Sha256::digest(format!(
                "{}\0{}\0{}\0{}",
                self.repo_path(),
                file.revision,
                file.filename,
                file.sha256
            ))),
            network: Arc::new(AtomicU64::new(0)),
            sample: Sample {
                attempt: 0,
                platform: None,
                phase: Phase::Connecting,
                network: None,
                covered: 0,
                durable: 0,
                verified: 0,
                output_timeout: false,
            },
            observe: Arc::new(observe),
        };
        attempt.emit(0, 0);
        let url = client.download_url(self.repo_type.url_prefix(), &self.repo_path(), file.revision, file.filename)?;
        let primary = if routed {
            None
        } else {
            Some(self.pinned_source(file, &url, options.allow_plain_http).await?)
        };
        let root = client.cache_dir();
        let repo = cache::repo_folder_name(&self.repo_path(), self.repo_type.plural());
        let key = primary.as_ref().map_or(file.sha256, |s| s.etag.as_str());
        let blob = cache::blob_path(root, &repo, key);
        let snapshot = cache::snapshot_path(root, &repo, file.revision, file.filename);
        let part = blob.with_file_name(format!("{key}.incomplete"));
        let lock = cache::lock_path(root, &repo, key);
        for path in [
            &blob,
            &lock,
            &part,
            &part.with_extension("incomplete.ranges.json"),
            &snapshot,
        ] {
            safe_path(root, path, path == &snapshot)?;
        }
        let _guard = cache::acquire_lock(root, &repo, key).await?;
        let git = cache::is_commit_hash(key).then_some(key);
        let hit = blob.try_exists()? && verify(&blob, file, git, &attempt).await?;
        if !hit {
            if !routed || !platform::download(client, file, routes, &part, &mut attempt).await? {
                let resolved = match &primary {
                    Some(source) => source,
                    None => &self.pinned_source(file, &url, options.allow_plain_http).await?,
                };
                if resolved.etag != key {
                    return Err(HFError::IntegrityMismatch);
                }
                if let Some(hash) = resolved.xet.clone().filter(|_| options.use_xet) {
                    attempt = attempt.begin(Phase::Xet, false);
                    attempt.emit(0, 0);
                    let result = async {
                        let source = tokio::time::timeout(
                            Duration::from_secs(15),
                            self.resumable_xet_source(file.revision, hash, file.size, key.to_owned()),
                        )
                        .await
                        .map_err(|_| transfer::xet_timeout())??;
                        attempt.sample.network = Some(0);
                        transfer::download_observed(&source, &part, file.filename, &None, false, Some(attempt.clone()))
                            .await
                    }
                    .await;
                    match result {
                        Ok(true) => {},
                        Err(error)
                            if options.http_fallback
                                && !client.download_checkpoint_failed()
                                && transfer::can_fallback_from_xet(&error) =>
                        {
                            tracing::warn!("Xet unavailable; falling back to HTTP with saved range checkpoints");
                            attempt = attempt.begin(Phase::Http, matches!(error, HFError::OutputDeadline));
                        },
                        Err(error) => return Err(error),
                        Ok(false) => return Err(HFError::malformed_response("unexpected Xet range response")),
                    }
                } else {
                    attempt = attempt.begin(Phase::Http, false);
                }
                if attempt.sample.phase == Phase::Http {
                    let mut source =
                        HttpSource::new(client.clone(), url, resolved.body.clone(), file.size, key.to_owned());
                    source.plain = resolved.plain;
                    if !transfer::download_observed(&source, &part, file.filename, &None, false, Some(attempt.clone()))
                        .await?
                    {
                        source.sequential = true;
                        attempt = attempt.begin(Phase::Http, false);
                        if !transfer::download_observed(
                            &source,
                            &part,
                            file.filename,
                            &None,
                            true,
                            Some(attempt.clone()),
                        )
                        .await?
                        {
                            return Err(HFError::malformed_response("sequential file response invalid"));
                        }
                    }
                }
            }
            if client.download_checkpoint_failed() {
                return Err(HFError::Io(std::io::Error::other("checkpoint failed")));
            }
            if !verify(&part, file, git, &attempt).await? {
                transfer::clear_checkpoint(&part)?;
                return Err(HFError::IntegrityMismatch);
            }
            (attempt.observe)(Sample {
                phase: Phase::Publishing,
                network: attempt.payload(),
                covered: file.size,
                durable: file.size,
                verified: file.size,
                ..attempt.sample
            });
            std::fs::rename(&part, &blob)?;
            transfer::clear_checkpoint(&part)?;
        }
        publish(&blob, &snapshot)?;
        (attempt.observe)(Sample {
            phase: Phase::Complete,
            network: attempt.payload(),
            covered: file.size,
            durable: file.size,
            verified: file.size,
            ..attempt.sample
        });
        Ok(snapshot)
    }
}

fn safe_path(root: &Path, path: &Path, snapshot: bool) -> HFResult<()> {
    let mut current = root.to_owned();
    let relative = path
        .strip_prefix(root)
        .map_err(|_| HFError::InvalidParameter("invalid cache path".into()))?;
    for part in relative.components() {
        current.push(part);
        match current.symlink_metadata() {
            Ok(m) if m.is_symlink() && !(snapshot && current == path) => {
                return Err(HFError::InvalidParameter("unexpected link in cache path".into()));
            },
            Ok(_) => {},
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => break,
            Err(e) => return Err(e.into()),
        }
    }
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    Ok(())
}

async fn verify(path: &Path, file: PinnedFile<'_>, git: Option<&str>, attempt: &Attempt) -> HFResult<bool> {
    let mut input = tokio::fs::File::open(path).await?;
    if input.metadata().await?.len() != file.size {
        return Ok(false);
    }
    let mut digest = Sha256::new();
    let mut object = git.map(|_| Sha1::new().chain_update(format!("blob {}\0", file.size)));
    let mut buf = vec![0; 1024 * 1024];
    let mut verified = 0;
    loop {
        (attempt.observe)(Sample {
            phase: Phase::Verifying,
            covered: file.size,
            durable: file.size,
            verified,
            network: attempt.payload(),
            ..attempt.sample
        });
        let n = input.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        verified += n as u64;
        if verified > file.size {
            return Ok(false);
        }
        digest.update(&buf[..n]);
        if let Some(git) = object.as_mut() {
            git.update(&buf[..n]);
        }
    }
    Ok(verified == file.size
        && hex(&digest.finalize()) == file.sha256
        && object.is_none_or(|obj| Some(hex(&obj.finalize()).as_str()) == git))
}

fn publish(blob: &Path, snapshot: &Path) -> HFResult<()> {
    let parent = snapshot
        .parent()
        .ok_or_else(|| HFError::InvalidParameter("invalid snapshot".into()))?;
    let temp = tempfile::tempdir_in(parent)?;
    let staged = temp.path().join("verified");
    #[cfg(unix)]
    {
        let relative =
            pathdiff::diff_paths(blob, parent).ok_or_else(|| HFError::InvalidParameter("invalid blob path".into()))?;
        std::os::unix::fs::symlink(relative, &staged)?;
    }
    #[cfg(not(unix))]
    std::fs::copy(blob, &staged)?;
    std::fs::rename(staged, snapshot)?;
    Ok(())
}

#[cfg(test)]
mod tests;
