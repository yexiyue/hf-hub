//! Anonymous, manifest-bound file routes. A resolved CDN URL lives only for this attempt.
use std::path::Path;
use std::time::Duration;

use futures::stream::{FuturesUnordered, StreamExt, TryStreamExt};
use reqwest::{Client, Response, StatusCode, Url, header};
use serde_json::json;
use sha2::{Digest, Sha256};

use super::{Attempt, Phase, PinnedFile, hex};
use crate::HFClient;
use crate::error::{HFError, HFResult};
use crate::transfer::{self, ChunkStream, RangeError, RangeSource};

const OFFSET: u64 = 8 * 1024 * 1024;
const SAMPLE: usize = 64 * 1024;
const LFS: &str = "application/vnd.git-lfs+json";

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Deserialize)]
pub enum Platform {
    ModelScope,
    GitCode,
    Modelers,
}

/// A trusted mapping supplied by the caller. The sample covers 64 KiB starting at 8 MiB.
#[derive(Clone, Copy, serde::Deserialize)]
pub struct PlatformFile<'a> {
    pub platform: Platform,
    pub repo: &'a str,
    pub revision: &'a str,
    pub filename: &'a str,
    pub sample_sha256: &'a str,
}

impl Platform {
    fn accepts(self, url: &Url) -> bool {
        let host = match self {
            Self::ModelScope => "cdn-lfs-cn-1.modelscope.cn",
            Self::GitCode => "lfs-ai-cdn.gitcode.com",
            Self::Modelers => "cdn.modelers.cn",
        };
        url.scheme() == "https"
            && url.host_str() == Some(host)
            && url.port().is_none()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none()
    }
}

impl PlatformFile<'_> {
    fn endpoint(&self) -> Option<Url> {
        let (owner, name) = self.repo.split_once('/')?;
        if !crate::cache::storage::is_commit_hash(self.revision)
            || ![owner, name].into_iter().chain(self.filename.split('/')).all(|p| {
                !matches!(p, "" | "." | "..") && p.bytes().all(|c| c.is_ascii_alphanumeric() || b"-_.".contains(&c))
            })
        {
            return None;
        }
        let repo = self.repo;
        let rev = self.revision;
        let path = self.filename;
        let url = match self.platform {
            Platform::ModelScope => format!("https://modelscope.cn/models/{repo}/resolve/{rev}/{path}"),
            Platform::GitCode => format!("https://gitcode.com/hf_mirrors/{repo}.git/info/lfs/objects/batch"),
            Platform::Modelers => format!("https://modelers.cn/api/v1/file/{repo}/{rev}/media/{path}"),
        };
        Url::parse(&url).ok()
    }

    async fn resolve(&self, http: &Client, file: PinnedFile<'_>) -> Option<Url> {
        let endpoint = self.endpoint()?;
        let url = if self.platform == Platform::GitCode {
            // The LFS object is pinned by oid and length, independently of the mirror branch tip.
            let response = http
                .post(endpoint)
                .header(header::ACCEPT, LFS)
                .header(header::CONTENT_TYPE, LFS)
                .json(&json!({"operation":"download", "transfers":["basic"],
                    "objects":[{"oid":file.sha256,"size":file.size}]}))
                .send()
                .await
                .ok()?;
            if response.status() != StatusCode::OK {
                return None;
            }
            lfs_url(&bounded(response).await?, file)?
        } else {
            let response = request(http, endpoint, OFFSET, OFFSET + SAMPLE as u64 - 1).await?;
            if !response.status().is_redirection() {
                return None;
            }
            Url::parse(&transfer::body_url(&response).ok()?).ok()?
        };
        self.platform.accepts(&url).then_some(url)
    }

    async fn probe(&self, http: &Client, file: PinnedFile<'_>) -> Option<Url> {
        let _permit = transfer::permit().await.ok()?;
        let url = self.resolve(http, file).await?;
        let end = OFFSET + SAMPLE as u64 - 1;
        let response = request(http, url.clone(), OFFSET, end).await?;
        if !valid(&response, OFFSET, end, file.size) {
            return None;
        }
        let data = bounded(response).await?;
        (data.len() == SAMPLE && hex(&Sha256::digest(data)) == self.sample_sha256).then_some(url)
    }
}

fn lfs_url(body: &[u8], file: PinnedFile<'_>) -> Option<Url> {
    let object: serde_json::Value = serde_json::from_slice(body).ok()?;
    let [entry] = object["objects"].as_array()?.as_slice() else {
        return None;
    };
    if entry["oid"] != file.sha256 || entry["size"].as_u64()? != file.size || entry.get("error").is_some() {
        return None;
    }
    Url::parse(entry["actions"]["download"]["href"].as_str()?).ok()
}

async fn bounded(mut response: Response) -> Option<Vec<u8>> {
    let mut data = Vec::new();
    while let Some(bytes) = response.chunk().await.ok()? {
        if bytes.len() > SAMPLE - data.len() {
            return None;
        }
        data.extend_from_slice(&bytes);
    }
    Some(data)
}

async fn request(http: &Client, url: Url, start: u64, end: u64) -> Option<Response> {
    http.get(url)
        .header(header::ACCEPT_ENCODING, "identity")
        .header(header::RANGE, format!("bytes={start}-{end}"))
        .send()
        .await
        .ok()
}

fn valid(response: &Response, start: u64, end: u64, size: u64) -> bool {
    response.status() == StatusCode::PARTIAL_CONTENT
        && response.headers().get(header::CONTENT_ENCODING).is_none_or(|v| v == "identity")
        && response.content_length().is_none_or(|len| len == end - start + 1)
        && response
            .headers()
            .get(header::CONTENT_RANGE)
            .is_some_and(|v| v == format!("bytes {start}-{end}/{size}").as_str())
}

struct Source<'a> {
    platform: Platform,
    client: &'a HFClient,
    http: &'a Client,
    url: Url,
    file: PinnedFile<'a>,
}

fn unavailable() -> HFError {
    HFError::malformed_response("platform range unavailable")
}

impl RangeSource for Source<'_> {
    fn client(&self) -> &HFClient {
        self.client
    }
    fn total(&self) -> u64 {
        self.file.size
    }
    fn etag(&self) -> &str {
        self.file.sha256
    }

    async fn stream(&self, start: u64, end: u64) -> Result<ChunkStream, RangeError> {
        let response = request(self.http, self.url.clone(), start, end).await.ok_or_else(unavailable)?;
        // Never let an ignored Range invalidate another source's saved prefixes.
        if !valid(&response, start, end, self.file.size) {
            return Err(unavailable().into());
        }
        let mut offset = start;
        Ok(Box::pin(
            response
                .bytes_stream()
                .map_ok(move |bytes| {
                    let position = offset;
                    offset += bytes.len() as u64;
                    (position, bytes)
                })
                .map_err(|_| unavailable()),
        ))
    }
}

async fn attempt_source(source: &Source<'_>, path: &Path, attempt: &mut Attempt) -> HFResult<bool> {
    *attempt = attempt.begin(Phase::Http, false);
    attempt.sample.platform = Some(source.platform);
    let result =
        transfer::download_observed(source, path, source.file.filename, &None, false, Some(attempt.clone())).await;
    if source.client.download_checkpoint_failed() {
        return Err(HFError::Io(std::io::Error::other("checkpoint failed")));
    }
    match result {
        Err(HFError::MalformedResponse { .. }) => Ok(false),
        other => other,
    }
}

pub(super) async fn download(
    client: &HFClient,
    file: PinnedFile<'_>,
    routes: &[PlatformFile<'_>],
    path: &Path,
    attempt: &mut Attempt,
) -> HFResult<bool> {
    if file.size < OFFSET + SAMPLE as u64 || routes.len() > 3 {
        return Ok(false);
    }
    let http = Client::builder()
        .user_agent("talechime-hf-hub/1.0")
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(8))
        .read_timeout(Duration::from_secs(20))
        .build()?;
    let mut remaining = routes.to_vec();
    while !remaining.is_empty() {
        let Some((platform, url)) = select(&http, file, &mut remaining).await else {
            break;
        };
        tracing::debug!(?platform, "selected pinned platform");
        if attempt_source(
            &Source {
                client,
                platform,
                http: &http,
                url,
                file,
            },
            path,
            attempt,
        )
        .await?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

async fn select(http: &Client, file: PinnedFile<'_>, remaining: &mut Vec<PlatformFile<'_>>) -> Option<(Platform, Url)> {
    let mut race = remaining
        .iter()
        .copied()
        .map(|route| async move {
            let result = tokio::time::timeout(Duration::from_secs(10), route.probe(http, file)).await;
            (route.platform, result.ok().flatten())
        })
        .collect::<FuturesUnordered<_>>();
    while let Some((platform, result)) = race.next().await {
        remaining.retain(|r| r.platform != platform);
        if let Some(url) = result {
            return Some((platform, url));
        }
    }
    None
}
#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use reqwest::{Client, Url};
    use serde_json::json;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use super::{Attempt, Phase, Platform, PlatformFile, Source, attempt_source, lfs_url};
    use crate::HFClient;
    use crate::repository::pinned::{PinnedFile, Sample};

    const FILE: PinnedFile<'static> = PinnedFile {
        revision: "012345678901234567890123456789abcdefabcd",
        filename: "test.bin",
        size: 3,
        sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
        git_blob: None,
    };

    #[test]
    fn constrain_platform_routes_and_lfs_identity() {
        let route = PlatformFile {
            platform: Platform::ModelScope,
            repo: "a/b",
            revision: FILE.revision,
            filename: "model/weights.onnx",
            sample_sha256: FILE.sha256,
        };
        assert!(route.endpoint().unwrap().path().ends_with("/model/weights.onnx"));
        assert!(
            PlatformFile {
                filename: "../escape",
                ..route
            }
            .endpoint()
            .is_none()
        );
        assert!(
            PlatformFile {
                revision: "main",
                ..route
            }
            .endpoint()
            .is_none()
        );
        let target = "https://lfs-ai-cdn.gitcode.com/file?expires=123";
        let mut payload = json!({"objects":[{"oid":FILE.sha256,"size":3,"actions":{"download":{"href":target}}}]});
        assert!(Platform::GitCode.accepts(&lfs_url(payload.to_string().as_bytes(), FILE).unwrap()));
        payload["objects"][0]["size"] = json!(4);
        assert!(lfs_url(payload.to_string().as_bytes(), FILE).is_none());
        payload["objects"][0]["size"] = json!(3);
        payload["objects"][0]["oid"] = json!("another");
        assert!(lfs_url(payload.to_string().as_bytes(), FILE).is_none());
        for bad in [
            "http://lfs-ai-cdn.gitcode.com",
            "https://lfs-ai-cdn.gitcode.com.example.org",
            "https://user@lfs-ai-cdn.gitcode.com",
            "https://lfs-ai-cdn.gitcode.com:8443",
            "https://cdn.modelers.cn",
        ] {
            assert!(!Platform::GitCode.accepts(&Url::parse(bad).unwrap()));
        }
    }

    async fn serve(range: &'static str, reply: &'static str) -> Url {
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = server.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = server.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(stream.read_u8().await.unwrap());
            }
            let request = String::from_utf8(bytes).unwrap().to_lowercase();
            assert!(request.contains(range));
            assert!(!request.contains("authorization:"));
            stream.write_all(reply.as_bytes()).await.unwrap();
        });
        Url::parse(&format!("http://{addr}/test")).unwrap()
    }

    #[tokio::test]
    async fn interrupted_platform_preserves_prefix_across_bad_range_and_new_host() {
        let tmp = tempfile::tempdir().unwrap();
        let part = tmp.path().join("weight.incomplete");
        let client = HFClient::builder().cache_dir(tmp.path()).maybe_token(None).build().unwrap();
        let http = Client::new();
        let mut attempt = Attempt {
            digest: FILE.sha256.into(),
            identity: "same-file".into(),
            network: Default::default(),
            sample: Sample {
                platform: None,
                phase: Phase::Connecting,
                attempt: 0,
                network: None,
                covered: 0,
                durable: 0,
                verified: 0,
                output_timeout: false,
            },
            observe: Arc::new(|_| {}),
        };
        let mut source = Source {
            platform: Platform::ModelScope,
            client: &client,
            http: &http,
            file: FILE,
            url: serve(
                "bytes=0-2",
                "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nConnection: close\r\n\r\na",
            )
            .await,
        };
        assert!(!attempt_source(&source, &part, &mut attempt).await.unwrap());
        assert_eq!(std::fs::read(&part).unwrap(), b"a");
        source.url = serve("bytes=1-2", "HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nxxx").await;
        assert!(!attempt_source(&source, &part, &mut attempt).await.unwrap());
        assert_eq!(std::fs::read(&part).unwrap(), b"a");
        source.url = serve(
            "bytes=1-2",
            "HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 1-2/3\r\nContent-Length: 2\r\n\r\nbc",
        )
        .await;
        assert!(attempt_source(&source, &part, &mut attempt).await.unwrap());
        assert_eq!(attempt.sample.attempt, 3);
        assert_eq!(attempt.sample.platform, Some(Platform::ModelScope));
        assert_eq!(attempt.begin(Phase::Http, false).sample.platform, None);
        assert_eq!(attempt.payload(), Some(2));
        assert_eq!(std::fs::read(&part).unwrap(), b"abc");
        client.inner.checkpoint_failed.store(true, Ordering::Relaxed);
        assert!(attempt_source(&source, &part, &mut attempt).await.is_err());
    }
}
