use std::sync::{Arc, Mutex};

use bytes::Bytes;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use xet::error::XetError;

use super::checkpoint::Plan;
use super::{ChunkStream, HttpSource, RangeError, RangeSource, batches, can_fallback_from_xet, download};
use crate::HFClient;
use crate::error::{HFError, XetOperation};

struct Server {
    endpoint: String,
    ranges: Arc<Mutex<Vec<u64>>>,
    task: tokio::task::JoinHandle<()>,
}
impl Drop for Server {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl Server {
    async fn new(body: Arc<Vec<u8>>, xet: bool, token_status: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let ranges = Arc::new(Mutex::new(Vec::new()));
        let received = Arc::clone(&ranges);
        let task = tokio::spawn(async move {
            loop {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                let mut buf = [0; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    let n = socket.read(&mut buf).await.unwrap();
                    if n == 0 || request.len() > 16384 {
                        break;
                    }
                    request.extend_from_slice(&buf[..n]);
                }
                let request = String::from_utf8_lossy(&request).to_lowercase();
                if request.starts_with("head ") {
                    let xet = if xet {
                        format!("X-Xet-Hash: {}\r\n", "a".repeat(64))
                    } else {
                        String::new()
                    };
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nETag: \"test\"\r\nX-Repo-Commit: {}\r\n{xet}Connection: close\r\n\r\n",
                        body.len(),
                        "1".repeat(40)
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                } else if request.contains("/xet-read-token/") {
                    let _ = socket
                        .write_all(
                            format!(
                                "HTTP/1.1 {token_status} Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            )
                            .as_bytes(),
                        )
                        .await;
                } else {
                    let range = request.lines().find_map(|line| line.strip_prefix("range: bytes=")).unwrap();
                    let (start, end) = range.trim().split_once('-').unwrap();
                    let start = start.parse::<usize>().unwrap();
                    let end = end.parse::<usize>().unwrap();
                    received.lock().unwrap().push(start as u64);
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {start}-{end}/{}\r\nConnection: close\r\n\r\n",
                        end - start + 1,
                        body.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&body[start..=end]).await;
                }
            }
        });
        Self { endpoint, ranges, task }
    }
}

struct InterruptedXet {
    client: HFClient,
    total: u64,
    offset: u64,
    length: usize,
}
impl RangeSource for InterruptedXet {
    fn ranges_per_request(&self) -> usize {
        8
    }
    fn client(&self) -> &HFClient {
        &self.client
    }
    fn total(&self) -> u64 {
        self.total
    }
    fn etag(&self) -> &str {
        "test"
    }
    async fn stream(&self, start: u64, _: u64) -> Result<ChunkStream, RangeError> {
        assert_eq!(start, 0);
        Ok(Box::pin(futures::stream::iter([
            Ok((self.offset, Bytes::from(vec![7; self.length]))),
            Err(HFError::xet(XetOperation::StreamDownload, XetError::Network("interrupted".into()))),
        ])))
    }
}

#[tokio::test]
async fn http_continues_confirmed_ranges_after_xet_failure() {
    for (offset, length, expected) in [
        (0, 4 * 1024 * 1024 + 65536, 4 * 1024 * 1024 + 65536),
        (4 * 1024 * 1024, 1024 * 1024, 0),
    ] {
        let body = Arc::new(vec![7; 5 * 1024 * 1024]);
        let server = Server::new(Arc::clone(&body), false, 404).await;
        let root = tempfile::tempdir().unwrap();
        let client = HFClient::builder()
            .cache_dir(root.path())
            .download_connections(1)
            .build()
            .unwrap();
        let path = root.path().join("model.incomplete");
        let error = download(
            &InterruptedXet {
                client: client.clone(),
                total: body.len() as u64,
                offset,
                length,
            },
            &path,
            "weights",
            &None,
            false,
        )
        .await
        .unwrap_err();
        assert!(can_fallback_from_xet(&error));
        let source =
            HttpSource::new(client, server.endpoint.clone(), server.endpoint.clone(), body.len() as u64, "test".into());
        assert!(download(&source, &path, "weights", &None, false).await.unwrap());
        assert_eq!(server.ranges.lock().unwrap()[0], expected);
        assert_eq!(std::fs::read(path).unwrap(), *body);
    }
}

#[tokio::test]
async fn unmarked_sparse_file_is_not_treated_as_a_completed_prefix() {
    let body = Arc::new(vec![7; 5 * 1024 * 1024]);
    let server = Server::new(Arc::clone(&body), false, 404).await;
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("model.incomplete");
    std::fs::File::create(&path).unwrap().set_len(body.len() as u64).unwrap();
    let client = HFClient::builder()
        .cache_dir(root.path())
        .download_connections(1)
        .build()
        .unwrap();
    let source =
        HttpSource::new(client, server.endpoint.clone(), server.endpoint.clone(), body.len() as u64, "test".into());
    download(&source, &path, "weights", &None, false).await.unwrap();
    assert_eq!(server.ranges.lock().unwrap()[0], 0);
    assert_eq!(std::fs::read(path).unwrap(), *body);
}

#[tokio::test]
async fn unsupported_xet_endpoint_falls_back_but_authentication_failure_does_not() {
    for (status, fallback, succeeds) in [(404, true, true), (404, false, false), (401, true, false)] {
        let body = Arc::new(vec![7; 1024]);
        let server = Server::new(Arc::clone(&body), true, status).await;
        let cache = tempfile::tempdir().unwrap();
        let client = HFClient::builder()
            .endpoint(&server.endpoint)
            .cache_dir(cache.path())
            .download_connections(1)
            .build()
            .unwrap();
        let result = client
            .model("owner", "model")
            .download_file()
            .filename("weights")
            .revision("1".repeat(40))
            .http_fallback(fallback)
            .send()
            .await;
        assert_eq!(result.is_ok(), succeeds, "status {status}: {result:?}");
        if let Ok(path) = result {
            assert_eq!(std::fs::read(path).unwrap(), *body);
        }
        assert_eq!(server.ranges.lock().unwrap().is_empty(), !succeeds);
    }
}

#[test]
fn fallback_excludes_cancellation_integrity_and_disk_failures() {
    for error in [
        XetError::UserCancelled("stop".into()),
        XetError::DataIntegrity("bad".into()),
        XetError::Io("full".into()),
    ] {
        assert!(!can_fallback_from_xet(&HFError::xet(XetOperation::StreamDownload, error)));
    }
    assert!(!can_fallback_from_xet(&HFError::Io(std::io::Error::other("full"))));
}

#[test]
fn xet_batches_keep_completed_and_partial_ranges_separate() {
    let plan = Plan {
        version: 1,
        scope: None,
        total: 32,
        chunk: 4,
        etag: "test".into(),
        completed: vec![1, 0, 4, 0, 1, 0, 4, 0],
    };
    assert_eq!(batches(&plan, 8), vec![vec![0, 1], vec![3], vec![4, 5], vec![7]]);
    assert_eq!(batches(&plan, 1), vec![vec![0], vec![1], vec![3], vec![4], vec![5], vec![7]]);
}
