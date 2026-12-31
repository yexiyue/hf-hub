use std::sync::{Arc, Mutex};

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::{Phase, PinnedFile, PinnedOptions};
use crate::HFClient;
use crate::error::HFError;

const FILE: PinnedFile<'static> = PinnedFile {
    revision: "012345678901234567890123456789abcdefabcd",
    filename: "sub/a b.bin",
    size: 3,
    sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    git_blob: None,
};
const OPTIONS: PinnedOptions = PinnedOptions {
    allow_plain_http: true,
    use_xet: true,
    http_fallback: true,
};
const HEAD: &str = "200 OK\r\nETag: opaque\r\nContent-Length: 3\r\n\r\n";
const EXACT: &str = "206 Partial Content\r\nContent-Range: bytes 0-2/3\r\nContent-Length: 3\r\n\r\nabc";

async fn server(
    root: &std::path::Path,
    replies: Vec<&'static str>,
) -> (HFClient, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/prefix", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let mut seen = Vec::new();
        for reply in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(socket.read_u8().await.unwrap());
            }
            let text = String::from_utf8(req).unwrap().to_lowercase();
            assert!(!text.contains("authorization:"));
            assert!(text.contains("/prefix/team/name/resolve/012345678901234567890123456789abcdefabcd/sub/a%20b.bin "));
            seen.push(text);
            socket
                .write_all(
                    format!(
                        "HTTP/1.1 {}\r\nConnection: close\r\n{}",
                        reply.split_once("\r\n").unwrap().0,
                        reply.split_once("\r\n").unwrap().1
                    )
                    .as_bytes(),
                )
                .await
                .unwrap();
        }
        seen
    });
    (
        HFClient::builder()
            .cache_dir(root)
            .endpoint(endpoint)
            .maybe_token(None)
            .build()
            .unwrap(),
        handle,
    )
}

#[tokio::test]
async fn plain_file_does_not_require_hub_or_xet() {
    for head in [
        HEAD,
        "405 Method Not Allowed\r\nContent-Length: 0\r\n\r\n",
        "501 Not Implemented\r\n\r\n",
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let (client, task) = server(tmp.path(), vec![head, EXACT]).await;
        let samples = Arc::new(Mutex::new(Vec::new()));
        let capture = samples.clone();
        let path = client
            .model("team", "name")
            .download_pinned(FILE, OPTIONS, move |s| capture.lock().unwrap().push(s))
            .await
            .unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"abc");
        let requests = task.await.unwrap();
        assert!(requests[1].contains("range: bytes=0-2"));
        let samples = samples.lock().unwrap();
        assert_eq!(samples[0].phase, Phase::Connecting);
        assert!(samples.iter().any(|s| s.network == Some(3) && s.covered == 3 && s.durable == 3));
        assert!(samples.iter().any(|s| s.phase == Phase::Verifying && s.verified == 3));
        assert_eq!(samples.last().unwrap().phase, Phase::Complete);
    }
}

#[tokio::test]
async fn invalid_data_never_published() {
    for body in [
        "200 OK\r\n\r\nbad",
        "200 OK\r\n\r\nshort",
        "200 OK\r\n\r\nab",
        "206 Partial Content\r\nContent-Range: bytes 0-2/4\r\n\r\nabc",
        "200 OK\r\nContent-Encoding: gzip\r\n\r\nabc",
        "302 Found\r\nLocation: https://example.invalid/blob\r\n\r\n",
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let (client, task) = server(tmp.path(), vec![HEAD, body]).await;
        assert!(
            client
                .model("team", "name")
                .download_pinned(FILE, OPTIONS, |_| {})
                .await
                .is_err()
        );
        task.await.unwrap();
        let repo = tmp.path().join("models--team--name");
        assert!(!repo.join("blobs").join(FILE.sha256).exists());
        assert!(!repo.join("snapshots").join(FILE.revision).join(FILE.filename).exists());
    }
}

#[tokio::test]
async fn denied_or_conflicting_head_never_falls_through() {
    for head in [
        "403 Forbidden\r\n\r\n",
        "404 Missing\r\n\r\n",
        "429 Too Many Requests\r\n\r\n",
        "500 Error\r\n\r\n",
        "302 Found\r\nLocation: https://example.invalid/other\r\n\r\n",
        "200 OK\r\nX-Repo-Commit: other\r\n\r\n",
        "200 OK\r\nContent-Length: 6\r\n\r\n",
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let (client, task) = server(tmp.path(), vec![head]).await;
        let err = client
            .model("team", "name")
            .download_pinned(FILE, OPTIONS, |_| {})
            .await
            .unwrap_err();
        assert!(!matches!(err, HFError::Request { .. }));
        task.await.unwrap();
    }
}

#[tokio::test]
async fn resume_legacy_then_restart_if_range_ignored() {
    let root = tempfile::tempdir().unwrap();
    let blobs = root.path().join("models--team--name/blobs");
    std::fs::create_dir_all(&blobs).unwrap();
    std::fs::write(blobs.join(format!("{}.incomplete", FILE.sha256)), b"a").unwrap();
    std::fs::write(
        blobs.join(format!("{}.incomplete.ranges.json", FILE.sha256)),
        serde_json::json!({"version":1,"etag":FILE.sha256,"completed":[1],"chunk":4194304,"total":3}).to_string(),
    )
    .unwrap();
    let (client, task) = server(root.path(), vec![HEAD, "200 OK\r\n\r\nabc", "200 OK\r\n\r\nabc"]).await;
    let path = client
        .model("team", "name")
        .download_pinned(FILE, OPTIONS, |_| {})
        .await
        .unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"abc");
    let seen = task.await.unwrap();
    assert!(seen[1].contains("range: bytes=1-2"));
    assert!(!seen[2].contains("range:"));
}

#[tokio::test]
async fn verify_git_identity_and_reuse_blob_under_lock() {
    let root = tempfile::tempdir().unwrap();
    let (client, task) = server(root.path(), vec![HEAD, EXACT, HEAD]).await;
    let file = PinnedFile {
        git_blob: Some("f2ba8f84ab5c1bce84a7b441cb1959cfc7093b7f"),
        ..FILE
    };
    for _ in 0..2 {
        client
            .model("team", "name")
            .download_pinned(file, OPTIONS, |_| {})
            .await
            .unwrap();
    }
    task.await.unwrap();
    assert!(
        root.path()
            .join("models--team--name/blobs")
            .join(file.git_blob.unwrap())
            .is_file()
    );
}

#[tokio::test]
async fn invalid_checkpoint_is_preserved_separately() {
    let tmp = tempfile::tempdir().unwrap();
    let blobs = tmp.path().join("models--team--name/blobs");
    std::fs::create_dir_all(&blobs).unwrap();
    std::fs::write(blobs.join(format!("{}.incomplete", FILE.sha256)), b"zzz").unwrap();
    std::fs::write(blobs.join(format!("{}.incomplete.ranges.json", FILE.sha256)), b"{").unwrap();
    let (client, task) = server(tmp.path(), vec![HEAD, EXACT]).await;
    let path = client
        .model("team", "name")
        .download_pinned(FILE, OPTIONS, |_| {})
        .await
        .unwrap();
    assert_eq!(std::fs::read(path).unwrap(), b"abc");
    task.await.unwrap();
    assert!(
        std::fs::read_dir(blobs)
            .unwrap()
            .any(|e| std::fs::read(e.unwrap().path().join("partial")).is_ok_and(|s| s == b"zzz"))
    );
}

#[tokio::test]
async fn concurrent_writers_check_the_blob_under_lock() {
    let tmp = tempfile::tempdir().unwrap();
    let (client, task) = server(tmp.path(), vec![HEAD, HEAD, EXACT]).await;
    let model = client.model("team", "name");
    let (a, b) =
        tokio::join!(model.download_pinned(FILE, OPTIONS, |_| {}), model.download_pinned(FILE, OPTIONS, |_| {}));
    assert_eq!(a.unwrap(), b.unwrap());
    let seen = task.await.unwrap();
    assert_eq!(seen.iter().filter(|s| s.starts_with("get ")).count(), 1);
}
