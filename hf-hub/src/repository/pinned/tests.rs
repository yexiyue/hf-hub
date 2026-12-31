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
    replies: Vec<impl AsRef<str> + Send + 'static>,
) -> (HFClient, tokio::task::JoinHandle<Vec<String>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}/prefix", listener.local_addr().unwrap());
    let handle = tokio::spawn(async move {
        let mut seen = Vec::new();
        for reply in replies {
            let reply = reply.as_ref();
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(socket.read_u8().await.unwrap());
            }
            let text = String::from_utf8(req).unwrap().to_lowercase();
            assert!(!text.contains("authorization:"));
            assert!(
                [FILE.revision, "1111111111111111111111111111111111111111"]
                    .iter()
                    .any(|revision| text.contains(&format!("/prefix/team/name/resolve/{revision}/sub/a%20b.bin ")))
            );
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

#[tokio::test]
async fn abrupt_exit_resumes_only_durable_bytes() {
    use sha2::{Digest, Sha256};
    const CHILD: &str = "HF_HUB_TEST_CRASH_CACHE";
    const PREFIX: usize = 1024 * 1024;
    let data = "x".repeat(PREFIX) + "abc";
    let sha = super::hex(&Sha256::digest(data.as_bytes()));
    let file = PinnedFile {
        size: data.len() as u64,
        sha256: &sha,
        ..FILE
    };
    let head = format!("200 OK\r\nContent-Length: {}\r\n\r\n", file.size);
    if let Some(cache) = std::env::var_os(CHILD) {
        let body = format!(
            "206 Partial Content\r\nContent-Range: bytes 0-{}/{}\r\nContent-Length: {}\r\n\r\n{}",
            file.size - 1,
            file.size,
            file.size,
            &data[..PREFIX]
        );
        let (client, _server) = server(std::path::Path::new(&cache), vec![head, body]).await;
        client
            .model("team", "name")
            .download_pinned(file, OPTIONS, |s| {
                if s.durable == PREFIX as u64 {
                    std::process::exit(71);
                }
            })
            .await
            .unwrap();
        panic!("did not exit at checkpoint");
    }
    let tmp = tempfile::tempdir().unwrap();
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "repository::pinned::tests::abrupt_exit_resumes_only_durable_bytes",
        ])
        .env(CHILD, tmp.path())
        .status()
        .unwrap();
    assert_eq!(status.code(), Some(71));
    let repo = tmp.path().join("models--team--name");
    let blob = repo.join("blobs").join(sha.as_str());
    let snapshot = repo.join("snapshots").join(file.revision).join(file.filename);
    assert!(!blob.exists() && !snapshot.exists());
    let body = format!(
        "206 Partial Content\r\nContent-Range: bytes {PREFIX}-{}/{}\r\nContent-Length: 3\r\n\r\nabc",
        file.size - 1,
        file.size
    );
    let (client, task) = server(tmp.path(), vec![head.clone(), body, head]).await;
    let model = client.model("team", "name");
    let path = model.download_pinned(file, OPTIONS, |_| {}).await.unwrap();
    assert_eq!(path, snapshot);
    assert_eq!(std::fs::read(&path).unwrap(), data.as_bytes());
    assert_eq!(path.is_symlink(), cfg!(unix));
    let other = PinnedFile {
        revision: "1111111111111111111111111111111111111111",
        ..file
    };
    let second = model.download_pinned(other, OPTIONS, |_| {}).await.unwrap();
    let requests = task.await.unwrap();
    assert!(requests[1].contains("range: bytes=1048576-1048578"));
    assert!(requests[2].starts_with("head "));
    std::fs::remove_file(path).unwrap();
    assert_eq!(std::fs::read(second).unwrap(), data.as_bytes());
    assert_eq!(std::fs::read(blob).unwrap(), data.as_bytes());
}

#[tokio::test]
async fn stalled_cas_read_falls_back_once_before_output_deadline() {
    use tokio::time::{Duration, timeout};
    let tmp = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    let client = HFClient::builder()
        .cache_dir(tmp.path())
        .endpoint(endpoint.clone())
        .maybe_token(None)
        .build()
        .unwrap();
    let serve = tokio::spawn(async move {
        let mut stalled = None;
        for step in 0..4 {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut req = Vec::new();
            while !req.ends_with(b"\r\n\r\n") {
                req.push(socket.read_u8().await.unwrap());
            }
            let request = String::from_utf8(req).unwrap().to_lowercase();
            let response = match step {
                0 => format!(
                    "200 OK\r\nX-Repo-Commit: {}\r\nETag: \"{}\"\r\nX-Xet-Hash: {}\r\nContent-Length: 3\r\n\r\n",
                    FILE.revision,
                    FILE.sha256,
                    "a".repeat(64)
                ),
                1 => {
                    assert!(request.contains("/xet-read-token/"));
                    format!(
                        "200 OK\r\nContent-Type: application/json\r\n\r\n{{\"accessToken\":\"local\",\"exp\":4102444800,\"casUrl\":\"{endpoint}\"}}"
                    )
                },
                2 => {
                    assert!(request.contains("reconstruction"), "{request}");
                    stalled = Some(socket);
                    continue;
                },
                _ => {
                    assert!(request.contains("range: bytes=0-2"), "{request}");
                    EXACT.into()
                },
            };
            let (status, rest) = response.split_once("\r\n").unwrap();
            socket
                .write_all(format!("HTTP/1.1 {status}\r\nConnection: close\r\n{rest}").as_bytes())
                .await
                .unwrap();
        }
        drop(stalled);
    });
    let samples = Arc::new(Mutex::new(Vec::new()));
    let capture = samples.clone();
    let result = timeout(
        Duration::from_secs(36),
        client
            .model("team", "name")
            .download_pinned(FILE, OPTIONS, move |s| capture.lock().unwrap().push(s)),
    )
    .await
    .unwrap();
    if serve.is_finished() {
        serve.await.unwrap();
    }
    assert_eq!(std::fs::read(result.unwrap()).unwrap(), b"abc");
    let samples = samples.lock().unwrap();
    assert!(samples.iter().any(|s| s.phase == Phase::Xet && s.network.is_none()));
    assert!(samples.iter().any(|s| s.phase == Phase::Xet && s.network == Some(0)));
    assert!(samples.iter().all(|s| !s.output_timeout));
    let last = samples.last().unwrap();
    assert_eq!((last.phase, last.attempt, last.network), (Phase::Complete, 2, Some(3)));
}

#[tokio::test]
#[ignore = "anonymous live test, downloads an 88 MB public model into an isolated cache"]
async fn live_three_platform_resume() {
    use super::{Platform, PlatformFile};

    const NANO: PinnedFile<'static> = PinnedFile {
        revision: "6aa02b01e445cc585582cf0ba480bc3ea6c8dd68",
        filename: "model-00001-of-00001.safetensors",
        size: 87922568,
        sha256: "34d9880d805eecb21bde975202b1c256dbd0eb98c8680b9d3aeffd2bc6ac2f67",
        git_blob: None,
    };
    let tmp = tempfile::tempdir().unwrap();
    let mut saved = 0;
    for (platform, repo, revision) in [
        (
            Platform::ModelScope,
            "openmoss/MOSS-Audio-Tokenizer-Nano",
            "69915402104d7b86c89867be84e677bc173d5714",
        ),
        (Platform::GitCode, "OpenMOSS-Team/MOSS-Audio-Tokenizer-Nano", NANO.revision),
        (
            Platform::Modelers,
            "OpenMOSS-Team/MOSS-Audio-Tokenizer-Nano",
            "c27915992c6a61e192c9468078e86e2ab1bdbec6",
        ),
    ] {
        let client = HFClient::builder()
            .cache_dir(tmp.path())
            .endpoint("http://127.0.0.1:9")
            .maybe_token(None)
            .download_connections(1)
            .retry_max_attempts(1)
            .build()
            .unwrap();
        let model = client.model("OpenMOSS-Team", "MOSS-Audio-Tokenizer-Nano");
        let routes = [PlatformFile {
            platform,
            repo,
            revision,
            filename: NANO.filename,
            sample_sha256: "bb613e30a99d43c4e750d8ecf11e6a37da0612bb114522fcf9f135fa1d9e07c3",
        }];
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let transfer = model.download_pinned_with_platforms(NANO, OPTIONS, &routes, move |s| {
            let _ = tx.send(s);
        });
        tokio::pin!(transfer);
        let mut first = true;
        loop {
            tokio::select! {
                biased;
                Some(s)=rx.recv()=>{
                    if s.phase==Phase::Http && first {
                        eprintln!("{platform:?} resumed at {}",s.durable);
                        assert_eq!(s.platform,Some(platform));
                        assert!(s.durable>=saved);
                        first=false;
                    }
                    if platform!=Platform::Modelers && s.durable>=saved+4194304 {
                        saved=s.durable;
                        break;
                    }
                }
                result=&mut transfer=>{
                    assert_eq!(result.unwrap().metadata().unwrap().len(),NANO.size);
                    assert_eq!(platform,Platform::Modelers);
                    assert!(!first);
                    break;
                }
            }
        }
    }
}
