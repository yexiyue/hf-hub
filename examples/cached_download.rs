//! Resumable shared-cache download: prefer Xet and fall back to HTTP.
//! Run: cargo run -p examples --example cached_download

use hf_hub::HFClient;

#[tokio::main]
async fn main() -> hf_hub::HFResult<()> {
    let cache = tempfile::tempdir()?;
    let client = HFClient::builder()
        .maybe_token(None)
        .cache_dir(cache.path())
        .download_connections(2)
        .build()?;
    let path = client
        .model("openai-community", "gpt2")
        .download_file()
        .filename("config.json")
        .http_fallback(true)
        .send()
        .await?;
    println!("Downloaded to temporary cache: {}", path.display());
    Ok(())
}
