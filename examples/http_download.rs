//! Explicit HTTP download using the shared Hub cache and bounded range concurrency.
//! Run: cargo run -p examples --example http_download

use hf_hub::HFClient;

#[tokio::main]
async fn main() -> hf_hub::HFResult<()> {
    let cache = tempfile::tempdir()?;
    let client = HFClient::builder()
        .cache_dir(cache.path())
        .http_download_connections(2)
        .build()?;
    let path = client
        .model("openai-community", "gpt2")
        .download_file()
        .filename("config.json")
        .use_xet(false)
        .send()
        .await?;
    println!("Downloaded to temporary cache: {}", path.display());
    Ok(())
}
