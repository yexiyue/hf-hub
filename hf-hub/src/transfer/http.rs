use futures::TryStreamExt;

use super::{ChunkStream, RangeError, RangeSource};
use crate::HFClient;
use crate::error::{HFError, HFResult};

/// Resolve once per file; refresh an expired CDN signature with one serialized
/// metadata request. Credentials are removed after construction for other origins.
pub(crate) struct Source {
    pub(super) client: HFClient,
    pub(crate) plain: bool,
    pub(crate) sequential: bool,
    original: String,
    url: tokio::sync::Mutex<(String, u64)>,
    pub(super) total: u64,
    pub(super) etag: String,
}
impl RangeSource for Source {
    fn ranges_per_request(&self) -> usize {
        if self.sequential { usize::MAX } else { 1 }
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
        let range = format!("bytes={start}-{end}");
        let response = self.fetch((!self.sequential).then_some(range.as_str())).await?;
        if response
            .headers()
            .get(reqwest::header::CONTENT_ENCODING)
            .is_some_and(|v| v != "identity")
        {
            return Err(HFError::malformed_response("unexpected transfer encoding").into());
        }
        if response.status().is_success()
            && response.status() != reqwest::StatusCode::OK
            && response.content_length().is_some_and(|len| len != end - start + 1)
        {
            return Err(HFError::malformed_response("unexpected range response size").into());
        }
        let whole_file = response.status() == reqwest::StatusCode::OK && start == 0 && end + 1 == self.total;
        if response.status() == reqwest::StatusCode::OK && !whole_file {
            return Err(RangeError::Unsupported);
        }
        let response = self
            .client
            .check_response(response, None, crate::error::NotFoundContext::Generic)
            .await?;
        let expected = format!("bytes {start}-{end}/{}", self.total);
        if !whole_file
            && (response.status() != reqwest::StatusCode::PARTIAL_CONTENT
                || response
                    .headers()
                    .get(reqwest::header::CONTENT_RANGE)
                    .and_then(|v| v.to_str().ok())
                    != Some(expected.as_str()))
        {
            return Err(HFError::malformed_response("unexpected Content-Range for parallel download").into());
        }
        let mut offset = start;
        Ok(Box::pin(
            response
                .bytes_stream()
                .map_ok(move |bytes| {
                    let start = offset;
                    offset += bytes.len() as u64;
                    (start, bytes)
                })
                .map_err(HFError::from),
        ))
    }
}
impl Source {
    pub(crate) fn new(client: HFClient, original: String, resolved: String, total: u64, etag: String) -> Self {
        Self {
            client,
            plain: false,
            sequential: false,
            original,
            url: tokio::sync::Mutex::new((resolved, 0)),
            total,
            etag,
        }
    }
    pub(crate) async fn fetch(&self, range: Option<&str>) -> HFResult<reqwest::Response> {
        let (url, generation) = self.url.lock().await.clone();
        let response = self.send(&url, range).await?;
        if self.plain || response.status() != reqwest::StatusCode::FORBIDDEN || url == self.original {
            return Ok(response);
        }
        drop(response);
        let mut current = self.url.lock().await;
        if current.1 == generation {
            let response = self
                .client
                .head_with_metadata_redirects(&self.original, &self.client.auth_headers())
                .await?;
            let etag = response
                .headers()
                .get("x-linked-etag")
                .or_else(|| response.headers().get(reqwest::header::ETAG))
                .and_then(|v| v.to_str().ok())
                .map(|v| v.strip_prefix("W/").unwrap_or(v).trim_matches('"'));
            let size = response
                .headers()
                .get("x-linked-size")
                .or_else(|| response.headers().get(reqwest::header::CONTENT_LENGTH))
                .and_then(|v| v.to_str().ok())
                .and_then(|v| v.parse::<u64>().ok());
            if etag != Some(self.etag.as_str()) || size != Some(self.total) {
                return Err(HFError::malformed_response("download identity changed during CDN refresh"));
            }
            current.0 = body_url(&response)?;
            current.1 += 1;
        }
        let url = current.0.clone();
        drop(current);
        self.send(&url, range).await
    }
    async fn send(&self, url: &str, range: Option<&str>) -> HFResult<reqwest::Response> {
        if self.plain {
            let mut current = reqwest::Url::parse(url)?;
            for _ in 0..=10 {
                let mut request = self
                    .client
                    .no_redirect_client()
                    .get(current.clone())
                    .header(reqwest::header::ACCEPT_ENCODING, "identity");
                if let Some(value) = range {
                    request = request.header(reqwest::header::RANGE, value);
                }
                let response = request.send().await?;
                if !response.status().is_redirection() {
                    return Ok(response);
                }
                let next = reqwest::Url::parse(&body_url(&response)?)?;
                if current.origin() != next.origin() {
                    return Err(HFError::malformed_response("cross-origin file redirect"));
                }
                current = next;
            }
            return Err(HFError::malformed_response("too many file redirects"));
        }
        let mut builder = self
            .client
            .http_client()
            .get(url)
            .headers(self.client.auth_headers())
            .header(reqwest::header::ACCEPT_ENCODING, "identity");
        if let Some(range) = range {
            builder = builder.header(reqwest::header::RANGE, range);
        }
        let mut request = builder.build()?;
        let same_origin = reqwest::Url::parse(self.client.endpoint())
            .ok()
            .is_some_and(|base| base.origin() == request.url().origin());
        if !same_origin {
            for name in [
                reqwest::header::AUTHORIZATION,
                reqwest::header::COOKIE,
                reqwest::header::PROXY_AUTHORIZATION,
            ] {
                request.headers_mut().remove(name);
            }
        }
        Ok(self.client.http_client().execute(request).await?)
    }
}
pub(crate) fn body_url(response: &reqwest::Response) -> HFResult<String> {
    let next = if response.status().is_redirection() {
        let location = response
            .headers()
            .get(reqwest::header::LOCATION)
            .and_then(|v| v.to_str().ok())
            .ok_or_else(|| HFError::malformed_response("missing download redirect"))?;
        response.url().join(location)?
    } else {
        response.url().clone()
    };
    if !matches!(next.scheme(), "http" | "https")
        || !next.username().is_empty()
        || next.password().is_some()
        || (response.url().scheme() == "https" && next.scheme() != "https")
    {
        return Err(HFError::malformed_response("unsafe download redirect"));
    }
    Ok(next.into())
}
