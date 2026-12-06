//! S3/MinIO upload for finished archive files: SigV4-signed PutObject
//! with path-style (MinIO) or virtual-host (AWS) addressing. Credentials
//! come from the output settings or the standard AWS environment keys.

use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use chrono::{DateTime, Utc};
use hmac::{Hmac, KeyInit, Mac};
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE};
use reqwest::{Client, Url};
use rushwind_logging::de_duration;
use serde::Deserialize;
use sha2::{Digest, Sha256};

type HmacSha256 = Hmac<Sha256>;

/// S3 PutObject accepts at most 5 GiB in one request.
const SINGLE_PUT_LIMIT: u64 = 5 * 1024 * 1024 * 1024;

/// The optional `upload` block of an archive output.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct UploadSettings {
    pub(crate) endpoint: String,
    pub(crate) bucket: String,
    #[serde(default)]
    pub(crate) region: Option<String>,
    #[serde(default)]
    pub(crate) prefix: String,
    #[serde(default)]
    pub(crate) access_key: Option<String>,
    #[serde(default)]
    pub(crate) secret_key: Option<String>,
    #[serde(default)]
    pub(crate) session_token: Option<String>,
    #[serde(default = "default_path_style")]
    pub(crate) path_style: bool,
    #[serde(default = "default_backfill")]
    pub(crate) backfill: bool,
    #[serde(default = "default_retry_interval", deserialize_with = "de_duration")]
    pub(crate) retry_interval: Duration,
    #[serde(default)]
    pub(crate) delete_after_upload: bool,
    #[serde(default)]
    pub(crate) server_side_encryption: Option<String>,
    #[serde(default)]
    pub(crate) sse_kms_key_id: Option<String>,
    #[serde(default = "default_timeout", deserialize_with = "de_duration")]
    pub(crate) timeout: Duration,
}

impl UploadSettings {
    /// Validates the static shape before any file is rotated.
    pub(crate) fn validate(&self) -> Result<(), String> {
        let endpoint = Url::parse(self.endpoint.trim())
            .map_err(|error| format!("upload.endpoint `{}`: {error}", self.endpoint))?;
        if !matches!(endpoint.scheme(), "http" | "https") {
            return Err("upload.endpoint must be http:// or https://".to_owned());
        }
        if endpoint.host_str().is_none() {
            return Err("upload.endpoint has no host".to_owned());
        }
        if endpoint.query().is_some() || endpoint.fragment().is_some() {
            return Err("upload.endpoint must not carry a query or fragment".to_owned());
        }
        let bucket = self.bucket.trim();
        if bucket.is_empty() {
            return Err("upload.bucket is empty".to_owned());
        }
        if bucket.contains('/') || bucket.contains(char::is_whitespace) {
            return Err("upload.bucket must not contain `/` or whitespace".to_owned());
        }
        if self.timeout.is_zero() {
            return Err("upload.timeout must be > 0".to_owned());
        }
        if self.retry_interval.is_zero() {
            return Err("upload.retry_interval must be > 0".to_owned());
        }
        if let Some(encryption) = &self.server_side_encryption {
            if !matches!(encryption.as_str(), "AES256" | "aws:kms") {
                return Err("upload.server_side_encryption must be AES256 or aws:kms".to_owned());
            }
            if encryption == "AES256" && self.sse_kms_key_id.is_some() {
                return Err(
                    "upload.sse_kms_key_id requires server_side_encryption: aws:kms".to_owned(),
                );
            }
        } else if self.sse_kms_key_id.is_some() {
            return Err(
                "upload.sse_kms_key_id requires server_side_encryption: aws:kms".to_owned(),
            );
        }
        for segment in self.prefix.split('/') {
            if segment == "." || segment == ".." {
                return Err("upload.prefix must not carry `.` or `..` segments".to_owned());
            }
        }
        Ok(())
    }
}

/// A resolved S3 client: endpoint, addressing style and credentials.
pub(crate) struct Uploader {
    client: Client,
    scheme: String,
    authority: String,
    base_path: String,
    bucket: String,
    prefix: String,
    region: String,
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    path_style: bool,
    delete_after_upload: bool,
    run_id: String,
    server_side_encryption: Option<String>,
    sse_kms_key_id: Option<String>,
}

impl Uploader {
    pub(crate) fn new(settings: &UploadSettings) -> Result<Self, String> {
        settings.validate()?;
        let endpoint = Url::parse(settings.endpoint.trim())
            .map_err(|error| format!("parse upload.endpoint: {error}"))?;
        let bucket = settings.bucket.trim().to_owned();
        let path_style = settings.path_style;
        let authority = authority_of(&endpoint, (!path_style).then_some(bucket.as_str()))?;
        let access_key = resolve(settings.access_key.as_deref(), "AWS_ACCESS_KEY_ID")
            .ok_or_else(|| "upload.access_key (or AWS_ACCESS_KEY_ID) is required".to_owned())?;
        let secret_key = resolve(settings.secret_key.as_deref(), "AWS_SECRET_ACCESS_KEY")
            .ok_or_else(|| "upload.secret_key (or AWS_SECRET_ACCESS_KEY) is required".to_owned())?;
        let region = resolve(settings.region.as_deref(), "AWS_REGION")
            .or_else(|| resolve(None, "AWS_DEFAULT_REGION"))
            .unwrap_or_else(default_region);
        let client = Client::builder()
            .timeout(settings.timeout)
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|error| format!("build upload client: {error}"))?;
        Ok(Self {
            client,
            scheme: endpoint.scheme().to_owned(),
            authority,
            base_path: encode_path(endpoint.path().trim_end_matches('/'), true),
            bucket,
            prefix: settings.prefix.trim().trim_matches('/').to_owned(),
            region,
            access_key,
            secret_key,
            session_token: resolve(settings.session_token.as_deref(), "AWS_SESSION_TOKEN"),
            path_style,
            delete_after_upload: settings.delete_after_upload,
            run_id: Utc::now().timestamp_millis().to_string(),
            server_side_encryption: settings.server_side_encryption.clone(),
            sse_kms_key_id: settings.sse_kms_key_id.clone(),
        })
    }

    /// Whether successfully uploaded local files should be removed.
    pub(crate) fn delete_after_upload(&self) -> bool {
        self.delete_after_upload
    }

    /// Uploads one finished archive file, retrying once before giving up.
    pub(crate) async fn put_file(&self, path: &Path) -> Result<(), String> {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .ok_or_else(|| format!("archive file `{}` has no UTF-8 name", path.display()))?;
        let bytes = tokio::task::block_in_place(|| std::fs::read(path))
            .map_err(|error| format!("read {}: {error}", path.display()))?;
        if bytes.len() as u64 > SINGLE_PUT_LIMIT {
            return Err(format!(
                "{}: {} bytes exceeds the S3 single-PutObject limit; lower max_size_mb",
                path.display(),
                bytes.len()
            ));
        }
        let object = self.object_path(name);
        let content_type = content_type(name);
        let mut last_error = String::new();
        for attempt in 0..2 {
            match self.send_put(&object, content_type, &bytes).await {
                Ok(()) => return Ok(()),
                Err(error) => last_error = error,
            }
            if attempt == 0 {
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
        Err(format!("{}: {last_error}", path.display()))
    }

    fn object_path(&self, name: &str) -> String {
        // Deleting the local file means a restart recreates the same name;
        // a run-scoped suffix keeps the earlier object from being
        // overwritten by the new (partial) file.
        let name = if self.delete_after_upload {
            format!("{name}.{}", self.run_id)
        } else {
            name.to_owned()
        };
        let key = if self.prefix.is_empty() {
            name
        } else {
            format!("{}/{}", self.prefix, name)
        };
        let key = encode_path(&key, true);
        if self.path_style {
            format!(
                "{}/{}/{}",
                self.base_path,
                encode_path(&self.bucket, false),
                key
            )
        } else {
            format!("{}/{}", self.base_path, key)
        }
    }

    async fn send_put(&self, object: &str, content_type: &str, bytes: &[u8]) -> Result<(), String> {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let payload_hash = hex_sha256(bytes);
        let authorization = self.authorization("PUT", object, &amz_date, &payload_hash, now);
        let url = format!("{}://{}{}", self.scheme, self.authority, object);
        let mut request = self
            .client
            .put(url)
            .header(CONTENT_TYPE, content_type)
            .header("x-amz-content-sha256", payload_hash)
            .header("x-amz-date", &amz_date)
            .header(AUTHORIZATION, authorization);
        if let Some(token) = &self.session_token {
            request = request.header("x-amz-security-token", token);
        }
        if let Some(encryption) = &self.server_side_encryption {
            request = request.header("x-amz-server-side-encryption", encryption);
        }
        if let Some(key_id) = &self.sse_kms_key_id {
            request = request.header("x-amz-server-side-encryption-aws-kms-key-id", key_id);
        }
        let response = request
            .body(bytes.to_vec())
            .send()
            .await
            .map_err(|error| format!("PUT {object}: {error}"))?;
        let status = response.status();
        if status.is_success() {
            Ok(())
        } else {
            Err(format!("PUT {object}: status {status}"))
        }
    }

    fn authorization(
        &self,
        method: &str,
        object: &str,
        amz_date: &str,
        payload_hash: &str,
        now: DateTime<Utc>,
    ) -> String {
        let date = now.format("%Y%m%d").to_string();
        let mut headers = vec![
            ("host", self.authority.as_str()),
            ("x-amz-content-sha256", payload_hash),
            ("x-amz-date", amz_date),
        ];
        if let Some(token) = self.session_token.as_deref() {
            headers.push(("x-amz-security-token", token));
        }
        let canonical_headers = headers
            .iter()
            .map(|(name, value)| format!("{name}:{value}\n"))
            .collect::<String>();
        let signed_headers = headers
            .iter()
            .map(|(name, _)| *name)
            .collect::<Vec<_>>()
            .join(";");
        let canonical_request =
            format!("{method}\n{object}\n\n{canonical_headers}\n{signed_headers}\n{payload_hash}");
        let scope = format!("{date}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_sha256(canonical_request.as_bytes())
        );
        let signature = hex(&hmac_sha256(
            &signing_key(&self.secret_key, &date, &self.region, "s3"),
            string_to_sign.as_bytes(),
        ));
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        )
    }
}

fn authority_of(endpoint: &Url, bucket: Option<&str>) -> Result<String, String> {
    let raw = endpoint
        .host_str()
        .ok_or_else(|| "upload.endpoint has no host".to_owned())?;
    let host = if raw.starts_with('[') || !raw.contains(':') {
        raw.to_owned()
    } else {
        format!("[{raw}]")
    };
    let host = match bucket {
        Some(bucket) => format!("{bucket}.{host}"),
        None => host,
    };
    Ok(match endpoint.port() {
        Some(port) => format!("{host}:{port}"),
        None => host,
    })
}

fn signing_key(secret: &str, date: &str, region: &str, service: &str) -> Vec<u8> {
    let key = hmac_sha256(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let key = hmac_sha256(&key, region.as_bytes());
    let key = hmac_sha256(&key, service.as_bytes());
    hmac_sha256(&key, b"aws4_request")
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC accepts keys of any length");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn hex_sha256(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    hex(hasher.finalize().as_slice())
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        write!(out, "{byte:02x}").expect("writing to a String never fails");
    }
    out
}

/// Percent-encodes everything outside RFC 3986 unreserved characters,
/// keeping `/` when the value is an object key.
fn encode_path(text: &str, keep_slash: bool) -> String {
    let mut out = String::with_capacity(text.len());
    for byte in text.as_bytes() {
        match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(*byte as char);
            }
            b'/' if keep_slash => out.push('/'),
            _ => {
                write!(out, "%{byte:02X}").expect("writing to a String never fails");
            }
        }
    }
    out
}

fn content_type(name: &str) -> &'static str {
    if name.ends_with(".gz") {
        "application/gzip"
    } else if name.ends_with(".zst") {
        "application/zstd"
    } else {
        "application/octet-stream"
    }
}

fn resolve(explicit: Option<&str>, env: &str) -> Option<String> {
    explicit
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .or_else(|| {
            std::env::var(env)
                .ok()
                .map(|value| value.trim().to_owned())
                .filter(|value| !value.is_empty())
        })
}

fn default_region() -> String {
    "us-east-1".to_owned()
}

fn default_path_style() -> bool {
    true
}

fn default_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_backfill() -> bool {
    true
}

fn default_retry_interval() -> Duration {
    Duration::from_secs(300)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Reads one HTTP request off `socket` through the end of its body.
    /// The content length is honoured so a chunked arrival is drained
    /// before the caller responds.
    async fn read_request(socket: &mut tokio::net::TcpStream) -> String {
        use tokio::io::AsyncReadExt;

        let mut raw = Vec::new();
        let mut buffer = vec![0u8; 8_192];
        let header_end = loop {
            let read = socket.read(&mut buffer).await.expect("read");
            assert!(read > 0, "the client closed before sending a request");
            raw.extend_from_slice(&buffer[..read]);
            if let Some(position) = raw.windows(4).position(|w| w == b"\r\n\r\n") {
                break position + 4;
            }
        };
        let headers = String::from_utf8_lossy(&raw[..header_end]).to_ascii_lowercase();
        let length = headers
            .lines()
            .find_map(|line| line.strip_prefix("content-length:"))
            .and_then(|value| value.trim().parse::<usize>().ok())
            .unwrap_or(0);
        while raw.len() < header_end + length {
            let read = socket.read(&mut buffer).await.expect("read body");
            assert!(read > 0, "the client closed mid-body");
            raw.extend_from_slice(&buffer[..read]);
        }
        String::from_utf8_lossy(&raw).into_owned()
    }

    fn settings(endpoint: &str) -> UploadSettings {
        UploadSettings {
            endpoint: endpoint.to_owned(),
            bucket: "logs".to_owned(),
            region: Some("us-east-1".to_owned()),
            prefix: "archive".to_owned(),
            access_key: Some("test-key".to_owned()),
            secret_key: Some("test-secret".to_owned()),
            session_token: None,
            path_style: true,
            backfill: true,
            retry_interval: Duration::from_secs(300),
            delete_after_upload: false,
            server_side_encryption: None,
            sse_kms_key_id: None,
            timeout: Duration::from_secs(5),
        }
    }

    #[test]
    fn signing_chain_matches_the_aws_test_suite() {
        // The get-vanilla request from the public AWS SigV4 test suite.
        let canonical_request = "GET\n/\n\nhost:example.amazonaws.com\nx-amz-date:20150830T123600Z\n\nhost;x-amz-date\ne3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n20150830T123600Z\n20150830/us-east-1/service/aws4_request\n{}",
            hex_sha256(canonical_request.as_bytes())
        );
        let signature = hex(&hmac_sha256(
            &signing_key(
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
                "20150830",
                "us-east-1",
                "service",
            ),
            string_to_sign.as_bytes(),
        ));
        assert_eq!(
            signature,
            "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"
        );
    }

    #[test]
    fn empty_payload_hash_matches_sha256() {
        assert_eq!(
            hex_sha256(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn path_encoding_keeps_slashes_and_escapes_the_rest() {
        assert_eq!(
            encode_path("logs/2026 12/a+b.log.gz", true),
            "logs/2026%2012/a%2Bb.log.gz"
        );
        assert_eq!(encode_path("bucket", false), "bucket");
    }

    #[test]
    fn object_path_is_path_style_by_default() {
        let uploader = Uploader::new(&settings("http://127.0.0.1:9000")).expect("uploader");
        assert_eq!(
            uploader.object_path("admin.2026-12-03.log.gz"),
            "/logs/archive/admin.2026-12-03.log.gz"
        );
    }

    #[test]
    fn virtual_host_addressing_prefixes_the_bucket() {
        let mut config = settings("https://s3.eu-west-1.amazonaws.com");
        config.path_style = false;
        let uploader = Uploader::new(&config).expect("uploader");
        assert_eq!(uploader.authority, "logs.s3.eu-west-1.amazonaws.com");
        assert_eq!(
            uploader.object_path("admin.2026-12-03.log.gz"),
            "/archive/admin.2026-12-03.log.gz"
        );
    }

    #[test]
    fn delete_after_upload_uses_a_run_scoped_key() {
        let mut config = settings("http://127.0.0.1:9000");
        config.delete_after_upload = true;
        let uploader = Uploader::new(&config).expect("uploader");
        let path = uploader.object_path("admin.2026-12-03.log.gz");
        assert!(
            path.starts_with("/logs/archive/admin.2026-12-03.log.gz."),
            "{path}"
        );
        assert!(uploader.delete_after_upload());
    }

    #[test]
    fn kms_key_requires_kms_encryption() {
        let mut config = settings("http://127.0.0.1:9000");
        config.sse_kms_key_id = Some("key-id".to_owned());
        assert!(config.validate().is_err());

        config.server_side_encryption = Some("aws:kms".to_owned());
        assert!(config.validate().is_ok());

        config.server_side_encryption = Some("AES256".to_owned());
        assert!(config.validate().is_err());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn put_file_signs_and_puts_the_object() {
        use tokio::io::AsyncWriteExt;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let address = listener.local_addr().expect("addr");
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.expect("accept");
            // Read until the body is fully in: the client streams the
            // PUT, so a single read can return headers only. Responding
            // and dropping the socket while the body is still arriving
            // makes the kernel RST the connection, and the client then
            // sees a synthetic 502 instead of our 200. `read_request`
            // stops at the end of the body, not at the first chunk.
            let request = read_request(&mut socket).await;
            socket
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\n\r\n")
                .await
                .expect("write");
            socket.flush().await.expect("flush");
            request
        });

        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("admin.2026-12-03.log.gz");
        std::fs::write(&path, b"payload").expect("write fixture");
        let uploader = Uploader::new(&settings(&format!("http://{address}"))).expect("uploader");

        uploader.put_file(&path).await.expect("upload");

        let request = server.await.expect("server");
        assert!(
            request.starts_with("PUT /logs/archive/admin.2026-12-03.log.gz HTTP/1.1\r\n"),
            "{request}"
        );
        let lower = request.to_ascii_lowercase();
        assert!(lower.contains("x-amz-date:"), "{request}");
        assert!(
            lower.contains("authorization: aws4-hmac-sha256 credential=test-key/"),
            "{request}"
        );
        assert!(
            lower.contains("signedheaders=host;x-amz-content-sha256;x-amz-date"),
            "{request}"
        );
        assert!(
            lower.contains("content-type: application/gzip"),
            "{request}"
        );
    }

    // ---- live suite (needs a real S3/MinIO; run with `-- --ignored`) ----
    //
    // LIVE_MINIO=http://127.0.0.1:19000 LIVE_MINIO_BUCKET=rushwind-live
    // (credentials default to minioadmin/minioadmin)

    fn live_settings() -> Option<UploadSettings> {
        let endpoint = std::env::var("LIVE_MINIO").ok()?;
        Some(UploadSettings {
            endpoint,
            bucket: std::env::var("LIVE_MINIO_BUCKET").unwrap_or_else(|_| "rushwind-live".into()),
            region: Some("us-east-1".to_owned()),
            prefix: "live".to_owned(),
            access_key: Some("minioadmin".to_owned()),
            secret_key: Some("minioadmin".to_owned()),
            session_token: None,
            path_style: true,
            backfill: true,
            retry_interval: Duration::from_secs(300),
            delete_after_upload: false,
            server_side_encryption: None,
            sse_kms_key_id: None,
            timeout: Duration::from_secs(10),
        })
    }

    /// A signed GET over the same credential machinery the sink uses —
    /// the round-trip proof that the stored bytes are the sent bytes.
    async fn get_object(uploader: &Uploader, name: &str) -> Result<Vec<u8>, String> {
        let object = uploader.object_path(name);
        signed_request(uploader, "GET", &object, None, Duration::from_secs(10)).await
    }

    /// Creates the bucket when missing (S3 CreateBucket is a signed
    /// PUT on the bucket path); 409 BucketAlreadyOwnedByYou is fine.
    async fn create_bucket(uploader: &Uploader) -> Result<(), String> {
        match signed_request(
            uploader,
            "PUT",
            &format!("/{}", encode_path(&uploader.bucket, false)),
            None,
            Duration::from_secs(10),
        )
        .await
        {
            Ok(_) => Ok(()),
            Err(error) if error.contains("409") => Ok(()),
            Err(error) => Err(error),
        }
    }

    async fn signed_request(
        uploader: &Uploader,
        method: &str,
        object: &str,
        body: Option<Vec<u8>>,
        timeout: Duration,
    ) -> Result<Vec<u8>, String> {
        let now = Utc::now();
        let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
        let payload_hash = hex_sha256(body.as_deref().unwrap_or(b""));
        let authorization = uploader.authorization(method, object, &amz_date, &payload_hash, now);
        let url = format!("{}://{}{}", uploader.scheme, uploader.authority, object);
        let mut request = uploader
            .client
            .request(method.parse().expect("known method"), url)
            .header("x-amz-content-sha256", payload_hash)
            .header("x-amz-date", &amz_date)
            .header(AUTHORIZATION, authorization);
        request = match body {
            Some(bytes) => request.body(bytes),
            None => request,
        };
        let response = tokio::time::timeout(timeout, request.send())
            .await
            .map_err(|_| "timed out".to_owned())?
            .map_err(|error| format!("{method} {object}: {error}"))?;
        let status = response.status();
        if status.is_success() {
            response
                .bytes()
                .await
                .map(|bytes| bytes.to_vec())
                .map_err(|error| format!("{method} {object} body: {error}"))
        } else {
            Err(format!("{method} {object}: status {status}"))
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    #[ignore = "needs a live MinIO (LIVE_MINIO)"]
    async fn live_put_then_get_round_trips_the_object() {
        let Some(settings) = live_settings() else {
            return;
        };
        let uploader = Uploader::new(&settings).expect("uploader");
        create_bucket(&uploader).await.expect("create bucket");

        let directory = tempfile::tempdir().expect("tempdir");
        let path = directory.path().join("admin.live-round-trip.log.gz");
        let payload: Vec<u8> = (0..64 * 1024u32).map(|i| (i % 251) as u8).collect();
        std::fs::write(&path, &payload).expect("fixture");

        uploader.put_file(&path).await.expect("put");

        let stored = get_object(&uploader, "admin.live-round-trip.log.gz")
            .await
            .expect("get");
        assert_eq!(stored, payload, "stored bytes must equal the sent bytes");
    }
}
