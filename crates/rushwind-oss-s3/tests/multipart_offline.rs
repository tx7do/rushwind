//! Offline multipart pins: the four actions are pure signing shapes —
//! no server needed to pin the wire URLs, the part-number bounds, and
//! the assembly rules. The lifecycle rides the live MinIO suite.

use rushwind_oss::{MultipartUploadId, ObjectStorage, StorageConfig, StorageError};
use rushwind_oss_s3::S3Storage;

fn config() -> StorageConfig {
    StorageConfig {
        endpoint: "127.0.0.1:9100".to_string(),
        region: "us-east-1".to_string(),
        access_key: "AKIDEXAMPLE".to_string(),
        secret_key: "secret".to_string(),
        token: None,
        use_ssl: false,
        force_path_style: true,
        bucket: "bucket".to_string(),
    }
}

fn storage() -> S3Storage {
    S3Storage::new(config()).expect("storage builds")
}

#[test]
fn part_numbers_are_bounded_before_any_wire_touch() {
    let storage = storage();
    let upload = MultipartUploadId("id".to_string());
    for bad in [0usize, 10001] {
        let err = storage
            .multipart_put("k", &upload, bad, b"x".as_slice())
            .now_or_never()
            .expect("validation fails before any request")
            .unwrap_err();
        assert!(
            matches!(err, StorageError::InvalidPart(ref m) if m.contains(&bad.to_string())),
            "{bad}: {err:?}"
        );
    }
}

#[test]
fn empty_parts_and_gaps_refuse_offline() {
    let storage = storage();
    let upload = MultipartUploadId("id".to_string());

    let err = storage
        .multipart_complete("k", &upload, &[])
        .now_or_never()
        .expect("empty parts fail before any request")
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidPart(ref m) if m.contains("at least one part")));

    let gapped = vec![(1usize, "a".to_string()), (3usize, "b".to_string())];
    let err = storage
        .multipart_complete("k", &upload, &gapped)
        .now_or_never()
        .expect("a gap fails before any request")
        .unwrap_err();
    assert!(matches!(err, StorageError::InvalidPart(ref m) if m.contains("contiguously")));
}

/// An empty part body is the same refusal the plain put gives.
#[test]
fn empty_part_bodies_refuse() {
    let storage = storage();
    let upload = MultipartUploadId("id".to_string());
    let err = storage
        .multipart_put("k", &upload, 1, &[])
        .now_or_never()
        .expect("empty bodies fail before any request")
        .unwrap_err();
    assert!(matches!(err, StorageError::EmptyObjectBody));
}

#[test]
fn empty_keys_refuse_every_multipart_face() {
    let storage = storage();
    let upload = MultipartUploadId("id".to_string());
    assert!(matches!(
        storage.multipart_begin("").now_or_never().unwrap(),
        Err(StorageError::EmptyObjectKey)
    ));
    assert!(matches!(
        storage
            .multipart_put("", &upload, 1, b"x".as_slice())
            .now_or_never()
            .unwrap(),
        Err(StorageError::EmptyObjectKey)
    ));
    assert!(matches!(
        storage
            .multipart_complete("", &upload, &[(1usize, "1".to_string())])
            .now_or_never()
            .unwrap(),
        Err(StorageError::EmptyObjectKey)
    ));
    assert!(matches!(
        storage.multipart_abort("", &upload).now_or_never().unwrap(),
        Err(StorageError::EmptyObjectKey)
    ));
}

/// The `now_or_never` shim: the multipart futures are validation-first,
/// so the refusal cases resolve without polling a runtime.
trait NowOrNever {
    type Output;
    fn now_or_never(self) -> Option<Self::Output>;
}

impl<T> NowOrNever for rushwind_oss::BoxFuture<'_, Result<T, StorageError>> {
    type Output = Result<T, StorageError>;
    fn now_or_never(self) -> Option<Self::Output> {
        use std::future::Future;
        use std::task::{Context, Poll};
        let waker = futures::task::noop_waker();
        let mut cx = Context::from_waker(&waker);
        let mut pinned = std::pin::pin!(self);
        match pinned.as_mut().poll(&mut cx) {
            Poll::Ready(outcome) => Some(outcome),
            Poll::Pending => None,
        }
    }
}

/// A one-shot TCP responder: accepts a single connection, reads the
/// request head, and answers with `status`.
async fn one_shot(status: &'static str) -> (String, tokio::task::JoinHandle<String>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let handle = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut buf = vec![0u8; 4096];
        let n = stream.read(&mut buf).await.unwrap();
        let head = String::from_utf8_lossy(&buf[..n]).to_string();
        stream
            .write_all(format!("HTTP/1.1 {status}\r\ncontent-length: 0\r\n\r\n").as_bytes())
            .await
            .unwrap();
        head
    });
    (format!("127.0.0.1:{}", addr.port()), handle)
}

#[tokio::test]
async fn health_check_probes_the_bucket_with_a_signed_head() {
    let (addr, server) = one_shot("200 OK").await;
    let mut cfg = config();
    cfg.endpoint = addr;
    let storage = S3Storage::new(cfg).unwrap();
    storage.health_check().await.expect("a 200 reads healthy");

    let head = server.await.unwrap();
    assert!(
        head.starts_with("HEAD /bucket"),
        "the probe is a head-bucket: {head}"
    );
    assert!(
        head.contains("X-Amz-Signature="),
        "the probe carries a signature: {head}"
    );
}

#[tokio::test]
async fn health_check_surfaces_a_bucket_error() {
    let (addr, server) = one_shot("403 Forbidden").await;
    let mut cfg = config();
    cfg.endpoint = addr;
    let storage = S3Storage::new(cfg).unwrap();
    let err = storage.health_check().await.unwrap_err();
    assert!(
        matches!(err, StorageError::Failed(ref m) if m.contains("403")),
        "{err:?}"
    );
    server.await.unwrap();
}
