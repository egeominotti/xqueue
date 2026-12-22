//! AWS Signature Version 4 request signing and retryable S3 object HTTP client.

use super::S3BackupManager;
use chrono::Utc;
use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};
use std::time::Duration;
use xqueue_core::error::{XQueueError, XResult};

type HmacSha256 = Hmac<Sha256>;

impl S3BackupManager {
    pub(crate) async fn put_object(
        &self,
        key: &str,
        body: Vec<u8>,
        content_type: &str,
    ) -> XResult<()> {
        self.send_signed("PUT", key, "", &body, content_type)
            .await?;
        Ok(())
    }

    pub(crate) async fn get_object(&self, key: &str) -> XResult<Vec<u8>> {
        self.send_signed("GET", key, "", &[], "").await
    }

    pub(crate) async fn delete_object(&self, key: &str) -> XResult<()> {
        self.send_signed("DELETE", key, "", &[], "").await?;
        Ok(())
    }

    pub(crate) async fn send_signed(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: &[u8],
        content_type: &str,
    ) -> XResult<Vec<u8>> {
        let base = self.config.endpoint.trim_end_matches('/');
        let parsed = url::Url::parse(base)
            .map_err(|e| XQueueError::Validation(format!("Invalid S3 endpoint: {e}")))?;
        let host = match parsed.port() {
            Some(p) => format!("{}:{p}", parsed.host_str().unwrap_or("")),
            None => parsed.host_str().unwrap_or("").to_string(),
        };
        let canonical_uri = if self.config.virtual_hosted_style {
            if key.is_empty() {
                "/".to_string()
            } else {
                format!("/{}", key.trim_start_matches('/'))
            }
        } else if key.is_empty() {
            format!("/{}", self.config.bucket)
        } else {
            format!("/{}/{}", self.config.bucket, key.trim_start_matches('/'))
        };
        let full_url = if query.is_empty() {
            format!("{base}{canonical_uri}")
        } else {
            format!("{base}{canonical_uri}?{query}")
        };

        let mut last_err = None;
        for attempt in 0..3u32 {
            let now = Utc::now();
            let amz_date = now.format("%Y%m%dT%H%M%SZ").to_string();
            let date_stamp = now.format("%Y%m%d").to_string();
            let payload_hash = hex::encode(Sha256::digest(body));

            let canonical_headers =
                format!("host:{host}\nx-amz-content-sha256:{payload_hash}\nx-amz-date:{amz_date}\n");
            let signed_headers = "host;x-amz-content-sha256;x-amz-date";
            let canonical_req = format!(
                "{method}\n{canonical_uri}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
            );
            let scope = format!("{date_stamp}/{}/s3/aws4_request", self.config.region);
            let string_to_sign = format!(
                "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
                hex::encode(Sha256::digest(canonical_req.as_bytes()))
            );
            let k_date = hmac_sha256(
                format!("AWS4{}", self.config.secret_access_key).as_bytes(),
                date_stamp.as_bytes(),
            );
            let k_region = hmac_sha256(&k_date, self.config.region.as_bytes());
            let k_service = hmac_sha256(&k_region, b"s3");
            let k_signing = hmac_sha256(&k_service, b"aws4_request");
            let sig = hex::encode(hmac_sha256(&k_signing, string_to_sign.as_bytes()));
            let auth = format!(
                "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={sig}",
                self.config.access_key_id
            );

            let req_method = method
                .parse::<reqwest::Method>()
                .map_err(|e| XQueueError::Internal(e.to_string()))?;
            let mut req = self
                .client
                .request(req_method, &full_url)
                .header("Host", &host)
                .header("x-amz-date", &amz_date)
                .header("x-amz-content-sha256", &payload_hash)
                .header("Authorization", auth);
            if !content_type.is_empty() {
                req = req.header("Content-Type", content_type);
            }
            if !body.is_empty() {
                req = req.body(body.to_vec());
            }

            match req.send().await {
                Ok(resp) => {
                    let status = resp.status();
                    let bytes = resp.bytes().await.unwrap_or_default().to_vec();
                    if status.is_success() {
                        return Ok(bytes);
                    }
                    let retryable = matches!(status.as_u16(), 408 | 429 | 500 | 503);
                    last_err = Some(XQueueError::Storage(format!(
                        "S3 {method} {key} failed with HTTP {status}"
                    )));
                    if !retryable || attempt == 2 {
                        break;
                    }
                }
                Err(e) => {
                    if e.is_timeout() {
                        return Err(XQueueError::Storage(format!("S3 request timed out: {e}")));
                    }
                    last_err = Some(XQueueError::Storage(format!("S3 network error: {e}")));
                    if attempt == 2 {
                        break;
                    }
                }
            }
            tokio::time::sleep(Duration::from_millis(500u64 << attempt)).await;
        }
        Err(last_err.unwrap_or_else(|| XQueueError::Storage("S3 request failed".into())))
    }
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("HMAC key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}
