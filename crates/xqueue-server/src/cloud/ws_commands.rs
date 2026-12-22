//! CloudAgent WebSocket `/api/v1/commands` remote command receiver (`wsSender.ts`).

use super::CloudAgent;
use futures_util::{SinkExt, StreamExt};
use std::io::Read;
use std::time::Duration;
use tokio::sync::watch;
use tokio_tungstenite::tungstenite::Message as WsMsg;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::http::HeaderValue;
use xqueue_core::codec::{decode_wire_value, encode_js_safe_value, json_to_rmpv, rmpv_to_json};

const MAX_CLOUD_WS_DECOMPRESSED_BYTES: usize = 16 * 1024 * 1024;
const ZSTD_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

fn decompress_zstd_bounded(input: &[u8], max_bytes: usize) -> Result<Vec<u8>, String> {
    let decoder = zstd::stream::read::Decoder::new(input)
        .map_err(|e| format!("zstd decoder init failed: {e}"))?;
    let mut limited = decoder.take((max_bytes + 1) as u64);
    let mut out = Vec::new();
    limited
        .read_to_end(&mut out)
        .map_err(|e| format!("zstd decompress failed: {e}"))?;
    if out.len() > max_bytes {
        return Err(format!(
            "Cloud WS frame exceeds maximum decompressed size ({max_bytes} bytes)"
        ));
    }
    Ok(out)
}

fn decode_binary_frame(bin: &[u8]) -> Result<serde_json::Value, String> {
    let payload: Vec<u8> = if bin.len() >= 4 && bin[..4] == ZSTD_MAGIC {
        decompress_zstd_bounded(bin, MAX_CLOUD_WS_DECOMPRESSED_BYTES)?
    } else {
        bin.to_vec()
    };
    if let Ok(val) = decode_wire_value(&payload) {
        return Ok(rmpv_to_json(&val));
    }
    serde_json::from_slice(&payload).map_err(|e| format!("Invalid cloud WS binary payload: {e}"))
}

fn encode_zstd_msgpack(val: &serde_json::Value) -> Result<Vec<u8>, String> {
    let mp = encode_js_safe_value(&json_to_rmpv(val))
        .map_err(|e| format!("msgpack encode failed: {e}"))?;
    zstd::bulk::compress(&mp, 3).map_err(|e| format!("zstd compress failed: {e}"))
}

impl CloudAgent {
    pub(super) async fn run_command_ws_loop(&self, stop_rx: &mut watch::Receiver<bool>) {
        let base = self.config.url.trim_end_matches('/');
        let ws_base = if let Some(rest) = base.strip_prefix("https://") {
            format!("wss://{rest}")
        } else if let Some(rest) = base.strip_prefix("http://") {
            format!("ws://{rest}")
        } else {
            base.to_string()
        };
        let ws_url = format!("{ws_base}/api/v1/commands");
        let remote_hdr = if self.config.enable_commands { "1" } else { "0" };
        let mut backoff_ms = 1_000u64;

        loop {
            if *stop_rx.borrow() {
                break;
            }
            let Ok(mut req) = ws_url.as_str().into_client_request() else {
                break;
            };
            let hdrs = req.headers_mut();
            if let Ok(v) = HeaderValue::from_str(&format!("Bearer {}", self.config.api_key)) {
                hdrs.insert("Authorization", v);
            }
            if let Ok(v) = HeaderValue::from_str(&self.config.instance_id) {
                hdrs.insert("X-Instance-Id", v);
            }
            hdrs.insert("X-Remote-Commands", HeaderValue::from_static(remote_hdr));
            hdrs.insert("X-Protocol", HeaderValue::from_static("msgpack"));
            hdrs.insert("X-Encoding", HeaderValue::from_static("zstd"));
            match tokio_tungstenite::connect_async(req).await {
                Ok((ws_stream, _)) => {
                    backoff_ms = 1_000;
                    let (mut write, mut read) = ws_stream.split();
                    loop {
                        tokio::select! {
                            _ = stop_rx.changed() => {
                                let _ = write.close().await;
                                return;
                            }
                            msg = read.next() => {
                                match msg {
                                    Some(Ok(WsMsg::Text(txt))) => {
                                        if let Ok(val) = serde_json::from_str::<serde_json::Value>(&txt) {
                                            if let Some(reply) = self.handle_cloud_ws_msg(&val).await {
                                                if let Ok(frame) = encode_zstd_msgpack(&reply) {
                                                    let _ = write.send(WsMsg::Binary(frame.into())).await;
                                                }
                                            }
                                        }
                                    }
                                    Some(Ok(WsMsg::Binary(bin))) => {
                                        if let Ok(val) = decode_binary_frame(&bin) {
                                            if let Some(reply) = self.handle_cloud_ws_msg(&val).await {
                                                if let Ok(frame) = encode_zstd_msgpack(&reply) {
                                                    let _ = write.send(WsMsg::Binary(frame.into())).await;
                                                }
                                            }
                                        }
                                    }
                                    Some(Ok(WsMsg::Ping(p))) => {
                                        let _ = write.send(WsMsg::Pong(p)).await;
                                    }
                                    Some(Ok(WsMsg::Close(_))) | None | Some(Err(_)) => break,
                                    _ => {}
                                }
                            }
                        }
                    }
                    // Always wait reconnect backoff after close (matches wsSender.ts:121).
                    tokio::select! {
                        _ = stop_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(30_000);
                }
                Err(_) => {
                    tokio::select! {
                        _ = stop_rx.changed() => break,
                        _ = tokio::time::sleep(Duration::from_millis(backoff_ms)) => {}
                    }
                    backoff_ms = (backoff_ms * 2).min(30_000);
                }
            }
        }
    }

    async fn handle_cloud_ws_msg(&self, msg: &serde_json::Value) -> Option<serde_json::Value> {
        let msg_type = msg.get("type").and_then(|v| v.as_str()).unwrap_or("");
        match msg_type {
            "ping" => Some(serde_json::json!({ "type": "pong" })),
            "pong" | "handshake_ack" => None,
            "command" => {
                if !self.config.enable_commands {
                    return None;
                }
                if msg.get("action").and_then(|v| v.as_str()).is_none() || msg.get("id").is_none() {
                    return None;
                }
                Some(self.execute_remote_command(msg).await)
            }
            _ => None,
        }
    }
}
