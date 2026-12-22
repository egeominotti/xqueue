//! Core per-job lifecycle & state HTTP routes (`/jobs/:id/{ack,fail,promote,data,state,result,progress,priority,discard,move-to-delayed,delay}`).

use super::helpers::{cmd_json_resp, err_resp, read_json_body, run_cmd};
use super::server::HttpState;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use axum::response::Response;

pub(super) async fn handle_job_ctrl_route(
    state: &HttpState,
    method: &Method,
    id: &str,
    action: &str,
    req: Request<Body>,
    req_origin: Option<&str>,
) -> Response {
    match (action, method.as_str()) {
        ("ack", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("ACK"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("fail", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("FAIL"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("promote", "POST") => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "Promote", "id": id })).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("data", "PUT") => {
            let body = match read_json_body(req, false).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            let r = run_cmd(
                state,
                serde_json::json!({ "cmd": "Update", "id": id, "data": body.get("data") }),
            )
            .await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("state", "GET") => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "GetState", "id": id })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ("result", "GET") => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "GetResult", "id": id })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ("progress", "GET") => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "GetProgress", "id": id })).await;
            cmd_json_resp(r, StatusCode::NOT_FOUND, &state.cors, req_origin)
        }
        ("progress", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("Progress"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("priority", "PUT") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("ChangePriority"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("discard", "POST") => {
            let r = run_cmd(state, serde_json::json!({ "cmd": "Discard", "id": id })).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("move-to-delayed", "POST") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("MoveToDelayed"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        ("delay", "PUT") => {
            let mut body = match read_json_body(req, true).await {
                Ok(b) => b,
                Err((st, e)) => return err_resp(st, e, &state.cors, req_origin),
            };
            body.insert("cmd".into(), serde_json::json!("ChangeDelay"));
            body.insert("id".into(), serde_json::json!(id));
            let r = run_cmd(state, serde_json::Value::Object(body)).await;
            cmd_json_resp(r, StatusCode::BAD_REQUEST, &state.cors, req_origin)
        }
        _ => err_resp(StatusCode::NOT_FOUND, "Not found", &state.cors, req_origin),
    }
}
