use std::collections::HashMap;
use std::time::Duration;

use codex_stdio_domain_demo::{err_response, ok_response, RpcError, RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader, BufWriter};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::timeout;
use tokio_tungstenite::connect_async;

type PendingMap = std::sync::Arc<
    Mutex<HashMap<String, oneshot::Sender<Result<RpcResponse, String>>>>,
>;

#[tokio::main]
async fn main() {
    let ws_url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "ws://127.0.0.1:9002".to_string());

    let (ws_stream, _) = match connect_async(&ws_url).await {
        Ok(v) => v,
        Err(err) => {
            eprintln!("connect ws failed: {err}");
            return;
        }
    };

    let (ws_tx, mut ws_rx) = ws_stream.split();
    let (ws_send_tx, mut ws_send_rx) = mpsc::unbounded_channel::<String>();
    let pending: PendingMap = std::sync::Arc::new(Mutex::new(HashMap::new()));
    let pending_for_recv = pending.clone();

    tokio::spawn(async move {
        let mut tx = ws_tx;
        while let Some(msg) = ws_send_rx.recv().await {
            let _ = tx.send(msg.into()).await;
        }
    });

    tokio::spawn(async move {
        while let Some(Ok(msg)) = ws_rx.next().await {
            if !msg.is_text() {
                continue;
            }
            let txt = match msg.to_text() {
                Ok(v) => v.to_string(),
                Err(_) => continue,
            };
            let resp: RpcResponse = match serde_json::from_str(&txt) {
                Ok(v) => v,
                Err(_) => continue,
            };
            let key = response_id_key(&resp.id);
            if let Some(ch) = pending_for_recv.lock().await.remove(&key) {
                let _ = ch.send(Ok(resp));
            }
        }
    });

    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin).lines();
    let mut out = BufWriter::new(stdout);

    loop {
        let line = reader.next_line().await.ok().flatten();
        if line.is_none() {
            break;
        }

        let line = line.unwrap_or_default();
        if line.trim().is_empty() {
            continue;
        }

        let req: RpcRequest = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(err) => {
                let response = err_response(
                    RpcId::Null,
                    -32700,
                    format!("Invalid JSON-RPC message: {err}"),
                );
                write_response(&mut out, response).await;
                continue;
            }
        };

        let response = forward_request(req, &ws_send_tx, pending.clone()).await;
        write_response(&mut out, response).await;
    }
}

async fn forward_request(
    req: RpcRequest,
    ws_send_tx: &mpsc::UnboundedSender<String>,
    pending: PendingMap,
) -> RpcResponse {
    let key = response_id_key(&req.id);
    let (resp_tx, resp_rx) = oneshot::channel::<Result<RpcResponse, String>>();
    pending.lock().await.insert(key, resp_tx);

    let payload = match serde_json::to_string(&req) {
        Ok(v) => v,
        Err(err) => {
            pending.lock().await.remove(&response_id_key(&req.id));
            return err_response(
                req.id,
                -32603,
                format!("Failed to encode request: {err}"),
            );
        }
    };

    if ws_send_tx.send(payload).is_err() {
        pending.lock().await.remove(&response_id_key(&req.id));
        return err_response(
            req.id,
            -32000,
            "upstream websocket channel closed".to_string(),
        );
    }

    match timeout(Duration::from_secs(20), resp_rx).await {
        Ok(Ok(Ok(resp))) => resp,
        Ok(Ok(Err(err))) => err_response(req.id, -32603, err),
        Ok(Err(_)) => {
            pending.lock().await.remove(&response_id_key(&req.id));
            err_response(req.id, -32000, "response channel closed".to_string())
        }
        Err(_) => {
            pending.lock().await.remove(&response_id_key(&req.id));
            err_response(req.id, -32000, "upstream response timeout".to_string())
        }
    }
}

async fn write_response(out: &mut BufWriter<io::Stdout>, response: RpcResponse) {
    let response_text = match serde_json::to_string(&response) {
        Ok(v) => v,
        Err(err) => {
            let fallback = RpcResponse {
                jsonrpc: Some("2.0".to_string()),
                id: RpcId::Null,
                result: None,
                error: Some(RpcError {
                    code: -32603,
                    message: format!("response encode failed: {err}"),
                }),
            };
            serde_json::to_string(&fallback).unwrap_or_else(|_| {
                r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"response encode failed"}}"#.to_string()
            })
        }
    };
    let _ = out.write_all(response_text.as_bytes()).await;
    let _ = out.write_all(b"\n").await;
    let _ = out.flush().await;
}

fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".into(),
    }
}
