use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;

use codex_stdio_domain_demo::{err_response, RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::accept_async;

pub type BackendFuture<'a> = Pin<Box<dyn Future<Output = RpcResponse> + Send + 'a>>;

pub trait WsBackend {
    fn call<'a>(&'a mut self, req: RpcRequest) -> BackendFuture<'a>;
}

pub async fn run_ws_server<B, F>(listen_addr: String, label: String, backend_factory: F) -> Result<(), String>
where
    B: WsBackend + Send + 'static,
    F: Fn(mpsc::UnboundedSender<Value>) -> Result<B, String> + Send + Sync + Clone + 'static,
{
    let listener = TcpListener::bind(&listen_addr)
        .await
        .map_err(|err| format!("bind websocket address failed: {err}"))?;
    println!("{label} listening on ws://{listen_addr}");

    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(err) => {
                eprintln!("accept error: {err}");
                continue;
            }
        };

        let label = label.clone();
        let make_backend = backend_factory.clone();
        tokio::spawn(async move {
            let (event_tx, event_rx) = mpsc::unbounded_channel::<Value>();
            let backend = match make_backend(event_tx.clone()) {
                Ok(v) => v,
                Err(err) => {
                    eprintln!("create backend failed: {err}");
                    return;
                }
            };
            if let Err(err) = handle_conn(stream, peer, backend, label, event_rx).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_conn<B: WsBackend + Send>(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    mut backend: B,
    label: String,
    mut event_rx: mpsc::UnboundedReceiver<Value>,
) -> Result<(), String> {
    let ws_stream = accept_async(stream)
        .await
        .map_err(|e| format!("accept websocket failed: {e}"))?;
    println!("{label} connected: {peer}");
    let (ws_tx, mut ws_rx) = ws_stream.split();

    let (send_tx, mut send_rx) = mpsc::unbounded_channel::<tokio_tungstenite::tungstenite::Message>();

    tokio::spawn(async move {
        let mut tx = ws_tx;
        loop {
            tokio::select! {
                msg = send_rx.recv() => {
                    let Some(msg) = msg else { break };
                    if tx.send(msg).await.is_err() {
                        break;
                    }
                }
                value = event_rx.recv() => {
                    let Some(value) = value else { break };
                    let text = serde_json::to_string(&value)
                        .unwrap_or_else(|_| "{}".to_string());
                    let _ = tx.send(text.into()).await;
                }
            }
        }
    });

    while let Some(msg) = ws_rx.next().await {
        let msg = msg.map_err(|e| format!("ws recv error: {e}"))?;
        if !msg.is_text() {
            continue;
        }

        let text = msg
            .into_text()
            .map_err(|err| format!("invalid websocket text: {err}"))?
            .to_string();
        if text.trim().is_empty() {
            continue;
        }

        let req: RpcRequest = match serde_json::from_str(&text) {
            Ok(v) => v,
            Err(err) => {
                let resp = err_response(
                    RpcId::Null,
                    -32700,
                    format!("Invalid JSON-RPC message: {err}"),
                );
                let _ = send_tx.send(
                    serde_json::to_string(&resp)
                        .unwrap_or_else(|_| {
                            "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32600,\"message\":\"invalid message\"}}"
                                .to_string()
                        })
                        .into(),
                );
                continue;
            }
        };

        let resp = backend.call(req).await;
        let encoded = serde_json::to_string(&resp).unwrap_or_else(|_| {
            "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32603,\"message\":\"response encode failed\"}}"
                .to_string()
        });
        let _ = send_tx.send(encoded.into());
    }

    Ok(())
}

pub fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".into(),
    }
}

pub fn response_id_key_from_value(value: &Value) -> Option<String> {
    let id = value.get("id")?;
    if id.is_null() {
        return Some("null".into());
    }
    if let Some(v) = id.as_u64() {
        return Some(v.to_string());
    }
    if let Some(v) = id.as_i64() {
        return Some(v.to_string());
    }
    if let Some(v) = id.as_str() {
        return Some(v.to_string());
    }
    None
}
