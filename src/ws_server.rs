use std::net::SocketAddr;

use codex_stdio_domain_demo::{err_response, ok_response, DomainStore, RpcRequest};
use futures_util::{SinkExt, StreamExt};
use serde_json::to_string;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

#[tokio::main]
async fn main() {
    let addr = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "127.0.0.1:9002".to_string());
    let listener = TcpListener::bind(&addr)
        .await
        .expect("bind websocket address");

    println!("ws-domain-server listening on ws://{addr}");
    let store = DomainStore::new();

    loop {
        let (stream, peer) = listener.accept().await.expect("accept tcp");
        let store = store.clone();
        tokio::spawn(async move {
            if let Err(err) = handle_conn(stream, peer, store).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

async fn handle_conn(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    store: std::sync::Arc<DomainStore>,
) -> Result<(), String> {
    let ws_stream = accept_async(stream).await.map_err(|e| e.to_string())?;
    println!("ws connected: {peer}");
    let (mut ws_tx, mut ws_rx) = ws_stream.split();

    while let Some(Ok(msg)) = ws_rx.next().await {
        if msg.is_text() {
            let text = msg.into_text().map_err(|e| e.to_string())?;
            if text.trim().is_empty() {
                continue;
            }

            let req: RpcRequest = match serde_json::from_str(&text) {
                Ok(v) => v,
                Err(err) => {
                    let err_resp = err_response(
                        codex_stdio_domain_demo::RpcId::Null,
                        -32700,
                        format!("Invalid JSON-RPC message: {err}"),
                    );
                    let out = to_string(&err_resp).map_err(|e| e.to_string())?;
                    ws_tx
                        .send(tokio_tungstenite::tungstenite::Message::Text(out.into()))
                        .await
                        .map_err(|e| e.to_string())?;
                    continue;
                }
            };

            let response = match store.clone().execute(&req.method, req.params.clone()).await {
                Ok(result) => ok_response(req.id, result),
                Err(msg) => err_response(req.id, -32601, msg),
            };

            let out = to_string(&response).map_err(|e| e.to_string())?;
            ws_tx
                .send(tokio_tungstenite::tungstenite::Message::Text(out.into()))
                .await
                .map_err(|e| e.to_string())?;
        } else if msg.is_close() {
            break;
        }
    }

    Ok(())
}

