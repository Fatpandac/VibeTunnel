use std::collections::HashMap;

use codex_stdio_domain_demo::{RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::connect_async;
use std::io::Write;

struct WsClient {
    tx: mpsc::UnboundedSender<String>,
    pending: std::sync::Arc<
        tokio::sync::Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
    >,
    next_id: i64,
}

#[tokio::main]
async fn main() {
    let url = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "ws://127.0.0.1:9002".to_string());

    let (ws_stream, _) = connect_async(&url).await.expect("connect ws");
    let (ws_tx, mut ws_rx) = ws_stream.split();

    let (send_tx, mut send_rx) = mpsc::unbounded_channel::<String>();
    let pending: std::sync::Arc<
        tokio::sync::Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>,
    > = std::sync::Arc::new(tokio::sync::Mutex::new(HashMap::new()));
    let pending_for_recv = pending.clone();

    tokio::spawn(async move {
        let mut tx = ws_tx;
        while let Some(msg) = send_rx.recv().await {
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
            let payload = if let Some(err) = resp.error {
                Err(err.message)
            } else {
                Ok(resp.result.unwrap_or(Value::Null))
            };
            if let Some(ch) = pending_for_recv.lock().await.remove(&key) {
                let _ = ch.send(payload);
            }
        }
    });

    let mut client = WsClient {
        tx: send_tx,
        pending,
        next_id: 0,
    };

    println!("Connected to {url}");
    println!("Try `help`");

    if let Err(err) = run_interactive(&mut client).await {
        eprintln!("interactive failed: {err}");
    }
}

async fn run_interactive(client: &mut WsClient) -> Result<(), String> {
    let stdin = io::stdin();
    let mut reader = BufReader::new(stdin).lines();

    loop {
        print!("> ");
        let _ = std::io::stdout().flush();

        let line = reader.next_line().await.map_err(|e| e.to_string())?;
        if line.is_none() {
            break;
        }
        let line = line.unwrap_or_default();
        let line = line.trim();
        if line.is_empty() {
            continue;
        }

        let mut parts = line.splitn(3, ' ');
        let cmd = parts.next().unwrap_or("");
        match cmd {
            "exit" | "quit" => break,
            "help" => {
                print_help();
            }
            "init" => match client.request("init", json!({})).await {
                Ok(v) => println!("{v}"),
                Err(e) => eprintln!("error: {e}"),
            },
            "ping" => match client.request("system.ping", json!({})).await {
                Ok(v) => println!("{v}"),
                Err(e) => eprintln!("error: {e}"),
            },
            "list" => match client.request("domain.list", json!({})).await {
                Ok(v) => println!("{v}"),
                Err(e) => eprintln!("error: {e}"),
            },
            "clear" => match client.request("domain.clear", json!({})).await {
                Ok(v) => println!("{v}"),
                Err(e) => eprintln!("error: {e}"),
            },
            "set" => {
                let key = parts.next().unwrap_or("").trim();
                let value = parts.next().unwrap_or("").to_string();
                if key.is_empty() {
                    eprintln!("usage: set <key> <value>");
                    continue;
                }
                let params = json!({ "key": key, "value": value });
                match client.request("domain.set", params).await {
                    Ok(v) => println!("{v}"),
                    Err(e) => eprintln!("error: {e}"),
                }
            }
            "get" => {
                let key = parts.next().unwrap_or("").trim();
                if key.is_empty() {
                    eprintln!("usage: get <key>");
                    continue;
                }
                match client
                    .request("domain.get", json!({ "key": key }))
                    .await
                {
                    Ok(v) => println!("{v}"),
                    Err(e) => eprintln!("error: {e}"),
                }
            }
            "delete" => {
                let key = parts.next().unwrap_or("").trim();
                if key.is_empty() {
                    eprintln!("usage: delete <key>");
                    continue;
                }
                match client
                    .request("domain.delete", json!({ "key": key }))
                    .await
                {
                    Ok(v) => println!("{v}"),
                    Err(e) => eprintln!("error: {e}"),
                }
            }
            "raw" => {
                let raw = parts.next().unwrap_or("").trim();
                if raw.is_empty() {
                    eprintln!("usage: raw <json>");
                    continue;
                }
                    match serde_json::from_str::<Value>(raw) {
                        Ok(v) => match value_to_method_params(v) {
                            Ok((method, params)) => match client.request(&method, params).await {
                                Ok(v) => println!("{v}"),
                                Err(e) => eprintln!("error: {e}"),
                        },
                        Err(e) => eprintln!("error: {e}"),
                    },
                    Err(err) => eprintln!("invalid json: {err}"),
                }
            }
            _ => {
                eprintln!("Unknown command: {cmd}");
                print_help();
            }
        }
    }

    Ok(())
}

fn print_help() {
    println!("commands:");
    println!("  init                  call init");
    println!("  ping                  system ping");
    println!("  list                  domain.list");
    println!("  set <key> <value>     domain.set");
    println!("  get <key>             domain.get");
    println!("  delete <key>          domain.delete");
    println!("  clear                 domain.clear");
    println!("  raw <json>            send custom: {{\\\"method\\\":..., \\\"params\\\":...}}");
    println!("  exit/quit             leave");
}

impl WsClient {
    async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next_id += 1;
        let id = self.next_id;
        let req = RpcRequest {
            jsonrpc: "2.0".to_string(),
            id: RpcId::Number(id),
            method: method.to_string(),
            params,
        };

        let key = id.to_string();
        let (resp_tx, resp_rx) = oneshot::channel::<Result<Value, String>>();
        self.pending.lock().await.insert(key, resp_tx);

        let payload = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        self.tx
            .send(payload)
            .map_err(|_| "send to ws failed".to_string())?;

        resp_rx
            .await
            .map_err(|_| "response channel closed".to_string())?
    }
}

fn value_to_method_params(v: Value) -> Result<(String, Value), String> {
    let obj = v
        .as_object()
        .ok_or_else(|| "raw input must be object".to_string())?;
    let method = obj
        .get("method")
        .and_then(Value::as_str)
        .ok_or_else(|| "raw must include method string".to_string())?
        .to_string();
    let params = obj.get("params").cloned().unwrap_or(Value::Object(serde_json::Map::new()));
    Ok((method, params))
}

fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".into(),
    }
}
