use std::{collections::HashMap, net::SocketAddr, sync::Arc};

use codex_stdio_domain_demo::{err_response, RpcError, RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{timeout, Duration};
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<RpcResponse>>>>;

struct CodexBackend {
    _child: Child,
    stdin: Mutex<ChildStdin>,
    pending: PendingMap,
    send_lock: Mutex<()>,
    event_tx: mpsc::UnboundedSender<Value>,
}

impl CodexBackend {
    async fn spawn(cmd: &[String], event_tx: mpsc::UnboundedSender<Value>) -> Result<Self, String> {
        if cmd.is_empty() {
            return Err("No codex backend command provided".to_string());
        }

        let mut child = Command::new(&cmd[0]);
        if cmd.len() > 1 {
            child.args(&cmd[1..]);
        }
        let mut child = child
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .map_err(|e| format!("spawn backend command failed: {e}"))?;

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "backend stdin unavailable".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "backend stdout unavailable".to_string())?;

        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let backend = Self {
            _child: child,
            stdin: Mutex::new(stdin),
            pending: pending.clone(),
            send_lock: Mutex::new(()),
            event_tx,
        };
        backend.spawn_stdout_reader(stdout, pending);

        Ok(backend)
    }

    fn spawn_stdout_reader(&self, stdout: ChildStdout, pending: PendingMap) {
        let event_tx = self.event_tx.clone();
        tokio::spawn(async move {
            let mut out = BufReader::new(stdout);
            let mut line = String::new();
            loop {
                line.clear();
                let n = match out.read_line(&mut line).await {
                    Ok(n) => n,
                    Err(_) => break,
                };
                if n == 0 {
                    break;
                }
                if line.trim().is_empty() {
                    continue;
                }

                let value: Value = match serde_json::from_str(line.trim()) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                let consumed = if let Some(id) = response_id_key_from_value(&value) {
                    let waiter = {
                        let mut pending_map = pending.lock().await;
                        pending_map.remove(&id)
                    };

                    if let Some(tx) = waiter {
                        let msg = parse_rpc_response(value.clone()).unwrap_or_else(|err| {
                            err_response(
                                RpcId::Null,
                                -32603,
                                format!("invalid rpc response from backend: {err}"),
                            )
                        });
                        let _ = tx.send(msg);
                        true
                    } else {
                        false
                    }
                } else {
                    false
                };

                if !consumed {
                    let _ = event_tx.send(value);
                }
            }
        });
    }

    async fn call(&self, req: &RpcRequest) -> RpcResponse {
        let req_id = response_id_key(&req.id);

        let payload = match serde_json::to_string(req) {
            Ok(v) => v,
            Err(err) => {
                return err_response(
                    req.id.clone(),
                    -32603,
                    format!("Failed to encode request: {err}"),
                );
            }
        };
        let payload = format!("{payload}\n");

        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending.lock().await.insert(req_id, resp_tx);

        let _guard = self.send_lock.lock().await;
        let mut stdin = self.stdin.lock().await;
        if let Err(err) = stdin.write_all(payload.as_bytes()).await {
            let _ = self.pending.lock().await.remove(&response_id_key(&req.id));
            return err_response(
                req.id.clone(),
                -32000,
                format!("failed to write backend stdin: {err}"),
            );
        }
        if let Err(err) = stdin.flush().await {
            let _ = self.pending.lock().await.remove(&response_id_key(&req.id));
            return err_response(
                req.id.clone(),
                -32000,
                format!("failed to flush backend stdin: {err}"),
            );
        }
        drop(_guard);

        match timeout(Duration::from_secs(120), resp_rx).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(_)) => {
                err_response(req.id.clone(), -32000, "failed to read backend response")
            }
            Err(_) => {
                let _ = self.pending.lock().await.remove(&response_id_key(&req.id));
                err_response(req.id.clone(), -32000, "timed out waiting for backend response")
            }
        }
    }
}

fn parse_rpc_response(value: Value) -> Result<RpcResponse, String> {
    let id = value
        .get("id")
        .and_then(|id| {
            if id.is_null() {
                Some(RpcId::Null)
            } else if let Some(v) = id.as_u64() {
                v.try_into().ok().map(RpcId::Number)
            } else if let Some(v) = id.as_i64() {
                Some(RpcId::Number(v))
            } else if let Some(v) = id.as_str() {
                Some(RpcId::String(v.to_string()))
            } else {
                None
            }
        })
        .ok_or_else(|| "response missing id".to_string())?;

    let error = value
        .get("error")
        .and_then(|value| serde_json::from_value::<RpcError>(value.clone()).ok());

    let result = value.get("result").cloned();
    Ok(RpcResponse {
        jsonrpc: value
            .get("jsonrpc")
            .and_then(Value::as_str)
            .map(|v| v.to_string())
            .or_else(|| Some("2.0".into())),
        id,
        result,
        error,
    })
}

#[tokio::main]
async fn main() {
    let (listen_addr, backend_cmd) = parse_args();

    let listener = TcpListener::bind(&listen_addr)
        .await
        .expect("bind websocket address");
    println!("ws-codex-server listening on ws://{listen_addr}");
    println!("backend command: {}", backend_cmd.join(" "));

    loop {
        let (stream, peer) = match listener.accept().await {
            Ok(v) => v,
            Err(err) => {
                eprintln!("accept error: {err}");
                continue;
            }
        };
        let backend_cmd = backend_cmd.clone();

        tokio::spawn(async move {
            if let Err(err) = handle_conn(stream, peer, backend_cmd).await {
                eprintln!("connection error: {err}");
            }
        });
    }
}

fn parse_args() -> (String, Vec<String>) {
    let args: Vec<String> = std::env::args().collect();
    let mut listen = "127.0.0.1:9002".to_string();
    let mut backend: Vec<String> = vec![
        "codex".to_string(),
        "app-server".to_string(),
        "--listen".to_string(),
        "stdio://".to_string(),
    ];

    if args.len() > 1 {
        listen = args[1].clone();
    }

    if let Some(pos) = args.iter().position(|arg| arg == "--") {
        let cmd_slice = &args[pos + 1..];
        if !cmd_slice.is_empty() {
            backend = cmd_slice.to_vec();
        }
        if pos == 1 {
            listen = "127.0.0.1:9002".to_string();
        }
    }

    (listen, backend)
}

async fn handle_conn(
    stream: tokio::net::TcpStream,
    peer: SocketAddr,
    backend_cmd: Vec<String>,
) -> Result<(), String> {
    let ws_stream = accept_async(stream)
        .await
        .map_err(|e| format!("accept websocket failed: {e}"))?;
    println!("ws-codex connected: {peer}");
    let (ws_tx, mut ws_rx) = ws_stream.split();

    let (send_tx, mut send_rx) =
        mpsc::unbounded_channel::<tokio_tungstenite::tungstenite::Message>();
    let (event_tx, mut event_rx) = mpsc::unbounded_channel::<Value>();
    let backend = CodexBackend::spawn(&backend_cmd, event_tx).await?;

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
                    let text = serde_json::to_string(&value).unwrap_or_else(|_| "{}".to_string());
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
                        .unwrap_or_else(|_| "{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{\"code\":-32600,\"message\":\"invalid message\"}}".to_string())
                        .into(),
                );
                continue;
            }
        };

        let resp = backend.call(&req).await;
        let encoded = serde_json::to_string(&resp).unwrap_or_else(|_| {
            format!(
                "{{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{{\"code\":-32603,\"message\":\"response encode failed\"}}}}"
            )
        });
        let _ = send_tx.send(encoded.into());
    }

    Ok(())
}

fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".into(),
    }
}

fn response_id_key_from_value(value: &Value) -> Option<String> {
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
