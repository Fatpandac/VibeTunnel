use std::{collections::HashMap, sync::Arc};

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{timeout, Duration};

use codex_stdio_domain_demo::{err_response, RpcError, RpcId, RpcRequest, RpcResponse};

mod ws_server;

struct CodexBackend {
    _child: Child,
    stdin: Mutex<ChildStdin>,
    pending: Arc<HashMapLike>,
    send_lock: Mutex<()>,
}

type HashMapLike = tokio::sync::Mutex<HashMap<String, oneshot::Sender<RpcResponse>>>;

impl CodexBackend {
    fn spawn(cmd: &[String], event_tx: mpsc::UnboundedSender<Value>) -> Result<Self, String> {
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

        let pending: Arc<HashMapLike> = Arc::new(Mutex::new(HashMap::new()));
        let backend = Self {
            _child: child,
            stdin: Mutex::new(stdin),
            pending: pending.clone(),
            send_lock: Mutex::new(()),
        };
        backend.spawn_stdout_reader(stdout, pending, event_tx);

        Ok(backend)
    }

    fn spawn_stdout_reader(
        &self,
        stdout: ChildStdout,
        pending: Arc<HashMapLike>,
        event_tx: mpsc::UnboundedSender<Value>,
    ) {
        let event_tx = event_tx.clone();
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

                let consumed = if let Some(id) = ws_server::response_id_key_from_value(&value) {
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

    async fn call_inner(&mut self, req: RpcRequest) -> RpcResponse {
        let req_id = ws_server::response_id_key(&req.id);

        let payload = match serde_json::to_string(&req) {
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
        self.pending.lock().await.insert(req_id.clone(), resp_tx);

        {
            let _guard = self.send_lock.lock().await;
            let mut stdin = self.stdin.lock().await;
            if let Err(err) = stdin.write_all(payload.as_bytes()).await {
                let _ = self.pending.lock().await.remove(&req_id);
                return err_response(
                    req.id.clone(),
                    -32000,
                    format!("failed to write backend stdin: {err}"),
                );
            }
            if let Err(err) = stdin.flush().await {
                let _ = self.pending.lock().await.remove(&req_id);
                return err_response(
                    req.id.clone(),
                    -32000,
                    format!("failed to flush backend stdin: {err}"),
                );
            }
        }

        match timeout(Duration::from_secs(120), resp_rx).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(_)) => {
                err_response(req.id.clone(), -32000, "failed to read backend response")
            }
            Err(_) => {
                let _ = self.pending.lock().await.remove(&req_id);
                err_response(req.id.clone(), -32000, "timed out waiting for backend response")
            }
        }
    }
}

impl ws_server::WsBackend for CodexBackend {
    fn call<'a>(&'a mut self, req: RpcRequest) -> ws_server::BackendFuture<'a> {
        Box::pin(async move { self.call_inner(req).await })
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

    if let Err(err) = ws_server::run_ws_server(
        listen_addr,
        "ws-codex-server".to_string(),
        move |event_tx| CodexBackend::spawn(&backend_cmd, event_tx),
    )
    .await
    {
        eprintln!("server failed: {err}");
        std::process::exit(1);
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

    println!("backend command: {}", backend.join(" "));

    (listen, backend)
}
