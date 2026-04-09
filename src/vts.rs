use std::env;
use std::process::exit;

use serde_json::{json, Value};
use tokio::sync::mpsc;

use codex_stdio_domain_demo::{err_response, RpcRequest, RpcResponse};

mod ws_claude_server;
mod ws_codex_server;
mod ws_server;

enum Backend {
    Uninitialized,
    Codex(ws_codex_server::CodexBackend),
    Claude(ws_claude_server::ClaudeBackend),
}

struct VtsBackend {
    event_tx: mpsc::UnboundedSender<Value>,
    backend: Backend,
}

impl VtsBackend {
    fn new(event_tx: mpsc::UnboundedSender<Value>) -> Self {
        Self {
            event_tx,
            backend: Backend::Uninitialized,
        }
    }

    fn parse_bootstrap_command(raw: &Value) -> Option<Vec<String>> {
        raw.as_array().map(|items| {
            items
                .iter()
                .filter_map(|item| item.as_str().map(str::to_string))
                .collect::<Vec<_>>()
        })
    }

    async fn bootstrap(&mut self, req: RpcRequest) -> RpcResponse {
        let params = req.params;
        let provider = params
            .get("provider")
            .and_then(Value::as_str)
            .unwrap_or("codex");
        let command = params
            .get("backendCommand")
            .cloned()
            .and_then(|raw| Self::parse_bootstrap_command(&raw));

        let backend = match provider {
            "codex" => {
                let cmd = command.unwrap_or_else(default_codex_backend);
                if cmd.is_empty() {
                    return err_response(
                        req.id,
                        -32000,
                        "bootstrap codex requires non-empty backendCommand",
                    );
                }
                match ws_codex_server::CodexBackend::spawn(&cmd, self.event_tx.clone()) {
                    Ok(v) => Backend::Codex(v),
                    Err(err) => {
                        return err_response(req.id, -32000, format!("bootstrap codex failed: {err}"));
                    }
                }
            }
            "claude" => {
                let cmd = command.unwrap_or_else(default_claude_backend);
                Backend::Claude(ws_claude_server::ClaudeBackend::new(self.event_tx.clone(), cmd))
            }
            _ => {
                return err_response(
                    req.id,
                    -32601,
                    format!("unsupported provider: {provider}"),
                )
            }
        };

        self.backend = backend;
        RpcResponse {
            jsonrpc: Some("2.0".into()),
            id: req.id,
            result: Some(json!({
                "provider": provider,
                "ok": true,
            })),
            error: None,
        }
    }
}

impl ws_server::WsBackend for VtsBackend {
    fn call<'a>(&'a mut self, req: RpcRequest) -> ws_server::BackendFuture<'a> {
        Box::pin(async move {
            match req.method.as_str() {
                "vts/bootstrap" => self.bootstrap(req).await,
                _ => match &mut self.backend {
                    Backend::Uninitialized => err_response(
                        req.id,
                        -32602,
                        "backend not initialized, call vts/bootstrap first",
                    ),
                    Backend::Codex(backend) => backend.call(req).await,
                    Backend::Claude(backend) => backend.call(req).await,
                },
            }
        })
    }
}

fn parse_args() -> String {
    env::args()
        .skip(1)
        .find(|arg| !arg.starts_with('-'))
        .unwrap_or_else(|| "127.0.0.1:9002".to_string())
}

fn default_codex_backend() -> Vec<String> {
    vec![
        "codex".to_string(),
        "app-server".to_string(),
        "--listen".to_string(),
        "stdio://".to_string(),
    ]
}

fn default_claude_backend() -> Vec<String> {
    vec![
        "claude".to_string(),
        "--verbose".to_string(),
        "--output-format".to_string(),
        "stream-json".to_string(),
    ]
}

#[tokio::main]
async fn main() {
    let listen_addr = parse_args();
    let result = ws_server::run_ws_server(
        listen_addr,
        "vts".to_string(),
        |event_tx| Ok(VtsBackend::new(event_tx)),
    )
    .await;

    if let Err(err) = result {
        eprintln!("vts failed: {err}");
        exit(1);
    }
}
