use std::env;
use std::fs;
use std::path::PathBuf;
use std::process::{exit, Command, Stdio};

use serde_json::{json, Value};
use tokio::sync::mpsc;

use vts::server::{provider::{claude, codex}, ws};
use vts::{err_response, RpcRequest, RpcResponse};

enum Backend {
    Uninitialized,
    Codex(codex::CodexBackend),
    Claude(claude::ClaudeBackend),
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
                match codex::CodexBackend::spawn(&cmd, self.event_tx.clone()) {
                    Ok(v) => Backend::Codex(v),
                    Err(err) => {
                        return err_response(req.id, -32000, format!("bootstrap codex failed: {err}"));
                    }
                }
            }
            "claude" => {
                let cmd = command.unwrap_or_else(default_claude_backend);
                Backend::Claude(claude::ClaudeBackend::new(self.event_tx.clone(), cmd))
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

impl ws::WsBackend for VtsBackend {
    fn call<'a>(&'a mut self, req: RpcRequest) -> ws::BackendFuture<'a> {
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

enum CliCommand {
    Daemon { listen_addr: String },
    Kill,
    Serve { listen_addr: String },
}

fn pid_file_path() -> PathBuf {
    let home = env::var("HOME")
        .or_else(|_| env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());
    PathBuf::from(home).join(".vibetunnel").join("vts.pid")
}

fn ensure_pid_dir() -> Result<(), String> {
    let pid_path = pid_file_path();
    let Some(parent) = pid_path.parent() else {
        return Err("invalid pid file path".to_string());
    };
    fs::create_dir_all(parent).map_err(|err| format!("create pid directory failed: {err}"))
}

fn read_pid() -> Option<u32> {
    let raw = fs::read_to_string(pid_file_path()).ok()?;
    raw.trim().parse::<u32>().ok()
}

fn write_pid(pid: u32) -> Result<(), String> {
    ensure_pid_dir()?;
    fs::write(pid_file_path(), format!("{pid}\n"))
        .map_err(|err| format!("write pid file failed: {err}"))
}

fn clear_pid_file() {
    let _ = fs::remove_file(pid_file_path());
}

fn process_is_running(pid: u32) -> bool {
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

fn spawn_daemon(listen_addr: &str) -> Result<u32, String> {
    let exe = env::current_exe().map_err(|err| format!("resolve current exe failed: {err}"))?;
    let child = Command::new(exe)
        .arg("__serve")
        .arg(listen_addr)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .map_err(|err| format!("spawn daemon failed: {err}"))?;
    let pid = child.id();
    write_pid(pid)?;
    Ok(pid)
}

fn kill_daemon(pid: u32) -> Result<(), String> {
    let status = Command::new("kill")
        .arg(pid.to_string())
        .status()
        .map_err(|err| format!("invoke kill failed: {err}"))?;
    if status.success() {
        Ok(())
    } else {
        Err(format!("kill exited with status: {status}"))
    }
}

fn parse_args() -> Result<CliCommand, String> {
    let mut args = env::args().skip(1);
    match args.next().as_deref() {
        Some("daemon") => {
            let listen_addr = args
                .next()
                .unwrap_or_else(|| "127.0.0.1:9002".to_string());
            Ok(CliCommand::Daemon { listen_addr })
        }
        Some("kill") => Ok(CliCommand::Kill),
        Some("__serve") => {
            let listen_addr = args
                .next()
                .unwrap_or_else(|| "127.0.0.1:9002".to_string());
            Ok(CliCommand::Serve { listen_addr })
        }
        Some(other) => Err(format!(
            "unknown command: {other}\nusage: vts daemon [listen_addr] | vts kill"
        )),
        None => Err("usage: vts daemon [listen_addr] | vts kill".to_string()),
    }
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
    let command = match parse_args() {
        Ok(command) => command,
        Err(err) => {
            eprintln!("{err}");
            exit(1);
        }
    };

    match command {
        CliCommand::Daemon { listen_addr } => {
            if let Some(pid) = read_pid() {
                if process_is_running(pid) {
                    println!("vts already running (pid: {pid})");
                    return;
                }
                clear_pid_file();
            }

            match spawn_daemon(&listen_addr) {
                Ok(pid) => {
                    println!("vts daemon started (pid: {pid}) on ws://{listen_addr}");
                }
                Err(err) => {
                    eprintln!("vts daemon failed: {err}");
                    exit(1);
                }
            }
        }
        CliCommand::Kill => {
            let Some(pid) = read_pid() else {
                println!("vts is not running");
                return;
            };

            if !process_is_running(pid) {
                clear_pid_file();
                println!("vts is not running");
                return;
            }

            match kill_daemon(pid) {
                Ok(()) => {
                    clear_pid_file();
                    println!("vts stopped (pid: {pid})");
                }
                Err(err) => {
                    eprintln!("vts kill failed: {err}");
                    exit(1);
                }
            }
        }
        CliCommand::Serve { listen_addr } => {
            let result = ws::run_ws_server(
                listen_addr,
                "vts".to_string(),
                |event_tx| Ok(VtsBackend::new(event_tx)),
            )
            .await;

            clear_pid_file();

            if let Err(err) = result {
                eprintln!("vts failed: {err}");
                exit(1);
            }
        }
    }
}
