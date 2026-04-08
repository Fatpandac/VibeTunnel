use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

use codex_stdio_domain_demo::{RpcRequest, RpcResponse, RpcId};

struct Session {
    stdin: tokio::process::ChildStdin,
    stdout: tokio::io::BufReader<tokio::process::ChildStdout>,
    next_id: i64,
}

impl Session {
    async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next_id += 1;
        let req = RpcRequest {
            jsonrpc: "2.0".to_string(),
            id: RpcId::Number(self.next_id),
            method: method.to_string(),
            params,
        };

        let payload = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        self.stdin
            .write_all(payload.as_bytes())
            .await
            .map_err(|e| e.to_string())?;
        self.stdin.write_all(b"\n").await.map_err(|e| e.to_string())?;
        self.stdin.flush().await.map_err(|e| e.to_string())?;

        let mut line = String::new();
        self.stdout
            .read_line(&mut line)
            .await
            .map_err(|e| e.to_string())?;

        let resp: RpcResponse = serde_json::from_str(&line.trim()).map_err(|e| e.to_string())?;
        if let Some(error) = resp.error {
            Err(error.message)
        } else {
            Ok(resp.result.unwrap_or(Value::Null))
        }
    }
}

#[tokio::main]
async fn main() {
    let server_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "target/debug/stdio-domain-server".to_string());

    let mut child = Command::new(server_path)
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .spawn()
        .expect("failed to start domain server process");

    let stdin = child
        .stdin
        .take()
        .expect("failed to open server stdin pipe");
    let stdout = child
        .stdout
        .take()
        .expect("failed to open server stdout pipe");

    let mut session = Session {
        stdin,
        stdout: BufReader::new(stdout),
        next_id: 0,
    };

    match session.request("init", json!({})).await {
        Ok(v) => println!("init => {v}"),
        Err(e) => println!("init error => {e}"),
    }
    match session.request("domain.set", json!({ "key":"a", "value":"1" })).await {
        Ok(v) => println!("set a=1 => {v}"),
        Err(e) => println!("set error => {e}"),
    }
    match session.request("domain.set", json!({ "key":"b", "value":"2" })).await {
        Ok(v) => println!("set b=2 => {v}"),
        Err(e) => println!("set error => {e}"),
    }
    match session.request("domain.list", json!({})).await {
        Ok(v) => println!("list => {v}"),
        Err(e) => println!("list error => {e}"),
    }
    match session.request("domain.get", json!({ "key":"a" })).await {
        Ok(v) => println!("get a => {v}"),
        Err(e) => println!("get error => {e}"),
    }
    match session.request("domain.delete", json!({ "key":"b" })).await {
        Ok(v) => println!("delete b => {v}"),
        Err(e) => println!("delete error => {e}"),
    }
    match session.request("domain.list", json!({})).await {
        Ok(v) => println!("list => {v}"),
        Err(e) => println!("list error => {e}"),
    }

    let _ = child.kill().await;
}
