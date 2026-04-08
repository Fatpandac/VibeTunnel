use std::collections::HashMap;
use std::io::Write;

use codex_stdio_domain_demo::{RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::sync::{mpsc, oneshot};
use tokio_tungstenite::connect_async;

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

    let (ws_stream, _) = connect_async(&url)
        .await
        .expect("connect ws");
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
    println!("聊天模式：输入中文/英文自然语言，输入 `help` 查看示例，输入 `exit` 退出");

    if let Err(err) = run_chat_interactive(&mut client).await {
        eprintln!("chat failed: {err}");
    }
}

async fn run_chat_interactive(client: &mut WsClient) -> Result<(), String> {
    let stdin = io::stdin();
    let mut reader = BufReader::new(stdin).lines();

    loop {
        print!("你: ");
        let _ = std::io::stdout().flush();
        let line = reader.next_line().await.map_err(|e| e.to_string())?;
        if line.is_none() {
            break;
        }
        let input = line.unwrap_or_default().trim().to_string();
        if input.is_empty() {
            continue;
        }

        if input.eq_ignore_ascii_case("exit") || input.eq_ignore_ascii_case("quit") || input == "再见" {
            println!("助手: 再见！");
            break;
        }

        if let Some((method, params)) = parse_nlp(&input) {
            let result = match client.request(&method, params).await {
                Ok(v) => v,
                Err(e) => {
                    println!("助手: 调用失败，原因 {e}");
                    continue;
                }
            };
            println!("助手: {result}");
        } else if input == "help" {
            print_help();
        } else {
            println!("助手: 我暂时只能理解下面指令：");
            print_help();
            println!("或者发 JSON 风格：raw {{ \"method\": \"domain.get\", \"params\": {{\"key\":\"a\"}} }}");
        }
    }

    Ok(())
}

fn parse_nlp(input: &str) -> Option<(String, Value)> {
    let line = input.trim();
    if line.is_empty() {
        return None;
    }
    if line == "hello" || line == "你好" || line == "hi" {
        return None;
    }
    if matches!(
        line,
        "init" | "initialize" | "初始化" | "初始化服务" | "hello init" | "能力"
    ) {
        return Some(("init".to_string(), json!({})));
    }
    if line == "ping" || line == "心跳" || line == "连通" {
        return Some(("system.ping".to_string(), json!({})));
    }
    if line.contains("列出") || line.contains("列表") || line == "list" {
        return Some(("domain.list".to_string(), json!({})));
    }
    if line.contains("清空") {
        return Some(("domain.clear".to_string(), json!({})));
    }
    if line.starts_with("设置") || line.starts_with("set ") {
        if let Some((k, v)) = parse_set(line) {
            return Some(("domain.set".to_string(), json!({ "key": k, "value": v })));
        }
    }
    if line.starts_with("删除") || line.starts_with("delete ") || line.starts_with("移除") {
        if let Some(k) = parse_key_expr(line) {
            return Some(("domain.delete".to_string(), json!({ "key": k })));
        }
    }
    if line.starts_with("获取") || line.starts_with("读取") || line.starts_with("查") || line.starts_with("get ") {
        if let Some(k) = parse_key_expr(line) {
            return Some(("domain.get".to_string(), json!({ "key": k })));
        }
    }
    if let Some(raw) = line.strip_prefix("raw ") {
        if let Ok(v) = serde_json::from_str::<Value>(raw) {
            if let Some(obj) = v.as_object() {
                if let Some(method) = obj.get("method").and_then(Value::as_str) {
                    let params = obj.get("params").cloned().unwrap_or(json!({}));
                    return Some((method.to_string(), params));
                }
            }
        }
        return None;
    }
    None
}

fn parse_set(line: &str) -> Option<(String, String)> {
    let mut s = line.trim();
    if let Some(rest) = s.strip_prefix("设置") {
        s = rest.trim();
    }
    if let Some(rest) = s.strip_prefix("set ") {
        s = rest.trim();
    }
    if s.is_empty() {
        return None;
    }
    let mut parts = s.splitn(2, |c: char| c == ' ' || c == ':' || c == '：' || c == '=');
    let key = parts.next()?.trim().to_string();
    let value = parts.next().unwrap_or("").trim().to_string();
    if key.is_empty() || value.is_empty() {
        return None;
    }
    Some((key, value))
}

fn parse_key_expr(line: &str) -> Option<String> {
    let mut s = line.trim();
    for p in ["获取", "读取", "查", "设置", "设置值", "删除", "移除", "delete ", "get ", "set "] {
        if s.starts_with(p) {
            s = s.trim_start_matches(p).trim();
            break;
        }
    }
    if s.is_empty() {
        return None;
    }
    let mut key = s.splitn(2, |c: char| c == ' ' || c == '为' || c == '是').next()?.trim();
    if key.is_empty() {
        return None;
    }
    Some(key.to_string())
}

fn print_help() {
    println!("  - 你好 / hello（只是打招呼）");
    println!("  - 初始化: init / 初始化");
    println!("  - 读取示例: 获取 keyA / 查 a");
    println!("  - 设置示例: 设置 a 1 / set a 1");
    println!("  - 删除示例: 删除 a / remove a");
    println!("  - 列表: 列表 / list");
    println!("  - 清空: 清空");
    println!("  - 测试: ping");
    println!("  - raw <json>（高级）");
    println!("  - exit（退出）");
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

fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".into(),
    }
}

