use std::{
    collections::HashMap,
    fs,
    sync::atomic::{AtomicU64, Ordering},
    path::PathBuf,
    time::{SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use std::process::Stdio;
use tokio::process::Command;
use tokio::sync::mpsc;

use codex_stdio_domain_demo::{err_response, RpcId, RpcRequest, RpcResponse};
use crate::ws_server;

pub struct ClaudeBackend {
    event_tx: mpsc::UnboundedSender<Value>,
    backend_command: Vec<String>,
    threads: tokio::sync::Mutex<HashMap<String, ClaudeThread>>,
    thread_counter: AtomicU64,
    turn_counter: AtomicU64,
    thread_store_path: PathBuf,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClaudeTurnRecord {
    role: String,
    text: String,
}

#[derive(Clone, Debug)]
struct ClaudeToolBlockDraft {
    id: String,
    name: String,
    input_json: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct ClaudeThread {
    loaded: bool,
    turns: Vec<ClaudeTurnRecord>,
}

impl ClaudeBackend {
    pub fn new(event_tx: mpsc::UnboundedSender<Value>, backend_command: Vec<String>) -> Self {
        let thread_store_path = thread_store_path();
        let threads = load_threads_from_disk(&thread_store_path);

        Self {
            event_tx,
            backend_command: if backend_command.is_empty() {
                default_claude_backend_command()
            } else {
                backend_command
            },
            threads: tokio::sync::Mutex::new(threads),
            thread_counter: AtomicU64::new(0),
            turn_counter: AtomicU64::new(0),
            thread_store_path,
        }
    }

    async fn call_inner(&self, req: RpcRequest) -> RpcResponse {
        let thread_id = req.params.get("threadId").and_then(Value::as_str).map(str::to_string);
        let input = extract_turn_input(&req.params);

        match req.method.as_str() {
            "initialize" => {
                RpcResponse {
                    jsonrpc: Some("2.0".into()),
                    id: req.id.clone(),
                    result: Some(json!({
                        "provider": "claude",
                        "model": "claude-cli-stream-json",
                        "capabilities": ["turn/start", "turn/interrupt", "thread/start", "thread/resume", "thread/read"]
                    })),
                    error: None,
                }
            }
            "thread/start" => self.start_thread(req.id).await,
            "thread/resume" => self.resume_thread(req.id, req.params.get("threadId")).await,
            "thread/read" => self.read_thread(req.id, req.params.get("threadId")).await,
            "turn/start" => {
                self.start_turn(
                    req.id,
                    thread_id.as_deref(),
                    input,
                )
                .await
            }
            "turn/interrupt" => RpcResponse {
                jsonrpc: Some("2.0".into()),
                id: req.id,
                result: Some(json!({"ok": true})),
                error: None,
            },
            _ => err_response(
                req.id,
                -32601,
                format!("Method not found: {}", req.method),
            ),
        }
    }

    async fn start_thread(&self, id: RpcId) -> RpcResponse {
        let thread_id = self.new_thread_id();
        {
            let mut threads = self.threads.lock().await;
            threads.insert(
                thread_id.clone(),
                ClaudeThread {
                    loaded: true,
                    turns: Vec::new(),
                },
            );
        }
        self.persist_threads().await;

        let thread = thread_object(&thread_id, "active", &[]);
        RpcResponse {
            jsonrpc: Some("2.0".into()),
            id,
            result: Some(json!({
                "thread": thread,
                "id": thread_id
            })),
            error: None,
        }
    }

    async fn resume_thread(&self, id: RpcId, thread_id: Option<&Value>) -> RpcResponse {
        let thread_id = match thread_id.and_then(Value::as_str) {
            Some(v) => v.to_string(),
            None => return err_response(id, -32602, "threadId required"),
        };

        let thread = {
            let mut threads = self.threads.lock().await;
            if let Some(loaded) = threads.get_mut(&thread_id) {
                let status = if loaded.loaded { "active" } else { "notLoaded" };
                loaded.loaded = true;
                Some((loaded.clone(), status))
            } else {
                let thread = ClaudeThread {
                    loaded: false,
                    turns: Vec::new(),
                };
                threads.insert(thread_id.clone(), thread.clone());
                Some((thread, "notLoaded"))
            }
        };

        if let Some((thread, status)) = thread {
            self.persist_threads().await;
            return RpcResponse {
                jsonrpc: Some("2.0".into()),
                id,
                result: Some(json!({
                    "thread": thread_object(&thread_id, status, &thread.turns)
                })),
                error: None,
            };
        }

        err_response(id, -32000, format!("thread not found: {thread_id}"))
    }

    async fn read_thread(&self, id: RpcId, thread_id: Option<&Value>) -> RpcResponse {
        let thread_id = match thread_id.and_then(Value::as_str) {
            Some(v) => v.to_string(),
            None => return err_response(id, -32602, "threadId required"),
        };

        let status = {
            let threads = self.threads.lock().await;
            threads.get(&thread_id).map(|thread| {
                (
                    if thread.loaded { "active" } else { "notLoaded" },
                    thread.turns.clone(),
                )
            })
        };

        if let Some((state, turns)) = status {
            RpcResponse {
                jsonrpc: Some("2.0".into()),
                id,
                result: Some(thread_object(&thread_id, state, &turns)),
                error: None,
            }
        } else {
            err_response(id, -32000, format!("thread not found: {thread_id}"))
        }
    }

    async fn start_turn(
        &self,
        id: RpcId,
        thread_id: Option<&str>,
        input: Option<String>,
    ) -> RpcResponse {
        let thread_id = match thread_id {
            Some(v) => v,
            None => return err_response(id, -32602, "threadId required"),
        };

        let mut has_thread = false;
        let history = {
            let mut threads = self.threads.lock().await;
            if let Some(loaded) = threads.get_mut(thread_id) {
                has_thread = true;
                if !loaded.loaded {
                    loaded.loaded = true;
                }
                loaded.turns.clone()
            } else {
                Vec::new()
            }
        };
        if !has_thread {
            return err_response(id, -32000, format!("thread not found: {thread_id}"));
        }

        self.persist_threads().await;

        let turn_id = self.new_turn_id();
        let item_id = format!("cl_{}", self.new_turn_id());
        emit_event(
            &self.event_tx,
            "turn/started",
            json!({
                "threadId": thread_id,
                "turn": {
                    "id": turn_id,
                    "status": "inProgress",
                    "items": []
                }
            }),
        );
        emit_event(
            &self.event_tx,
            "item/started",
            json!({
                "threadId": thread_id,
                "turnId": turn_id,
                "item": {
                    "id": item_id,
                    "type": "agentMessage",
                    "text": ""
                }
            }),
        );

        let user_input = input.unwrap_or_default();
        let assistant_text = match run_claude_turn(
            &history,
            &user_input,
            &thread_id,
            &turn_id,
            &item_id,
            &self.backend_command,
            &self.event_tx,
        )
        .await
        {
            Ok(collected_text) => collected_text,
            Err(err) => {
                let err_msg = format!("claude backend failed: {err}");
                emit_event(
                    &self.event_tx,
                    "turn/failed",
                    json!({
                        "threadId": thread_id,
                        "turn": {
                            "id": turn_id,
                            "status": "failed",
                            "items": [{
                                "id": item_id,
                                "type": "agentMessage",
                                "text": err_msg,
                            }],
                        },
                        "error": err_msg,
                    }),
                );
                return err_response(id, -32000, err_msg);
            }
        };
        {
            let mut threads = self.threads.lock().await;
            if let Some(state) = threads.get_mut(thread_id) {
                state.turns.push(ClaudeTurnRecord {
                    role: "user".into(),
                    text: user_input.clone(),
                });
                state.turns.push(ClaudeTurnRecord {
                    role: "assistant".into(),
                    text: assistant_text.clone(),
                });
            }
        }
        self.persist_threads().await;

        if !assistant_text.is_empty() {
            emit_event(
                &self.event_tx,
                "item/completed",
                json!({
                    "threadId": thread_id,
                    "turnId": turn_id,
                    "item": {
                        "id": item_id,
                        "type": "agentMessage",
                        "text": assistant_text,
                    },
                }),
            );
        }

        emit_event(
            &self.event_tx,
            "turn/completed",
            json!({
                "threadId": thread_id,
                "turn": {
                    "id": turn_id,
                    "status": "completed",
                    "items": [{
                        "type":"agentMessage",
                        "id": item_id,
                        "text": assistant_text,
                    }],
                },
            }),
        );

        RpcResponse {
            jsonrpc: Some("2.0".into()),
            id,
            result: Some(json!({
                "turn": {
                    "id": turn_id,
                    "status": "inProgress",
                    "items": [],
                },
            })),
            error: None,
        }
    }

    fn new_thread_id(&self) -> String {
        let n = self.thread_counter.fetch_add(1, Ordering::Relaxed);
        format!("t_{}", format_id(n))
    }

    fn new_turn_id(&self) -> String {
        let n = self.turn_counter.fetch_add(1, Ordering::Relaxed);
        format!("turn_{}", format_id(n))
    }

    async fn persist_threads(&self) {
        let threads: HashMap<String, ClaudeThread> = {
            let threads = self.threads.lock().await;
            threads.clone()
        };

        let _ = persist_threads_to_disk(&self.thread_store_path, &threads);
    }
}

impl ws_server::WsBackend for ClaudeBackend {
    fn call<'a>(&'a mut self, req: RpcRequest) -> ws_server::BackendFuture<'a> {
        Box::pin(async move { self.call_inner(req).await })
    }
}

fn format_id(seq: u64) -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .map(|d| d.as_millis())
        .unwrap_or(0);
    format!("{now:016x}-{seq:016x}")
}

fn thread_store_path() -> PathBuf {
    let home = std::env::var("HOME")
        .or_else(|_| std::env::var("USERPROFILE"))
        .unwrap_or_else(|_| ".".to_string());

    PathBuf::from(home)
        .join(".vibetunnel")
        .join("claude-threads.json")
}

fn load_threads_from_disk(path: &PathBuf) -> HashMap<String, ClaudeThread> {
    let raw = match fs::read_to_string(path) {
        Ok(raw) => raw,
        Err(_) => return HashMap::new(),
    };

    serde_json::from_str::<HashMap<String, ClaudeThread>>(&raw)
        .or_else(|_| {
            serde_json::from_str::<Vec<String>>(&raw).map(|ids: Vec<String>| {
                ids.into_iter()
                    .map(|id| {
                        (
                            id,
                            ClaudeThread {
                                loaded: false,
                                turns: Vec::new(),
                            },
                        )
                    })
                    .collect()
            })
        })
        .unwrap_or_default()
}

fn persist_threads_to_disk(
    path: &PathBuf,
    threads: &HashMap<String, ClaudeThread>,
) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }

    let content = serde_json::to_string_pretty(threads)
        .map_err(|err| std::io::Error::new(std::io::ErrorKind::Other, err))?;
    fs::write(path, content)
}

fn thread_object(id: &str, state: &str, turns: &[ClaudeTurnRecord]) -> Value {
    json!({
        "id": id,
        "status": { "type": state },
        "turns": turns,
    })
}

fn build_turn_prompt(history: &[ClaudeTurnRecord], prompt: &str) -> String {
    if history.is_empty() {
        return prompt.to_string();
    }

    let mut merged = String::from("Conversation context:\n");
    for item in history.iter() {
        let label = if item.role == "assistant" {
            "assistant"
        } else {
            "user"
        };
        merged.push_str(label);
        merged.push_str(": ");
        merged.push_str(&item.text);
        merged.push('\n');
    }
    merged.push('\n');
    merged.push_str("Current user message:\n");
    merged.push_str(prompt);
    merged
}

fn emit_event(tx: &mpsc::UnboundedSender<Value>, method: &str, params: Value) {
    let _ = tx.send(
        json!({
            "jsonrpc": "2.0",
            "method": method,
            "params": params,
        }),
    );
}

fn extract_turn_input(params: &Value) -> Option<String> {
    let input = params.get("input")?;
    let items = input.as_array()?;
    for item in items {
        if let Some(v) = item.get("text").and_then(Value::as_str) {
            return Some(v.to_string());
        }
    }
    None
}

fn emit_assistant_delta(
    tx: &mpsc::UnboundedSender<Value>,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    text: &str,
) {
    emit_event(
        tx,
        "item/agentMessage/delta",
        json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "itemId": item_id,
            "item": {
                "type": "agentMessage",
                "id": item_id,
                "text": text,
            },
            "delta": text,
        }),
    );
}

fn emit_command_started_event(
    tx: &mpsc::UnboundedSender<Value>,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    command: &str,
) {
    emit_event(
        tx,
        "item/started",
        json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "item": {
                "id": item_id,
                "type": "commandExecution",
                "command": command,
                "aggregatedOutput": Value::Null,
                "status": "inProgress"
            }
        }),
    );

}

fn extract_tool_result_output(value: &Value, block_id: &str) -> Option<String> {
    if let Some(result) = value.get("tool_result") {
        if let Some(output) = result.get("stdout") {
            if let Some(stdout) = output.as_str() {
                let text = stdout.trim();
                if !text.is_empty() {
                    return Some(text.to_string());
                }
            }
            if let Some(arr) = output.as_array() {
                let mut chunks = Vec::new();
                for item in arr {
                    if let Some(text) = extract_first_text(item) {
                        if !text.trim().is_empty() {
                            chunks.push(text);
                        }
                    }
                }
                if !chunks.is_empty() {
                    return Some(chunks.join("\n"));
                }
            }
        }
        if let Some(err) = result.get("stderr").and_then(Value::as_str) {
            let text = err.trim();
            if !text.is_empty() {
                return Some(format!("stderr: {text}"));
            }
        }
        if let Some(text) = result.get("content").and_then(Value::as_str) {
            let trimmed = text.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
        if let Some(content) = result.get("content").and_then(Value::as_array) {
            for item in content {
                if let Some(text) = extract_first_text(item) {
                    if !text.trim().is_empty() {
                        return Some(text);
                    }
                }
            }
        }
    }

    let result = value
        .get("result")
        .or_else(|| value.get("tool_output"))
        .or_else(|| value.get("output"))
        .or_else(|| value.get("stdout"));

    if let Some(result) = result {
        if let Some(text) = result.as_str() {
            let text = text.trim();
            if !text.is_empty() {
                return Some(text.to_string());
            }
        } else if let Some(arr) = result.as_array() {
            let mut chunks = Vec::new();
            for item in arr {
                if let Some(text) = item.get("text").and_then(Value::as_str) {
                    let text = text.trim();
                    if !text.is_empty() {
                        chunks.push(text.to_string());
                    }
                }
            }
            if !chunks.is_empty() {
                return Some(chunks.join("\n"));
            }
        }
    }

    let tool_content = value.get("message").and_then(|msg| msg.get("content")).and_then(Value::as_array)?;
    for item in tool_content {
        if item.get("type").and_then(Value::as_str) == Some("tool_result")
            && item.get("tool_use_id").and_then(Value::as_str) == Some(block_id)
        {
            if let Some(text) = item.get("content").and_then(Value::as_str) {
                let text = text.trim();
                if !text.is_empty() {
                    return Some(text.to_string());
                }
            }
            if let Some(content) = item.get("content").and_then(Value::as_array) {
                for inner in content {
                    if let Some(text) = inner.get("text").and_then(Value::as_str) {
                        let text = text.trim();
                        if !text.is_empty() {
                            return Some(text.to_string());
                        }
                    }
                }
            }
            return None;
        }
    }

    None
}

fn extract_first_text(node: &Value) -> Option<String> {
    match node {
        Value::Object(map) => {
            for key in ["content", "text", "output"] {
                if let Some(text) = map.get(key).and_then(Value::as_str) {
                    let text = text.trim();
                    if !text.is_empty() {
                        return Some(text.to_string());
                    }
                }
            }
            for value in map.values() {
                if let Some(text) = extract_first_text(value) {
                    return Some(text);
                }
            }
            None
        }
        Value::Array(values) => {
            for value in values {
                if let Some(text) = extract_first_text(value) {
                    return Some(text);
                }
            }
            None
        }
        Value::String(value) => {
            let text = value.trim();
            if text.is_empty() {
                None
            } else {
                Some(text.to_string())
            }
        }
        _ => None,
    }
}

fn extract_tool_use_id_from_item(value: &Value) -> Option<String> {
    if let Some(v) = value.get("tool_use_id").and_then(Value::as_str) {
        return Some(v.to_string());
    }

    if let Some(id) = value.get("toolId").and_then(Value::as_str) {
        return Some(id.to_string());
    }

    None
}

fn tool_result_command_for_tool(
    tool_id: &str,
    tool_id_to_command: &HashMap<String, String>,
) -> Option<String> {
    tool_id_to_command
        .get(tool_id)
        .cloned()
        .or_else(|| {
            tool_id_to_command
                .iter()
                .find(|(key, _)| key.ends_with(tool_id) || tool_id.ends_with(key.as_str()))
                .map(|(_, cmd)| cmd.clone())
        })
}

fn emit_command_completed_event(
    tx: &mpsc::UnboundedSender<Value>,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    command: &str,
    output: Option<String>,
) {
    emit_event(
        tx,
        "item/completed",
        json!({
            "threadId": thread_id,
            "turnId": turn_id,
            "item": {
                "id": item_id,
                "type": "commandExecution",
                "command": command,
                "aggregatedOutput": output,
                "status": "completed"
            }
        }),
    );
}

fn extract_command_from_tool_input(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => {
            let candidates = [
                "command",
                "commandLine",
                "command_line",
                "code",
                "cmd",
                "input",
            ];
            for key in &candidates {
                if let Some(raw) = map.get(*key).and_then(Value::as_str) {
                    let t = raw.trim();
                    if !t.is_empty() {
                        return Some(t.to_string());
                    }
                }
            }
            for v in map.values() {
                if let Some(cmd) = extract_command_from_tool_input(v) {
                    return Some(cmd);
                }
            }
            None
        }
        Value::Array(values) => {
            for value in values {
                if let Some(cmd) = extract_command_from_tool_input(value) {
                    return Some(cmd);
                }
            }
            None
        }
        Value::String(v) => {
            let t = v.trim();
            if t.is_empty() {
                None
            } else {
                Some(t.to_string())
            }
        }
        _ => None,
    }
}

fn emit_tool_use_events(
    value: &Value,
    thread_id: &str,
    turn_id: &str,
    tool_blocks: &mut HashMap<String, ClaudeToolBlockDraft>,
    index_to_id: &mut HashMap<u64, String>,
    seen_tool_ids: &mut HashMap<String, bool>,
    tool_id_to_command: &mut HashMap<String, String>,
    tx: &mpsc::UnboundedSender<Value>,
) {
    let event_type = value.get("type").and_then(Value::as_str).unwrap_or("");
    let index = value.get("index").and_then(Value::as_u64);

    let tool_block_from_value = |block: &Value| -> Option<(String, Option<u64>, ClaudeToolBlockDraft)> {
        let block_type = block.get("type").and_then(Value::as_str).unwrap_or("");
        let command_type = block_type == "tool_use" || block_type == "server_tool_use";
        if !command_type {
            return None;
        }

        let id = block.get("id").and_then(Value::as_str).unwrap_or("unknown").to_string();
        let name = block.get("name").and_then(Value::as_str).unwrap_or("").to_string();
        let idx = block.get("index").and_then(Value::as_u64).or(index);
        if id == "unknown" && idx.is_none() {
            return None;
        }
        let key = if id != "unknown" {
            id.clone()
        } else {
            format!("idx:{:?}", idx.unwrap_or(0))
        };
        let input_json = if let Some(input) = block.get("input") {
            input.to_string()
        } else {
            String::new()
        };

        Some((key, idx, ClaudeToolBlockDraft { id, name, input_json }))
    };

    let emit_tool_event = |thread_id: &str, turn_id: &str, block: &ClaudeToolBlockDraft, tx: &mpsc::UnboundedSender<Value>| {
        let mut command = {
            if block.input_json.is_empty() {
                None
            } else if let Ok(input_value) = serde_json::from_str::<Value>(&block.input_json) {
                extract_command_from_tool_input(&input_value)
            } else {
                extract_command_from_tool_input(&Value::String(block.input_json.clone()))
            }
        };

        if command.is_none() && !block.name.is_empty() {
            let lower = block.name.to_lowercase();
            if lower.contains("bash") || lower.contains("shell") || lower.contains("terminal") || lower.contains("command") {
                command = Some("command".to_string());
            }
        }

        let command = command.unwrap_or_else(|| format!("{}:{}", block.name, block.id));
        emit_command_started_event(tx, thread_id, turn_id, &format!("cl_cmd_{}", block.id), &command);
    };

    let tool_result_id = extract_tool_use_id_from_item(value)
        .or_else(|| value.get("tool_use_id").and_then(Value::as_str).map(|id| id.to_string()))
        .or_else(|| {
            value
                .get("message")
                .and_then(|msg| msg.get("content").and_then(Value::as_array))
                .and_then(|content| {
                    for item in content {
                        if let Some(id) = item.get("tool_use_id").and_then(Value::as_str) {
                            return Some(id.to_string());
                        }
                    }
                    None
                })
        });

    if let Some(block_id) = &tool_result_id {
        let output = extract_tool_result_output(value, block_id);
        if let Some(cmd) = tool_result_command_for_tool(block_id, tool_id_to_command) {
            emit_command_completed_event(
                tx,
                thread_id,
                turn_id,
                &format!("cl_cmd_{block_id}"),
                &cmd,
                output,
            );
        } else if value
            .get("type")
            .and_then(Value::as_str)
            .is_some_and(|tool| matches!(tool, "toolResult" | "tool_result" | "tool_result_block"))
        {
            if let Some(output) = output {
                emit_command_completed_event(
                    tx,
                    thread_id,
                    turn_id,
                    &format!("cl_cmd_{block_id}"),
                    &format!("command:{block_id}"),
                    Some(output),
                );
            }
        }
    }

    match event_type {
        "assistant" => {
            if let Some(msg) = value.get("message") {
                let content = msg.get("content").and_then(Value::as_array);
                if let Some(items) = content {
                    for block in items {
                        if let Some(block_type) = block.get("type").and_then(Value::as_str) {
                            if block_type == "tool_result" {
                                if let Some(block_id) = block.get("tool_use_id").and_then(Value::as_str)
                                {
                                    let output = extract_tool_result_output(value, block_id);
                                    if let Some(cmd) = tool_result_command_for_tool(block_id, tool_id_to_command) {
                                        emit_command_completed_event(
                                            tx,
                                            thread_id,
                                            turn_id,
                                            &format!("cl_cmd_{block_id}"),
                                            &cmd,
                                            output,
                                        );
                                    } else if let Some(output) = output {
                                        emit_command_completed_event(
                                            tx,
                                            thread_id,
                                            turn_id,
                                            &format!("cl_cmd_{block_id}"),
                                            &format!("command:{block_id}"),
                                            Some(output),
                                        );
                                    }
                                }
                                continue;
                            }
                        }

                        if let Some((key, idx, block_meta)) = tool_block_from_value(block) {
                            if !seen_tool_ids.contains_key(&block_meta.id) {
                                seen_tool_ids.insert(block_meta.id.clone(), true);
                                emit_tool_event(thread_id, turn_id, &block_meta, tx);
                            }
                            if let Some(index) = idx {
                                index_to_id.insert(index, key.clone());
                            }
                            if let Ok(value) = serde_json::from_str::<Value>(&block_meta.input_json) {
                                if let Some(cmd) = extract_command_from_tool_input(&value) {
                                    tool_id_to_command.insert(block_meta.id.clone(), cmd);
                                } else if !block_meta.name.is_empty() {
                                    tool_id_to_command.insert(
                                        block_meta.id.clone(),
                                        format!("{}:{}", block_meta.name, block_meta.id),
                                    );
                                }
                            } else if !block_meta.input_json.is_empty() {
                                if let Some(cmd) = extract_command_from_tool_input(&Value::String(block_meta.input_json.clone())) {
                                    tool_id_to_command.insert(block_meta.id.clone(), cmd);
                                }
                            } else if !block_meta.name.is_empty() {
                                tool_id_to_command.insert(
                                    block_meta.id.clone(),
                                    format!("{}:{}", block_meta.name, block_meta.id),
                                );
                            }
                            tool_blocks.insert(key, block_meta);
                        }
                    }
                }
            }
        }
        "user" => {
            let tool_use_id = value
                .get("message")
                .and_then(|msg| msg.get("content"))
                .and_then(Value::as_array)
                .and_then(|content| {
                    for item in content {
                        if item
                            .get("type")
                            .and_then(Value::as_str)
                            .is_some_and(|ty| ty == "tool_result")
                        {
                            if let Some(id) = item.get("tool_use_id").and_then(Value::as_str) {
                                return Some(id.to_string());
                            }
                        }
                    }
                    None
                })
                .or_else(|| {
                    value
                        .get("tool_use_result")
                        .and_then(|r| r.get("tool_use_id"))
                        .and_then(Value::as_str)
                        .map(|id| id.to_string())
                });

            if let Some(block_id) = tool_use_id {
                let output = extract_tool_result_output(value, &block_id);
                if let Some(cmd) = tool_result_command_for_tool(&block_id, tool_id_to_command) {
                    emit_command_completed_event(tx, thread_id, turn_id, &format!("cl_cmd_{block_id}"), &cmd, output);
                }
                tool_id_to_command.remove(&block_id);
            }
        }
        "content_block_start" => {
            if let Some(block) = value.get("content_block") {
                if let Some((key, idx, mut block_meta)) = tool_block_from_value(block) {
                    if let Some(input) = block.get("input") {
                        block_meta.input_json = input.to_string();
                    }
                    if !seen_tool_ids.contains_key(&block_meta.id) {
                        seen_tool_ids.insert(block_meta.id.clone(), true);
                        emit_tool_event(thread_id, turn_id, &block_meta, tx);
                    }
                    if let Some(index) = idx {
                        index_to_id.insert(index, key.clone());
                    }
                    tool_blocks.insert(key, block_meta);
                }
            }
        }
        "content_block_delta" => {
                if let Some((delta_index, partial_json)) = index.and_then(|idx| {
                    value
                        .get("delta")
                        .and_then(|delta| {
                        if delta.get("type").and_then(Value::as_str) == Some("input_json_delta") {
                            delta.get("partial_json").and_then(Value::as_str).map(|p| (idx, p.to_string()))
                        } else {
                            None
                        }
                    })
                    .map(|pair| (pair.0, pair.1))
            }) {
                if let Some(key) = index_to_id.get(&delta_index).cloned() {
                    if let Some(block) = tool_blocks.get_mut(&key) {
                        block.input_json.push_str(&partial_json);
                    }
                }
            }
        }
        "content_block_stop" => {
            if let Some(stop_index) = index {
                if let Some(key) = index_to_id.remove(&stop_index) {
                    if let Some(mut block) = tool_blocks.remove(&key) {
                        if let Ok(input_value) = serde_json::from_str::<Value>(&block.input_json) {
                            block.input_json = input_value.to_string();
                        }
                        emit_tool_event(thread_id, turn_id, &block, tx);

                        let command = if block.input_json.is_empty() {
                            None
                        } else if let Ok(value) = serde_json::from_str::<Value>(&block.input_json) {
                            extract_command_from_tool_input(&value)
                        } else {
                            extract_command_from_tool_input(&Value::String(block.input_json.clone()))
                        };
                        let command = command.unwrap_or_else(|| format!("{}:{}", block.name, block.id));
                        emit_command_completed_event(
                            tx,
                            thread_id,
                            turn_id,
                            &format!("cl_cmd_{}", block.id),
                            &command,
                            None,
                        );
                        tool_id_to_command.remove(&block.id);
                    }
                }
            }
        }
        _ => {}
    }
}

 

async fn run_claude_turn(
    history: &[ClaudeTurnRecord],
    prompt: &str,
    thread_id: &str,
    turn_id: &str,
    item_id: &str,
    backend_command: &[String],
    event_tx: &mpsc::UnboundedSender<Value>,
) -> Result<String, String> {
    let prompt = build_turn_prompt(history, prompt);
    let mut child = build_claude_command(&prompt, backend_command)
        .map_err(|err| format!("failed to spawn claude: {err}"))?;
    let mut child = child.spawn().map_err(|err| format!("failed to spawn claude: {err}"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| "claude stdout unavailable".to_string())?;
    let mut stderr = child
        .stderr
        .take()
        .ok_or_else(|| "claude stderr unavailable".to_string())?;
    let mut reader = BufReader::new(stdout).lines();
    let stderr_task = tokio::spawn(async move {
        let mut err_text = String::new();
        let _ = stderr.read_to_string(&mut err_text).await;
        err_text
    });

    let mut accumulated = String::new();
    let mut seen_tool_ids = HashMap::new();
    let mut tool_blocks: HashMap<String, ClaudeToolBlockDraft> = HashMap::new();
    let mut index_to_id: HashMap<u64, String> = HashMap::new();
    let mut tool_id_to_command: HashMap<String, String> = HashMap::new();
        loop {
            let line = reader
                .next_line()
                .await
                .map_err(|err| format!("failed to read claude output: {err}"))?;
        let Some(line) = line else {
            break;
        };
        if line.is_empty() {
            if child.try_wait().map_err(|err| format!("wait failed: {err}"))?.is_some() {
                break;
            }
            continue;
        }

        if let Ok(v) = serde_json::from_str::<Value>(&line) {
            emit_tool_use_events(
                &v,
                thread_id,
                turn_id,
                &mut tool_blocks,
                &mut index_to_id,
                &mut seen_tool_ids,
                &mut tool_id_to_command,
                event_tx,
            );
            for chunk in extract_stream_text_chunks(&v) {
                if chunk.is_empty() {
                    continue;
                }
                let chunk = sanitize_stream_text(&chunk);
                let chunk = strip_known_claude_noise(&chunk);
                if chunk.is_empty() {
                    continue;
                }
                if looks_like_metadata_cluster(&chunk) {
                    continue;
                }
                if is_claude_metadata_chunk(&chunk) {
                    continue;
                }
                if !accumulated.ends_with(&chunk) {
                    emit_assistant_delta(event_tx, thread_id, turn_id, item_id, &chunk);
                    accumulated.push_str(&chunk);
                }
            }
        }
    }

    let status = child
        .wait()
        .await
        .map_err(|err| format!("claude wait failed: {err}"))?;
    let stderr_text = stderr_task
        .await
        .unwrap_or_else(|_| String::from("<stderr read failed>"));
    if !status.success() {
        let details = stderr_text.trim();
        if details.is_empty() {
            return Err(format!("process exit code {:?}", status.code()));
        }
        return Err(format!(
            "process exit code {:?}, stderr: {}",
            status.code(),
            details
        ));
    }
    Ok(accumulated)
}

fn default_claude_backend_command() -> Vec<String> {
    vec![
        "claude".to_string(),
        "--verbose".to_string(),
        "--output-format".to_string(),
        "stream-json".to_string(),
    ]
}

fn build_claude_command(
    prompt: &str,
    backend_command: &[String],
) -> Result<tokio::process::Command, String> {
    let cmd = if backend_command.is_empty() {
        default_claude_backend_command()
    } else {
        backend_command.to_vec()
    };
    let mut iter = cmd.into_iter();
    let executable = iter.next().unwrap_or_else(|| "claude".to_string());
    let mut cmd = Command::new(executable);
    cmd.args(iter);
    cmd.arg("-p").arg(prompt);
    cmd.stdout(Stdio::piped());
    cmd.stderr(Stdio::piped());
    Ok(cmd)
}

fn collect_claude_stream_text(node: &Value, chunks: &mut Vec<String>) {
    if let Some(text) = node.get("text").and_then(Value::as_str) {
        if !text.trim().is_empty() {
            chunks.push(text.to_string());
        }
    }

    if let Some(text) = node.get("text_delta").and_then(Value::as_str) {
        if !text.trim().is_empty() {
            chunks.push(text.to_string());
        }
    }

    if let Some(content) = node.get("content") {
        collect_claude_stream_text(content, chunks);
    }

    match node {
        Value::Array(items) => {
            for item in items {
                if let Value::Object(map) = item {
                    let item_type = map.get("type").and_then(Value::as_str).unwrap_or("");
                    if matches!(item_type, "tool_use" | "tool_result" | "server_tool_use") {
                        continue;
                    }
                    if matches!(item_type, "text" | "text_delta") {
                        collect_claude_stream_text(item, chunks);
                        continue;
                    }
                }
                collect_claude_stream_text(item, chunks);
            }
        }
        _ => {}
    }
}

fn extract_stream_text_chunks(value: &Value) -> Vec<String> {
    let event_type = value.get("type").and_then(Value::as_str).unwrap_or("");
    let mut chunks = Vec::new();

    match event_type {
        "assistant" | "message_start" => {
            if let Some(message) = value.get("message") {
                collect_claude_stream_text(message, &mut chunks);
            }
            if let Some(text) = value.get("text").and_then(Value::as_str) {
                if !text.trim().is_empty() {
                    chunks.push(text.to_string());
                }
            }
        }
        "content_block_start" => {
            if let Some(block) = value.get("content_block") {
                collect_claude_stream_text(block, &mut chunks);
            }
            if let Some(text) = value.get("text").and_then(Value::as_str) {
                if !text.trim().is_empty() {
                    chunks.push(text.to_string());
                }
            }
        }
        "content_block_delta" => {
            if let Some(delta) = value.get("delta") {
                collect_claude_stream_text(delta, &mut chunks);
            }
        }
        "message_delta" => {
            if let Some(delta) = value.get("delta") {
                collect_claude_stream_text(delta, &mut chunks);
            }
        }
        "assistant_message_delta" => {
            if let Some(message) = value.get("message") {
                collect_claude_stream_text(message, &mut chunks);
            }
            if let Some(text) = value.get("text").and_then(Value::as_str) {
                if !text.trim().is_empty() {
                    chunks.push(text.to_string());
                }
            }
        }
        _ => {}
    }

    chunks
}

fn sanitize_stream_text(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for ch in raw.chars() {
        if ch == '\u{1b}' || ch == '\u{feff}' {
            continue;
        }
        if ch.is_control() && !matches!(ch, '\n' | '\r' | '\t') {
            continue;
        }
        out.push(ch);
    }

    let mut normalized = out;
    normalized = normalized
        .replace("\\u001b", "")
        .replace("\\u000a", "\n")
        .replace("\\u0009", "\t");
    normalized
}

fn strip_known_claude_noise(raw: &str) -> String {
    let mut text = raw.to_string();
    if text.is_empty() {
        return text;
    }

    let lower_markers = [
        "sessionstart",
        "hook_started",
        "hook_response",
        "not_available",
        "not_availablestandard",
        "notavailablestandard",
        "org_level_",
        "five_hourallowed",
        "statusline-setup",
        "exploreplan",
        "default",
        "rejected",
        "msg_",
        "assistant",
        "claude.ai",
        "notifier",
    ];

    loop {
        let lower = text.to_ascii_lowercase();
        let mut removed = false;

        for marker in &lower_markers {
            if let Some(rel_start) = lower.find(marker) {
                if let Some(start) = byte_index_of_char_index(&text, byte_to_char_index(&lower, rel_start)) {
                    let mut end = start;
                    let bytes = text.as_bytes();
                    while end < bytes.len() {
                        let b = bytes[end];
                        let is_token = (b'0'..=b'9').contains(&b)
                            || (b'a'..=b'z').contains(&b)
                            || (b'A'..=b'Z').contains(&b)
                            || b == b'-'
                            || b == b'_'
                            || b == b'.'
                            || b == b':';
                        if !is_token {
                            break;
                        }
                        end += 1;
                    }
                    text.replace_range(start..end, "");
                    removed = true;
                    break;
                }
            }
        }

        if !removed {
            break;
        }
    }

    let mut compact = String::new();
    let mut prev_space = false;
    for ch in text.chars() {
        match ch {
            '\n' => {
                compact.push('\n');
                prev_space = false;
            }
            '\r' => {}
            ch if ch.is_whitespace() => {
                if !prev_space {
                    compact.push(' ');
                    prev_space = true;
                }
            }
            ch => {
                compact.push(ch);
                prev_space = false;
            }
        }
    }
    compact.trim_end_matches('\r').trim_end_matches('\n').to_string()
}

fn byte_index_of_char_index(s: &str, char_idx: usize) -> Option<usize> {
    if char_idx == 0 {
        return Some(0);
    }
    s.char_indices().nth(char_idx).map(|(idx, _)| idx)
}

fn byte_to_char_index(s: &str, byte_idx: usize) -> usize {
    if byte_idx >= s.len() {
        return s.chars().count();
    }
    s[..byte_idx].chars().count()
}

fn is_claude_metadata_chunk(raw: &str) -> bool {
    let text = raw.trim();
    if text.is_empty() {
        return true;
    }

    let lower = text.to_ascii_lowercase();
    if lower == "assistant" || lower == "success" || lower == "failed" || lower == "error" {
        return true;
    }

    const NOISE_PREFIXES: [&str; 24] = [
        "sessionstart",
        "sessionstart:",
        "sessionstart033",
        "hook_started",
        "hook_response",
        "needs-auth",
        "not_available",
        "not_availablestandard",
        "notavailablestandard",
        "org_level_",
        "five_hourallowed",
        "statusline-setup",
        "exploreplan",
        "rejected",
        "default",
        "e1cb3598",
        "end_turn",
        "cron",
        "update-config",
        "simplifybatchloopschedule",
        "general-purpose",
        "offclaude.ai",
        "msg_",
        "notifier",
    ];
    for prefix in &NOISE_PREFIXES {
        if lower.starts_with(prefix) || lower.contains(prefix) {
            return true;
        }
    }

    if lower == "on" || lower == "off" || lower == "ok" {
        return true;
    }

    if looks_like_uuid(text) {
        return true;
    }
    if looks_like_short_sha(text) {
        return true;
    }
    if looks_like_contiguous_ids(text) {
        return true;
    }

    if !contains_cjk(text) && lower.contains(".ai") {
        return true;
    }

    false
}

fn looks_like_metadata_cluster(raw: &str) -> bool {
    let text = raw.trim();
    if text.is_empty() || contains_cjk(text) {
        return false;
    }

    if !text.contains(' ')
        && text.len() > 8
        && text
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_' | '.' | ':'))
    {
        return true;
    }

    false
}

fn looks_like_uuid(text: &str) -> bool {
    let parts: Vec<&str> = text.split('-').collect();
    if parts.len() != 5 {
        return false;
    }

    let lengths = [8usize, 4, 4, 4, 12];
    if !parts
        .iter()
        .zip(lengths.iter())
        .all(|(part, len)| part.len() == *len && part.chars().all(|c| c.is_ascii_hexdigit()))
    {
        return false;
    }

    true
}

fn looks_like_short_sha(text: &str) -> bool {
    let len = text.len();
    if len >= 8 && len <= 40 && text.chars().all(|c| c.is_ascii_hexdigit()) {
        return true;
    }
    false
}

fn looks_like_contiguous_ids(text: &str) -> bool {
    let mut block_count = 0usize;
    let mut current = 0usize;

    for ch in text.chars() {
        if ch.is_ascii_alphanumeric() || ch == '-' || ch == '_' || ch == '.' {
            current += 1;
        } else {
            if current >= 20 {
                block_count += 1;
            }
            current = 0;
        }
        if block_count > 1 {
            return true;
        }
    }
    if current >= 20 {
        block_count += 1;
    }
    block_count >= 2
}

fn contains_cjk(text: &str) -> bool {
    text.chars().any(|ch| {
        ('\u{4e00}' <= ch && ch <= '\u{9fff}')
            || ('\u{3400}' <= ch && ch <= '\u{4dbf}')
            || ('\u{20000}' <= ch && ch <= '\u{2a6df}')
    })
}

pub async fn run_server(listen_addr: String) -> Result<(), String> {
    ws_server::run_ws_server(
        listen_addr,
        "vts".to_string(),
        |event_tx| Ok(ClaudeBackend::new(event_tx, default_claude_backend_command())),
    )
    .await
}
