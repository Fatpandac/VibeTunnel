use crate::{RpcError, RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::collections::HashMap;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{sleep, timeout, Duration};
use tokio_tungstenite::connect_async;

type PendingMap = std::sync::Arc<
    Mutex<std::collections::HashMap<String, oneshot::Sender<Result<Value, String>>>>,
>;

#[derive(Debug, Clone)]
pub enum TurnStreamEvent {
    Started {
        turn_id: String,
    },
    Delta {
        turn_id: String,
        text: String,
    },
    Completed {
        turn_id: String,
        text: String,
    },
    Error {
        turn_id: Option<String>,
        message: String,
    },
}

#[derive(Debug)]
enum ServerEvent {
    Notification {
        method: String,
        params: Value,
    },
    Request {
        method: String,
        params: Value,
    },
}

#[derive(Debug)]
pub struct CodexChatClient {
    tx: mpsc::UnboundedSender<String>,
    events: mpsc::UnboundedReceiver<ServerEvent>,
    pending: PendingMap,
    next_id: i64,
    trace: bool,
    thread_id: Option<String>,
}

impl CodexChatClient {
    pub async fn connect(url: &str, trace: bool) -> Result<Self, String> {
        let (ws_stream, _) = connect_async(url)
            .await
            .map_err(|err| format!("connect ws failed: {err}"))?;

        let (ws_tx, mut ws_rx) = ws_stream.split();
        let (send_tx, mut send_rx) = mpsc::unbounded_channel::<String>();
        let (event_tx, event_rx) = mpsc::unbounded_channel::<ServerEvent>();
        let pending: PendingMap = std::sync::Arc::new(Mutex::new(HashMap::new()));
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

                if trace {
                    println!("[ws-recv raw] {txt}");
                }

                let value: Value = match serde_json::from_str(&txt) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                if is_rpc_response(&value) {
                    if trace {
                        println!("[ws-recv response] {}", pretty_json(&value));
                    }

                    let key = match response_id_key_from_value(&value) {
                        Some(v) => v,
                        None => continue,
                    };

                    let resp = match parse_ws_response(value) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };
                    let payload = if let Some(err) = resp.error {
                        Err(err.message)
                    } else {
                        Ok(resp.result.unwrap_or(Value::Null))
                    };

                    if let Some(ch) = pending_for_recv.lock().await.remove(&key) {
                        let _ = ch.send(payload);
                    }
                    continue;
                }

                if let Some(method) = value.get("method").and_then(Value::as_str) {
                    if trace {
                        println!(
                            "[ws-event] method={method} params={}",
                            pretty_json_opt(value.get("params"))
                        );
                    }

                    let method = method.to_string();
                    let params = value.get("params").cloned().unwrap_or(Value::Null);

                    if let Some(id_value) = value.get("id") {
                        if id_value.is_null() {
                            event_tx.send(ServerEvent::Notification { method, params }).ok();
                        } else if id_value.is_object() {
                            event_tx.send(ServerEvent::Request { method, params }).ok();
                        } else if id_value.is_string() || id_value.is_number() {
                            event_tx.send(ServerEvent::Request { method, params }).ok();
                        } else {
                            event_tx.send(ServerEvent::Notification { method, params }).ok();
                        }
                    } else {
                        event_tx.send(ServerEvent::Notification { method, params }).ok();
                    }
                }
            }
        });

        Ok(Self {
            tx: send_tx,
            events: event_rx,
            pending,
            next_id: 0,
            trace,
            thread_id: None,
        })
    }

    pub fn set_trace(&mut self, trace: bool) {
        self.trace = trace;
    }

    pub fn current_thread_id(&self) -> Option<String> {
        self.thread_id.clone()
    }

    pub async fn initialize(&mut self) -> Result<(), String> {
        let params = json!({
            "clientInfo": {
                "name": "vibetunnel-codex-client",
                "version": "0.1.0",
                "title": "VibeTunnel"
            },
            "capabilities": {}
        });
        let _ = self.request("initialize", params).await?;
        Ok(())
    }

    pub async fn start_thread(&mut self) -> Result<String, String> {
        let response = self.request("thread/start", json!({})).await?;
        if self.trace {
            println!("[thread/start raw] {}", pretty_json(&response));
        }
        let thread_id = extract_thread_id(&response)
            .ok_or_else(|| "thread/start response missing thread.id".to_string())?;
        self.thread_id = Some(thread_id.clone());
        Ok(thread_id)
    }

    pub async fn ensure_thread(&mut self) -> Result<String, String> {
        if let Some(id) = self.thread_id.clone() {
            return Ok(id);
        }
        self.start_thread().await
    }

    pub async fn send_turn_streaming(
        &mut self,
        thread_id: &str,
        input: &str,
        stream: mpsc::UnboundedSender<TurnStreamEvent>,
    ) -> Result<String, String> {
        let params = json!({
            "threadId": thread_id,
            "input": [
                {
                    "type": "text",
                    "text": input,
                }
            ]
        });
        let result = self.request("turn/start", params).await?;
        if self.trace {
            println!("[turn/start raw] {}", pretty_json(&result));
        }

        let turn_id = extract_turn_id(&result)
            .ok_or_else(|| "turn/start response missing turn.id".to_string())?;

        let _ = stream.send(TurnStreamEvent::Started {
            turn_id: turn_id.clone(),
        });

        let fallback = extract_assistant_text(&result)
            .filter(|txt| !is_echo_of_input(txt, input))
            .unwrap_or_default();
        let mut accumulated = String::new();
        let mut has_streamed = false;

        let timer = sleep(Duration::from_secs(1200));
        tokio::pin!(timer);

        loop {
            tokio::select! {
                _ = &mut timer => {
                    let msg = if accumulated.trim().is_empty() {
                        "turn timeout (1200s)".to_string()
                    } else {
                        "turn timeout before completed event".to_string()
                    };
                    let _ = stream.send(TurnStreamEvent::Error {
                        turn_id: Some(turn_id.clone()),
                        message: msg.clone(),
                    });
                    return Err(msg);
                }
                event = self.next_event() => {
                    let event = match event {
                        Some(e) => e,
                        None => {
                            let _ = stream.send(TurnStreamEvent::Error {
                                turn_id: Some(turn_id.clone()),
                                message: "connection closed".to_string(),
                            });
                            return Err("connection closed".to_string());
                        }
                    };

                    if self.trace {
                        if let Some(raw) = queued_event_to_string(&event) {
                            println!("[queued event] {:?}", raw);
                        }
                    }

                    if let Some((chunk, done)) = extract_turn_event_text(&event, &turn_id) {
                        let chunk = strip_input_echo_prefix(&chunk, input);
                        if chunk.is_empty() {
                            if done {
                                let _ = stream.send(TurnStreamEvent::Completed {
                                    turn_id: turn_id.clone(),
                                    text: accumulated.clone(),
                                });
                                return Ok(accumulated);
                            }
                            continue;
                        }
                        let append = merge_stream_chunk(&accumulated, &chunk);
                        if !append.is_empty() {
                            accumulated.push_str(&append);
                            has_streamed = true;
                            let _ = stream.send(TurnStreamEvent::Delta {
                                turn_id: turn_id.clone(),
                                text: append,
                            });
                        }
                        if done {
                            if !has_streamed && !fallback.is_empty() && accumulated.is_empty() {
                                accumulated = fallback.clone();
                            }
                            let _ = stream.send(TurnStreamEvent::Completed {
                                turn_id: turn_id.clone(),
                                text: accumulated.clone(),
                            });
                            return Ok(accumulated);
                        }
                    }
                }
            }
        }
    }

    pub async fn interrupt_turn(&mut self, thread_id: &str, turn_id: &str) -> Result<(), String> {
        let _ = self
            .request(
                "turn/interrupt",
                json!({
                    "threadId": thread_id,
                    "turnId": turn_id,
                }),
            )
            .await?;
        Ok(())
    }

    async fn request(&mut self, method: &str, params: Value) -> Result<Value, String> {
        self.next_id += 1;
        let id = self.next_id;
        let req = RpcRequest {
            jsonrpc: "2.0".to_string(),
            id: RpcId::Number(id),
            method: method.to_string(),
            params,
        };

        let key = response_id_key(&req.id);
        let (resp_tx, resp_rx) = oneshot::channel::<Result<Value, String>>();
        self.pending.lock().await.insert(key, resp_tx);

        let payload = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        if self.trace {
            println!("[ws-send] {payload}");
        }

        self.tx
            .send(payload)
            .map_err(|_| "send to websocket failed".to_string())?;

        match timeout(Duration::from_secs(120), resp_rx).await {
            Ok(Ok(v)) => v,
            Ok(Err(_)) => {
                let _ = self.pending.lock().await.remove(&response_id_key(&RpcId::Number(id)));
                Err("response channel closed".to_string())
            }
            Err(_) => {
                let _ = self.pending.lock().await.remove(&response_id_key(&RpcId::Number(id)));
                Err("request timeout".to_string())
            }
        }
    }

    async fn next_event(&mut self) -> Option<ServerEvent> {
        self.events.recv().await
    }
}

fn is_rpc_response(value: &Value) -> bool {
    value.get("id").is_some() && value.get("method").is_none()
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
        return Some("null".to_string());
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

fn parse_ws_response(value: Value) -> Result<RpcResponse, String> {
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
        .and_then(|err| serde_json::from_value::<RpcError>(err.clone()).ok());

    Ok(RpcResponse {
        jsonrpc: value
            .get("jsonrpc")
            .and_then(Value::as_str)
            .map(std::string::ToString::to_string)
            .or_else(|| Some("2.0".to_string())),
        id,
        result: value.get("result").cloned(),
        error,
    })
}

fn extract_turn_event_text(event: &ServerEvent, turn_id: &str) -> Option<(String, bool)> {
    let method = match event {
        ServerEvent::Notification { method, .. } => method.as_str(),
        ServerEvent::Request { method, .. } => method.as_str(),
    };

    let params = match event {
        ServerEvent::Notification { params, .. } | ServerEvent::Request { params, .. } => params,
    };

    let turn = find_turn_in_event(params, turn_id)?;
    let status = extract_turn_status(turn)
        .or_else(|| extract_turn_status(params))
        .unwrap_or_else(|| "inProgress".to_string())
        .to_lowercase();
    let mut text = extract_assistant_text(turn).unwrap_or_else(String::new);
    if text.is_empty() {
        text = extract_assistant_text(params).unwrap_or_else(String::new);
    }

    if method == "item/agentMessage/delta" {
        if let Some(delta) = params.get("delta").and_then(Value::as_str) {
            return Some((delta.to_string(), false));
        }
        if let Some(item_delta) = params
            .get("item")
            .and_then(|item| item.get("delta"))
            .and_then(Value::as_str)
        {
            return Some((item_delta.to_string(), false));
        }
        if let Some(item) = params.get("item").and_then(extract_item_text) {
            if !item.is_empty() {
                return Some((item, false));
            }
        }
        if !text.is_empty() {
            return Some((text, false));
        }
        return None;
    }

    if method == "item/completed" {
        if let Some(item) = params.get("item") {
            let is_agent = item
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|ty| ty == "agentMessage");
            if !is_agent {
                return None;
            }
            let item_text = extract_item_text(item).unwrap_or_default();
            if !item_text.is_empty() {
                return Some((item_text, true));
            }
        }
        return Some((text, true));
    }

    if matches!(
        method,
        "turn/completed"
            | "turn/failed"
            | "turn/interrupted"
            | "turn/terminated"
            | "turn/finished"
    ) || matches!(
        status.as_str(),
        "completed"
            | "failed"
            | "interrupted"
            | "aborted"
            | "done"
            | "canceled"
            | "cancelled"
    ) {
        return Some((text, true));
    }

    if !text.is_empty() {
        Some((text, status != "inprogress"))
    } else {
        None
    }
}

fn extract_turn_status(value: &Value) -> Option<String> {
    value.get("status").and_then(Value::as_str).map(str::to_string)
}

fn find_turn_in_event<'a>(params: &'a Value, expected_turn_id: &str) -> Option<&'a Value> {
    if let Some(turn) = params.get("turn") {
        if is_turn_id_match(turn, expected_turn_id) {
            return Some(turn);
        }
    }

    let turn_id = params.get("turnId").and_then(Value::as_str).unwrap_or("");
    if expected_turn_id == turn_id {
        return Some(params);
    }

    None
}

fn is_turn_id_match(turn: &Value, expected_turn_id: &str) -> bool {
    turn.get("id")
        .and_then(Value::as_str)
        .is_some_and(|id| id == expected_turn_id)
}

fn extract_thread_id(value: &Value) -> Option<String> {
    value
        .get("thread")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("threadId").and_then(Value::as_str).map(str::to_string))
}

fn extract_turn_id(value: &Value) -> Option<String> {
    value
        .get("turn")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("turnId").and_then(Value::as_str).map(str::to_string))
}

fn extract_assistant_text(value: &Value) -> Option<String> {
    if let Some(turn) = value.get("turn") {
        if let Some(items) = turn.get("items").and_then(Value::as_array) {
            let mut chunks = Vec::new();
            for item in items {
                let item_type = item.get("type").and_then(Value::as_str);
                if item_type == Some("agentMessage") {
                    collect_text_field(item, "output_text", &mut chunks);
                    collect_text_field(item, "text", &mut chunks);
                    collect_text_field(item, "summary_text", &mut chunks);
                }
            }
            if !chunks.is_empty() {
                return Some(chunks.join("\n"));
            }
        }

        if let Some(msg) = turn
            .get("fragments")
            .and_then(Value::as_array)
            .and_then(|fragments| first_text_fragment(fragments.as_slice()))
        {
            return Some(msg);
        }
    }

    value
        .get("result")
        .and_then(first_text_field)
        .or_else(|| extract_item_text(value))
}

fn extract_item_text(item: &Value) -> Option<String> {
    if let Some(text) = item.get("text").and_then(Value::as_str) {
        return Some(text.to_string());
    }
    if let Some(content) = item.get("content") {
        if let Some(text) = first_text_field(content) {
            if !text.is_empty() {
                return Some(text);
            }
        }
    }
    first_text_field(item)
}

fn collect_text_field(node: &Value, field: &str, out: &mut Vec<String>) {
    match node {
        Value::Object(map) => {
            if let Some(v) = map.get(field).and_then(Value::as_str) {
                out.push(v.to_string());
            }
            for value in map.values() {
                collect_text_field(value, field, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_text_field(item, field, out);
            }
        }
        _ => {}
    }
}

fn first_text_field(node: &Value) -> Option<String> {
    match node {
        Value::Object(map) => {
            if let Some(v) = map.get("output_text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            if let Some(v) = map.get("text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            if let Some(v) = map.get("summary_text").and_then(Value::as_str) {
                return Some(v.to_string());
            }
            for value in map.values() {
                if let Some(text) = first_text_field(value) {
                    return Some(text);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                if let Some(text) = first_text_field(item) {
                    return Some(text);
                }
            }
        }
        _ => {}
    }

    None
}

fn first_text_fragment(fragments: &[Value]) -> Option<String> {
    for frag in fragments {
        if let Some(text) = frag.get("text").and_then(Value::as_str) {
            return Some(text.to_string());
        }
    }
    None
}

fn merge_stream_chunk(existing: &str, chunk: &str) -> String {
    if chunk.is_empty() {
        return String::new();
    }
    if existing.is_empty() {
        return chunk.to_string();
    }
    if existing == chunk || existing.ends_with(chunk) {
        return String::new();
    }
    if let Some(rest) = chunk.strip_prefix(existing) {
        return rest.to_string();
    }
    if existing.starts_with(chunk) {
        return String::new();
    }
    chunk.to_string()
}

fn strip_input_echo_prefix(chunk: &str, input: &str) -> String {
    if chunk.is_empty() || input.is_empty() {
        return chunk.to_string();
    }
    let trimmed_chunk = chunk.trim_start_matches('\u{feff}').trim();
    let trimmed_input = input.trim();
    if trimmed_chunk.is_empty() || trimmed_input.is_empty() {
        return chunk.to_string();
    }
    if trimmed_chunk == trimmed_input {
        return String::new();
    }
    if let Some(rest) = trimmed_chunk.strip_prefix(trimmed_input) {
        return rest.to_string();
    }
    chunk.to_string()
}

fn is_echo_of_input(response_text: &str, input: &str) -> bool {
    let response = response_text.trim();
    let input = input.trim();
    if response.is_empty() || input.is_empty() {
        return false;
    }
    response == input || response.starts_with(input)
}

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn pretty_json_opt(value: Option<&Value>) -> String {
    match value {
        Some(v) => pretty_json(v),
        None => "null".to_string(),
    }
}

fn queued_event_to_string(event: &ServerEvent) -> Option<String> {
    match event {
        ServerEvent::Notification { method, params } => Some(format!(
            "Notification {{ method: {method}, params: {} }}",
            pretty_json(params)
        )),
        ServerEvent::Request { method, params } => Some(format!(
            "Request {{ method: {method}, params: {} }}",
            pretty_json(params)
        )),
    }
}
