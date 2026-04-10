use crate::protocol::{RpcError, RpcId, RpcRequest, RpcResponse};
use futures_util::{SinkExt, StreamExt};
use serde_json::{json, Value};
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc as StdArc, Mutex as StdMutex};
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{sleep, timeout, Duration};
use tokio_tungstenite::connect_async;

type TraceWriter = StdArc<StdMutex<File>>;

type PendingMap = std::sync::Arc<
    Mutex<std::collections::HashMap<String, oneshot::Sender<Result<Value, String>>>>,
>;

#[derive(Debug, Clone)]
struct RequestHandle {
    tx: mpsc::UnboundedSender<String>,
    pending: PendingMap,
    next_id: std::sync::Arc<AtomicI64>,
    trace: bool,
    trace_writer: Option<TraceWriter>,
}

#[derive(Debug, Clone)]
pub struct InterruptHandle {
    request: RequestHandle,
    thread_id: String,
}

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
    Tool {
        method: String,
        text: String,
        command: Option<String>,
        item_id: Option<String>,
        done: bool,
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
pub struct ChatClient {
    events: mpsc::UnboundedReceiver<ServerEvent>,
    request: RequestHandle,
    trace: bool,
    trace_writer: Option<TraceWriter>,
    thread_id: Option<String>,
}

impl ChatClient {
    pub async fn connect(url: &str, trace: bool, trace_file: Option<String>) -> Result<Self, String> {
        let trace_writer = if trace {
            let path = trace_file.unwrap_or_else(|| "chat-cli-trace.log".to_string());
            Some(open_trace_writer(&path)?)
        } else {
            None
        };
        let trace_for_recv = trace_writer.clone();
        let (ws_stream, _) = connect_async(url)
            .await
            .map_err(|err| format!("connect ws failed: {err}"))?;

        let (ws_tx, mut ws_rx) = ws_stream.split();
        let (send_tx, mut send_rx) = mpsc::unbounded_channel::<String>();
        let (event_tx, event_rx) = mpsc::unbounded_channel::<ServerEvent>();
        let pending: PendingMap = std::sync::Arc::new(Mutex::new(HashMap::new()));
        let pending_for_recv = pending.clone();
        let next_id = std::sync::Arc::new(AtomicI64::new(0));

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
                    trace_log(&trace_for_recv, &format!("[ws-recv raw] {txt}"));
                }

                let value: Value = match serde_json::from_str(&txt) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                if is_rpc_response(&value) {
                    if trace {
                        trace_log(&trace_for_recv, &format!("[ws-recv response] {}", pretty_json(&value)));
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
                        trace_log(
                            &trace_for_recv,
                            &format!(
                                "[ws-event] method={method} params={}",
                                pretty_json_opt(value.get("params"))
                            ),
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
            events: event_rx,
            request: RequestHandle {
                tx: send_tx,
                pending,
                next_id,
                trace,
                trace_writer: trace_writer.clone(),
            },
            trace,
            trace_writer,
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
            trace_log(
                &self.trace_writer,
                &format!("[thread/start raw] {}", pretty_json(&response)),
            );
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

    pub async fn resume_thread(&mut self, thread_id: &str) -> Result<String, String> {
        let response = self
            .request(
                "thread/resume",
                json!({
                    "threadId": thread_id,
                }),
            )
            .await?;
        let resolved_thread_id =
            extract_thread_id(&response).unwrap_or_else(|| thread_id.to_string());

        if let Some(thread) = response.get("thread").and_then(Value::as_object) {
            if let Some(returned_id) = thread.get("id").and_then(Value::as_str) {
                if returned_id != thread_id {
                    return Err(format!(
                        "thread id mismatch: requested {thread_id}, got {returned_id}"
                    ));
                }
            }
        }

        self.thread_id = Some(resolved_thread_id.clone());
        Ok(resolved_thread_id)
    }

    pub async fn bootstrap_backend(
        &mut self,
        provider: &str,
        backend_command: Vec<String>,
    ) -> Result<(), String> {
        let params = if backend_command.is_empty() {
            serde_json::json!({ "provider": provider })
        } else {
            serde_json::json!({
                "provider": provider,
                "backendCommand": backend_command,
            })
        };
        self.request("vts/bootstrap", params).await?;
        Ok(())
    }

    async fn activate_thread(&mut self, thread_id: &str) -> Result<(), String> {
        self.request(
            "thread/resume",
            json!({
                "threadId": thread_id,
            }),
        )
        .await?;
        Ok(())
    }

    fn looks_like_thread_state_error(message: &str) -> bool {
        let msg = message.to_lowercase();
        msg.contains("thread not loaded") || msg.contains("thread not found")
    }

    pub async fn send_turn_streaming(
        &mut self,
        thread_id: &str,
        input: &str,
        stream: mpsc::UnboundedSender<TurnStreamEvent>,
    ) -> Result<String, String> {
        let start_turn = |thread_id: &str, input: &str| -> Result<Value, String> {
            Ok(json!({
                "threadId": thread_id,
                "input": [
                    {
                        "type": "text",
                        "text": input,
                    }
                ]
            }))
        };

        let result = match self.request("turn/start", start_turn(thread_id, input)?).await {
            Ok(v) => v,
            Err(err) if Self::looks_like_thread_state_error(&err) => {
                self.activate_thread(thread_id).await?;
                self.request("turn/start", start_turn(thread_id, input)?)
                    .await?
            }
            Err(err) => return Err(err),
        };
        if self.trace {
            trace_log(&self.trace_writer, &format!("[turn/start raw] {}", pretty_json(&result)));
        }

        let turn_id = extract_turn_id(&result)
            .ok_or_else(|| "turn/start response missing turn.id".to_string())?;

        let _ = stream.send(TurnStreamEvent::Started {
            turn_id: turn_id.clone(),
        });

        let fallback = extract_assistant_text(&result).unwrap_or_default();
        let mut accumulated = String::new();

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
                            trace_log(&self.trace_writer, &format!("[queued event] {:?}", raw));
                        }
                    }

                    let method = method_of_event(&event);
                    if let Some(tool) = extract_turn_tool_event_text(&event, &turn_id) {
                        if self.trace {
                            let item_id = tool
                                .item_id
                                .as_deref()
                                .unwrap_or("<none>");
                            let command = tool
                                .command
                                .as_deref()
                                .unwrap_or("unknown");
                            let text = tool
                                .text
                                .replace('\n', "\\n")
                                .chars()
                                .take(220)
                                .collect::<String>();
                            trace_log(
                                &self.trace_writer,
                                &format!(
                                    "[tool-event] method={method} item_id={item_id} done={} command={command} text={text}",
                                    tool.done
                                ),
                            );
                        }

                        let _ = stream.send(TurnStreamEvent::Tool {
                            method: method.to_string(),
                            text: tool.text,
                            command: tool.command,
                            item_id: tool.item_id,
                            done: tool.done,
                        });
                        continue;
                    }

                    if let Some((chunk, done)) = extract_turn_event_text(&event, &turn_id, thread_id) {
                        let append = merge_stream_chunk(&accumulated, &chunk);
                        if !append.is_empty() {
                            accumulated.push_str(&append);
                            let _ = stream.send(TurnStreamEvent::Delta {
                                turn_id: turn_id.clone(),
                                text: append,
                            });
                        }

                        if done {
                            if accumulated.is_empty() {
                                let replay = if !fallback.is_empty() {
                                    fallback.clone()
                                } else if let Some(snapshot) =
                                    self.fetch_turn_snapshot_text(thread_id, &turn_id).await
                                {
                                    snapshot
                                } else {
                                    chunk.clone()
                                };

                                if !replay.is_empty() {
                                    accumulated = replay.clone();
                                    for piece in split_text_chunks(&replay, 24) {
                                        let _ = stream.send(TurnStreamEvent::Delta {
                                            turn_id: turn_id.clone(),
                                            text: piece,
                                        });
                                    }
                                } else {
                                    if matches!(method, "turn/completed" | "turn/failed" | "turn/terminated" | "turn/interrupted" | "turn/finished")
                                        && chunk.is_empty()
                                    {
                                        if matches!(method, "turn/failed" | "turn/terminated" | "turn/interrupted") {
                                            let msg = extract_turn_error_message(&event)
                                                .unwrap_or_else(|| "turn failed".to_string());
                                            let _ = stream.send(TurnStreamEvent::Error {
                                                turn_id: Some(turn_id.clone()),
                                                message: msg.clone(),
                                            });
                                            return Err(msg);
                                        }
                                        continue;
                                    }
                                }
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

    async fn fetch_turn_snapshot_text(
        &mut self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<String> {
        let response = self
            .request("thread/read", serde_json::json!({ "threadId": thread_id }))
            .await
            .ok()?;
        response
            .get("thread")
            .or_else(|| response.get("result"))
            .and_then(|thread| {
                extract_turn_text_by_id(thread, turn_id)
            })
    }

    pub async fn interrupt_turn(&self, thread_id: &str, turn_id: &str) -> Result<(), String> {
        self.request
            .send(
                "turn/interrupt",
                json!({
                    "threadId": thread_id,
                    "turnId": turn_id,
                }),
            )
            .await
            .map(|_| ())
    }

    pub fn interrupt_handle(&self, thread_id: String) -> InterruptHandle {
        InterruptHandle {
            request: self.request.clone(),
            thread_id,
        }
    }

    async fn request(&self, method: &str, params: Value) -> Result<Value, String> {
        self.request.send(method, params).await
    }

    async fn next_event(&mut self) -> Option<ServerEvent> {
        self.events.recv().await
    }
}

impl InterruptHandle {
    pub async fn interrupt_turn(&self, turn_id: &str) -> Result<(), String> {
        self.request
            .send(
                "turn/interrupt",
                json!({
                    "threadId": self.thread_id,
                    "turnId": turn_id,
                }),
            )
            .await
            .map(|_| ())
    }
}

impl RequestHandle {
    async fn send(&self, method: &str, params: Value) -> Result<Value, String> {
        let id = self.next_id.fetch_add(1, Ordering::SeqCst) + 1;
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
            trace_log(&self.trace_writer, &format!("[ws-send] {payload}"));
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
}

fn open_trace_writer(path: &str) -> Result<TraceWriter, String> {
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)
        .map_err(|err| format!("open trace file failed: {err}"))?;
    Ok(StdArc::new(StdMutex::new(file)))
}

fn trace_log(writer: &Option<TraceWriter>, line: &str) {
    if let Some(file) = writer {
        let mut guard = match file.lock() {
            Ok(g) => g,
            Err(_) => return,
        };
        if writeln!(guard, "{line}").is_err() {
            return;
        }
        let _ = guard.flush();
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

fn extract_turn_event_text(
    event: &ServerEvent,
    turn_id: &str,
    thread_id: &str,
) -> Option<(String, bool)> {
    let method = match event {
        ServerEvent::Notification { method, .. } => method.as_str(),
        ServerEvent::Request { method, .. } => method.as_str(),
    };

    let params = match event {
        ServerEvent::Notification { params, .. } | ServerEvent::Request { params, .. } => params,
    };

    let same_scope = event_matches_scope(params, turn_id, thread_id);
    let same_turn = event_targets_turn(params, turn_id);
    let turn = find_turn_in_event(params, turn_id).or_else(|| {
        if same_scope { Some(params) } else { None }
    });

    if !same_scope && !matches!(method, "item/agentMessage/delta" | "item/completed") {
        return None;
    }
    if !same_turn && matches!(method, "item/agentMessage/delta" | "item/completed" | "turn/completed" | "turn/failed" | "turn/terminated" | "turn/finished" | "turn/interrupted") {
        return None;
    }

    let status = turn
        .and_then(|turn| extract_turn_status(turn))
        .or_else(|| extract_turn_status(params))
        .unwrap_or_else(|| "inProgress".to_string())
        .to_lowercase();
    let mut text = turn
        .and_then(extract_assistant_text)
        .unwrap_or_else(String::new);
    if text.is_empty() {
        text = extract_assistant_text(params).unwrap_or_else(String::new);
    }

    if method == "item/agentMessage/delta" {
        if let Some(item) = params.get("item") {
            let is_agent = item
                .get("type")
                .and_then(Value::as_str)
                .is_some_and(|ty| ty == "agentMessage");
            if !is_agent {
                return None;
            }
        }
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
            if is_agent {
                let item_text = extract_item_text(item).unwrap_or_default();
                let phase = item
                    .get("phase")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if !item_text.is_empty() {
                    return Some((item_text, phase == "final_answer" || phase.is_empty()));
                }
                return None;
            }
        }
        return None;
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

fn method_of_event(event: &ServerEvent) -> &str {
    match event {
        ServerEvent::Notification { method, .. } => method.as_str(),
        ServerEvent::Request { method, .. } => method.as_str(),
    }
}

fn event_matches_scope(params: &Value, expected_turn_id: &str, expected_thread_id: &str) -> bool {
    let has_turn_id = params
        .get("turnId")
        .and_then(Value::as_str)
        .is_some_and(|turn_id| turn_id == expected_turn_id);
    if has_turn_id {
        return true;
    }

    let has_thread_id = params
        .get("threadId")
        .and_then(Value::as_str)
        .is_some_and(|thread_id| thread_id == expected_thread_id);
    if has_thread_id {
        return true;
    }

    if let Some(turn) = params.get("turn") {
        if is_turn_id_match(turn, expected_turn_id) {
            return true;
        }
        if let Some(thread_id) = turn.get("threadId").and_then(Value::as_str) {
            return thread_id == expected_thread_id;
        }
    }

    if let Some(item) = params.get("item") {
        if let Some(turn_id) = item.get("turnId").and_then(Value::as_str) {
            if turn_id == expected_turn_id {
                return true;
            }
        }
        if let Some(thread_id) = item.get("threadId").and_then(Value::as_str) {
            if thread_id == expected_thread_id {
                return true;
            }
        }
        if let Some(turn) = item.get("turn") {
            if is_turn_id_match(turn, expected_turn_id) {
                return true;
            }
        }
    }

    false
}

fn event_targets_turn(params: &Value, expected_turn_id: &str) -> bool {
    let turn_id = params.get("turnId").and_then(Value::as_str);
    if turn_id.is_some_and(|turn_id| turn_id == expected_turn_id) {
        return true;
    }

    if let Some(turn) = params.get("turn") {
        if is_turn_id_match(turn, expected_turn_id) {
            return true;
        }
    }

    if let Some(item) = params.get("item") {
        let item_turn_id = item.get("turnId").and_then(Value::as_str);
        if item_turn_id.is_some_and(|turn_id| turn_id == expected_turn_id) {
            return true;
        }
        if let Some(turn) = item.get("turn") {
            if is_turn_id_match(turn, expected_turn_id) {
                return true;
            }
        }
    }

    false
}

struct ToolEvent {
    text: String,
    command: Option<String>,
    item_id: Option<String>,
    done: bool,
}

fn extract_turn_tool_event_text(event: &ServerEvent, turn_id: &str) -> Option<ToolEvent> {
    let method = match event {
        ServerEvent::Notification { method, .. } => method.as_str(),
        ServerEvent::Request { method, .. } => method.as_str(),
    };

    let params = match event {
        ServerEvent::Notification { params, .. } | ServerEvent::Request { params, .. } => params,
    };

    let item = params.get("item").and_then(Value::as_object);
    let item_type = item.and_then(|item| item.get("type").and_then(Value::as_str));
    let command_like_type = item_type
        .is_some_and(|ty| ty.contains("command") || ty.contains("tool"));
    let is_tool_event = method.starts_with("command/")
        || method.starts_with("tool/")
        || method.contains("tool")
        || item_type == Some("commandExecution")
        || command_like_type
        || looks_like_tool_payload(params);

    if !is_tool_event {
        return None;
    }

    if find_turn_in_event(params, turn_id).is_none()
        && !looks_like_tool_payload(params)
        && params.get("turnId").and_then(Value::as_str).is_none()
    {
        return None;
    }

    let status = params
        .get("status")
        .or_else(|| item.and_then(|i| i.get("status")))
        .and_then(Value::as_str)
        .unwrap_or("");

    let done = method == "item/completed"
        || method == "command/exec/completed"
        || method == "tool_result"
        || status == "completed";
    let item_id = item
        .and_then(|i| i.get("id").and_then(Value::as_str))
        .map(std::string::ToString::to_string);

    if let Some(item) = item {
        let command = item.get("command").and_then(Value::as_str).filter(|cmd| !cmd.trim().is_empty());
        if let Some(command) = command {
            if done {
                if let Some(output) = item
                    .get("aggregatedOutput")
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                {
                    return Some(ToolEvent {
                        text: output.to_string(),
                        command: Some(command.to_string()),
                        item_id,
                        done,
                    });
                }
                if let Some(stdout) = item
                    .get("stdout")
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                {
                    return Some(ToolEvent {
                        text: stdout.to_string(),
                        command: Some(command.to_string()),
                        item_id,
                        done,
                    });
                }
                return Some(ToolEvent {
                    text: "命令执行完成".to_string(),
                    command: Some(command.to_string()),
                    item_id,
                    done,
                });
            }
            return Some(ToolEvent {
                text: command.to_string(),
                command: Some(command.to_string()),
                item_id,
                done,
            });
        }
        if let Some(output) = item
            .get("aggregatedOutput")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: output.to_string(),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(stdout) = item
            .get("stdout")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: stdout.to_string(),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(stderr) = item
            .get("stderr")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: format!("stderr: {stderr}"),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(text) = item
            .get("text")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: text.to_string(),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(output) = item
            .get("output")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: output.to_string(),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(cmd) = find_command_text(&Value::Object(item.clone()))
            .filter(|cmd| !cmd.trim().is_empty())
        {
            return Some(ToolEvent {
                text: if done {
                    "命令执行完成".to_string()
                } else {
                    cmd.clone()
                },
                command: Some(cmd),
                item_id,
                done,
            });
        }
    }

    if let Some(cmd) = params.get("command").and_then(Value::as_str) {
        if !cmd.trim().is_empty() {
            return Some(ToolEvent {
                text: if done {
                    "命令执行完成".to_string()
                } else {
                    cmd.to_string()
                },
                command: Some(cmd.to_string()),
                item_id,
                done,
            });
        }
    }

    if let Some(tool_output) = params
        .get("tool_output")
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
    {
        return Some(ToolEvent {
            text: tool_output.to_string(),
            command: None,
            item_id,
            done,
        });
    }

    if let Some(output) = params.get("result").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) {
        return Some(ToolEvent {
            text: output.to_string(),
            command: None,
            item_id,
            done,
        });
    }

    if let Some(result) = params.get("tool_result") {
        if let Some(output) = result.get("content").and_then(Value::as_str) {
            if !output.trim().is_empty() {
                return Some(ToolEvent {
                    text: output.to_string(),
                    command: None,
                    item_id,
                    done,
                });
            }
        }
    }

    if let Some(item) = item {
        if let Some(res) = item.get("tool_output")
            .and_then(Value::as_str)
            .filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: res.to_string(),
                command: None,
                item_id,
                done,
            });
        }
        if let Some(res) = item.get("result").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) {
            return Some(ToolEvent {
                text: res.to_string(),
                command: None,
                item_id,
                done,
            });
        }
    }

    if let Some(actions) = params.get("commandActions").and_then(Value::as_array) {
        for action in actions {
            if let Some(cmd) = action.get("command").and_then(Value::as_str) {
                if !cmd.trim().is_empty() {
                    return Some(ToolEvent {
                        text: if done {
                            "命令执行完成".to_string()
                        } else {
                            cmd.to_string()
                        },
                        command: Some(cmd.to_string()),
                        item_id,
                        done,
                    });
                }
            }
        }
    }

    if let Some(args) = params.get("args").and_then(Value::as_array) {
        if let Some(cmd) = args
            .first()
            .and_then(Value::as_str)
            .or_else(|| params.get("path").and_then(Value::as_str))
        {
            if !cmd.trim().is_empty() {
                return Some(ToolEvent {
                    text: format!("参数: {cmd}"),
                    command: Some(cmd.to_string()),
                    item_id,
                    done,
                });
            }
        }
    }

    if let Some(args) = params.get("commandRequest").and_then(Value::as_object) {
        if let Some(cmd) = args.get("command").and_then(Value::as_str) {
            if !cmd.trim().is_empty() {
                return Some(ToolEvent {
                    text: cmd.to_string(),
                    command: Some(cmd.to_string()),
                    item_id,
                    done,
                });
            }
        }
        if let Some(text) = args.get("text").and_then(Value::as_str) {
            if !text.trim().is_empty() {
                return Some(ToolEvent {
                    text: text.to_string(),
                    command: None,
                    item_id,
                    done,
                });
            }
        }
    }

    if let Some(stdout) = params.get("output").and_then(Value::as_str) {
        if !stdout.trim().is_empty() {
            return Some(ToolEvent {
                text: stdout.to_string(),
                command: None,
                item_id,
                done,
            });
        }
    }

        if let Some(stdout) = params.get("stdout").and_then(Value::as_str) {
            if !stdout.trim().is_empty() {
                return Some(ToolEvent {
                    text: stdout.to_string(),
                    command: None,
                    item_id,
                    done,
                });
            }
        }

    if let Some(stderr) = params.get("stderr").and_then(Value::as_str) {
        if !stderr.trim().is_empty() {
            return Some(ToolEvent {
                text: format!("stderr: {stderr}"),
                command: None,
                item_id,
                done,
            });
        }
    }

    if let Some(text) = params.get("text").and_then(Value::as_str) {
        if !text.trim().is_empty() {
            return Some(ToolEvent {
                text: text.to_string(),
                command: None,
                item_id,
                done,
            });
        }
    }

    if let Some(item) = params.get("item") {
        if let Some(stdout) = item.get("stdout").and_then(Value::as_str) {
            if !stdout.trim().is_empty() {
                return Some(ToolEvent {
                    text: stdout.to_string(),
                    command: None,
                    item_id,
                    done,
                });
            }
        }
        if let Some(text) = item.get("text").and_then(Value::as_str) {
            if !text.trim().is_empty() {
                return Some(ToolEvent {
                    text: text.to_string(),
                    command: None,
                    item_id,
                    done,
                });
            }
        }
    }

    if let Some(cmd) = find_command_text(params).filter(|cmd| !cmd.trim().is_empty()) {
        return Some(ToolEvent {
            text: if done {
                "命令执行完成".to_string()
            } else {
                cmd.clone()
            },
            command: Some(cmd),
            item_id,
            done,
        });
    }

    Some(ToolEvent {
        text: if done {
            "命令事件完成".to_string()
        } else {
            "命令事件开始".to_string()
        },
        command: None,
        item_id,
        done,
    })
}

fn looks_like_command_text(text: &str) -> bool {
    let text = text.trim();
    if text.is_empty() {
        return false;
    }

    text.starts_with("/bin/")
        || text.starts_with("git ")
        || text.starts_with("ls ")
        || text.starts_with("find ")
        || text.starts_with("cat ")
        || text.starts_with("pwd")
        || text.starts_with("echo ")
        || text.starts_with("bash ")
        || text.starts_with("sh ")
        || text.starts_with("zsh ")
        || text.starts_with("python ")
        || text.starts_with("cargo ")
        || text.starts_with("node ")
        || text.starts_with("npm ")
        || text.starts_with("pnpm ")
        || text.starts_with("rg ")
        || text.starts_with("sed ")
        || text.starts_with("awk ")
        || text.starts_with("grep ")
        || text.starts_with("cmd /c")
        || text.starts_with("xargs ")
        || text.starts_with("mkdir ")
        || text.starts_with("rm ")
        || text.starts_with("cp ")
        || text.starts_with("mv ")
        || text.starts_with("touch ")
        || text.starts_with("git log")
}

fn sanitize_command_text(value: &str) -> Option<String> {
    let candidate = value
        .trim()
        .trim_matches('`')
        .trim_matches('"')
        .trim_matches('\'')
        .to_string();
    if looks_like_command_text(&candidate) {
        Some(candidate)
    } else {
        None
    }
}

fn find_command_text(value: &Value) -> Option<String> {
    match value {
        Value::Object(map) => {
            if let Some(cmd) = map
                .get("command")
                .and_then(Value::as_str)
                .and_then(sanitize_command_text)
            {
                return Some(cmd);
            }
            if let Some(cmd) = map
                .get("commandLine")
                .and_then(Value::as_str)
                .and_then(sanitize_command_text)
            {
                return Some(cmd);
            }
            if let Some(actions) = map.get("commandActions").and_then(Value::as_array) {
                for action in actions {
                    if let Some(cmd) = action
                        .get("command")
                        .and_then(Value::as_str)
                        .and_then(sanitize_command_text)
                    {
                        return Some(cmd);
                    }
                }
            }
            if let Some(request) = map.get("commandRequest").and_then(Value::as_object) {
                if let Some(cmd) = request
                    .get("command")
                    .and_then(Value::as_str)
                    .and_then(sanitize_command_text)
                {
                    return Some(cmd);
                }
                if let Some(cmd) = request
                    .get("input")
                    .and_then(Value::as_str)
                    .and_then(sanitize_command_text)
                {
                    return Some(cmd);
                }
            }
            if let Some(cmd) = map.get("text").and_then(Value::as_str).and_then(sanitize_command_text) {
                return Some(cmd);
            }

            for value in map.values() {
                if let Some(cmd) = find_command_text(value) {
                    return Some(cmd);
                }
            }

            None
        }
        Value::Array(values) => {
            for value in values {
                if let Some(cmd) = find_command_text(value) {
                    return Some(cmd);
                }
            }
            None
        }
        Value::String(v) => sanitize_command_text(v),
        _ => None,
    }
}

fn looks_like_tool_payload(params: &Value) -> bool {
    params.get("command").is_some()
        || params.get("commandLine").is_some()
        || params.get("commandActions").is_some()
        || params.get("commandRequest").is_some()
}

fn extract_turn_status(value: &Value) -> Option<String> {
    value.get("status").and_then(Value::as_str).map(str::to_string)
}

fn extract_turn_error_message(event: &ServerEvent) -> Option<String> {
    let params = match event {
        ServerEvent::Notification { params, .. } => params,
        ServerEvent::Request { params, .. } => params,
    };

    if let Some(message) = params
        .get("turn")
        .and_then(|turn| turn.get("error"))
        .and_then(extract_error_message_from_value)
    {
        return Some(message);
    }

    params.get("error").and_then(extract_error_message_from_value)
}

fn extract_error_message_from_value(value: &Value) -> Option<String> {
    if let Some(message) = value.get("message").and_then(Value::as_str) {
        if !message.trim().is_empty() {
            return Some(message.to_string());
        }
    }
    if let Some(stderr) = value.get("stderr").and_then(Value::as_str) {
        if !stderr.trim().is_empty() {
            return Some(stderr.to_string());
        }
    }
    value.as_str().map(str::to_string)
}

fn extract_turn_text_by_id(thread: &Value, turn_id: &str) -> Option<String> {
    let turns = thread.get("turns")?.as_array()?;
    for turn in turns {
        if is_turn_id_match(turn, turn_id) {
            let text = extract_turn_payload_text(turn)?;
            if !text.trim().is_empty() {
                return Some(text);
            }
        }
    }
    None
}

fn extract_turn_payload_text(turn: &Value) -> Option<String> {
    let mut chunks = Vec::new();

    if let Some(items) = turn.get("items").and_then(Value::as_array) {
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

    if let Some(content_text) = turn.get("content").and_then(Value::as_array) {
        let mut chunks = Vec::new();
        for item in content_text {
            if let Some(text) = item.get("text").and_then(Value::as_str) {
                if !text.trim().is_empty() {
                    chunks.push(text.to_string());
                }
            }
        }
        if !chunks.is_empty() {
            return Some(chunks.join("\n"));
        }
    }

    turn
        .get("fragments")
        .and_then(Value::as_array)
        .and_then(|fragments| first_text_fragment(fragments.as_slice()))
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
    if let Some(item_type) = item.get("type").and_then(Value::as_str) {
        if item_type != "agentMessage" {
            return None;
        }
    }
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

fn split_text_chunks(text: &str, chunk_size: usize) -> Vec<String> {
    let mut chunks = Vec::new();
    if text.is_empty() {
        return chunks;
    }

    let mut start = 0;
    let chars: Vec<char> = text.chars().collect();
    while start < chars.len() {
        let mut end = usize::min(start + chunk_size, chars.len());
        while end < chars.len() && chars[end - 1] != '\n' && chars[end - 1] != '。' && chars[end - 1] != '！'
            && chars[end - 1] != '？' && chars[end - 1] != '；' && chars[end - 1] != '，'
        {
            end -= 1;
            if end <= start {
                end = usize::min(start + chunk_size, chars.len());
                break;
            }
        }

        let chunk: String = chars[start..end].iter().collect();
        if !chunk.is_empty() {
            chunks.push(chunk);
        }
        start = end;
    }
    chunks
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
