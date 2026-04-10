use crate::protocol::{RpcError, RpcId, RpcRequest, RpcResponse};
use futures::channel::{mpsc, oneshot};
use futures::lock::Mutex;
use futures::{SinkExt, StreamExt};
use gloo_net::websocket::futures::WebSocket;
use gloo_net::websocket::Message;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::Arc;
use wasm_bindgen_futures::spawn_local;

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

type PendingMap = Arc<Mutex<HashMap<String, oneshot::Sender<Result<Value, String>>>>>;

#[derive(Debug, Clone)]
struct RequestHandle {
    tx: mpsc::UnboundedSender<String>,
    pending: PendingMap,
    next_id: Arc<AtomicI64>,
    trace: bool,
}

#[derive(Debug, Clone)]
pub struct InterruptHandle {
    request: RequestHandle,
    thread_id: String,
}

#[derive(Debug)]
pub struct ChatClient {
    events: mpsc::UnboundedReceiver<ServerEvent>,
    request: RequestHandle,
    thread_id: Option<String>,
    trace: bool,
}

impl ChatClient {
    pub async fn connect(url: &str, trace: bool, _trace_file: Option<String>) -> Result<Self, String> {
        if url.trim().is_empty() {
            return Err("websocket url is empty".to_string());
        }

        let ws = WebSocket::open(url).map_err(|err| format!("connect ws failed: {err:?}"))?;
        let (mut ws_tx, mut ws_rx) = ws.split();
        let (send_tx, mut send_rx) = mpsc::unbounded::<String>();
        let (event_tx, event_rx) = mpsc::unbounded::<ServerEvent>();
        let pending: PendingMap = Arc::new(Mutex::new(HashMap::new()));
        let pending_for_recv = pending.clone();
        let next_id = Arc::new(AtomicI64::new(0));

        spawn_local(async move {
            while let Some(msg) = send_rx.next().await {
                let _ = ws_tx.send(Message::Text(msg)).await;
            }
        });

        let trace_for_recv = trace;
        spawn_local(async move {
            while let Some(msg) = ws_rx.next().await {
                let txt = match msg {
                    Ok(Message::Text(text)) => text,
                    Ok(_) => continue,
                    Err(err) => {
                        if trace_for_recv {
                            trace_log(&format!("[ws-recv] error: {err:?}"));
                        }
                        break;
                    }
                };

                if trace_for_recv {
                    trace_log(&format!("[ws-recv raw] {txt}"));
                }

                let value: Value = match serde_json::from_str(&txt) {
                    Ok(v) => v,
                    Err(_) => continue,
                };

                if is_rpc_response(&value) {
                    if trace_for_recv {
                        trace_log(&format!("[ws-recv response] {}", pretty_json(&value)));
                    }

                    let key = match response_id_key_from_value(&value) {
                        Some(v) => v,
                        None => continue,
                    };

                    let response = match parse_ws_response(value) {
                        Ok(v) => v,
                        Err(_) => continue,
                    };

                    let payload = if let Some(err) = response.error {
                        Err(err.message)
                    } else {
                        Ok(response.result.unwrap_or(Value::Null))
                    };

                    if let Some(ch) = pending_for_recv.lock().await.remove(&key) {
                        let _ = ch.send(payload);
                    }
                    continue;
                }

                if let Some(method) = value.get("method").and_then(Value::as_str) {
                    let method = method.to_string();
                    let params = value.get("params").cloned().unwrap_or(Value::Null);

                    if trace_for_recv {
                        trace_log(&format!(
                            "[ws-event] method={method} params={}",
                            pretty_json_opt(value.get("params"))
                        ));
                    }

                    if let Some(id) = value.get("id") {
                        if id.is_null() {
                            let _ = event_tx.unbounded_send(ServerEvent::Notification { method, params });
                        } else {
                            let _ = event_tx.unbounded_send(ServerEvent::Request { method, params });
                        }
                    } else {
                        let _ = event_tx.unbounded_send(ServerEvent::Notification { method, params });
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
            },
            thread_id: None,
            trace,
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
            trace_log(&format!("[thread/start raw] {}", pretty_json(&response)));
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
        let resolved = extract_thread_id(&response).unwrap_or_else(|| thread_id.to_string());
        self.thread_id = Some(resolved.clone());
        Ok(resolved)
    }

    pub async fn bootstrap_backend(
        &mut self,
        provider: &str,
        backend_command: Vec<String>,
    ) -> Result<(), String> {
        let params = if backend_command.is_empty() {
            json!({ "provider": provider })
        } else {
            json!({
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

    pub async fn send_turn_streaming(
        &mut self,
        thread_id: &str,
        input: &str,
        stream: mpsc::UnboundedSender<TurnStreamEvent>,
    ) -> Result<String, String> {
        let start_turn_payload = |thread_id: &str, input: &str| -> Value {
            json!({
                "threadId": thread_id,
                "input": [
                    {
                        "type": "text",
                        "text": input,
                    }
                ]
            })
        };

        let result = match self.request("turn/start", start_turn_payload(thread_id, input)).await {
            Ok(v) => v,
            Err(err) if looks_like_thread_state_error(&err) => {
                self.activate_thread(thread_id).await?;
                self.request("turn/start", start_turn_payload(thread_id, input)).await?
            }
            Err(err) => return Err(err),
        };

        if self.trace {
            trace_log(&format!("[turn/start raw] {}", pretty_json(&result)));
        }

        let turn_id = extract_turn_id(&result)
            .ok_or_else(|| "turn/start response missing turn.id".to_string())?;

        let _ = stream.unbounded_send(TurnStreamEvent::Started {
            turn_id: turn_id.clone(),
        });

        let fallback = extract_assistant_text(&result).unwrap_or_default();
        let mut accumulated = String::new();

        while let Some(event) = self.next_event().await {
            if self.trace {
                if let Some(raw) = queued_event_to_string(&event) {
                    trace_log(&format!("[queued event] {raw}"));
                }
            }

            let method = method_of_event(&event).to_string();
                if let Some(tool) = extract_turn_tool_event_text(&event, &turn_id) {
                let _ = stream.unbounded_send(TurnStreamEvent::Tool {
                    method: method.clone(),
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
                    let _ = stream.unbounded_send(TurnStreamEvent::Delta {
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
                                let _ = stream.unbounded_send(TurnStreamEvent::Delta {
                                    turn_id: turn_id.clone(),
                                    text: piece,
                                });
                            }
                        } else if matches!(
                            method.as_str(),
                            "turn/completed"
                                | "turn/failed"
                                | "turn/terminated"
                                | "turn/interrupted"
                                | "turn/finished"
                        ) && chunk.is_empty() {
                            if matches!(
                                method.as_str(),
                                "turn/failed" | "turn/terminated" | "turn/interrupted"
                            ) {
                                let message = extract_turn_error_message(&event)
                                    .unwrap_or_else(|| "turn failed".to_string());
                                let _ = stream.unbounded_send(TurnStreamEvent::Error {
                                    turn_id: Some(turn_id.clone()),
                                    message: message.clone(),
                                });
                                return Err(message);
                            }
                            continue;
                        }
                    }
                    let _ = stream.unbounded_send(TurnStreamEvent::Completed {
                        turn_id: turn_id.clone(),
                        text: accumulated.clone(),
                    });
                    return Ok(accumulated);
                }
            }
        }

        let _ = stream.unbounded_send(TurnStreamEvent::Error {
            turn_id: Some(turn_id.clone()),
            message: "connection closed".to_string(),
        });
        Err("connection closed".to_string())
    }

    async fn fetch_turn_snapshot_text(
        &mut self,
        thread_id: &str,
        turn_id: &str,
    ) -> Option<String> {
        let response = self
            .request("thread/read", json!({ "threadId": thread_id }))
            .await
            .ok()?;
        response
            .get("thread")
            .or_else(|| response.get("result"))
            .and_then(|thread| extract_turn_text_by_id(thread, turn_id))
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
        self.events.next().await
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
        let (resp_tx, resp_rx) = oneshot::channel();
        self.pending.lock().await.insert(key.clone(), resp_tx);

        let payload = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        if self.trace {
            trace_log(&format!("[ws-send] {payload}"));
        }
        self.tx.unbounded_send(payload).map_err(|_| "send to websocket failed".to_string())?;

        match resp_rx.await {
            Ok(v) => v,
            Err(_) => {
                self.pending.lock().await.remove(&key);
                Err("response channel closed".to_string())
            }
        }
    }
}

fn looks_like_thread_state_error(message: &str) -> bool {
    let lower = message.to_lowercase();
    lower.contains("thread not loaded") || lower.contains("thread not found") || lower.contains("not found")
}

fn is_rpc_response(value: &Value) -> bool {
    value.get("id").is_some() && value.get("method").is_none()
}

fn response_id_key(id: &RpcId) -> String {
    match id {
        RpcId::Number(v) => v.to_string(),
        RpcId::String(v) => v.clone(),
        RpcId::Null => "null".to_string(),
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
            .map(str::to_string)
            .or_else(|| Some("2.0".to_string())),
        id,
        result: value.get("result").cloned(),
        error,
    })
}

fn extract_turn_event_text(event: &ServerEvent, turn_id: &str, thread_id: &str) -> Option<(String, bool)> {
    let method = match event {
        ServerEvent::Notification { method, .. } => method.as_str(),
        ServerEvent::Request { method, .. } => method.as_str(),
    };
    let params = match event {
        ServerEvent::Notification { params, .. } => params,
        ServerEvent::Request { params, .. } => params,
    };

    if !event_targets_turn(params, turn_id) && !event_scope_matches_thread_or_turn(params, thread_id, turn_id) {
        if !matches!(method, "turn/completed") {
            return None;
        }
    }

    let turn = find_turn_in_event(params, turn_id)
        .or_else(|| {
            if event_scope_matches_thread_or_turn(params, thread_id, turn_id) {
                Some(params)
            } else {
                None
            }
        });

    let status = turn
        .and_then(extract_turn_status)
        .or_else(|| extract_turn_status(params))
        .unwrap_or_else(|| "inProgress".to_string())
        .to_lowercase();

    let mut text = turn
        .and_then(extract_assistant_text_from_turn)
        .unwrap_or_else(String::new);
    if text.is_empty() {
        text = extract_assistant_text_from_turn(params).unwrap_or_default();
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
            }
        }
        return None;
    }

    if method == "turn/completed"
        || method == "turn/failed"
        || method == "turn/terminated"
        || method == "turn/interrupted"
        || method == "turn/finished"
        || matches!(
            status.as_str(),
            "completed" | "failed" | "interrupted" | "aborted" | "done" | "canceled" | "cancelled"
        )
    {
        return Some((text, true));
    }

    if !text.is_empty() {
        Some((text, status != "inprogress"))
    } else {
        None
    }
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
        ServerEvent::Notification { params, .. } => params,
        ServerEvent::Request { params, .. } => params,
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
        .map(str::to_string);

    if let Some(item) = item {
        if let Some(cmd) = item.get("command").and_then(Value::as_str).filter(|text| !text.trim().is_empty())
        {
            if done {
                if let Some(out) = item
                    .get("aggregatedOutput")
                    .and_then(Value::as_str)
                    .filter(|text| !text.trim().is_empty())
                {
                    return Some(ToolEvent {
                        text: out.to_string(),
                        command: Some(cmd.to_string()),
                        item_id,
                        done,
                    });
                }
                return Some(ToolEvent {
                    text: "命令执行完成".to_string(),
                    command: Some(cmd.to_string()),
                    item_id,
                    done,
                });
            }

            return Some(ToolEvent {
                text: cmd.to_string(),
                command: Some(cmd.to_string()),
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
        if let Some(text) = item.get("commandActions").and_then(Value::as_array) {
            for action in text {
                if let Some(command) = action.get("command").and_then(Value::as_str) {
                    if !command.trim().is_empty() {
                        return Some(ToolEvent {
                            text: if done {
                                "命令执行完成".to_string()
                            } else {
                                command.to_string()
                            },
                            command: Some(command.to_string()),
                            item_id,
                            done,
                        });
                    }
                }
            }
        }
        if let Some(text) = item.get("text").and_then(Value::as_str).filter(|text| !text.trim().is_empty())
        {
            return Some(ToolEvent {
                text: text.to_string(),
                command: None,
                item_id,
                done,
            });
        }
    }

    if let Some(cmd) = params.get("command").and_then(Value::as_str).filter(|text| !text.trim().is_empty()) {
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

    if let Some(output) = params
        .get("commandActions")
        .and_then(Value::as_array)
        .and_then(|actions| actions.first())
        .and_then(|item| item.get("command"))
        .and_then(Value::as_str)
        .filter(|text| !text.trim().is_empty())
    {
        return Some(ToolEvent {
            text: if done {
                "命令执行完成".to_string()
            } else {
                output.to_string()
            },
            command: Some(output.to_string()),
            item_id,
            done,
        });
    }

    if let Some(stderr) = params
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

    Some(ToolEvent {
        text: if done {
            "命令执行完成".to_string()
        } else {
            "命令执行开始".to_string()
        },
        command: None,
        item_id,
        done,
    })
}

fn event_scope_matches_thread_or_turn(params: &Value, expected_thread_id: &str, expected_turn_id: &str) -> bool {
    params.get("threadId").and_then(Value::as_str).is_some_and(|value| value == expected_thread_id)
        || params.get("turnId").and_then(Value::as_str).is_some_and(|value| value == expected_turn_id)
        || params.get("thread").and_then(Value::as_object).and_then(|thread| thread.get("id")).and_then(Value::as_str) == Some(expected_thread_id)
        || params.get("turn").and_then(Value::as_object).and_then(|turn| turn.get("id")).and_then(Value::as_str) == Some(expected_turn_id)
}

fn event_targets_turn(params: &Value, expected_turn_id: &str) -> bool {
    params.get("turnId").and_then(Value::as_str).is_some_and(|value| value == expected_turn_id)
        || params
            .get("turn")
            .and_then(Value::as_object)
            .and_then(|value| value.get("id"))
            .and_then(Value::as_str)
            .is_some_and(|value| value == expected_turn_id)
}

fn find_turn_in_event<'a>(params: &'a Value, expected_turn_id: &str) -> Option<&'a Value> {
    if let Some(turn) = params.get("turn") {
        if is_turn_id_match(turn, expected_turn_id) {
            return Some(turn);
        }
    }

    let turn_id = params.get("turnId").and_then(Value::as_str)?;
    if turn_id == expected_turn_id {
        return Some(params);
    }

    None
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

fn extract_turn_id(value: &Value) -> Option<String> {
    value
        .get("turn")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("turnId").and_then(Value::as_str).map(str::to_string))
}

fn extract_thread_id(value: &Value) -> Option<String> {
    value
        .get("thread")
        .and_then(|v| v.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .or_else(|| value.get("threadId").and_then(Value::as_str).map(str::to_string))
}

fn extract_assistant_text_from_turn(turn: &Value) -> Option<String> {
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
    turn.get("content")
        .and_then(Value::as_array)
        .and_then(|items| first_content_text(items.as_slice()))
        .or_else(|| {
            turn.get("fragments")
                .and_then(Value::as_array)
                .and_then(|items| first_text_fragment(items.as_slice()))
        })
}

fn extract_assistant_text(value: &Value) -> Option<String> {
    if let Some(turn) = value.get("turn") {
        if let Some(v) = extract_assistant_text_from_turn(turn) {
            if !v.trim().is_empty() {
                return Some(v);
            }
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

fn first_content_text(items: &[Value]) -> Option<String> {
    let mut chunks = Vec::new();
    for item in items {
        if let Some(text) = item.get("text").and_then(Value::as_str) {
            if !text.trim().is_empty() {
                chunks.push(text.to_string());
            }
        }
    }
    if chunks.is_empty() {
        None
    } else {
        Some(chunks.join("\n"))
    }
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
            for value in items {
                if let Some(text) = first_text_field(value) {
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

fn looks_like_tool_payload(value: &Value) -> bool {
    value.get("command").is_some()
        || value.get("commandLine").is_some()
        || value.get("commandActions").is_some()
        || value.get("commandRequest").is_some()
}

fn is_turn_id_match(turn: &Value, expected_turn_id: &str) -> bool {
    turn.get("id").and_then(Value::as_str).is_some_and(|id| id == expected_turn_id)
}

fn method_of_event(event: &ServerEvent) -> &str {
    match event {
        ServerEvent::Notification { method, .. } => method,
        ServerEvent::Request { method, .. } => method,
    }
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
    let chars: Vec<char> = text.chars().collect();
    if chars.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::new();
    let mut start = 0;
    while start < chars.len() {
        let mut end = (start + chunk_size).min(chars.len());
        while end > start + 1
            && chars[end - 1] != '\n'
            && chars[end - 1] != '。'
            && chars[end - 1] != '！'
            && chars[end - 1] != '？'
            && chars[end - 1] != '；'
            && chars[end - 1] != '，'
        {
            end -= 1;
        }
        if end <= start {
            end = (start + chunk_size).min(chars.len());
        }
        let piece: String = chars[start..end].iter().collect();
        if !piece.is_empty() {
            out.push(piece);
        }
        start = end;
    }
    out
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

fn trace_log(line: &str) {
    let _ = line;
}
