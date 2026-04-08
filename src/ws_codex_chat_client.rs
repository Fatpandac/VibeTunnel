use serde_json::{json, Value};
use std::io::Write;
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::signal;
use tokio::sync::{mpsc, oneshot, Mutex};
use tokio::time::{sleep, timeout, Duration};
use tokio_tungstenite::connect_async;
use futures_util::{SinkExt, StreamExt};

use codex_stdio_domain_demo::{RpcError, RpcId, RpcRequest, RpcResponse};

type PendingMap = std::sync::Arc<
    Mutex<std::collections::HashMap<String, oneshot::Sender<Result<Value, String>>>>,
>;

#[derive(Debug)]
enum ServerEvent {
    Notification { method: String, params: Value },
    Request {
        method: String,
        params: Value,
    },
}

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().collect();
    let trace = args.iter().any(|arg| arg == "--trace" || arg == "-v");
    let mut url = "ws://127.0.0.1:9002".to_string();
    for arg in args.iter().skip(1) {
        if !arg.starts_with('-') {
            url = arg.clone();
            break;
        }
    }

    let (ws_stream, _) = match connect_async(&url).await {
        Ok(v) => v,
        Err(err) => {
            eprintln!("connect ws failed: {err}");
            return;
        }
    };

    let (ws_tx, mut ws_rx) = ws_stream.split();
    let (send_tx, mut send_rx) = mpsc::unbounded_channel::<String>();
    let (event_tx, event_rx) = mpsc::unbounded_channel::<ServerEvent>();
    let pending: PendingMap = std::sync::Arc::new(Mutex::new(std::collections::HashMap::new()));
    let pending_for_recv = pending.clone();
    let trace_recv = trace;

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

            if trace_recv {
                println!("[ws-recv raw] {txt}");
            }

            let value: Value = match serde_json::from_str(&txt) {
                Ok(v) => v,
                Err(_) => continue,
            };

            if is_rpc_response(&value) {
                if trace_recv {
                    println!(
                        "[ws-recv response] {}",
                        pretty_json(&value)
                    );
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
                if trace_recv {
                    println!(
                        "[ws-event] method={method} params={}",
                        pretty_json_opt(value.get("params"))
                    );
                }

                if let Some(_id) = response_id_from_value(&value.get("id").cloned()) {
                    let _ = event_tx.send(ServerEvent::Request {
                        method: method.to_string(),
                        params: value.get("params").cloned().unwrap_or(Value::Null),
                    });
                } else {
                    let _ = event_tx.send(ServerEvent::Notification {
                        method: method.to_string(),
                        params: value.get("params").cloned().unwrap_or(Value::Null),
                    });
                }
            } else {
                if trace_recv {
                    println!("[ws-event] raw notification {}", pretty_json(&value));
                }
                let _ = event_tx.send(ServerEvent::Notification {
                    method: "event".to_string(),
                    params: value,
                });
            }
        }
    });

    let mut client = WsClient {
        tx: send_tx,
        pending,
        events: event_rx,
        next_id: 0,
        trace,
    };

    println!("ws-codex-chat-client connected: {url}");
    println!("输入任意文本即可聊天，输入 exit 结束。按 Ctrl+C 可取消当前会话。");

    let mut state = ChatState {
        initialized: false,
        thread_id: None,
    };

    if let Err(err) = initialize_session(&mut client, &mut state).await {
        eprintln!("init failed: {err}");
        return;
    }
    if let Err(err) = ensure_thread(&mut client, &mut state).await {
        eprintln!("thread start failed: {err}");
        return;
    }

    if let Err(err) = run_chat(&mut client, &mut state).await {
        eprintln!("chat failed: {err}");
    }
}

#[derive(Default)]
struct ChatState {
    initialized: bool,
    thread_id: Option<String>,
}

async fn initialize_session(client: &mut WsClient, state: &mut ChatState) -> Result<(), String> {
    if state.initialized {
        return Ok(());
    }

    let init_params = json!({
        "clientInfo": {
            "name": "vibeTunnel",
            "version": "0.1.0",
            "title": "vibeTunnel-Client"
        },
        "capabilities": {}
    });
    let _ = client.request("initialize", init_params).await?;
    state.initialized = true;
    Ok(())
}

async fn ensure_thread(client: &mut WsClient, state: &mut ChatState) -> Result<String, String> {
    if let Some(id) = state.thread_id.clone() {
        return Ok(id);
    }

    let response = client.request("thread/start", json!({})).await?;
    if client.trace {
        println!("[thread/start raw] {}", pretty_json(&response));
    }
    let thread_id = extract_thread_id(&response)
        .ok_or_else(|| "thread/start response missing thread.id".to_string())?;

    state.thread_id = Some(thread_id.clone());
    Ok(thread_id)
}

async fn run_chat(client: &mut WsClient, state: &mut ChatState) -> Result<(), String> {
    let stdin = io::stdin();
    let mut reader = BufReader::new(stdin).lines();

    loop {
        print!("你: ");
        let _ = std::io::stdout().flush();
        let line = reader.next_line().await.map_err(|e| e.to_string())?;
        if line.is_none() {
            break;
        }
        let input = line.unwrap_or_default();
        let input = input.trim();
        if input.is_empty() {
            continue;
        }
        if input.eq_ignore_ascii_case("exit")
            || input.eq_ignore_ascii_case("quit")
            || input == "再见"
            || input == "bye"
        {
            println!("再见！");
            break;
        }

        let thread_id = state
            .thread_id
            .clone()
            .unwrap_or_else(|| "".to_string());
        if thread_id.is_empty() {
            return Err("thread not initialized".to_string());
        }

        let params = json!({
            "threadId": thread_id,
            "input": [
                {
                    "type": "text",
                    "text": input,
                }
            ]
        });
        let result = client.request("turn/start", params).await?;
        if client.trace {
            println!("[turn/start raw] {}", pretty_json(&result));
        }

        let turn_id = extract_turn_id(&result)
            .ok_or_else(|| "turn/start response missing turn.id".to_string())?;
        let mut answer_text = if let Some(text) = extract_assistant_text(&result) {
            if !text.trim().is_empty() {
                text
            } else {
                String::new()
            }
        } else {
            String::new()
        };

        if client.trace && answer_text.trim().is_empty() {
            println!("[turn/start extract failed] keys={}", result_keys_json(&result));
        }

        if answer_text.is_empty() {
            match wait_turn_complete(client, &thread_id, &turn_id).await {
                Ok((text, emitted)) => {
                    answer_text = text;
                    if emitted {
                        continue;
                    }
                }
                Err(err) => {
                    eprintln!("{err}");
                    continue;
                }
            }
        }
        if answer_text.trim().is_empty() {
            answer_text = "<empty>".to_string();
        }
        println!("codex: {answer_text}");
    }

    Ok(())
}

async fn wait_turn_complete(
    client: &mut WsClient,
    thread_id: &str,
    turn_id: &str,
) -> Result<(String, bool), String> {
    let timer = sleep(Duration::from_secs(1200));
    tokio::pin!(timer);
    let mut interrupted = false;
    let mut accum = String::new();
    let mut emitted = false;

    loop {
        tokio::select! {
            _ = &mut timer => {
                if accum.trim().is_empty() {
                    return Err("turn timeout (1200s)".to_string());
                }
                return Ok((accum, emitted));
            }
            _ = signal::ctrl_c() => {
                if !interrupted {
                    interrupted = true;
                    let _ = client
                        .request(
                            "turn/interrupt",
                            json!({
                                "threadId": thread_id,
                                "turnId": turn_id,
                            }),
                        )
                        .await;
                    println!("\n已发送中断请求，等待服务端确认中...");
                }
            }
            event = client.next_event() => {
                let event = event.ok_or_else(|| "connection closed".to_string())?;
                if client.trace {
                    println!("[queued event] {:?}", event);
                }
                if let Some((chunk, should_break)) = extract_turn_event_text(&event, turn_id) {
                    if !chunk.is_empty() {
                        let append = merge_stream_chunk(&accum, &chunk);
                        if !append.is_empty() {
                            accum.push_str(&append);
                            if !emitted {
                                print!("codex: ");
                                emitted = true;
                            }
                            print!("{append}");
                            std::io::stdout().flush().map_err(|e| e.to_string())?;
                        }
                    }
                    if should_break {
                        if emitted {
                            println!();
                        }
                        return Ok((accum, emitted));
                    }
                    continue;
                }
            }
        }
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

fn extract_turn_event_text(event: &ServerEvent, turn_id: &str) -> Option<(String, bool)> {
    let method = match event {
        ServerEvent::Notification { method, .. } => method,
        ServerEvent::Request { method, .. } => method,
    };

    match event {
        ServerEvent::Notification { params, .. }
        | ServerEvent::Request {
            params, ..
        } => {
            if let Some(turn) = find_turn_in_event(params, turn_id) {
                let status = extract_turn_status(turn)
                    .or_else(|| extract_turn_status(params))
                    .unwrap_or_else(|| "inProgress".into())
                    .to_lowercase();
                let mut text = extract_assistant_text(turn).unwrap_or_else(|| String::new());
                if text.is_empty() {
                    text = extract_assistant_text(params).unwrap_or_else(|| String::new());
                }

                if method == "item/agentMessage/delta" {
                    if let Some(delta) = params
                        .get("delta")
                        .and_then(Value::as_str)
                        .map(str::to_string)
                    {
                        return Some((delta, false));
                    }
                    if let Some(item_delta) = params
                        .get("item")
                        .and_then(|item| item.get("delta"))
                        .and_then(Value::as_str)
                        .map(str::to_string)
                    {
                        return Some((item_delta, false));
                    }
                    if let Some(item) = params.get("item") {
                        if let Some(item_text) = extract_item_text(item) {
                            if !item_text.is_empty() {
                                return Some((item_text, false));
                            }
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
                            .is_some_and(|v| v == "agentMessage");
                        if !is_agent {
                            return None;
                        }
                        let item_text = extract_item_text(item).unwrap_or_else(String::new);
                        if !item_text.is_empty() {
                            return Some((item_text, is_agent));
                        }
                    }

                    return Some((text, false));
                }

                if method == "turn/completed"
                    || method == "turn/failed"
                    || method == "turn/interrupted"
                    || method == "turn/terminated"
                    || method == "turn/finished"
                    || status == "completed"
                    || status == "failed"
                    || status == "interrupted"
                    || status == "aborted"
                    || status == "done"
                    || status == "canceled"
                    || status == "cancelled"
                {
                    return Some((text, true));
                }

                if !text.is_empty() {
                    return Some((text, status != "inprogress"));
                }
            }
        }
    }

    None
}

fn extract_turn_status(value: &Value) -> Option<String> {
    value
        .get("status")
        .and_then(Value::as_str)
        .map(str::to_string)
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
    let id = turn.get("id").and_then(Value::as_str).unwrap_or("");
    id == expected_turn_id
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
            let mut chunks: Vec<String> = Vec::new();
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
            .and_then(|fragments| first_text_fragment(fragments))
        {
            return Some(msg);
        }
    }
    if let Some(result) = value.get("result") {
        if let Some(msg) = first_text_field(result) {
            return Some(msg);
        }
    }
    None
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
    if let Some(v) = first_text_field(item) {
        if !v.is_empty() {
            return Some(v);
        }
    }
    None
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

struct WsClient {
    tx: mpsc::UnboundedSender<String>,
    pending: PendingMap,
    events: mpsc::UnboundedReceiver<ServerEvent>,
    next_id: i64,
    trace: bool,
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

        let key = response_id_key(&req.id);
        let (resp_tx, resp_rx) = oneshot::channel::<Result<Value, String>>();
        self.pending.lock().await.insert(key, resp_tx);

        let payload = serde_json::to_string(&req).map_err(|e| e.to_string())?;
        if self.trace {
            println!("[ws-send] {payload}");
        }
        self.tx
            .send(payload)
            .map_err(|_| "send to ws failed".to_string())?;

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
    value.get("id").is_some() && !value.get("method").is_some()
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

fn response_id_from_value(value: &Option<Value>) -> Option<RpcId> {
    value
        .as_ref()
        .and_then(|id| {
            if id.is_null() {
                Some(RpcId::Null)
            } else if let Some(v) = id.as_u64() {
                v.try_into().map(RpcId::Number).ok()
            } else if let Some(v) = id.as_i64() {
                Some(RpcId::Number(v))
            } else if let Some(v) = id.as_str() {
                Some(RpcId::String(v.to_string()))
            } else {
                None
            }
        })
}

fn parse_ws_response(value: Value) -> Result<RpcResponse, String> {
    let id = value
        .get("id")
        .and_then(|id| {
            if id.is_null() {
                Some(RpcId::Null)
            } else if let Some(v) = id.as_u64() {
                v.try_into().map(RpcId::Number).ok()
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

fn pretty_json(value: &Value) -> String {
    serde_json::to_string_pretty(value).unwrap_or_else(|_| value.to_string())
}

fn pretty_json_opt(value: Option<&Value>) -> String {
    if let Some(v) = value {
        pretty_json(v)
    } else {
        "null".to_string()
    }
}

fn result_keys_json(value: &Value) -> String {
    if let Some(obj) = value.as_object() {
        let keys: Vec<String> = obj.keys().cloned().collect();
        keys.join(",")
    } else {
        "<non-object>".to_string()
    }
}
