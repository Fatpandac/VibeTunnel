use chat_core::{ChatSession, ChatSessionInit, Provider, TurnStreamEvent};
use futures::{FutureExt, StreamExt};
use js_sys::{Function, Object, Reflect};
use wasm_bindgen::prelude::*;
use web_sys::console;

#[wasm_bindgen]
pub struct WasmChatClient {
    session: ChatSession,
}

#[wasm_bindgen]
impl WasmChatClient {
    /// 创建并连接到 vts：默认连接 ws://127.0.0.1:9002（可按需传入）。
    #[wasm_bindgen]
    pub async fn connect(
        url: String,
        provider: String,
        thread_id: Option<String>,
        trace: bool,
    ) -> Result<WasmChatClient, JsValue> {
        let provider = Provider::parse(&provider)
            .ok_or_else(|| JsValue::from_str("unsupported provider, use 'codex' or 'claude'"))?;

        let session = ChatSession::connect(ChatSessionInit {
            url,
            trace,
            trace_file: None,
            provider,
            thread_id,
        })
        .await
        .map_err(|err| JsValue::from_str(&format!("connect failed: {err}")))?;

        Ok(Self { session })
    }

    /// 发送一条消息，返回该轮完整回复文本。
    #[wasm_bindgen]
    pub async fn ask(&mut self, prompt: String) -> Result<String, JsValue> {
        let (tx, _rx) = futures::channel::mpsc::unbounded();
        self.session
            .send_turn_streaming(&prompt, tx)
            .await
            .map_err(|err| JsValue::from_str(&format!("send_turn failed: {err}")))
    }

    /// 流式发送一条消息。
    /// `on_event` 会收到 JS 对象：
    /// - `{ type: "started", turnId }`
    /// - `{ type: "delta", turnId, text }`
    /// - `{ type: "completed", turnId, text }`
    /// - `{ type: "tool", method, text, command, itemId, done }`
    /// - `{ type: "error", turnId, message }`
    #[wasm_bindgen]
    pub async fn ask_streaming(
        &mut self,
        prompt: String,
        on_event: Function,
    ) -> Result<String, JsValue> {
        let (tx, mut rx) = futures::channel::mpsc::unbounded();
        let send_future = self
            .session
            .send_turn_streaming(&prompt, tx)
            .map(|result| result.map_err(|err| JsValue::from_str(&format!("send_turn failed: {err}"))))
            .fuse();
        futures::pin_mut!(send_future);
        let mut send_done = false;
        let mut final_text: Option<String> = None;

        loop {
            if send_done {
                match rx.next().await {
                    Some(event) => {
                        let payload = turn_event_to_js_value(event);
                        let _ = on_event.call1(&JsValue::NULL, &payload);
                    }
                    None => {
                        return Ok(final_text.unwrap_or_default());
                    }
                }
                continue;
            }

            futures::select_biased! {
                result = send_future => {
                    final_text = Some(result?);
                    send_done = true;
                }
                event = rx.next().fuse() => {
                    if let Some(event) = event {
                        let payload = turn_event_to_js_value(event);
                        let _ = on_event.call1(&JsValue::NULL, &payload);
                    }
                }
            }
        }
    }

    /// 返回当前会话 thread_id，前端可用于下次恢复。
    #[wasm_bindgen]
    pub fn thread_id(&self) -> String {
        self.session.thread_id().to_string()
    }

    /// 透传 provider 名称到 UI。
    #[wasm_bindgen]
    pub fn provider(&self) -> String {
        self.session.provider().as_str().to_string()
    }

    /// 打断当前回合（如用户手动停止时调用）。
    #[wasm_bindgen]
    pub async fn interrupt_current_turn(&mut self, turn_id: String) -> Result<(), JsValue> {
        self.session
            .interrupt_turn(&turn_id)
            .await
            .map_err(|err| JsValue::from_str(&format!("interrupt failed: {err}")))
    }

    #[wasm_bindgen]
    pub fn provider_name(&self) -> String {
        self.session.provider().display_name().to_string()
    }
}

#[wasm_bindgen]
pub fn ping() {
    console::log_1(&"wasm chat example loaded".into());
}

fn set_field(target: &Object, key: &str, value: JsValue) {
    let _ = Reflect::set(target, &JsValue::from_str(key), &value);
}

fn turn_event_to_js_value(event: TurnStreamEvent) -> JsValue {
    let obj = Object::new();
    match event {
        TurnStreamEvent::Started { turn_id } => {
            set_field(&obj, "type", JsValue::from_str("started"));
            set_field(&obj, "turnId", JsValue::from_str(&turn_id));
        }
        TurnStreamEvent::Delta { turn_id, text } => {
            set_field(&obj, "type", JsValue::from_str("delta"));
            set_field(&obj, "turnId", JsValue::from_str(&turn_id));
            set_field(&obj, "text", JsValue::from_str(&text));
        }
        TurnStreamEvent::Completed { turn_id, text } => {
            set_field(&obj, "type", JsValue::from_str("completed"));
            set_field(&obj, "turnId", JsValue::from_str(&turn_id));
            set_field(&obj, "text", JsValue::from_str(&text));
        }
        TurnStreamEvent::Tool {
            method,
            text,
            command,
            item_id,
            done,
        } => {
            set_field(&obj, "type", JsValue::from_str("tool"));
            set_field(&obj, "method", JsValue::from_str(&method));
            set_field(&obj, "text", JsValue::from_str(&text));
            set_field(&obj, "done", JsValue::from_bool(done));
            match command {
                Some(command) => set_field(&obj, "command", JsValue::from_str(&command)),
                None => set_field(&obj, "command", JsValue::NULL),
            }
            match item_id {
                Some(item_id) => set_field(&obj, "itemId", JsValue::from_str(&item_id)),
                None => set_field(&obj, "itemId", JsValue::NULL),
            }
        }
        TurnStreamEvent::Error { turn_id, message } => {
            set_field(&obj, "type", JsValue::from_str("error"));
            set_field(&obj, "message", JsValue::from_str(&message));
            match turn_id {
                Some(turn_id) => set_field(&obj, "turnId", JsValue::from_str(&turn_id)),
                None => set_field(&obj, "turnId", JsValue::NULL),
            }
        }
    }
    obj.into()
}
