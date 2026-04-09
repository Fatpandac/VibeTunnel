use chat_core::{ChatSession, ChatSessionInit, Provider};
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
