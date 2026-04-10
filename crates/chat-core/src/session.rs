#[cfg(not(target_arch = "wasm32"))]
use tokio::sync::mpsc as TokioMpsc;

#[cfg(target_arch = "wasm32")]
use futures::channel::mpsc as FuturesMpsc;

use crate::{ChatClient, InterruptHandle, TurnStreamEvent};

#[cfg(not(target_arch = "wasm32"))]
pub type TurnStreamSender = TokioMpsc::UnboundedSender<TurnStreamEvent>;

#[cfg(target_arch = "wasm32")]
pub type TurnStreamSender = FuturesMpsc::UnboundedSender<TurnStreamEvent>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// 统一的 Provider 枚举。UI 层只消费 `display_name` / `as_str` / `default_backend_command`。
pub enum Provider {
    Codex,
    Claude,
}

impl Provider {
    pub const fn as_str(&self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Claude => "claude",
        }
    }

    pub const fn display_name(&self) -> &'static str {
        match self {
            Self::Codex => "Codex",
            Self::Claude => "Claude Code",
        }
    }

    pub fn parse(raw: &str) -> Option<Self> {
        match raw.to_ascii_lowercase().as_str() {
            "codex" => Some(Self::Codex),
            "claude" => Some(Self::Claude),
            _ => None,
        }
    }

    pub const fn supports(&self) -> bool {
        match self {
            Self::Codex => true,
            Self::Claude => true,
        }
    }

    pub const fn default_backend_command(&self) -> &'static [&'static str] {
        match self {
            Self::Codex => &["codex", "app-server", "--listen", "stdio://"],
            Self::Claude => &["claude", "--verbose", "--output-format", "stream-json"],
        }
    }
}

pub struct ChatSession {
    client: ChatClient,
    thread_id: String,
    provider: Provider,
    restored_thread: bool,
    interrupt_handle: InterruptHandle,
}

pub struct ChatSessionInit {
    /// WebSocket 地址（如 `ws://127.0.0.1:9002`）
    pub url: String,
    /// 是否开启日志落盘/控制台日志（native + wasm）
    pub trace: bool,
    /// 指定日志文件路径（native）
    pub trace_file: Option<String>,
    /// 选择 provider: `codex` 或 `claude`
    pub provider: Provider,
    /// 传入 threadId 时，启动时会尝试恢复该线程
    pub thread_id: Option<String>,
}

impl ChatSession {
    /// 建立 WebSocket + 启动 provider backend + 初始化能力协议 + 准备会话。
    pub async fn connect(config: ChatSessionInit) -> Result<Self, String> {
        if !config.provider.supports() {
            return Err(format!("unsupported provider: {}", config.provider.as_str()));
        }

        let mut client: ChatClient = ChatClient::connect(&config.url, config.trace, config.trace_file).await?;
        let backend_command = config
            .provider
            .default_backend_command()
            .iter()
            .map(|value| value.to_string())
            .collect();

        client
            .bootstrap_backend(config.provider.as_str(), backend_command)
            .await?;
        client.initialize().await?;

        let (thread_id, restored_thread) = if let Some(thread_id) = config.thread_id {
            let restored = client.resume_thread(&thread_id).await?;
            (restored, true)
        } else {
            (client.start_thread().await?, false)
        };

        let interrupt_handle = client.interrupt_handle(thread_id.clone());

        Ok(Self {
            client,
            thread_id,
            provider: config.provider,
            restored_thread,
            interrupt_handle,
        })
    }

    pub const fn provider(&self) -> Provider {
        self.provider
    }

    pub fn thread_id(&self) -> &str {
        &self.thread_id
    }

    pub fn thread_id_owned(&self) -> String {
        self.thread_id.clone()
    }

    pub const fn was_restored(&self) -> bool {
        self.restored_thread
    }

    /// 与后端保持兼容的流式发送入口（返回最终文本）。
    /// - `text`：本次用户输入
    /// - `stream`：事件流发送器（native 使用 tokio mpsc，wasm 使用 futures mpsc）
    /// - 返回：本轮 turn 的最终聚合文本

    pub async fn send_turn_streaming(
        &mut self,
        input: &str,
        stream: TurnStreamSender,
    ) -> Result<String, String> {
        self.client
            .send_turn_streaming(&self.thread_id, input, stream)
            .await
    }

    pub async fn interrupt_turn(&self, turn_id: &str) -> Result<(), String> {
        self.interrupt_handle.interrupt_turn(turn_id).await
    }

    pub fn interrupt_handle(&self) -> InterruptHandle {
        self.interrupt_handle.clone()
    }

    /// 当前会话正在使用的 provider 名称（用户展示）
    pub const fn provider_name(&self) -> &'static str {
        self.provider.display_name()
    }
}
