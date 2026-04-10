# `chat-core`

`chat-core` 是 `vts` 项目里的 provider-agnostic 聊天核心包。

它负责：

- 连接 `vts` WebSocket 服务
- 启动并选择后端 provider（目前支持 `codex` / `claude`）
- 创建或恢复 thread
- 发送一轮对话并产出流式事件
- 中断当前回复
- 在 native / wasm 两种运行环境下暴露一致能力

## Feature

- 默认：`native`
- 浏览器 / wasm：启用 `wasm`

示例：

```toml
[dependencies]
chat-core = { path = "../../crates/chat-core" }
```

```toml
[dependencies]
chat-core = { path = "../../crates/chat-core", default-features = false, features = ["wasm"] }
```

## 对外导出的 API

`chat-core` 当前从 [`src/lib.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/lib.rs) 导出这些类型：

- `ChatSession`
- `ChatSessionInit`
- `Provider`
- `TurnStreamEvent`
- `TurnStreamSender`
- `ChatClient`
- `InterruptHandle`
- `RpcError`
- `RpcId`
- `RpcRequest`
- `RpcResponse`

## 推荐使用：`ChatSession`

大多数调用方应该优先使用 `ChatSession`，因为它已经把：

- provider bootstrap
- `initialize`
- `thread/start` / `thread/resume`
- 中断句柄创建

这些流程都封装好了。

### `ChatSessionInit`

[`ChatSessionInit`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/session.rs) 字段：

- `url: String`
  - `vts` WebSocket 地址，例如 `ws://127.0.0.1:9002`
- `trace: bool`
  - 是否开启 trace
- `trace_file: Option<String>`
  - native 环境可指定 trace 文件路径
- `provider: Provider`
  - 当前 provider
- `thread_id: Option<String>`
  - 传入则恢复 thread，不传则新建 thread

### `Provider`

[`Provider`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/session.rs) 当前支持：

- `Provider::Codex`
- `Provider::Claude`

常用方法：

- `Provider::parse(&str) -> Option<Provider>`
- `provider.as_str() -> &'static str`
- `provider.display_name() -> &'static str`
- `provider.supports() -> bool`
- `provider.default_backend_command() -> &'static [&'static str]`

### `ChatSession` 方法

[`ChatSession`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/session.rs) 当前公开方法：

- `ChatSession::connect(config) -> Result<ChatSession, String>`
- `session.provider() -> Provider`
- `session.provider_name() -> &'static str`
- `session.thread_id() -> &str`
- `session.thread_id_owned() -> String`
- `session.was_restored() -> bool`
- `session.send_turn_streaming(input, stream) -> Result<String, String>`
- `session.interrupt_turn(turn_id) -> Result<(), String>`
- `session.interrupt_handle() -> InterruptHandle`

## 流式事件：`TurnStreamEvent`

[`TurnStreamEvent`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/events.rs) 是 UI 层消费的核心事件流。

当前事件：

- `Started { turn_id }`
- `Delta { turn_id, text }`
- `Completed { turn_id, text }`
- `Tool { method, text, command, item_id, done }`
- `Error { turn_id, message }`

推荐处理方式：

- 用 `Delta` 做流式正文渲染
- 用 `Tool` 展示命令开始/结束
- 用 `Completed` 作为本轮结束信号
- 用 `Error` 结束 loading 并展示错误

## 底层接口：`ChatClient`

如果你需要更细粒度控制，也可以直接使用 `ChatClient`。

当前公开方法（native / wasm 两端一致）：

- `ChatClient::connect(url, trace, trace_file) -> Result<ChatClient, String>`
- `client.set_trace(trace)`
- `client.current_thread_id() -> Option<String>`
- `client.initialize() -> Result<(), String>`
- `client.start_thread() -> Result<String, String>`
- `client.ensure_thread() -> Result<String, String>`
- `client.resume_thread(thread_id) -> Result<String, String>`
- `client.bootstrap_backend(provider, backend_command) -> Result<(), String>`
- `client.send_turn_streaming(thread_id, input, stream) -> Result<String, String>`
- `client.interrupt_turn(thread_id, turn_id) -> Result<(), String>`
- `client.interrupt_handle(thread_id) -> InterruptHandle`

这个接口更适合：

- 自定义会话生命周期
- 自己决定何时 bootstrap backend
- 直接操作 thread / turn 级别协议

## 中断接口：`InterruptHandle`

[`InterruptHandle`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/transport/native.rs) / wasm 对应实现提供：

- `interrupt_turn(turn_id) -> Result<(), String>`

它的作用是让 UI 在一轮回复进行中，也能独立发送 `turn/interrupt`，不用抢占正在流式处理的会话锁。

## 原始协议类型

如果你要做更底层的 JSON-RPC 适配，可以直接使用：

- `RpcError`
- `RpcId`
- `RpcRequest`
- `RpcResponse`

这些类型定义在 [`src/protocol.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/protocol.rs)。

## 一个最小示例

```rust
use chat_core::{ChatSession, ChatSessionInit, Provider, TurnStreamEvent};
use tokio::sync::mpsc;

#[tokio::main]
async fn main() -> Result<(), String> {
    let mut session = ChatSession::connect(ChatSessionInit {
        url: "ws://127.0.0.1:9002".to_string(),
        trace: false,
        trace_file: None,
        provider: Provider::Codex,
        thread_id: None,
    }).await?;

    let (tx, mut rx) = mpsc::unbounded_channel::<TurnStreamEvent>();

    let send = tokio::spawn(async move {
        session.send_turn_streaming("你好", tx).await
    });

    while let Some(event) = rx.recv().await {
        match event {
            TurnStreamEvent::Delta { text, .. } => {
                print!("{text}");
            }
            TurnStreamEvent::Completed { .. } => {
                println!();
            }
            TurnStreamEvent::Error { message, .. } => {
                eprintln!("error: {message}");
            }
            _ => {}
        }
    }

    let _final_text = send.await.map_err(|err| err.to_string())??;
    Ok(())
}
```

## 目录结构

- [`src/session.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/session.rs)
  - 高层会话 API
- [`src/events.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/events.rs)
  - UI 消费的事件流定义
- [`src/protocol.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/protocol.rs)
  - JSON-RPC 基础类型
- [`src/extract.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/extract.rs)
  - 从服务端 JSON 事件中提取业务信息
- [`src/transport/native.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/transport/native.rs)
  - native transport
- [`src/transport/wasm.rs`](/Users/fatpandac/Repo/vibeTunnel/crates/chat-core/src/transport/wasm.rs)
  - wasm transport
