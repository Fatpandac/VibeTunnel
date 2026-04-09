# VibeTunnel Chat CLI

This project focuses on a Rust Chat TUI that talks to a WebSocket chat gateway (`vts`),
and exposes a reusable chat capability layer in `crates/chat-core`.

## Available binaries
- `chat-cli` (`src/chat_cli.rs`)
- `vts` (`src/vts.rs`)

## Quick start

1. Build all:
```bash
cargo build
```

2. Start WebSocket gateway (vts):
```bash
cargo run --bin vts -- 127.0.0.1:9002
```

3. Start TUI client:
```bash
cargo run --bin chat-cli -- ws://127.0.0.1:9002
```

You can optionally pass:
- `--thread-id <id>` to restore a specific thread by id.
- `--provider <codex|claude>` to mark the target provider (vts will bootstrap that backend).
- `--trace` to write websocket trace logs to `chat-cli-trace.log`.
- `--trace-file <path>` to specify a custom trace file path.

Note:
- `--provider` is used by `chat-cli` to tell `vts` which backend to bootstrap.

## chat-core for web/WASM

- `crates/chat-core` holds protocol + transport + session orchestration.
- Native build uses default features.
- Browser/WASM build uses:
  - `chat-core` with `default-features = false`
  - `features = ["wasm"]`

Example:
```toml
[dependencies]
chat-core = { path = "crates/chat-core", default-features = false, features = ["wasm"] }
```

`ChatSession` and `ChatSessionInit` are the stable entry points for both native and wasm targets.

## Notes
- `chat_client.rs` is now a thin re-export adapter for `chat-core`, and `chat_cli.rs` only owns the TUI layer.

## Browser/WASM 示例

`examples/wasm-chat` 提供了一个最小网页示例，实现：
- 在浏览器中初始化 `WasmChatClient`
- 连接 `vts` WebSocket 网关
- 发送消息并显示返回文本
- 读取当前 `thread_id` 用于后续恢复

```bash
cd examples/wasm-chat
wasm-pack build --target web --out-dir pkg
python3 -m http.server 8080
```

打开 `http://127.0.0.1:8080/index.html`。
