# VibeTunnel Chat CLI

This project currently focuses on a Rust ChatTUI for Codex over WebSocket.

## Available binaries
- `ws-codex-server` (`src/ws_codex_server.rs`)
- `chat-cli` (`src/chat_cli.rs`)

## Quick start

1. Build all:
```bash
cargo build
```

2. Start Codex WebSocket gateway:
```bash
cargo run --bin ws-codex-server -- 0.0.0.0:9002 -- codex app-server --listen stdio://
```

3. Start TUI client:
```bash
cargo run --bin chat-cli -- ws://127.0.0.1:9002
```

You can optionally pass:
- `--thread-id <id>` to restore a specific thread by id.
- `--provider <codex|claude>` to mark the target provider.
- `claude` is currently not implemented yet and will show a clear unsupported message.
- `--trace` to write websocket trace logs to `chat-cli-trace.log`.
- `--trace-file <path>` to specify a custom trace file path.

Note:
- If `--provider` is set and no websocket URL is provided, `chat-cli` will auto-start local `ws-codex-server` on `ws://127.0.0.1:9002` with the selected provider.
- If an explicit websocket URL is provided, `--provider` is only used for UI labels.

The TUI flow is:
- `initialize`
- `thread/resume` (if `--thread-id` passed) or `thread/start`
- `turn/start` + streamed event handling

## Notes
- This repository removed old standalone stdio/ws domain demo bins and keeps only the chat path needed for `chat-cli`.
