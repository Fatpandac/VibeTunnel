# VibeTunnel

VibeTunnel is a Rust chat gateway plus reusable chat client core:

- `vts`: a WebSocket chat gateway that bootstraps provider backends
- `chat-core`: reusable native/wasm chat session capability
- `chat_tui`: a ratatui-based terminal example client
- `examples/wasm-chat`: a browser example powered by wasm

## Project structure

```text
crates/
  chat-core/          reusable chat/session core for native + wasm
examples/
  tui/
    chat_tui.rs       ratatui example client
  wasm-chat/          browser example + wasm package output
src/
  bin/
    vts.rs            websocket gateway entrypoint
  server/
    ws.rs             shared websocket server harness
    provider/
      codex.rs        codex backend adapter
      claude.rs       claude backend adapter
```

## Quick start

### 1. Start the gateway

```bash
cargo run --bin vts -- daemon 127.0.0.1:9002
```

If `vts` is already running in the background, `daemon` will return that it is already started.

Stop it with:

```bash
cargo run --bin vts -- kill
```

### 2. Run the TUI example

```bash
cargo run --example chat_tui -- ws://127.0.0.1:9002
```

Optional flags:

- `--thread-id <id>`: resume a specific thread
- `--provider <codex|claude>`: choose which provider backend the client asks `vts` to bootstrap
- `--trace`: write websocket trace logs to `chat-tui-trace.log`
- `--trace-file <path>`: override the trace log file path

## Browser / WASM example

`examples/wasm-chat` provides a minimal browser chat client.

Build and run it like this:

```bash
cargo run --bin vts -- daemon 127.0.0.1:9002
cd examples/wasm-chat
wasm-pack build --target web --out-dir pkg
python3 -m http.server 8080
```

Then open:

- `http://127.0.0.1:8080/index.html`

## chat-core

`crates/chat-core` is the shared capability layer used by both the TUI and the wasm example.

- Native usage: default features
- Wasm usage: disable default features and enable `wasm`

Example:

```toml
[dependencies]
chat-core = { path = "crates/chat-core", default-features = false, features = ["wasm"] }
```

Main entry points:

- `ChatSession`
- `ChatSessionInit`
- `Provider`
- `TurnStreamEvent`
