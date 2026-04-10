# WASM Chat Example

This example shows how a browser page connects to the running `vts` WebSocket server
through `chat-core` exported as `WasmChatClient`.

## Build the server

```bash
cargo run --bin vts -- 127.0.0.1:9002
```

## Build wasm package

```bash
cd examples/wasm-chat
wasm-pack build --target web --out-dir pkg
```

## Run example page

Start a static file server in `examples/wasm-chat` (any simple http server is fine), then open `index.html`.

Example:

```bash
cd examples/wasm-chat
python3 -m http.server 8080
```

Open `http://127.0.0.1:8080/index.html`.

## Usage

- Fill websocket URL (`ws://127.0.0.1:9002`) and provider.
- Optionally set a previous `thread_id`.
- Click `连接`.
- Input text and click `发送`.

The example calls:

1. `WasmChatClient.connect(...)` -> creates/reuses thread
2. `WasmChatClient.ask_streaming(...)` -> sends turn and receives streamed turn events + final text
3. `WasmChatClient.thread_id()` -> persists if you want to resume later
