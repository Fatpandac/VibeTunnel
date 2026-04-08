# Rust Domain Server/Client (stdio + WebSocket)

你已经有一个可复用的 domain 逻辑（`DomainStore`）。现在新增 WebSocket 版本用于远程调用。

## 文件
- `src/lib.rs`：RPC 数据结构 + domain 业务实现
- `src/server.rs` / `src/client.rs`：stdio 本地直连版本
- `src/ws_server.rs`：WebSocket 服务端（`domain.*`）
- `src/ws_client.rs`：WebSocket 客户端（远程调用示例）
- `src/stdio_ws_bridge.rs`：将 stdio JSON-RPC 桥接到 WebSocket

## 运行步骤（WebSocket）

1. 构建
```bash
cargo build
```

2. 启动 WebSocket Server（服务端）
```bash
cargo run --bin ws-domain-server -- 127.0.0.1:9002
```

3. 启动 WebSocket Client（本地或任意主机只要能连上 ws://host:9002）
```bash
cargo run --bin ws-domain-client -- ws://127.0.0.1:9002
```

## 使用 Codex + 远端 WebSocket 的推荐方式（关键）

1. 启动远端 WebSocket Server（可在内网/云主机）：
```bash
cargo run --bin ws-domain-server -- 0.0.0.0:9002
```

2. 在本机 Codex 可调用的桥接进程（stdio）：
```bash
/Users/fatpandac/Repo/vibeTunnel/target/debug/stdio-ws-bridge ws://127.0.0.1:9002
```

3. 把 `stdio-ws-bridge` 作为 app-server 使用：
```bash
codex app-server --listen stdio:// -- /Users/fatpandac/Repo/vibeTunnel/target/debug/stdio-ws-bridge ws://127.0.0.1:9002
```

这样 Codex 的每次工具调用就会走 stdio 入站到 bridge，再转发到你的 ws-server，返回结果回到 Codex。

客户端支持交互式命令：
```bash
> help
> init
> set a 1
> get a
> list
> delete a
> clear
> ping
> exit
```

## 聊天式客户端（自然语言）

```bash
cargo run --bin ws-chat-client -- ws://127.0.0.1:9002
```

示例对话：
```text
你: 你好
你: 初始化
你: 设置 name 张三
你: 获取 name
你: 列表
你: 再见
```

## Codex 聊天网关（server + client）

### 服务端启动（把 codex app-server 暴露为 WebSocket）

```bash
cargo run --bin ws-codex-server -- 0.0.0.0:9002 -- codex app-server --listen stdio://
```

### 客户端聊天

```bash
cargo run --bin ws-codex-chat-client -- ws://127.0.0.1:9002
```

输入任意文本就会按以下流程发送：
- 自动发送 `initialize`
- 自动发送 `thread/start`
- 每条输入发送 `turn/start`
- 支持 `exit` 退出

如需改成自己私有的后端调用能力，可以把 `ws-codex-server` 的 `--` 后参数替换成你的可执行命令（命令需使用 `stdio` 读写 JSON-RPC）。

## 运行步骤（stdio）

```bash
# 本地 stdio server
cargo run --bin stdio-domain-server

# 本地 stdio client
cargo run --bin stdio-domain-client -- target/debug/stdio-domain-server
```

如果你仍需接入 `codex app-server --listen stdio://`，请继续使用 `stdio-domain-server` 版本，`app-server` 负责本地 stdio 包装，`ws` 版本用于你要的远端调用场景。

## 约定方法
- `init`
- `domain.set`
- `domain.get`
- `domain.delete`
- `domain.list`
- `domain.clear`
- `system.ping`
