//! chat-core: provider-agnostic chat capability core.
//! - Native binary: enable default features (`chat-core = { ... }`) for tokio-based transport.
//! - WebAssembly: enable `features = ["wasm"]` for browser-friendly transport.

mod protocol;
mod session;

#[cfg(not(target_arch = "wasm32"))]
mod native;

#[cfg(not(target_arch = "wasm32"))]
pub use native::{ChatClient, InterruptHandle, TurnStreamEvent};

#[cfg(target_arch = "wasm32")]
mod wasm_client;

#[cfg(target_arch = "wasm32")]
pub use wasm_client::{ChatClient, InterruptHandle, TurnStreamEvent};

pub use protocol::{RpcError, RpcId, RpcRequest, RpcResponse};
pub use session::{ChatSession, ChatSessionInit, Provider, TurnStreamSender};
