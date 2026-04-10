//! chat-core: provider-agnostic chat capability core.
//! - Native binary: enable default features (`chat-core = { ... }`) for tokio-based transport.
//! - WebAssembly: enable `features = ["wasm"]` for browser-friendly transport.

mod events;
mod extract;
mod protocol;
mod session;
mod transport;

pub use events::TurnStreamEvent;

#[cfg(not(target_arch = "wasm32"))]
pub use transport::native::{ChatClient, InterruptHandle};

#[cfg(target_arch = "wasm32")]
pub use transport::wasm::{ChatClient, InterruptHandle};

pub use protocol::{RpcError, RpcId, RpcRequest, RpcResponse};
pub use session::{ChatSession, ChatSessionInit, Provider, TurnStreamSender};
