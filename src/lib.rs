use serde::{Deserialize, Serialize};
use serde_json::Value;

pub mod server;

pub use chat_core::{
    ChatClient, ChatSession, ChatSessionInit, InterruptHandle, Provider, TurnStreamEvent,
    TurnStreamSender,
};

#[derive(Debug, Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum RpcId {
    Number(i64),
    String(String),
    Null,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RpcRequest {
    pub jsonrpc: String,
    pub id: RpcId,
    pub method: String,
    #[serde(default)]
    pub params: Value,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RpcResponse {
    #[serde(default)]
    pub jsonrpc: Option<String>,
    pub id: RpcId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<RpcError>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct RpcError {
    pub code: i32,
    pub message: String,
}

pub fn ok_response(id: RpcId, result: Value) -> RpcResponse {
    RpcResponse {
        jsonrpc: Some("2.0".into()),
        id,
        result: Some(result),
        error: None,
    }
}

pub fn err_response(id: RpcId, code: i32, message: impl Into<String>) -> RpcResponse {
    RpcResponse {
        jsonrpc: Some("2.0".into()),
        id,
        result: None,
        error: Some(RpcError {
            code,
            message: message.into(),
        }),
    }
}
