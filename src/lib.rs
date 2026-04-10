use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::Mutex;

pub mod chat_client;

pub use chat_client::{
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

pub struct DomainStore {
    values: Mutex<HashMap<String, String>>,
}

impl DomainStore {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            values: Mutex::new(HashMap::new()),
        })
    }

    pub async fn execute(self: Arc<Self>, method: &str, params: Value) -> Result<Value, String> {
        match method {
            "init" => Ok(json!({
                "name": "rust-stdio-domain",
                "version": "0.1.0",
                "capabilities": ["domain.set", "domain.get", "domain.delete", "domain.list", "domain.clear"]
            })),
            "domain.set" => {
                let request: SetRequest = serde_json::from_value(params).map_err(|_| {
                    "参数格式错误: domain.set 需要 {\"key\": \"...\", \"value\": \"...\"}".to_string()
                })?;
                let mut guard = self.values.lock().await;
                guard.insert(request.key, request.value);
                Ok(json!({ "ok": true }))
            }
            "domain.get" => {
                let request: KeyRequest = serde_json::from_value(params).map_err(|_| {
                    "参数格式错误: domain.get 需要 {\"key\": \"...\"}".to_string()
                })?;
                let guard = self.values.lock().await;
                let value = guard.get(&request.key).cloned();
                Ok(json!({ "key": request.key, "value": value }))
            }
            "domain.delete" => {
                let request: KeyRequest = serde_json::from_value(params).map_err(|_| {
                    "参数格式错误: domain.delete 需要 {\"key\": \"...\"}".to_string()
                })?;
                let mut guard = self.values.lock().await;
                let removed = guard.remove(&request.key);
                Ok(json!({ "deleted": removed }))
            }
            "domain.list" => {
                let guard = self.values.lock().await;
                let entries: Vec<_> = guard.iter().map(|(k, v)| json!({ "key": k, "value": v })).collect();
                Ok(json!({ "items": entries }))
            }
            "domain.clear" => {
                let mut guard = self.values.lock().await;
                guard.clear();
                Ok(json!({ "ok": true }))
            }
            "system.ping" => Ok(json!({ "pong": true })),
            _ => Err(format!("Method not found: {method}")),
        }
    }
}

#[derive(Debug, Deserialize)]
struct SetRequest {
    key: String,
    value: String,
}

#[derive(Debug, Deserialize)]
struct KeyRequest {
    key: String,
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
