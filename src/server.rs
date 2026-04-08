use serde_json::to_string;
use tokio::io::{self, AsyncBufReadExt, AsyncWriteExt, BufReader};

use codex_stdio_domain_demo::{
    err_response, ok_response, DomainStore, RpcError, RpcRequest,
};

#[tokio::main]
async fn main() {
    let store = DomainStore::new();
    let stdin = io::stdin();
    let stdout = io::stdout();
    let mut reader = BufReader::new(stdin).lines();
    let mut out = tokio::io::BufWriter::new(stdout);

    loop {
        let line = reader.next_line().await.ok().flatten();

        if line.is_none() {
            break;
        }
        let line = line.unwrap_or_default();
        if line.trim().is_empty() {
            continue;
        }

        let req: RpcRequest = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(err) => {
                let err_resp = RpcError {
                    code: -32700,
                    message: format!("Invalid JSON-RPC message: {err}"),
                };
                let response = format!(
                    "{{\"jsonrpc\":\"2.0\",\"id\":null,\"error\":{}}}\n",
                    serde_json::to_string(&err_resp).unwrap()
                );
                let _ = out.write_all(response.as_bytes()).await;
                let _ = out.flush().await;
                continue;
            }
        };

        let response = match store
            .clone()
            .execute(&req.method, req.params.clone())
            .await
        {
            Ok(result) => ok_response(req.id, result),
            Err(msg) => err_response(req.id, -32601, msg),
        };

        let text = to_string(&response).unwrap_or_else(|_| {
            r#"{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"response encode failed"}}"#.to_string()
        });
        let _ = out.write_all(text.as_bytes()).await;
        let _ = out.write_all(b"\n").await;
        let _ = out.flush().await;
    }
}
