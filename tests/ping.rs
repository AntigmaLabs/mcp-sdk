//! A `ping` request is answered with an empty result.
//!
//! MCP 2024-11-05, Ping: "The receiver MUST respond promptly with an empty response".

use std::collections::VecDeque;
use std::sync::{Arc, Mutex};

use mcp_sdk::server::Server;
use mcp_sdk::transport::{Message, Transport};

/// A transport that reads scripted lines and records what the server sends.
/// It parses and serializes messages the way `ServerStdioTransport` does.
#[derive(Clone)]
struct Scripted {
    input: Arc<Mutex<VecDeque<String>>>,
    output: Arc<Mutex<Vec<String>>>,
}

impl Transport for Scripted {
    fn send(&self, message: &Message) -> anyhow::Result<()> {
        self.output
            .lock()
            .unwrap()
            .push(serde_json::to_string(message)?);
        Ok(())
    }

    fn receive(&self) -> anyhow::Result<Message> {
        // An empty line stands for end of input and ends `listen`.
        let line = self.input.lock().unwrap().pop_front().unwrap_or_default();
        Ok(serde_json::from_str(&line)?)
    }

    fn open(&self) -> anyhow::Result<()> {
        Ok(())
    }

    fn close(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

#[tokio::test]
async fn ping_is_answered_with_empty_result() {
    let input: VecDeque<String> = [
        r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"c","version":"0"}}}"#,
        r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#,
        r#"{"jsonrpc":"2.0","id":2,"method":"ping"}"#,
    ]
    .into_iter()
    .map(String::from)
    .collect();
    let transport = Scripted {
        input: Arc::new(Mutex::new(input)),
        output: Arc::new(Mutex::new(vec![])),
    };
    let server = Server::builder(transport.clone()).build();
    let _ = server.listen().await;

    let sent = transport.output.lock().unwrap().clone();
    assert_eq!(sent.len(), 2, "one response per request: {sent:?}");
    let response: serde_json::Value = serde_json::from_str(&sent[1]).unwrap();
    assert_eq!(response["id"], 2);
    assert_eq!(
        response.get("result"),
        Some(&serde_json::json!({})),
        "ping response: {response}"
    );
    assert!(response.get("error").is_none(), "ping response: {response}");
}
