//! MCP Protocol Smoke Test
//!
//! Ensures the MCP server is functional at the MCP 2026-07-28 protocol level by:
//! - Testing stateless `server/discover` and per-request `_meta` lifecycle
//! - Verifying Danube server identity, instructions, and capabilities
//! - Verifying tools (including annotations), prompts, and resources are advertised and readable
//! - Running an end-to-end tool invocation and error-handling check
//! - Keeping older clients working: the `initialize` handshake of `2025-06-18` and
//!   `2025-11-25`, which most MCP hosts still use
//!
//! This is NOT exhaustive testing - just enough to catch protocol-level breakage.

use serde_json::{json, Value};
use std::io::{BufRead, BufReader, Write};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const PROTOCOL_VERSION: &str = "2026-07-28";

/// Helper struct to manage MCP server process and communicate via stdio
struct McpClient {
    process: Child,
    request_id: u64,
}

impl McpClient {
    /// Spawn MCP server as subprocess with stdio transport
    fn spawn() -> Self {
        let endpoint = std::env::var("DANUBE_ENDPOINT")
            .unwrap_or_else(|_| "http://127.0.0.1:6650".to_string());

        let workspace_root = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .parent()
            .unwrap_or_else(|| std::path::Path::new(env!("CARGO_MANIFEST_DIR")));
        let mut cmd = [
            std::env::var("DANUBE_BIN")
                .ok()
                .map(std::path::PathBuf::from),
            Some(workspace_root.join("./target/release/danube")),
            Some(workspace_root.join("./target/debug/danube")),
        ]
        .into_iter()
        .flatten()
        .find(|p| p.exists())
        .map(|bin| {
            let mut c = Command::new(bin);
            c.arg("mcp");
            c
        })
        .unwrap_or_else(|| {
            let mut c = Command::new("cargo");
            c.current_dir(workspace_root);
            c.args(["run", "-p", "danube-broker", "--bin", "danube", "--", "mcp"]);
            c
        });

        let process = cmd
            .env("DANUBE_ENDPOINT", &endpoint)
            .env("DANUBE_BROKER_ENDPOINT", &endpoint)
            .env("RUST_LOG", "error") // Reduce noise in test output
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("Failed to spawn MCP server");

        // Give server a moment to start
        std::thread::sleep(Duration::from_millis(500));

        Self {
            process,
            request_id: 0,
        }
    }

    fn request_meta() -> Value {
        json!({
            "io.modelcontextprotocol/protocolVersion": PROTOCOL_VERSION,
            "io.modelcontextprotocol/clientInfo": {
                "name": "mcp-smoke-test",
                "version": "1.0.0"
            },
            "io.modelcontextprotocol/clientCapabilities": {}
        })
    }

    /// Send a 2026-07-28 JSON-RPC request with inline `_meta` and read the response
    fn request(&mut self, method: &str, mut params: Value) -> Value {
        if let Some(obj) = params.as_object_mut() {
            obj.insert("_meta".to_string(), Self::request_meta());
        } else {
            params = json!({ "_meta": Self::request_meta() });
        }

        self.send_request(method, params)
    }

    /// Send a request without per-request `_meta`, as a client that negotiated an
    /// older version with `initialize` does.
    fn legacy_request(&mut self, method: &str, params: Value) -> Value {
        self.send_request(method, params)
    }

    /// Send a notification (no response is expected).
    fn notify(&mut self, method: &str) {
        self.write_line(&json!({ "jsonrpc": "2.0", "method": method }));
    }

    fn write_line(&mut self, message: &Value) {
        let stdin = self.process.stdin.as_mut().expect("stdin not captured");
        writeln!(stdin, "{}", serde_json::to_string(message).unwrap())
            .expect("Failed to write to stdin");
        stdin.flush().expect("Failed to flush stdin");
    }

    fn send_request(&mut self, method: &str, params: Value) -> Value {
        self.request_id += 1;
        let request = json!({
            "jsonrpc": "2.0",
            "id": self.request_id,
            "method": method,
            "params": params
        });
        self.write_line(&request);

        // Read response from stdout - read until we get valid JSON
        let stdout = self.process.stdout.as_mut().expect("stdout not captured");
        let mut reader = BufReader::new(stdout);

        // Try to read lines until we get a valid JSON-RPC response
        // (skip any log lines or non-JSON output)
        for _ in 0..10 {
            let mut response_line = String::new();
            match reader.read_line(&mut response_line) {
                Ok(0) => panic!("EOF: MCP server closed stdout"),
                Ok(_) => {
                    let trimmed = response_line.trim();
                    if trimmed.is_empty() {
                        continue;
                    }
                    // Try to parse as JSON-RPC response
                    if let Ok(json) = serde_json::from_str::<Value>(trimmed) {
                        if json.get("jsonrpc").is_some()
                            || json.get("result").is_some()
                            || json.get("error").is_some()
                        {
                            return json;
                        }
                    }
                    // Not a valid JSON-RPC response, might be a log line
                    eprintln!("Skipping non-JSON line: {}", trimmed);
                }
                Err(e) => panic!("Failed to read response: {}", e),
            }
        }

        panic!("Failed to read valid JSON-RPC response after 10 attempts")
    }

    /// Discover server capabilities and supported protocol versions (stateless 2026-07-28)
    fn discover(&mut self) -> Value {
        self.request("server/discover", json!({}))
    }

    /// List available tools
    fn list_tools(&mut self) -> Value {
        self.request("tools/list", json!({}))
    }

    /// List available prompts
    fn list_prompts(&mut self) -> Value {
        self.request("prompts/list", json!({}))
    }

    /// Get a prompt by name
    fn get_prompt(&mut self, name: &str) -> Value {
        self.request("prompts/get", json!({ "name": name }))
    }

    /// List available resources
    fn list_resources(&mut self) -> Value {
        self.request("resources/list", json!({}))
    }

    /// Read a resource by URI
    fn read_resource(&mut self, uri: &str) -> Value {
        self.request("resources/read", json!({ "uri": uri }))
    }

    /// Call a tool
    fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        self.request(
            "tools/call",
            json!({
                "name": name,
                "arguments": arguments
            }),
        )
    }
}

impl Drop for McpClient {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Older clients still connect: `initialize` with a pre-`2026-07-28` version, the
/// `initialized` notification, then ordinary requests without per-request `_meta`.
#[test]
fn mcp_legacy_initialize_handshake_still_works() {
    for version in ["2025-06-18", "2025-11-25"] {
        let mut client = McpClient::spawn();

        let response = client.legacy_request(
            "initialize",
            json!({
                "protocolVersion": version,
                "capabilities": {},
                "clientInfo": { "name": "mcp-smoke-legacy", "version": "1.0.0" }
            }),
        );
        let result = response
            .get("result")
            .unwrap_or_else(|| panic!("{version}: initialize failed: {response}"));
        assert_eq!(
            result["protocolVersion"], version,
            "{version}: negotiated version"
        );
        assert_eq!(result["serverInfo"]["name"], "danube");
        assert!(result["capabilities"]["tools"].is_object());
        client.notify("notifications/initialized");

        let tools = client.legacy_request("tools/list", json!({}));
        let tools = tools["result"]["tools"]
            .as_array()
            .unwrap_or_else(|| panic!("{version}: tools/list failed: {tools}"));
        assert_eq!(tools.len(), 71, "{version}: tool count");
        assert!(
            tools.iter().all(|t| t["annotations"].is_object()),
            "{version}: every tool carries annotations"
        );

        let call = client.legacy_request(
            "tools/call",
            json!({ "name": "list_brokers", "arguments": {} }),
        );
        assert_eq!(
            call["result"]["isError"], false,
            "{version}: list_brokers failed: {call}"
        );
        assert!(call["result"]["content"][0]["text"]
            .as_str()
            .is_some_and(|t| t.contains("broker")));
    }
    println!("✅ Older clients (initialize handshake) still work");
}

#[test]
fn mcp_server_discovery_and_capabilities() {
    let mut client = McpClient::spawn();

    let response = client.discover();
    let result = response
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in server/discover response: {response}"));

    assert_eq!(result["resultType"], "complete");

    let supported = result["supportedVersions"]
        .as_array()
        .expect("supportedVersions should be an array");
    assert!(
        supported.iter().any(|v| v == PROTOCOL_VERSION),
        "Expected {PROTOCOL_VERSION} in supportedVersions: {supported:?}"
    );

    let server_info = &result["_meta"]["io.modelcontextprotocol/serverInfo"];
    assert_eq!(server_info["name"], "danube");
    assert_eq!(server_info["version"], env!("CARGO_PKG_VERSION"));
    assert!(
        result["instructions"]
            .as_str()
            .is_some_and(|s| !s.is_empty()),
        "Missing server instructions"
    );

    let capabilities = result
        .get("capabilities")
        .expect("Missing capabilities in server/discover response");
    assert!(
        capabilities.get("tools").is_some(),
        "Tools capability not advertised"
    );
    assert!(
        capabilities.get("prompts").is_some(),
        "Prompts capability not advertised"
    );
    assert!(
        capabilities.get("resources").is_some(),
        "Resources capability not advertised"
    );

    println!("✅ Server discovered successfully via 2026-07-28 with all capabilities");
}

#[test]
fn mcp_tools_discovery() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.list_tools();
    let result = response
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in tools/list response: {response}"));
    let tools = result["tools"]
        .as_array()
        .expect("tools should be an array");

    assert_eq!(
        tools.len(),
        71,
        "Expected 71 tools, found {}. Full list: {:?}",
        tools.len(),
        tools.iter().map(|t| t["name"].as_str()).collect::<Vec<_>>()
    );

    for tool in tools {
        assert!(tool.get("name").is_some(), "Tool missing name: {:?}", tool);
        assert!(
            tool.get("description").is_some(),
            "Tool missing description: {:?}",
            tool
        );
        assert!(
            tool.get("inputSchema").is_some(),
            "Tool missing inputSchema: {:?}",
            tool
        );
        assert!(
            tool.get("annotations").is_some(),
            "Tool missing annotations: {:?}",
            tool
        );
    }

    let find_tool = |name: &str| {
        tools
            .iter()
            .find(|t| t["name"].as_str() == Some(name))
            .unwrap_or_else(|| panic!("Tool '{name}' not found"))
    };

    assert_eq!(
        find_tool("list_brokers")["annotations"]["readOnlyHint"],
        true
    );
    assert_eq!(
        find_tool("list_brokers")["annotations"]["destructiveHint"],
        false
    );
    assert_eq!(
        find_tool("delete_topic")["annotations"]["readOnlyHint"],
        false
    );
    assert_eq!(
        find_tool("delete_topic")["annotations"]["destructiveHint"],
        true
    );

    println!("✅ Discovered {} tools with annotations", tools.len());
}

#[test]
fn mcp_prompts_discovery_and_read() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.list_prompts();
    let result = response
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in prompts/list response: {response}"));
    let prompts = result["prompts"]
        .as_array()
        .expect("prompts should be an array");

    assert!(
        !prompts.is_empty(),
        "Expected at least one prompt to be available"
    );

    for prompt in prompts {
        assert!(
            prompt.get("name").is_some(),
            "Prompt missing name: {:?}",
            prompt
        );
        assert!(
            prompt.get("description").is_some(),
            "Prompt missing description: {:?}",
            prompt
        );
    }

    let prompt_resp = client.get_prompt("cluster_health_check");
    let prompt_result = prompt_resp
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in prompts/get response: {prompt_resp}"));
    assert_eq!(prompt_result["resultType"], "complete");
    assert!(
        prompt_result["messages"]
            .as_array()
            .is_some_and(|m| !m.is_empty()),
        "Expected messages in prompt result"
    );

    println!("✅ Discovered and fetched {} prompts", prompts.len());
}

#[test]
fn mcp_resources_discovery_and_read() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.list_resources();
    let result = response
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in resources/list response: {response}"));
    let resources = result["resources"]
        .as_array()
        .expect("resources should be an array");

    assert!(
        !resources.is_empty(),
        "Expected at least one resource to be available"
    );

    for resource in resources {
        assert!(
            resource.get("uri").is_some(),
            "Resource missing uri: {:?}",
            resource
        );
        assert!(
            resource.get("name").is_some(),
            "Resource missing name: {:?}",
            resource
        );
    }

    let read_resp = client.read_resource("danube://metrics");
    let read_result = read_resp
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in resources/read response: {read_resp}"));
    assert_eq!(read_result["resultType"], "complete");
    assert!(
        read_result["contents"]
            .as_array()
            .is_some_and(|c| !c.is_empty()),
        "Expected contents in resource result"
    );

    println!("✅ Discovered and read {} resources", resources.len());
}

#[test]
fn mcp_tool_invocation_end_to_end() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.call_tool("list_brokers", json!({}));

    let result = response
        .get("result")
        .unwrap_or_else(|| panic!("Missing result in tools/call response: {response}"));
    assert_eq!(result["resultType"], "complete");

    let content = result["content"]
        .as_array()
        .expect("content should be an array");
    assert!(!content.is_empty(), "Tool returned empty content");

    let first_content = &content[0];
    assert_eq!(first_content["type"], "text", "Expected text content type");
    assert!(
        first_content.get("text").is_some(),
        "Missing text field in content"
    );

    let text = first_content["text"].as_str().unwrap();
    println!(
        "✅ Tool invocation successful. Sample output:\n{}",
        &text.chars().take(200).collect::<String>()
    );
}

#[test]
fn mcp_tool_descriptions_from_doc_comments() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.list_tools();
    let tools = response["result"]["tools"]
        .as_array()
        .expect("tools should be an array");

    let find_tool = |name: &str| {
        tools
            .iter()
            .find(|t| t["name"].as_str() == Some(name))
            .unwrap_or_else(|| panic!("Tool '{}' not found", name))
    };

    // Test 1: Verify list_brokers has comprehensive description
    let list_brokers = find_tool("list_brokers");
    let desc = list_brokers["description"].as_str().unwrap();
    assert!(
        desc.contains("Returns broker IDs, status"),
        "list_brokers description missing expected content. Got: {}",
        desc
    );
    assert!(
        desc.contains("Use this first to discover"),
        "list_brokers description missing usage guidance. Got: {}",
        desc
    );

    // Test 2: Verify get_broker_logs mentions config requirement
    let get_logs = find_tool("get_broker_logs");
    let desc = get_logs["description"].as_str().unwrap();
    assert!(
        desc.contains("Config Required") || desc.contains("mcp-config.yml"),
        "get_broker_logs should mention config requirement. Got: {}",
        desc
    );

    // Test 3: Verify get_cluster_metrics mentions Prometheus
    let cluster_metrics = find_tool("get_cluster_metrics");
    let desc = cluster_metrics["description"].as_str().unwrap();
    assert!(
        desc.contains("Prometheus"),
        "get_cluster_metrics should mention Prometheus requirement. Got: {}",
        desc
    );

    // Test 4: Verify inputSchema is present and valid
    let create_topic = find_tool("create_topic");
    let schema = &create_topic["inputSchema"];
    assert!(
        schema.get("type").is_some(),
        "inputSchema should have a type field"
    );
    assert!(
        schema.get("properties").is_some(),
        "inputSchema should have properties for parameters"
    );

    // Verify parameter descriptions are included (from JsonSchema derive)
    let properties = schema["properties"].as_object().unwrap();
    if let Some(name_field) = properties.get("name") {
        assert!(
            name_field.get("description").is_some(),
            "Parameter 'name' should have description from doc comment"
        );
    }
}

#[test]
fn mcp_error_handling() {
    let mut client = McpClient::spawn();
    client.discover();

    let response = client.call_tool("nonexistent_tool", json!({}));

    assert!(
        response.get("error").is_some(),
        "Expected error for non-existent tool, got: {:?}",
        response
    );

    println!("✅ Error handling works correctly");
}
