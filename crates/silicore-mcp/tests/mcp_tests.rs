use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use serde_json::Value;
use silicore_mcp::{
    BusDefaults, CircuitBreakerConfig, McpBusConfig, McpConfigError, McpServerConfig, McpTransport,
    PeripheralLimits, PeripheralState, TOKEN_BUCKET_LUA, ToolPolicy, is_tool_permitted,
    validate_bus_config,
};

fn load_schema(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas")
        .join(name);
    let raw = fs::read_to_string(&path).expect("schema file should exist");
    serde_json::from_str(&raw).expect("schema should be valid JSON")
}

fn sample_bus_config() -> McpBusConfig {
    let mut env_secret_refs = BTreeMap::new();
    env_secret_refs.insert("API_TOKEN".to_owned(), "vault:silicore/fs/token".to_owned());

    let mut tool_policies = BTreeMap::new();
    tool_policies.insert(
        "delete_file".to_owned(),
        ToolPolicy {
            requires_explicit_grant: true,
            timeout_ms: Some(3000),
        },
    );

    McpBusConfig {
        bus_defaults: BusDefaults::default(),
        servers: vec![
            McpServerConfig {
                server_id: "filesystem".to_owned(),
                transport: McpTransport::Stdio {
                    command: "/usr/local/bin/mcp-server-filesystem".to_owned(),
                    args: vec![
                        "--root".to_owned(),
                        "/var/lib/silicore/workspaces".to_owned(),
                    ],
                    env_allowlist: vec!["PATH".to_owned(), "HOME".to_owned()],
                    env_secret_refs,
                    working_dir: Some("/var/lib/silicore/workspaces".to_owned()),
                    shutdown_grace_ms: 3000,
                },
                limits: PeripheralLimits {
                    max_concurrent_calls: 16,
                    requests_per_second: 50.0,
                    burst: 20.0,
                    default_timeout_ms: 5000,
                    max_response_bytes: 16_384,
                },
                circuit_breaker: CircuitBreakerConfig {
                    failure_threshold: 5,
                    window_ms: 30_000,
                    cooldown_ms: 15_000,
                },
                tool_policies,
            },
            McpServerConfig {
                server_id: "osv_api".to_owned(),
                transport: McpTransport::Sse {
                    endpoint_url: "https://mcp-osv.internal/sse".to_owned(),
                    headers_secret_ref: Some("env:SILICORE_OSV_MCP_HEADERS".to_owned()),
                    connect_timeout_ms: 3000,
                    heartbeat_timeout_ms: 30_000,
                },
                limits: PeripheralLimits {
                    max_concurrent_calls: 8,
                    requests_per_second: 10.0,
                    burst: 5.0,
                    default_timeout_ms: 12_000,
                    max_response_bytes: 32_768,
                },
                circuit_breaker: CircuitBreakerConfig {
                    failure_threshold: 3,
                    window_ms: 60_000,
                    cooldown_ms: 30_000,
                },
                tool_policies: BTreeMap::new(),
            },
        ],
    }
}

#[test]
fn mcp_bus_config_conforms_to_json_schema() {
    let schema = load_schema("mcp-bus-config.schema.json");
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema)
        .expect("mcp-bus-config schema should compile");

    let cfg = sample_bus_config();
    validate_bus_config(&cfg).expect("sample bus config should be valid");

    let instance = serde_json::to_value(&cfg).expect("serialize McpBusConfig");
    let errors: Vec<String> = validator
        .iter_errors(&instance)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "schema errors: {errors:#?}");
}

#[test]
fn permission_checks_enforce_default_deny_and_explicit_grant() {
    let allowlist = vec!["filesystem:*".to_owned(), "osv_api:query_batch".to_owned()];

    assert!(is_tool_permitted(
        &allowlist,
        "osv_api",
        "query_batch",
        false
    ));
    assert!(is_tool_permitted(
        &allowlist,
        "osv_api",
        "query_batch",
        true
    ));
    assert!(!is_tool_permitted(&allowlist, "osv_api", "other", false));
    assert!(is_tool_permitted(
        &allowlist,
        "filesystem",
        "read_file",
        false
    ));
    assert!(!is_tool_permitted(
        &allowlist,
        "filesystem",
        "delete_file",
        true
    ));
    assert!(is_tool_permitted(
        &["filesystem:delete_file".to_owned()],
        "filesystem",
        "delete_file",
        true
    ));
    assert!(!is_tool_permitted(&[], "filesystem", "read_file", false));
}

#[test]
fn rejects_duplicate_server_id() {
    let mut cfg = sample_bus_config();
    cfg.servers[1].server_id = "filesystem".to_owned();

    assert_eq!(
        validate_bus_config(&cfg),
        Err(McpConfigError::DuplicateServerId("filesystem".to_owned()))
    );
}

#[test]
fn rejects_raw_secrets_in_refs() {
    let mut cfg = sample_bus_config();
    if let McpTransport::Sse {
        headers_secret_ref, ..
    } = &mut cfg.servers[1].transport
    {
        *headers_secret_ref = Some("sk-live-raw-secret".to_owned());
    }
    assert!(matches!(
        validate_bus_config(&cfg),
        Err(McpConfigError::InvalidSecretRef {
            field: "transport.headers_secret_ref",
            ..
        })
    ));

    let mut cfg2 = sample_bus_config();
    if let McpTransport::Stdio {
        env_secret_refs, ..
    } = &mut cfg2.servers[0].transport
    {
        env_secret_refs.insert("API_TOKEN".to_owned(), "raw_token_value".to_owned());
    }
    assert!(matches!(
        validate_bus_config(&cfg2),
        Err(McpConfigError::InvalidSecretRef {
            field: "transport.env_secret_refs",
            ..
        })
    ));
}

#[test]
fn token_bucket_lua_and_peripheral_state_enum() {
    assert!(
        TOKEN_BUCKET_LUA.contains(
            "local data = redis.call(\"HMGET\", KEYS[1], \"tokens\", \"last_refill_ms\")"
        )
    );
    assert!(TOKEN_BUCKET_LUA.contains("return { 0, wait_ms } -- THROTTLED: retry after wait_ms"));
    assert!(TOKEN_BUCKET_LUA.contains("return { 1, 0 } -- PERMITTED"));

    assert_eq!(
        serde_json::to_value(PeripheralState::CircuitOpen).unwrap(),
        serde_json::json!("CIRCUIT_OPEN")
    );
}
