use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use serde_json::{Map, Value, json};
use silicore_dag::CapabilityClass;
use silicore_kernel::build_validation_router;
use silicore_kernel::scheduler::{
    CoreCandidate, compute_backoff_ms, runq_score, select_core_for_job, should_escalate_capability,
};
use silicore_kernel::telemetry::{EventCategory, EventType, KernelTelemetryEvent, Severity};
use silicore_kernel::worker::{
    CorePricing, CoreRegistration, CoreRegistrationError, ExecutionErrorCode, McpToolCall,
    SupportedFeatures, TokenUsage, WorkerExecutionResult, WorkerOutcome,
};
use tower::ServiceExt;
use uuid::Uuid;

fn load_schema(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas")
        .join(name);
    let raw = fs::read_to_string(&path).expect("schema file should exist");
    serde_json::from_str(&raw).expect("schema should be valid JSON")
}

fn compile_schema(name: &str) -> jsonschema::Validator {
    let schema = load_schema(name);
    jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema)
        .expect("schema should compile")
}

fn sample_registration() -> CoreRegistration {
    CoreRegistration {
        worker_id: Uuid::parse_str("019b4b20-1a4f-7000-8000-000000000042").unwrap(),
        capability: CapabilityClass::Reasoning,
        provider: "anthropic".to_owned(),
        model_id: "claude-sonnet-4-6".to_owned(),
        max_concurrent_threads: 8,
        max_l1_tokens: 32_768,
        reserved_output_tokens: 4096,
        pricing: CorePricing {
            input_usd_per_1m: 3.0,
            cached_input_usd_per_1m: 0.3,
            output_usd_per_1m: 15.0,
        },
        supported_features: SupportedFeatures {
            strict_json_schema: true,
            tool_calling: true,
            prompt_caching: true,
        },
    }
}

#[test]
fn worker_execution_result_variants_conform_to_json_schema() {
    let validator = compile_schema("worker-result.schema.json");
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let worker_id = Uuid::parse_str("019b4b20-1a4f-7000-8000-000000000042").unwrap();
    let usage = TokenUsage {
        prompt_tokens: 1200,
        cached_tokens: 400,
        completion_tokens: 300,
        latency_ms: 820,
    };

    let mut artifacts = BTreeMap::new();
    artifacts.insert("deps.manifest_summary".to_owned(), json!({"count": 12}));

    let mut assistant_message = Map::new();
    assistant_message.insert("role".to_owned(), json!("assistant"));

    let mut call_args = Map::new();
    call_args.insert("path".to_owned(), json!("Cargo.toml"));

    let results = vec![
        WorkerExecutionResult {
            job_id,
            task_id: "fetch_manifests".to_owned(),
            worker_id,
            attempt: 1,
            usage: usage.clone(),
            outcome: WorkerOutcome::FinalOutput { artifacts },
        },
        WorkerExecutionResult {
            job_id,
            task_id: "fetch_manifests".to_owned(),
            worker_id,
            attempt: 1,
            usage: usage.clone(),
            outcome: WorkerOutcome::McpToolCall {
                assistant_message,
                tool_calls: vec![McpToolCall {
                    call_id: "call_01A".to_owned(),
                    server: "filesystem".to_owned(),
                    tool: "read_file".to_owned(),
                    arguments: call_args,
                }],
            },
        },
        WorkerExecutionResult {
            job_id,
            task_id: "fetch_manifests".to_owned(),
            worker_id,
            attempt: 2,
            usage,
            outcome: WorkerOutcome::ExecutionError {
                error_code: ExecutionErrorCode::RateLimited,
                message: "upstream 429".to_owned(),
                retryable: true,
            },
        },
    ];

    for result in &results {
        let instance = serde_json::to_value(result).expect("serialize WorkerExecutionResult");
        let errors: Vec<String> = validator
            .iter_errors(&instance)
            .map(|e| e.to_string())
            .collect();
        assert!(errors.is_empty(), "schema errors: {errors:#?}");
    }
}

#[test]
fn telemetry_events_conform_to_json_schema() {
    let validator = compile_schema("telemetry-event.schema.json");

    let populated = KernelTelemetryEvent {
        event_id: Uuid::parse_str("019b4d80-2a1c-7000-8000-000000000109").unwrap(),
        seq_id: 4821,
        timestamp_ms: 1_798_029_142_310,
        trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_owned(),
        span_id: "00f067aa0ba902b7".to_owned(),
        parent_span_id: Some("b7ad6b7169203331".to_owned()),
        job_id: Some(Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap()),
        task_id: Some("query_advisories".to_owned()),
        worker_id: Some(Uuid::parse_str("019b4b20-1a4f-7000-8000-000000000042").unwrap()),
        category: EventCategory::Scheduler,
        event_type: EventType::TaskStateChanged,
        severity: Severity::Info,
        payload: json!({
            "from_state": "RUNNING",
            "to_state": "SUSPENDED_IO",
            "capability": "fast_extract",
            "attempt": 1,
            "reason": "mcp_tool_call_fanout",
            "pending_call_count": 2
        }),
    };

    let nullable = KernelTelemetryEvent {
        event_id: Uuid::parse_str("019b4d80-2a1c-7000-8000-000000000110").unwrap(),
        seq_id: 4822,
        timestamp_ms: 1_798_029_142_500,
        trace_id: "4bf92f3577b34da6a3ce929d0e0e4736".to_owned(),
        span_id: "11f067aa0ba902b8".to_owned(),
        parent_span_id: None,
        job_id: None,
        task_id: None,
        worker_id: None,
        category: EventCategory::Security,
        event_type: EventType::McpPermissionDenied,
        severity: Severity::Warn,
        payload: json!({
            "server_id": "filesystem",
            "tool": "delete_file",
            "violation_code": "ERR_MCP_PERMISSION_DENIED"
        }),
    };

    for event in [&populated, &nullable] {
        let instance = serde_json::to_value(event).expect("serialize KernelTelemetryEvent");
        let errors: Vec<String> = validator
            .iter_errors(&instance)
            .map(|e| e.to_string())
            .collect();
        assert!(errors.is_empty(), "schema errors: {errors:#?}");
    }
}

#[test]
fn token_usage_cost_usd_accounts_for_cached_tokens() {
    let pricing = CorePricing {
        input_usd_per_1m: 3.0,
        cached_input_usd_per_1m: 0.3,
        output_usd_per_1m: 15.0,
    };
    let usage = TokenUsage {
        prompt_tokens: 1_000_000,
        cached_tokens: 400_000,
        completion_tokens: 200_000,
        latency_ms: 1000,
    };
    // (600k * 3.0 + 400k * 0.3 + 200k * 15.0) / 1M = 1.8 + 0.12 + 3.0 = 4.92
    let cost = usage.cost_usd(&pricing);
    assert!((cost - 4.92).abs() < 1e-9, "unexpected cost: {cost}");

    let clamped = TokenUsage {
        prompt_tokens: 100,
        cached_tokens: 200,
        completion_tokens: 0,
        latency_ms: 10,
    };
    let clamped_cost = clamped.cost_usd(&pricing);
    let expected = (200.0 * 0.3) / 1_000_000.0;
    assert!((clamped_cost - expected).abs() < 1e-12);
}

#[test]
fn core_registration_validate_enforces_rfc002_bounds() {
    let valid = sample_registration();
    assert!(valid.validate().is_ok());

    let mut zero_threads = valid.clone();
    zero_threads.max_concurrent_threads = 0;
    assert_eq!(
        zero_threads.validate(),
        Err(CoreRegistrationError::InvalidThreadCount(0))
    );

    let mut too_many_threads = valid.clone();
    too_many_threads.max_concurrent_threads = 257;
    assert_eq!(
        too_many_threads.validate(),
        Err(CoreRegistrationError::InvalidThreadCount(257))
    );

    let mut low_headroom = valid.clone();
    low_headroom.max_l1_tokens = 4096;
    low_headroom.reserved_output_tokens = 2049;
    assert_eq!(
        low_headroom.validate(),
        Err(CoreRegistrationError::InsufficientL1Headroom(2047))
    );

    let mut underflow_headroom = valid.clone();
    underflow_headroom.max_l1_tokens = 1000;
    underflow_headroom.reserved_output_tokens = 2000;
    assert_eq!(
        underflow_headroom.validate(),
        Err(CoreRegistrationError::InsufficientL1Headroom(-1000))
    );

    let mut neg_price = valid.clone();
    neg_price.pricing.input_usd_per_1m = -0.1;
    assert!(matches!(
        neg_price.validate(),
        Err(CoreRegistrationError::InvalidPricing {
            field: "input_usd_per_1m",
            ..
        })
    ));

    let mut nan_price = valid;
    nan_price.pricing.output_usd_per_1m = f64::NAN;
    assert!(matches!(
        nan_price.validate(),
        Err(CoreRegistrationError::InvalidPricing {
            field: "output_usd_per_1m",
            ..
        })
    ));
}

#[tokio::test]
async fn http_healthz_returns_200_with_version() {
    let app = build_validation_router();
    let response = app
        .oneshot(
            Request::builder()
                .uri("/healthz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["status"], "ok");
    assert_eq!(json["version"], "0.3.0");
    assert_eq!(json["version"], env!("CARGO_PKG_VERSION"));
}

#[tokio::test]
async fn http_validate_dag_accepts_valid_and_rejects_cyclic_and_malformed() {
    let valid_dag = json!({
        "job_id": "019b4a10-7c2e-7000-8000-000000000001",
        "goal": "Validate via HTTP",
        "global_budget": {
            "max_tokens": 5000,
            "max_wall_time_ms": 10000,
            "max_cost_usd": 0.1
        },
        "nodes": [
            {
                "id": "fetch",
                "capability": "mcp_io",
                "priority": 180,
                "depends_on": [],
                "instruction": "Read inputs",
                "memory_reads": [],
                "memory_writes": ["raw.data"],
                "timeout_ms": 5000
            },
            {
                "id": "analyze",
                "capability": "reasoning",
                "priority": 120,
                "depends_on": ["fetch"],
                "instruction": "Analyze inputs",
                "memory_reads": [{ "key": "raw.data", "max_tokens": 1024 }],
                "memory_writes": ["report.out"],
                "timeout_ms": 10000
            }
        ]
    });

    let app = build_validation_router();
    let resp = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/dags/validate")
                .header("content-type", "application/json")
                .body(Body::from(valid_dag.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    let json: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["valid"], true);
    assert_eq!(json["topological_order"], json!(["fetch", "analyze"]));

    let cyclic_dag = json!({
        "job_id": "019b4a10-7c2e-7000-8000-000000000001",
        "goal": "Cycle via HTTP",
        "global_budget": {
            "max_tokens": 5000,
            "max_wall_time_ms": 10000,
            "max_cost_usd": 0.1
        },
        "nodes": [
            {
                "id": "a",
                "capability": "fast_extract",
                "priority": 100,
                "depends_on": ["b"],
                "instruction": "Node A",
                "memory_reads": [],
                "memory_writes": [],
                "timeout_ms": 5000
            },
            {
                "id": "b",
                "capability": "fast_extract",
                "priority": 100,
                "depends_on": ["a"],
                "instruction": "Node B",
                "memory_reads": [],
                "memory_writes": [],
                "timeout_ms": 5000
            }
        ]
    });

    let resp_cycle = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/dags/validate")
                .header("content-type", "application/json")
                .body(Body::from(cyclic_dag.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_cycle.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body_cycle = resp_cycle.into_body().collect().await.unwrap().to_bytes();
    let json_cycle: Value = serde_json::from_slice(&body_cycle).unwrap();
    assert!(json_cycle["error"].as_str().unwrap().contains("cycle"));

    let resp_bad = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/v1/dags/validate")
                .header("content-type", "application/json")
                .body(Body::from(r#"{"unexpected": true}"#))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp_bad.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body_bad = resp_bad.into_body().collect().await.unwrap().to_bytes();
    let json_bad: Value = serde_json::from_slice(&body_bad).unwrap();
    assert!(json_bad["error"].is_string());
}

#[test]
fn runq_score_preserves_priority_and_fifo_precision() {
    let t1 = 1_798_000_000_000u64;
    let t2 = t1 + 1; // 1 ms later

    // Higher priority always strictly outranks lower priority even if queued much later.
    assert!(runq_score(101, t1 + 86_400_000) > runq_score(100, t1));
    assert!(runq_score(255, t1 + 100_000_000) > runq_score(254, t1));
    assert!(runq_score(1, t2) > runq_score(0, t1));

    // Equal priority preserves exact millisecond FIFO ordering (earlier ready_ts has higher score).
    assert!(runq_score(100, t1) > runq_score(100, t2));
    assert!(runq_score(255, t1) > runq_score(255, t2));
}

#[test]
fn capability_escalation_and_backoff_rules() {
    assert_eq!(compute_backoff_ms(500, 1), 500);
    assert_eq!(compute_backoff_ms(500, 2), 1000);
    assert_eq!(compute_backoff_ms(500, 3), 2000);

    // Must not escalate on first failure or non-reasoning errors.
    assert_eq!(
        should_escalate_capability(
            1,
            Some(ExecutionErrorCode::SchemaViolation),
            Some(CapabilityClass::Reasoning)
        ),
        None
    );
    assert_eq!(
        should_escalate_capability(
            2,
            Some(ExecutionErrorCode::RateLimited),
            Some(CapabilityClass::Reasoning)
        ),
        None
    );
    // Escalates after 2 schema-violation or refusal failures.
    assert_eq!(
        should_escalate_capability(
            2,
            Some(ExecutionErrorCode::SchemaViolation),
            Some(CapabilityClass::Reasoning)
        ),
        Some(CapabilityClass::Reasoning)
    );
    assert_eq!(
        should_escalate_capability(
            3,
            Some(ExecutionErrorCode::ModelRefusal),
            Some(CapabilityClass::Reasoning)
        ),
        Some(CapabilityClass::Reasoning)
    );
}

#[test]
fn select_core_prefers_cache_affinity_load_ratio_and_excludes_draining() {
    let job_id = Uuid::now_v7();
    let w_busy_affinity = Uuid::parse_str("00000000-0000-7000-8000-000000000001").unwrap();
    let w_idle_cold = Uuid::parse_str("00000000-0000-7000-8000-000000000002").unwrap();
    let w_draining = Uuid::parse_str("00000000-0000-7000-8000-000000000003").unwrap();

    let candidates = vec![
        CoreCandidate {
            worker_id: w_idle_cold,
            active_threads: 0,
            max_concurrent_threads: 4,
            drain_mode: false,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4096,
            affinity_jobs: vec![],
        },
        CoreCandidate {
            worker_id: w_busy_affinity,
            active_threads: 2,
            max_concurrent_threads: 4,
            drain_mode: false,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4096,
            affinity_jobs: vec![job_id],
        },
        CoreCandidate {
            worker_id: w_draining,
            active_threads: 0,
            max_concurrent_threads: 4,
            drain_mode: true,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4096,
            affinity_jobs: vec![job_id],
        },
    ];

    assert_eq!(
        select_core_for_job(&candidates, job_id),
        Some(w_busy_affinity)
    );

    let other_job = Uuid::now_v7();
    assert_eq!(
        select_core_for_job(&candidates, other_job),
        Some(w_idle_cold)
    );
}
