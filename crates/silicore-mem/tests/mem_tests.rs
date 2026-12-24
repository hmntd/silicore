use std::collections::BTreeMap;

use serde_json::json;
use silicore_dag::{CapabilityClass, MemorySliceRef, RetryPolicy, TaskNode};
use silicore_mem::{
    ACTIVE_JOBS_KEY, AssemblyError, CAS_COMMIT_LUA, ContinuationTurn, IO_BARRIER_RECORD_LUA,
    IO_DEADLINES_KEY, L1ToolSchema, L3_INLINE_MAX_BYTES, L3MemoryRecord, MemoryTier,
    RETRY_QUEUE_KEY, ResolvedSlice, SYSTEM_HEADER_TOKENS, TELEMETRY_GLOBAL_STREAM,
    TELEMETRY_SEQ_KEY, ToolResultEnvelope, ToolResultStatus, assemble_l1_from_resolved,
    continuation_frame, core_affinity, core_inbox, core_lease, core_meta, core_pool, core_running,
    estimate_continuation_tokens, estimate_tools_tokens, io_pending, io_results, job_children,
    job_events, job_mem_keys, job_meta, job_nodes, l3_artifact, mcp_rate_limit, mcp_ratelimit,
    mcp_server_state, mcp_server_tools, mcp_spill_key, normalize_spill_key, run_queue, task_deps,
    task_state, truncate_deterministic, utf8_safe_prefix,
};
use uuid::Uuid;

#[test]
fn redis_key_formatters_match_rfcs() {
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let worker_id = Uuid::parse_str("019b4b20-1a4f-7000-8000-000000000042").unwrap();

    assert_eq!(TELEMETRY_GLOBAL_STREAM, "silicore:telemetry:events");
    assert_eq!(TELEMETRY_SEQ_KEY, "silicore:telemetry:seq");

    assert_eq!(
        job_meta(job_id),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:meta"
    );
    assert_eq!(
        task_deps(job_id, "query_advisories"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:deps:query_advisories"
    );
    assert_eq!(
        task_state(job_id, "query_advisories"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:task:query_advisories"
    );
    assert_eq!(
        l3_artifact(job_id, "deps.manifest_summary"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:mem:deps.manifest_summary"
    );
    assert_eq!(
        run_queue(CapabilityClass::Reasoning),
        "silicore:runq:reasoning"
    );
    assert_eq!(
        core_pool(CapabilityClass::FastExtract),
        "silicore:cores:pool:fast_extract"
    );
    assert_eq!(
        core_meta(worker_id),
        "silicore:core:019b4b20-1a4f-7000-8000-000000000042:meta"
    );
    assert_eq!(
        core_lease(worker_id),
        "silicore:core:019b4b20-1a4f-7000-8000-000000000042:lease"
    );
    assert_eq!(
        core_affinity(worker_id),
        "silicore:core:019b4b20-1a4f-7000-8000-000000000042:affinity"
    );
    assert_eq!(
        continuation_frame(job_id, "t1"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:cont:t1"
    );
    assert_eq!(
        io_pending(job_id, "t1"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:io:t1:pending"
    );
    assert_eq!(
        io_results(job_id, "t1"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:io:t1:results"
    );
    assert_eq!(
        job_events(job_id),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:events"
    );
    assert_eq!(mcp_server_state("fs"), "silicore:mcp:server:fs:state");
    assert_eq!(mcp_server_tools("fs"), "silicore:mcp:server:fs:tools");
    assert_eq!(mcp_ratelimit("fs"), "silicore:mcp:ratelimit:fs");
    assert_eq!(mcp_rate_limit("fs"), "silicore:mcp:ratelimit:fs");
    assert_eq!(mcp_spill_key("t1", "call_01"), "sys.mcp_spill.t1.call_01");
    assert_eq!(RETRY_QUEUE_KEY, "silicore:retryq");
    assert_eq!(ACTIVE_JOBS_KEY, "silicore:jobs:active");
    assert_eq!(
        core_running(worker_id),
        "silicore:core:019b4b20-1a4f-7000-8000-000000000042:running"
    );
    assert_eq!(
        core_inbox(worker_id),
        "silicore:core:019b4b20-1a4f-7000-8000-000000000042:inbox"
    );
    assert_eq!(
        job_nodes(job_id),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:nodes"
    );
    assert_eq!(
        job_children(job_id, "root"),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:children:root"
    );
    assert_eq!(
        job_mem_keys(job_id),
        "silicore:job:019b4a10-7c2e-7000-8000-000000000001:mem_keys"
    );
}

#[test]
fn l1_assembly_enforces_budget_truncation_and_required_slices() {
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let task = TaskNode {
        id: "summarize".to_owned(),
        capability: CapabilityClass::Reasoning,
        priority: 100,
        depends_on: vec![],
        instruction: "Summarize the slices deterministically".to_owned(),
        memory_reads: vec![
            MemorySliceRef {
                key: "doc.big".to_owned(),
                max_tokens: 10,
                required: true,
            },
            MemorySliceRef {
                key: "doc.optional".to_owned(),
                max_tokens: 10,
                required: false,
            },
        ],
        memory_writes: vec!["out.summary".to_owned()],
        mcp_permissions: vec![],
        timeout_ms: 10_000,
        retry_policy: RetryPolicy::default(),
    };

    // Overflow when reserved_output_tokens + static exceeds max_l1_tokens.
    let err = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        SYSTEM_HEADER_TOKENS as u32 + 100,
        100,
        &BTreeMap::new(),
        BTreeMap::new(),
        vec![],
        vec![],
    )
    .unwrap_err();
    assert!(matches!(err, AssemblyError::ContextBudgetExceeded { .. }));

    // Missing required slice fails.
    let err = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        4096,
        512,
        &BTreeMap::new(),
        BTreeMap::new(),
        vec![],
        vec![],
    )
    .unwrap_err();
    assert_eq!(
        err,
        AssemblyError::MissingRequiredSlice("doc.big".to_owned())
    );

    // Valid assembly truncates 20 tokens down to 10 (60/40) and skips missing optional slice.
    let mut resolved = BTreeMap::new();
    let content = (1..=20)
        .map(|i| format!("w{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    resolved.insert(
        "doc.big".to_owned(),
        ResolvedSlice {
            version: 3,
            payload: content,
        },
    );
    let mut expected_writes = BTreeMap::new();
    expected_writes.insert("out.summary".to_owned(), 0);

    let frame = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        4096,
        512,
        &resolved,
        expected_writes,
        vec![],
        vec![],
    )
    .unwrap();
    assert_eq!(frame.slices.len(), 1);
    assert_eq!(frame.read_versions.get("doc.big"), Some(&3));
    assert_eq!(frame.expected_write_versions.get("out.summary"), Some(&0));
    assert!(
        frame.slices[0]
            .content
            .contains("[SILICORE_MMU_TRUNCATED: omitted 10 tokens of key=\"doc.big\" v3]")
    );
}

#[test]
fn cas_commit_lua_contains_expected_logic() {
    assert!(
        CAS_COMMIT_LUA.contains("local current_ver = redis.call(\"HGET\", KEYS[1], \"version\")")
    );
    assert!(CAS_COMMIT_LUA.contains("return { 0, tonumber(current_ver) } -- CAS CONFLICT"));
    assert!(CAS_COMMIT_LUA.contains("return { 1, next_ver } -- COMMIT OK"));
}

#[test]
fn truncate_deterministic_noop_within_budget() {
    let content = "alpha beta gamma delta";
    let (out, omitted) = truncate_deterministic("deps.manifest_summary", 2, content, 4);
    assert_eq!(out, content);
    assert_eq!(omitted, 0);

    let (out_larger, omitted_larger) =
        truncate_deterministic("deps.manifest_summary", 2, content, 10);
    assert_eq!(out_larger, content);
    assert_eq!(omitted_larger, 0);
}

#[test]
fn truncate_deterministic_preserves_60_40_with_exact_marker() {
    let tokens: Vec<String> = (1..=20).map(|i| format!("tok{i}")).collect();
    let content = tokens.join(" ");

    let (out, omitted) = truncate_deterministic("deps.manifest_summary", 2, &content, 10);
    assert_eq!(omitted, 10);
    assert_eq!(
        out,
        "tok1 tok2 tok3 tok4 tok5 tok6 ... [SILICORE_MMU_TRUNCATED: omitted 10 tokens of key=\"deps.manifest_summary\" v2] ... tok17 tok18 tok19 tok20"
    );
}

#[test]
fn l3_paging_threshold_and_ram_pointer() {
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let small = L3MemoryRecord {
        version: 1,
        writer_task_id: "t1".to_owned(),
        updated_at_ms: 1000,
        token_count: 10,
        tier: MemoryTier::L3,
        payload: "x".repeat(L3_INLINE_MAX_BYTES),
    };
    assert!(!small.should_page_out());

    let large = L3MemoryRecord {
        payload: "x".repeat(L3_INLINE_MAX_BYTES + 1),
        ..small
    };
    assert!(large.should_page_out());
    assert_eq!(
        L3MemoryRecord::ram_pointer_uri(job_id, "deps.manifest", 3),
        "pg://artifacts/019b4a10-7c2e-7000-8000-000000000001/deps.manifest/3"
    );
}

#[test]
fn l1_assembly_accounts_for_b_tools_and_sorts_allowed_tools() {
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let task = TaskNode {
        id: "with_tools".to_owned(),
        capability: CapabilityClass::McpIo,
        priority: 100,
        depends_on: vec![],
        instruction: "Use tools".to_owned(), // 2 tokens
        memory_reads: vec![MemorySliceRef {
            key: "doc.in".to_owned(),
            max_tokens: 100,
            required: true,
        }],
        memory_writes: vec!["doc.out".to_owned()],
        mcp_permissions: vec!["alpha:*".to_owned(), "beta:ping".to_owned()],
        timeout_ms: 10_000,
        retry_policy: RetryPolicy::default(),
    };

    let tools = vec![
        L1ToolSchema {
            server: "beta".to_owned(),
            name: "ping".to_owned(),
            description: Some("Ping service".to_owned()),
            input_schema: json!({ "type": "object", "properties": { "host": { "type": "string" } } }),
        },
        L1ToolSchema {
            server: "alpha".to_owned(),
            name: "zebra".to_owned(),
            description: None,
            input_schema: json!({ "type": "object" }),
        },
        L1ToolSchema {
            server: "alpha".to_owned(),
            name: "apple".to_owned(),
            description: Some("Pick apple".to_owned()),
            input_schema: json!({ "type": "object", "properties": { "count": { "type": "integer" } } }),
        },
    ];

    let b_tools = estimate_tools_tokens(&tools);
    assert!(
        b_tools > 10,
        "expected meaningful B_tools estimate, got {b_tools}"
    );

    let base_static = SYSTEM_HEADER_TOKENS + 2;
    let reserved_out = 100u32;

    // Without enough room for B_tools -> ContextBudgetExceeded.
    let tight_max = (base_static + reserved_out as usize + b_tools - 1) as u32;
    let err = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        tight_max,
        reserved_out,
        &BTreeMap::new(),
        BTreeMap::new(),
        tools.clone(),
        vec![],
    )
    .unwrap_err();
    assert!(matches!(err, AssemblyError::ContextBudgetExceeded { .. }));

    // With exactly 6 tokens left for slices after B_tools, a 20-token slice truncates to 6.
    let slice_budget = 6usize;
    let exact_max = (base_static + reserved_out as usize + b_tools + slice_budget) as u32;
    let mut resolved = BTreeMap::new();
    let payload = (1..=20)
        .map(|i| format!("w{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    resolved.insert(
        "doc.in".to_owned(),
        ResolvedSlice {
            version: 1,
            payload,
        },
    );

    let frame = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        exact_max,
        reserved_out,
        &resolved,
        BTreeMap::new(),
        tools,
        vec![],
    )
    .expect("fits with 6 tokens left for slice");

    // allowed_tools must be sorted deterministically by (server, name).
    let order: Vec<(&str, &str)> = frame
        .allowed_tools
        .iter()
        .map(|t| (t.server.as_str(), t.name.as_str()))
        .collect();
    assert_eq!(
        order,
        vec![("alpha", "apple"), ("alpha", "zebra"), ("beta", "ping")]
    );
    assert!(
        frame.slices[0]
            .content
            .contains("[SILICORE_MMU_TRUNCATED: omitted 14 tokens of key=\"doc.in\" v1]")
    );
}

#[test]
fn continuation_serde_spill_key_utf8_prefix_and_barrier_lua() {
    let turn = ContinuationTurn {
        round: 1,
        assistant_message: json!({
            "role": "assistant",
            "content": null,
            "tool_calls": [{ "call_id": "call_01A", "server": "fs", "tool": "read_file", "arguments": { "path": "Cargo.toml" } }]
        }),
        tool_results: vec![
            ToolResultEnvelope {
                call_id: "call_01A".to_owned(),
                status: ToolResultStatus::Ok,
                error_code: None,
                latency_ms: 14,
                truncated: false,
                spill_key: None,
                content: json!("[package]"),
            },
            ToolResultEnvelope {
                call_id: "call_01B".to_owned(),
                status: ToolResultStatus::Error,
                error_code: Some("ERR_MCP_TOOL_ERROR".to_owned()),
                latency_ms: 6,
                truncated: false,
                spill_key: None,
                content: json!("ENOENT"),
            },
        ],
    };

    let serialized = serde_json::to_value(&turn).unwrap();
    assert_eq!(serialized["tool_results"][0]["status"], "OK");
    assert!(serialized["tool_results"][0].get("error_code").is_none());
    assert_eq!(serialized["tool_results"][1]["status"], "ERROR");
    assert_eq!(
        serialized["tool_results"][1]["error_code"],
        "ERR_MCP_TOOL_ERROR"
    );

    let roundtrip: ContinuationTurn = serde_json::from_value(serialized).unwrap();
    assert_eq!(roundtrip, turn);

    let normalized = normalize_spill_key("fetch_manifests", "call_01A/foo");
    assert_eq!(normalized, "sys.mcp_spill.fetch_manifests.call_01a_foo");
    assert!(
        normalized
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.:-".contains(&b))
    );

    let multi = "hello € world 🚀";
    for max_bytes in 0..=multi.len() + 2 {
        let prefix = utf8_safe_prefix(multi, max_bytes);
        assert!(prefix.len() <= max_bytes);
        assert!(multi.starts_with(prefix));
    }

    assert_eq!(IO_DEADLINES_KEY, "silicore:io_deadlines");
    assert!(
        IO_BARRIER_RECORD_LUA.contains("local removed = redis.call(\"SREM\", KEYS[1], ARGV[1])")
    );
    assert!(IO_BARRIER_RECORD_LUA.contains("return -1"));
    assert!(IO_BARRIER_RECORD_LUA.contains("return redis.call(\"SCARD\", KEYS[1])"));
}

#[test]
fn l1_assembly_accounts_for_b_cont_budget() {
    let job_id = Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap();
    let task = TaskNode {
        id: "resume_me".to_owned(),
        capability: CapabilityClass::McpIo,
        priority: 100,
        depends_on: vec![],
        instruction: "Resume".to_owned(), // 1 token
        memory_reads: vec![MemorySliceRef {
            key: "doc.in".to_owned(),
            max_tokens: 100,
            required: true,
        }],
        memory_writes: vec!["doc.out".to_owned()],
        mcp_permissions: vec![],
        timeout_ms: 10_000,
        retry_policy: RetryPolicy::default(),
    };

    let cont = vec![ContinuationTurn {
        round: 1,
        assistant_message: json!({ "role": "assistant", "content": "calling tool" }),
        tool_results: vec![ToolResultEnvelope {
            call_id: "c1".to_owned(),
            status: ToolResultStatus::Ok,
            error_code: None,
            latency_ms: 12,
            truncated: false,
            spill_key: None,
            content: json!("alpha beta gamma delta epsilon"),
        }],
    }];

    let b_cont = estimate_continuation_tokens(&cont);
    assert!(b_cont > 10, "expected positive B_cont, got {b_cont}");

    let base_static = SYSTEM_HEADER_TOKENS + 1;
    let reserved_out = 100u32;

    let err = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        (base_static + reserved_out as usize + b_cont - 1) as u32,
        reserved_out,
        &BTreeMap::new(),
        BTreeMap::new(),
        vec![],
        cont.clone(),
    )
    .unwrap_err();
    assert!(matches!(err, AssemblyError::ContextBudgetExceeded { .. }));

    let mut resolved = BTreeMap::new();
    let payload = (1..=20)
        .map(|i| format!("w{i}"))
        .collect::<Vec<_>>()
        .join(" ");
    resolved.insert(
        "doc.in".to_owned(),
        ResolvedSlice {
            version: 1,
            payload,
        },
    );

    let frame = assemble_l1_from_resolved(
        job_id,
        &task,
        1,
        (base_static + reserved_out as usize + b_cont + 6) as u32,
        reserved_out,
        &resolved,
        BTreeMap::new(),
        vec![],
        cont.clone(),
    )
    .expect("fits with 6 tokens left for slices after B_cont");
    assert_eq!(frame.continuation, cont);
    assert!(
        frame.slices[0]
            .content
            .contains("[SILICORE_MMU_TRUNCATED: omitted 14 tokens of key=\"doc.in\" v1]")
    );
}
