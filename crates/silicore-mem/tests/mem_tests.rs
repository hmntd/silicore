use silicore_dag::CapabilityClass;
use silicore_mem::{
    CAS_COMMIT_LUA, L3_INLINE_MAX_BYTES, L3MemoryRecord, MemoryTier, TELEMETRY_GLOBAL_STREAM,
    TELEMETRY_SEQ_KEY, continuation_frame, core_affinity, core_lease, core_meta, core_pool,
    io_pending, io_results, job_events, job_meta, l3_artifact, mcp_ratelimit, mcp_server_state,
    mcp_server_tools, mcp_spill_key, run_queue, task_deps, task_state, truncate_deterministic,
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
    assert_eq!(mcp_spill_key("t1", "call_01"), "sys.mcp_spill.t1.call_01");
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
