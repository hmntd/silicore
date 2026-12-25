pub mod archiver;
pub mod io_barrier;
pub mod llm_adapter;
pub mod mcp;
pub mod metrics;
pub mod otel;
pub mod planner;
pub mod scheduler;
pub mod state;
pub mod telemetry;
pub mod telemetry_http;
pub mod worker;

use std::collections::{BTreeMap, HashSet};
use std::str::FromStr;
use std::time::Duration;

use axum::extract::rejection::JsonRejection;
use axum::extract::{Path, Query, State};
use axum::http::header::CONTENT_TYPE;
use axum::http::{HeaderName, HeaderValue, Method, StatusCode};
use axum::response::IntoResponse;
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use silicore_dag::{CapabilityClass, TaskDag, TaskState, validate_dag};
use silicore_mem::{
    ACTIVE_JOBS_KEY, CasCommitOutcome, ContinuationState, IO_DEADLINES_KEY, L1Frame,
    L3_INLINE_MAX_BYTES, cas_commit_artifact, core_affinity, core_inbox, core_lease, core_meta,
    core_pool, core_running, estimate_tokens, io_pending, io_results, job_children, job_mem_keys,
    job_meta, job_nodes, l3_artifact, load_continuation_state, run_queue, save_continuation_state,
    seed_initial_artifact, task_deps, task_state,
};
use sqlx::Row;
use tower_http::cors::{AllowOrigin, CorsLayer};
use uuid::Uuid;

use crate::scheduler::{
    abort_job, handle_task_failure, load_task_node, reconcile_job_status, release_core_slot,
    runq_score, sync_job_to_postgres, task_member,
};
use crate::state::{AppState, now_ms};
use crate::telemetry::{
    EventCategory, EventType, Severity, TelemetryDraft, new_span_id, new_trace_id, sanitize_ident,
    sanitize_key,
};
use crate::worker::{
    CoreHeartbeat, CorePricing, CoreRegistration, ExecutionErrorCode, WorkerExecutionResult,
    WorkerOutcome,
};

#[derive(Debug, Serialize)]
struct HealthResponse {
    status: &'static str,
    version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    redis: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    postgres: Option<String>,
}

#[derive(Debug, Serialize)]
struct ValidateDagSuccess {
    valid: bool,
    topological_order: Vec<String>,
}

#[derive(Debug, Serialize)]
struct ErrorResponse {
    error: String,
}

#[derive(Debug, Serialize)]
struct JobAcceptedResponse {
    job_id: Uuid,
    status: &'static str,
    ready_tasks: Vec<String>,
}

#[derive(Debug, Serialize)]
struct NodeStatusSummary {
    id: String,
    state: String,
    attempt: u32,
    capability: String,
    worker_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_error: Option<String>,
}

#[derive(Debug, Serialize)]
struct ArtifactSummary {
    key: String,
    version: u64,
    tier: String,
    token_count: usize,
}

#[derive(Debug, Serialize)]
struct JobStatusResponse {
    job_id: Uuid,
    status: String,
    tokens_used: u64,
    cost_usd: f64,
    routing_tokens: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    abort_reason: Option<String>,
    nodes: Vec<NodeStatusSummary>,
    artifacts: Vec<ArtifactSummary>,
}

#[derive(Debug, Clone, Serialize)]
pub struct CoreSummary {
    pub worker_id: Uuid,
    pub model_id: String,
    pub provider: String,
    pub active_threads: u16,
    pub max_concurrent_threads: u16,
    pub drain_mode: bool,
    pub avg_ttft_ms: u64,
}

#[derive(Debug, Deserialize)]
struct DeleteCoreQuery {
    #[serde(default)]
    force: bool,
}

#[derive(Debug, Deserialize)]
struct NextTaskQuery {
    timeout_ms: Option<u64>,
}

fn json_error(status: StatusCode, msg: impl Into<String>) -> axum::response::Response {
    (status, Json(ErrorResponse { error: msg.into() })).into_response()
}

async fn healthz_static() -> (StatusCode, Json<HealthResponse>) {
    (
        StatusCode::OK,
        Json(HealthResponse {
            status: "ok",
            version: env!("CARGO_PKG_VERSION"),
            redis: None,
            postgres: None,
        }),
    )
}

async fn healthz_live(State(state): State<AppState>) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    let redis_res: Result<String, redis::RedisError> =
        redis::cmd("PING").query_async(&mut redis).await;
    let pg_res: Result<(i32,), sqlx::Error> = sqlx::query_as("SELECT 1").fetch_one(&state.pg).await;

    let redis_status = match &redis_res {
        Ok(_) => "ok".to_owned(),
        Err(e) => format!("error: {e}"),
    };
    let pg_status = match &pg_res {
        Ok(_) => "ok".to_owned(),
        Err(e) => format!("error: {e}"),
    };

    let healthy = redis_res.is_ok() && pg_res.is_ok();
    let code = if healthy {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    };

    (
        code,
        Json(HealthResponse {
            status: if healthy { "ok" } else { "degraded" },
            version: env!("CARGO_PKG_VERSION"),
            redis: Some(redis_status),
            postgres: Some(pg_status),
        }),
    )
}

async fn validate_dag_handler(payload: Result<Json<TaskDag>, JsonRejection>) -> impl IntoResponse {
    let Json(dag) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, rejection.body_text());
        }
    };

    match validate_dag(&dag) {
        Ok(topological_order) => (
            StatusCode::OK,
            Json(ValidateDagSuccess {
                valid: true,
                topological_order,
            }),
        )
            .into_response(),
        Err(err) => json_error(StatusCode::UNPROCESSABLE_ENTITY, err.to_string()),
    }
}

async fn register_core_handler(
    State(state): State<AppState>,
    payload: Result<Json<CoreRegistration>, JsonRejection>,
) -> impl IntoResponse {
    let Json(reg) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, rejection.body_text());
        }
    };

    if let Err(err) = reg.validate() {
        return json_error(StatusCode::UNPROCESSABLE_ENTITY, err.to_string());
    }

    let mut redis = state.redis.clone();
    let registered_at_ms = now_ms();
    let worker_id = reg.worker_id;

    let res: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .hset_multiple(
            core_meta(worker_id),
            &[
                ("capability", reg.capability.as_str().to_owned()),
                ("provider", reg.provider.clone()),
                ("model_id", reg.model_id.clone()),
                (
                    "max_concurrent_threads",
                    reg.max_concurrent_threads.to_string(),
                ),
                ("active_threads", "0".to_owned()),
                ("max_l1_tokens", reg.max_l1_tokens.to_string()),
                (
                    "reserved_output_tokens",
                    reg.reserved_output_tokens.to_string(),
                ),
                ("input_usd_per_1m", reg.pricing.input_usd_per_1m.to_string()),
                (
                    "cached_input_usd_per_1m",
                    reg.pricing.cached_input_usd_per_1m.to_string(),
                ),
                (
                    "output_usd_per_1m",
                    reg.pricing.output_usd_per_1m.to_string(),
                ),
                ("drain_mode", "false".to_owned()),
                ("avg_ttft_ms", "0".to_owned()),
                ("upstream_error_rate_1m", "0".to_owned()),
                ("registered_at_ms", registered_at_ms.to_string()),
            ],
        )
        .sadd(core_pool(reg.capability), worker_id.to_string())
        .pset_ex(core_lease(worker_id), "1", state.config.lease_ttl_ms)
        .query_async(&mut redis)
        .await;

    if let Err(err) = res {
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("redis error: {err}"),
        );
    }

    state.telemetry.emit(TelemetryDraft::new(
        new_trace_id(),
        new_span_id(),
        None,
        None,
        None,
        Some(worker_id),
        EventCategory::Core,
        EventType::CoreRegistered,
        Severity::Info,
        serde_json::json!({
            "capability": reg.capability.as_str(),
            "provider": if reg.provider.is_empty() { "unknown" } else { reg.provider.as_str() },
            "model_id": if reg.model_id.is_empty() { "unknown" } else { reg.model_id.as_str() },
            "active_threads": 0,
            "max_threads": reg.max_concurrent_threads.max(1),
        }),
    ));

    state.dispatch_notify.notify_waiters();
    (
        StatusCode::CREATED,
        Json(serde_json::json!({
            "worker_id": worker_id,
            "capability": reg.capability.as_str(),
            "lease_ttl_ms": state.config.lease_ttl_ms,
        })),
    )
        .into_response()
}

async fn heartbeat_core_handler(
    State(state): State<AppState>,
    Path(worker_id): Path<Uuid>,
    payload: Result<Json<CoreHeartbeat>, JsonRejection>,
) -> impl IntoResponse {
    let Json(hb) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, rejection.body_text());
        }
    };

    if hb.worker_id != worker_id {
        return json_error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "heartbeat worker_id does not match URL path",
        );
    }

    let mut redis = state.redis.clone();
    let meta: BTreeMap<String, String> = match redis.hgetall(core_meta(worker_id)).await {
        Ok(m) => m,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if meta.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "worker core not registered");
    }

    let kernel_active: u16 = meta
        .get("active_threads")
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let was_draining = meta
        .get("drain_mode")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    let cap_str = meta
        .get("capability")
        .cloned()
        .unwrap_or_else(|| "fast_extract".to_owned());
    let provider = meta
        .get("provider")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| "unknown".to_owned());
    let model_id = meta
        .get("model_id")
        .filter(|s| !s.is_empty())
        .cloned()
        .unwrap_or_else(|| "unknown".to_owned());
    let max_threads: u16 = meta
        .get("max_concurrent_threads")
        .and_then(|s| s.parse().ok())
        .unwrap_or(1)
        .max(1);
    if kernel_active != hb.active_threads {
        tracing::debug!(
            %worker_id,
            kernel_active,
            reported_active = hb.active_threads,
            "core active_threads differs from kernel authoritative count"
        );
    }

    let res: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .pset_ex(core_lease(worker_id), "1", state.config.lease_ttl_ms)
        .hset_multiple(
            core_meta(worker_id),
            &[
                ("drain_mode", hb.drain_mode.to_string()),
                ("avg_ttft_ms", hb.health.avg_ttft_ms.to_string()),
                (
                    "upstream_error_rate_1m",
                    hb.health.upstream_error_rate_1m.to_string(),
                ),
            ],
        )
        .query_async(&mut redis)
        .await;

    if let Err(err) = res {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    let hb_trace = new_trace_id();
    let hb_payload = serde_json::json!({
        "capability": cap_str,
        "provider": provider,
        "model_id": model_id,
        "active_threads": kernel_active,
        "max_threads": max_threads,
        "avg_ttft_ms": hb.health.avg_ttft_ms,
        "upstream_error_rate_1m": hb.health.upstream_error_rate_1m.clamp(0.0, 1.0),
    });
    state.telemetry.emit(TelemetryDraft::new(
        hb_trace.clone(),
        new_span_id(),
        None,
        None,
        None,
        Some(worker_id),
        EventCategory::Core,
        EventType::CoreHeartbeatSummary,
        Severity::Debug,
        hb_payload.clone(),
    ));
    if !was_draining && hb.drain_mode {
        state.telemetry.emit(TelemetryDraft::new(
            hb_trace,
            new_span_id(),
            None,
            None,
            None,
            Some(worker_id),
            EventCategory::Core,
            EventType::CoreDraining,
            Severity::Warn,
            hb_payload,
        ));
    }

    if !hb.drain_mode {
        state.dispatch_notify.notify_waiters();
    }

    (
        StatusCode::OK,
        Json(serde_json::json!({
            "worker_id": worker_id,
            "lease_ttl_ms": state.config.lease_ttl_ms,
        })),
    )
        .into_response()
}

async fn delete_core_handler(
    State(state): State<AppState>,
    Path(worker_id): Path<Uuid>,
    Query(query): Query<DeleteCoreQuery>,
) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    let meta: BTreeMap<String, String> = match redis.hgetall(core_meta(worker_id)).await {
        Ok(m) => m,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if meta.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "worker core not registered");
    }

    let active_threads: u16 = meta
        .get("active_threads")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    if active_threads > 0 && !query.force {
        return json_error(
            StatusCode::CONFLICT,
            format!(
                "core still holds {active_threads} active thread(s); use ?force=true to override"
            ),
        );
    }

    let mut pipe = redis::pipe();
    pipe.atomic()
        .del(core_meta(worker_id))
        .del(core_lease(worker_id))
        .del(core_affinity(worker_id))
        .del(core_inbox(worker_id))
        .del(core_running(worker_id));
    if let Some(cap) = meta
        .get("capability")
        .and_then(|s| CapabilityClass::from_str(s).ok())
    {
        pipe.srem(core_pool(cap), worker_id.to_string());
    }
    if let Err(err) = pipe.query_async::<()>(&mut redis).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    let was_draining = meta
        .get("drain_mode")
        .map(|v| v == "true" || v == "1")
        .unwrap_or(false);
    if !was_draining {
        let cap_str = meta
            .get("capability")
            .cloned()
            .unwrap_or_else(|| "fast_extract".to_owned());
        let provider = meta
            .get("provider")
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| "unknown".to_owned());
        let model_id = meta
            .get("model_id")
            .filter(|s| !s.is_empty())
            .cloned()
            .unwrap_or_else(|| "unknown".to_owned());
        let max_threads: u16 = meta
            .get("max_concurrent_threads")
            .and_then(|s| s.parse().ok())
            .unwrap_or(1)
            .max(1);
        state.telemetry.emit(TelemetryDraft::new(
            new_trace_id(),
            new_span_id(),
            None,
            None,
            None,
            Some(worker_id),
            EventCategory::Core,
            EventType::CoreDraining,
            Severity::Info,
            serde_json::json!({
                "capability": cap_str,
                "provider": provider,
                "model_id": model_id,
                "active_threads": active_threads,
                "max_threads": max_threads,
            }),
        ));
    }

    StatusCode::NO_CONTENT.into_response()
}

pub(crate) async fn load_grouped_cores(
    redis: &mut redis::aio::ConnectionManager,
) -> Result<BTreeMap<String, Vec<CoreSummary>>, redis::RedisError> {
    let mut grouped: BTreeMap<String, Vec<CoreSummary>> = BTreeMap::new();

    for cap in CapabilityClass::ALL {
        let members: Vec<String> = redis.smembers(core_pool(cap)).await?;
        let mut summaries = Vec::new();
        for member in members {
            let Ok(worker_id) = Uuid::parse_str(&member) else {
                continue;
            };
            let meta: BTreeMap<String, String> = redis
                .hgetall(core_meta(worker_id))
                .await
                .unwrap_or_default();
            if meta.is_empty() {
                continue;
            }
            summaries.push(CoreSummary {
                worker_id,
                model_id: meta.get("model_id").cloned().unwrap_or_default(),
                provider: meta.get("provider").cloned().unwrap_or_default(),
                active_threads: meta
                    .get("active_threads")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                max_concurrent_threads: meta
                    .get("max_concurrent_threads")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
                drain_mode: meta
                    .get("drain_mode")
                    .map(|v| v == "true" || v == "1")
                    .unwrap_or(false),
                avg_ttft_ms: meta
                    .get("avg_ttft_ms")
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(0),
            });
        }
        grouped.insert(cap.as_str().to_owned(), summaries);
    }

    Ok(grouped)
}

async fn list_cores_handler(State(state): State<AppState>) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    match load_grouped_cores(&mut redis).await {
        Ok(grouped) => (StatusCode::OK, Json(grouped)).into_response(),
        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    }
}

async fn next_task_handler(
    State(state): State<AppState>,
    Path(worker_id): Path<Uuid>,
    Query(query): Query<NextTaskQuery>,
) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    let exists: bool = match redis.exists(core_meta(worker_id)).await {
        Ok(v) => v,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if !exists {
        return json_error(StatusCode::NOT_FOUND, "worker core not registered");
    }

    let timeout_ms = query.timeout_ms.unwrap_or(5_000).min(10_000);
    let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
    let inbox_key = core_inbox(worker_id);

    loop {
        let notified = state.inbox_notify.notified();
        match redis.lpop::<_, Option<String>>(&inbox_key, None).await {
            Ok(Some(raw)) => match serde_json::from_str::<L1Frame>(&raw) {
                Ok(frame) => return (StatusCode::OK, Json(frame)).into_response(),
                Err(e) => {
                    return json_error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        format!("corrupt L1Frame in inbox: {e}"),
                    );
                }
            },
            Ok(None) => {}
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        }

        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return StatusCode::NO_CONTENT.into_response();
        }
        let wait = remaining.min(Duration::from_millis(100));
        tokio::select! {
            () = notified => {}
            () = tokio::time::sleep(wait) => {}
        }
    }
}

async fn submit_job_handler(
    State(state): State<AppState>,
    payload: Result<Json<TaskDag>, JsonRejection>,
) -> impl IntoResponse {
    let Json(dag) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, rejection.body_text());
        }
    };

    if let Err(err) = validate_dag(&dag) {
        return json_error(StatusCode::UNPROCESSABLE_ENTITY, err.to_string());
    }

    let job_id = dag.job_id;
    let now = now_ms();
    let deadline_ms = now.saturating_add(dag.global_budget.max_wall_time_ms);
    let dag_json = match serde_json::to_value(&dag) {
        Ok(v) => v,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    let insert_res = sqlx::query(
        r#"
        INSERT INTO silicore_jobs (job_id, goal, dag_json, status, tokens_used, cost_usd)
        VALUES ($1, $2, $3, 'RUNNING', 0, 0)
        "#,
    )
    .bind(job_id)
    .bind(&dag.goal)
    .bind(dag_json)
    .execute(&state.pg)
    .await;

    if let Err(err) = insert_res {
        if let sqlx::Error::Database(db_err) = &err
            && db_err.code().as_deref() == Some("23505")
        {
            return json_error(StatusCode::CONFLICT, format!("job {job_id} already exists"));
        }
        return json_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("postgres error: {err}"),
        );
    }

    let mut redis = state.redis.clone();
    let trace_id = new_trace_id();
    let root_span_id = new_span_id();
    state.telemetry.register_job_trace(
        job_id,
        trace_id.clone(),
        root_span_id.clone(),
        now,
        dag.nodes.len(),
    );

    if let Err(err) = redis::pipe()
        .atomic()
        .hset_multiple(
            job_meta(job_id),
            &[
                ("status", "RUNNING".to_owned()),
                ("tokens_used", "0".to_owned()),
                ("cost_usd", "0".to_owned()),
                ("max_tokens", dag.global_budget.max_tokens.to_string()),
                ("max_cost_usd", dag.global_budget.max_cost_usd.to_string()),
                ("deadline_ms", deadline_ms.to_string()),
                ("node_count", dag.nodes.len().to_string()),
                ("routing_tokens", "0".to_owned()),
                ("trace_id", trace_id.clone()),
                ("root_span_id", root_span_id.clone()),
                ("created_at_ms", now.to_string()),
            ],
        )
        .sadd(ACTIVE_JOBS_KEY, job_id.to_string())
        .query_async::<()>(&mut redis)
        .await
    {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    for (key, value) in &dag.initial_context {
        let raw_payload = match value {
            serde_json::Value::String(s) => s.clone(),
            other => other.to_string(),
        };
        let seeded_ver = match seed_initial_artifact(
            &mut redis,
            &state.pg,
            job_id,
            key,
            now,
            &raw_payload,
        )
        .await
        {
            Ok(v) => v,
            Err(err) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string()),
        };
        if raw_payload.len() > L3_INLINE_MAX_BYTES {
            state.telemetry.emit(TelemetryDraft::new(
                trace_id.clone(),
                new_span_id(),
                Some(root_span_id.clone()),
                Some(job_id),
                None,
                None,
                EventCategory::Memory,
                EventType::RamPagedOut,
                Severity::Info,
                serde_json::json!({
                    "key": sanitize_key(key),
                    "actual_version": seeded_ver,
                    "token_count": estimate_tokens(&raw_payload),
                    "byte_size": raw_payload.len(),
                    "tier": "RAM",
                }),
            ));
        }
    }

    let mut ready_tasks = Vec::new();
    let mut pipe = redis::pipe();
    pipe.atomic();

    for node in &dag.nodes {
        let node_json = match serde_json::to_string(node) {
            Ok(j) => j,
            Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
        };
        let in_degree = node.depends_on.len();
        let initial_state = if in_degree == 0 {
            TaskState::Ready
        } else {
            TaskState::Pending
        };

        pipe.hset(job_nodes(job_id), &node.id, node_json)
            .set(task_deps(job_id, &node.id), in_degree as i64)
            .hset_multiple(
                task_state(job_id, &node.id),
                &[
                    ("state", initial_state.as_str().to_owned()),
                    ("attempt", "0".to_owned()),
                    ("capability", node.capability.as_str().to_owned()),
                    ("ready_at_ms", now.to_string()),
                ],
            );

        for parent in &node.depends_on {
            pipe.sadd(job_children(job_id, parent), &node.id);
        }

        if in_degree == 0 {
            let member = task_member(job_id, &node.id);
            let score = runq_score(node.priority, now);
            pipe.zadd(run_queue(node.capability), member, score);
            ready_tasks.push(node.id.clone());
        }
    }

    if let Err(err) = pipe.query_async::<()>(&mut redis).await {
        return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
    }

    state.telemetry.emit(TelemetryDraft::new(
        trace_id,
        root_span_id,
        None,
        Some(job_id),
        None,
        None,
        EventCategory::Job,
        EventType::JobAdmitted,
        Severity::Info,
        serde_json::json!({
            "node_count": dag.nodes.len().max(1),
            "tokens_used": 0,
            "cost_usd": 0.0,
            "wall_time_ms": 0,
            "abort_reason": null,
        }),
    ));

    state.dispatch_notify.notify_waiters();

    (
        StatusCode::ACCEPTED,
        Json(JobAcceptedResponse {
            job_id,
            status: "RUNNING",
            ready_tasks,
        }),
    )
        .into_response()
}

async fn get_job_handler(
    State(state): State<AppState>,
    Path(job_id): Path<Uuid>,
) -> impl IntoResponse {
    let mut redis = state.redis.clone();
    let jmeta: BTreeMap<String, String> = match redis.hgetall(job_meta(job_id)).await {
        Ok(m) => m,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if jmeta.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "job not found");
    }

    let mut node_ids: Vec<String> = redis.hkeys(job_nodes(job_id)).await.unwrap_or_default();
    node_ids.sort();

    let mut nodes = Vec::with_capacity(node_ids.len());
    for task_id in node_ids {
        let tmeta: BTreeMap<String, String> = redis
            .hgetall(task_state(job_id, &task_id))
            .await
            .unwrap_or_default();
        nodes.push(NodeStatusSummary {
            id: task_id,
            state: tmeta.get("state").cloned().unwrap_or_default(),
            attempt: tmeta
                .get("attempt")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            capability: tmeta.get("capability").cloned().unwrap_or_default(),
            worker_id: tmeta.get("worker_id").cloned(),
            last_error: tmeta.get("last_error").cloned(),
        });
    }

    let mut mem_keys: Vec<String> = redis
        .smembers(job_mem_keys(job_id))
        .await
        .unwrap_or_default();
    mem_keys.sort();
    let mut artifacts = Vec::with_capacity(mem_keys.len());
    for key in mem_keys {
        let ameta: BTreeMap<String, String> = redis
            .hgetall(l3_artifact(job_id, &key))
            .await
            .unwrap_or_default();
        if ameta.is_empty() {
            continue;
        }
        artifacts.push(ArtifactSummary {
            key,
            version: ameta
                .get("version")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            tier: ameta.get("tier").cloned().unwrap_or_default(),
            token_count: ameta
                .get("token_count")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
        });
    }

    (
        StatusCode::OK,
        Json(JobStatusResponse {
            job_id,
            status: jmeta.get("status").cloned().unwrap_or_default(),
            tokens_used: jmeta
                .get("tokens_used")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            cost_usd: jmeta
                .get("cost_usd")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0.0),
            routing_tokens: jmeta
                .get("routing_tokens")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            abort_reason: jmeta.get("abort_reason").cloned(),
            nodes,
            artifacts,
        }),
    )
        .into_response()
}

async fn submit_task_result_handler(
    State(state): State<AppState>,
    payload: Result<Json<WorkerExecutionResult>, JsonRejection>,
) -> impl IntoResponse {
    let Json(result) = match payload {
        Ok(json) => json,
        Err(rejection) => {
            return json_error(StatusCode::UNPROCESSABLE_ENTITY, rejection.body_text());
        }
    };

    let mut redis = state.redis.clone();
    let tkey = task_state(result.job_id, &result.task_id);
    let tmeta: BTreeMap<String, String> = match redis.hgetall(&tkey).await {
        Ok(m) => m,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    if tmeta.is_empty() {
        return json_error(StatusCode::NOT_FOUND, "task not found");
    }

    let current_state = tmeta.get("state").and_then(|s| TaskState::from_str(s).ok());
    let assigned_worker = tmeta.get("worker_id").and_then(|s| Uuid::parse_str(s).ok());
    let current_attempt: u32 = tmeta
        .get("attempt")
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);

    if current_state != Some(TaskState::Running)
        || assigned_worker != Some(result.worker_id)
        || current_attempt != result.attempt
    {
        return json_error(
            StatusCode::CONFLICT,
            "stale or mismatched task result (task is not RUNNING for this worker/attempt)",
        );
    }

    let cmeta: BTreeMap<String, String> = redis
        .hgetall(core_meta(result.worker_id))
        .await
        .unwrap_or_default();
    let pricing = CorePricing {
        input_usd_per_1m: cmeta
            .get("input_usd_per_1m")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0),
        cached_input_usd_per_1m: cmeta
            .get("cached_input_usd_per_1m")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0),
        output_usd_per_1m: cmeta
            .get("output_usd_per_1m")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0.0),
    };

    // Release core slot and notify dispatcher right away.
    let _ = release_core_slot(&mut redis, result.worker_id, result.job_id, &result.task_id).await;
    state.dispatch_notify.notify_waiters();

    // Gate 1: Accounting & Budget Gate.
    state
        .metrics
        .record_prompt_tokens(result.usage.prompt_tokens, result.usage.cached_tokens);
    state
        .metrics
        .record_core_task_latency_ms(result.usage.latency_ms);
    let _: Result<(), redis::RedisError> = redis::pipe()
        .atomic()
        .hset_multiple(
            &tkey,
            &[
                ("last_prompt_tokens", result.usage.prompt_tokens.to_string()),
                (
                    "last_completion_tokens",
                    result.usage.completion_tokens.to_string(),
                ),
            ],
        )
        .query_async(&mut redis)
        .await;
    let turn_tokens = result
        .usage
        .prompt_tokens
        .saturating_add(result.usage.completion_tokens);
    let turn_cost = result.usage.cost_usd(&pricing);
    let jmeta_key = job_meta(result.job_id);

    let tokens_used: i64 = match redis
        .hincr(&jmeta_key, "tokens_used", turn_tokens as i64)
        .await
    {
        Ok(v) => v,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };
    let cost_usd: f64 = match redis.hincr(&jmeta_key, "cost_usd", turn_cost).await {
        Ok(v) => v,
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
    };

    let jmeta: BTreeMap<String, String> = redis.hgetall(&jmeta_key).await.unwrap_or_default();
    let max_tokens: u64 = jmeta
        .get("max_tokens")
        .and_then(|v| v.parse().ok())
        .unwrap_or(u64::MAX);
    let max_cost_usd: f64 = jmeta
        .get("max_cost_usd")
        .and_then(|v| v.parse().ok())
        .unwrap_or(f64::MAX);

    if (tokens_used as u64) > max_tokens || cost_usd > max_cost_usd {
        if let Err(err) = abort_job(&state, result.job_id, "BUDGET_EXCEEDED").await {
            return json_error(StatusCode::INTERNAL_SERVER_ERROR, err);
        }
        return (
            StatusCode::OK,
            Json(serde_json::json!({ "status": "JOB_BUDGET_ABORTED" })),
        )
            .into_response();
    }

    let token_pct = if max_tokens > 0 && max_tokens < u64::MAX {
        (tokens_used as f64 / max_tokens as f64) * 100.0
    } else {
        0.0
    };
    let cost_pct = if max_cost_usd > 0.0 && max_cost_usd.is_finite() && max_cost_usd < 1e100 {
        (cost_usd / max_cost_usd) * 100.0
    } else {
        0.0
    };
    let budget_pct = token_pct.max(cost_pct);
    if budget_pct >= 80.0 {
        let warned: i64 = redis
            .hset_nx(&jmeta_key, "budget_warned", "1")
            .await
            .unwrap_or(0);
        if warned == 1 {
            let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(result.job_id);
            state.telemetry.emit(TelemetryDraft::new(
                trace_id,
                new_span_id(),
                Some(root_span_id),
                Some(result.job_id),
                Some(result.task_id.clone()),
                Some(result.worker_id),
                EventCategory::Security,
                EventType::BudgetThresholdWarning,
                Severity::Warn,
                serde_json::json!({
                    "violation_code": "BUDGET_THRESHOLD_WARNING",
                    "budget_pct": budget_pct.clamp(0.0, 100.0),
                }),
            ));
        }
    }

    let _ = sync_job_to_postgres(&mut redis, &state.pg, result.job_id, "RUNNING").await;

    // Gate 2: Outcome dispatch.
    let task_node = match load_task_node(&mut redis, result.job_id, &result.task_id).await {
        Ok(Some(n)) => n,
        Ok(None) => return json_error(StatusCode::NOT_FOUND, "task node definition not found"),
        Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
    };

    match result.outcome {
        WorkerOutcome::McpToolCall {
            assistant_message,
            tool_calls,
        } => {
            // 1. Validate non-empty & unique call_ids.
            let mut seen_call_ids = HashSet::with_capacity(tool_calls.len());
            let mut invalid_reason: Option<String> = None;
            if tool_calls.is_empty() {
                invalid_reason =
                    Some("SCHEMA_VIOLATION: tool_calls must contain at least one call".to_owned());
            } else {
                for tc in &tool_calls {
                    if tc.call_id.is_empty() {
                        invalid_reason = Some(
                            "SCHEMA_VIOLATION: tool_call.call_id must not be empty".to_owned(),
                        );
                        break;
                    }
                    if !seen_call_ids.insert(tc.call_id.as_str()) {
                        invalid_reason = Some(format!(
                            "SCHEMA_VIOLATION: duplicate tool_call.call_id {:?}",
                            tc.call_id
                        ));
                        break;
                    }
                }
            }
            if let Some(msg) = invalid_reason {
                return match handle_task_failure(
                    &state,
                    result.job_id,
                    &result.task_id,
                    result.attempt,
                    true,
                    Some(ExecutionErrorCode::SchemaViolation),
                    &msg,
                )
                .await
                {
                    Ok(next_state) => (
                        StatusCode::OK,
                        Json(serde_json::json!({ "status": next_state.as_str(), "error": msg })),
                    )
                        .into_response(),
                    Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
                };
            }

            // 2. Default-deny permission pre-check across all requested tool calls.
            for tc in &tool_calls {
                let requires_explicit = state.mcp_bus.requires_explicit_grant(&tc.server, &tc.tool);
                if !silicore_mcp::is_tool_permitted(
                    &task_node.mcp_permissions,
                    &tc.server,
                    &tc.tool,
                    requires_explicit,
                ) {
                    tracing::warn!(
                        job_id = %result.job_id,
                        task_id = %result.task_id,
                        server = %tc.server,
                        tool = %tc.tool,
                        requires_explicit,
                        "ERR_MCP_PERMISSION_DENIED: unauthorized MCP_TOOL_CALL blocked before suspension"
                    );
                    let (trace_id, _, _, _) = state.telemetry.job_trace(result.job_id);
                    let parent_span_id = state
                        .telemetry
                        .current_task_span(result.job_id, &result.task_id);
                    state.telemetry.emit(TelemetryDraft::new(
                        trace_id,
                        new_span_id(),
                        Some(parent_span_id),
                        Some(result.job_id),
                        Some(result.task_id.clone()),
                        Some(result.worker_id),
                        EventCategory::Security,
                        EventType::McpPermissionDenied,
                        Severity::Warn,
                        serde_json::json!({
                            "server_id": sanitize_ident(&tc.server),
                            "tool": sanitize_ident(&tc.tool),
                            "violation_code": "ERR_MCP_PERMISSION_DENIED",
                        }),
                    ));
                    io_barrier::cleanup_task_io_state(
                        &mut redis,
                        &state.io_barrier,
                        result.job_id,
                        &result.task_id,
                    )
                    .await;
                    return match handle_task_failure(
                        &state,
                        result.job_id,
                        &result.task_id,
                        result.attempt,
                        false,
                        None,
                        "ERR_MCP_PERMISSION_DENIED",
                    )
                    .await
                    {
                        Ok(next_state) => (
                            StatusCode::OK,
                            Json(serde_json::json!({
                                "status": next_state.as_str(),
                                "error_code": "ERR_MCP_PERMISSION_DENIED",
                            })),
                        )
                            .into_response(),
                        Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
                    };
                }
            }

            // 3. Infinite tool-loop guard (`max_io_rounds`).
            let existing_cont =
                match load_continuation_state(&mut redis, result.job_id, &result.task_id).await {
                    Ok(c) => c,
                    Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                };
            let current_round = existing_cont.as_ref().map(|c| c.round).unwrap_or(0);
            let prior_turns = existing_cont.map(|c| c.turns).unwrap_or_default();
            let max_io_rounds = state.mcp_bus.bus_defaults().max_io_rounds;

            if current_round >= max_io_rounds {
                io_barrier::cleanup_task_io_state(
                    &mut redis,
                    &state.io_barrier,
                    result.job_id,
                    &result.task_id,
                )
                .await;
                return match handle_task_failure(
                    &state,
                    result.job_id,
                    &result.task_id,
                    result.attempt,
                    true,
                    None,
                    "ERR_MAX_IO_ROUNDS_EXCEEDED",
                )
                .await
                {
                    Ok(next_state) => (
                        StatusCode::OK,
                        Json(serde_json::json!({
                            "status": next_state.as_str(),
                            "error_code": "ERR_MAX_IO_ROUNDS_EXCEEDED",
                        })),
                    )
                        .into_response(),
                    Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
                };
            }

            // 4. Persist SUSPENDED_IO continuation frame and spawn parallel fan-out.
            let next_round = current_round.saturating_add(1);
            let suspended_at_ms = now_ms();
            let job_deadline_ms: u64 = jmeta
                .get("deadline_ms")
                .and_then(|v| v.parse().ok())
                .unwrap_or(u64::MAX);
            let deadline_ms = suspended_at_ms
                .saturating_add(task_node.timeout_ms)
                .min(job_deadline_ms);
            let pending_call_order: Vec<String> =
                tool_calls.iter().map(|tc| tc.call_id.clone()).collect();
            let pending_count = pending_call_order.len();

            let cont_state = ContinuationState {
                round: next_round,
                max_io_rounds,
                attempt: result.attempt,
                turns: prior_turns,
                pending_assistant_message: Some(serde_json::Value::Object(assistant_message)),
                pending_call_order: pending_call_order.clone(),
                suspended_at_ms,
                deadline_ms,
            };
            if let Err(err) =
                save_continuation_state(&mut redis, result.job_id, &result.task_id, &cont_state)
                    .await
            {
                return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
            }

            let pending_key = io_pending(result.job_id, &result.task_id);
            let results_key = io_results(result.job_id, &result.task_id);
            let member = task_member(result.job_id, &result.task_id);
            let mut pipe = redis::pipe();
            pipe.atomic().del(&pending_key).del(&results_key);
            for cid in &pending_call_order {
                pipe.sadd(&pending_key, cid);
            }
            pipe.zadd(IO_DEADLINES_KEY, member, deadline_ms as f64)
                .hset_multiple(
                    &tkey,
                    &[
                        ("state", TaskState::SuspendedIo.as_str().to_owned()),
                        ("io_round", next_round.to_string()),
                        ("resuming", "0".to_owned()),
                    ],
                )
                .hdel(&tkey, "worker_id");
            if let Err(err) = pipe.query_async::<()>(&mut redis).await {
                return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
            }

            let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(result.job_id);
            let task_span_id = state
                .telemetry
                .current_task_span(result.job_id, &result.task_id);
            let current_cap = tmeta
                .get("capability")
                .cloned()
                .unwrap_or_else(|| task_node.capability.as_str().to_owned());
            state.telemetry.emit(TelemetryDraft::new(
                trace_id,
                task_span_id,
                Some(root_span_id),
                Some(result.job_id),
                Some(result.task_id.clone()),
                Some(result.worker_id),
                EventCategory::Scheduler,
                EventType::TaskStateChanged,
                Severity::Info,
                serde_json::json!({
                    "from_state": "RUNNING",
                    "to_state": "SUSPENDED_IO",
                    "capability": current_cap,
                    "attempt": result.attempt.max(1),
                    "reason": "mcp_tool_call_fanout",
                    "pending_call_count": pending_count,
                }),
            ));

            state.metrics.inc_suspended_io_active();
            io_barrier::spawn_fanout(
                state.clone(),
                result.job_id,
                task_node,
                result.attempt,
                next_round,
                deadline_ms,
                tool_calls,
            );

            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "status": "SUSPENDED_IO",
                    "round": next_round,
                    "pending_calls": pending_count,
                })),
            )
                .into_response()
        }
        WorkerOutcome::ExecutionError {
            error_code,
            message,
            retryable,
        } => match handle_task_failure(
            &state,
            result.job_id,
            &result.task_id,
            result.attempt,
            retryable,
            Some(error_code),
            &message,
        )
        .await
        {
            Ok(next_state) => (
                StatusCode::OK,
                Json(serde_json::json!({ "status": next_state.as_str() })),
            )
                .into_response(),
            Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
        },
        WorkerOutcome::FinalOutput { artifacts } => {
            let expected_keys: HashSet<&str> =
                task_node.memory_writes.iter().map(String::as_str).collect();
            let actual_keys: HashSet<&str> = artifacts.keys().map(String::as_str).collect();
            if expected_keys != actual_keys {
                let msg = format!(
                    "SCHEMA_VIOLATION: expected memory_writes {expected_keys:?}, got {actual_keys:?}"
                );
                return match handle_task_failure(
                    &state,
                    result.job_id,
                    &result.task_id,
                    result.attempt,
                    true,
                    Some(ExecutionErrorCode::SchemaViolation),
                    &msg,
                )
                .await
                {
                    Ok(next_state) => (
                        StatusCode::OK,
                        Json(serde_json::json!({ "status": next_state.as_str(), "error": msg })),
                    )
                        .into_response(),
                    Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
                };
            }

            let expected_write_versions: BTreeMap<String, u64> = tmeta
                .get("expected_write_versions_json")
                .and_then(|s| serde_json::from_str(s).ok())
                .unwrap_or_default();

            let ts = now_ms();
            let mut committed = BTreeMap::new();
            for (out_key, value) in &artifacts {
                let expected_ver = expected_write_versions.get(out_key).copied().unwrap_or(0);
                let raw_payload = match value {
                    serde_json::Value::String(s) => s.clone(),
                    other => other.to_string(),
                };
                let cas_start = std::time::Instant::now();
                let cas_res = cas_commit_artifact(
                    &mut redis,
                    &state.pg,
                    result.job_id,
                    out_key,
                    expected_ver,
                    &result.task_id,
                    ts,
                    &raw_payload,
                )
                .await;
                let is_conflict = matches!(cas_res, Ok(CasCommitOutcome::Conflict { .. }));
                state
                    .metrics
                    .record_cas_commit(cas_start.elapsed(), is_conflict);
                match cas_res {
                    Ok(CasCommitOutcome::Committed { version }) => {
                        let (trace_id, _, _, _) = state.telemetry.job_trace(result.job_id);
                        let parent_span_id = state
                            .telemetry
                            .current_task_span(result.job_id, &result.task_id);
                        let byte_size = raw_payload.len();
                        let token_count = estimate_tokens(&raw_payload);
                        let is_ram = byte_size > L3_INLINE_MAX_BYTES;
                        let tier = if is_ram { "RAM" } else { "L3" };
                        let safe_key = sanitize_key(out_key);
                        state.telemetry.emit(TelemetryDraft::new(
                            trace_id.clone(),
                            new_span_id(),
                            Some(parent_span_id.clone()),
                            Some(result.job_id),
                            Some(result.task_id.clone()),
                            Some(result.worker_id),
                            EventCategory::Memory,
                            EventType::L3CasCommitted,
                            Severity::Info,
                            serde_json::json!({
                                "key": safe_key,
                                "expected_version": expected_ver,
                                "actual_version": version,
                                "token_count": token_count,
                                "byte_size": byte_size,
                                "tier": tier,
                            }),
                        ));
                        if is_ram {
                            state.telemetry.emit(TelemetryDraft::new(
                                trace_id,
                                new_span_id(),
                                Some(parent_span_id),
                                Some(result.job_id),
                                Some(result.task_id.clone()),
                                Some(result.worker_id),
                                EventCategory::Memory,
                                EventType::RamPagedOut,
                                Severity::Info,
                                serde_json::json!({
                                    "key": safe_key,
                                    "actual_version": version,
                                    "token_count": token_count,
                                    "byte_size": byte_size,
                                    "tier": "RAM",
                                }),
                            ));
                        }
                        committed.insert(out_key.clone(), version);
                    }
                    Ok(CasCommitOutcome::Conflict { actual_version }) => {
                        let (trace_id, _, _, _) = state.telemetry.job_trace(result.job_id);
                        let parent_span_id = state
                            .telemetry
                            .current_task_span(result.job_id, &result.task_id);
                        state.telemetry.emit(TelemetryDraft::new(
                            trace_id,
                            new_span_id(),
                            Some(parent_span_id),
                            Some(result.job_id),
                            Some(result.task_id.clone()),
                            Some(result.worker_id),
                            EventCategory::Memory,
                            EventType::L3CasConflict,
                            Severity::Warn,
                            serde_json::json!({
                                "key": sanitize_key(out_key),
                                "expected_version": expected_ver,
                                "actual_version": actual_version,
                                "tier": "L3",
                            }),
                        ));
                        let msg = format!(
                            "CAS_CONFLICT on key {out_key:?}: expected v{expected_ver}, actual v{actual_version}"
                        );
                        return match handle_task_failure(
                            &state,
                            result.job_id,
                            &result.task_id,
                            result.attempt,
                            true,
                            None,
                            &msg,
                        )
                        .await
                        {
                            Ok(next_state) => (
                                StatusCode::OK,
                                Json(serde_json::json!({
                                    "status": next_state.as_str(),
                                    "cas_conflict": true,
                                    "key": out_key,
                                    "expected_version": expected_ver,
                                    "actual_version": actual_version,
                                })),
                            )
                                .into_response(),
                            Err(e) => json_error(StatusCode::INTERNAL_SERVER_ERROR, e),
                        };
                    }
                    Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                }
            }

            // Full commit succeeded -> clean up any IO state, mark COMPLETED, unlock children.
            io_barrier::cleanup_task_io_state(
                &mut redis,
                &state.io_barrier,
                result.job_id,
                &result.task_id,
            )
            .await;
            if let Err(err) = redis::pipe()
                .atomic()
                .hset_multiple(
                    &tkey,
                    &[("state", TaskState::Completed.as_str()), ("resuming", "0")],
                )
                .hdel(&tkey, "worker_id")
                .query_async::<()>(&mut redis)
                .await
            {
                return json_error(StatusCode::INTERNAL_SERVER_ERROR, err.to_string());
            }

            let (trace_id, root_span_id, _, _) = state.telemetry.job_trace(result.job_id);
            let task_span_id = state
                .telemetry
                .current_task_span(result.job_id, &result.task_id);
            let current_cap = tmeta
                .get("capability")
                .cloned()
                .unwrap_or_else(|| task_node.capability.as_str().to_owned());
            state.telemetry.emit(TelemetryDraft::new(
                trace_id.clone(),
                task_span_id,
                Some(root_span_id.clone()),
                Some(result.job_id),
                Some(result.task_id.clone()),
                Some(result.worker_id),
                EventCategory::Scheduler,
                EventType::TaskStateChanged,
                Severity::Info,
                serde_json::json!({
                    "from_state": "RUNNING",
                    "to_state": "COMPLETED",
                    "capability": current_cap,
                    "attempt": result.attempt.max(1),
                }),
            ));
            state
                .telemetry
                .clear_task_span(result.job_id, &result.task_id);

            let children: Vec<String> = redis
                .smembers(job_children(result.job_id, &result.task_id))
                .await
                .unwrap_or_default();
            let mut unlocked = Vec::new();
            for child in children {
                let remaining: i64 = match redis.decr(task_deps(result.job_id, &child), 1i64).await
                {
                    Ok(v) => v,
                    Err(e) => return json_error(StatusCode::INTERNAL_SERVER_ERROR, e.to_string()),
                };
                if remaining == 0 {
                    let ckey = task_state(result.job_id, &child);
                    let cstate: Option<String> = redis.hget(&ckey, "state").await.unwrap_or(None);
                    if cstate.as_deref() != Some(TaskState::Pending.as_str()) {
                        continue;
                    }
                    if let Ok(Some(child_node)) =
                        load_task_node(&mut redis, result.job_id, &child).await
                    {
                        let ready_ts = now_ms();
                        let member = task_member(result.job_id, &child);
                        let score = runq_score(child_node.priority, ready_ts);
                        let _: () = redis::pipe()
                            .atomic()
                            .hset_multiple(
                                &ckey,
                                &[
                                    ("state", TaskState::Ready.as_str().to_owned()),
                                    ("ready_at_ms", ready_ts.to_string()),
                                ],
                            )
                            .zadd(run_queue(child_node.capability), member, score)
                            .query_async(&mut redis)
                            .await
                            .unwrap_or(());
                        state.telemetry.emit(TelemetryDraft::new(
                            trace_id.clone(),
                            new_span_id(),
                            Some(root_span_id.clone()),
                            Some(result.job_id),
                            Some(child.clone()),
                            None,
                            EventCategory::Scheduler,
                            EventType::TaskStateChanged,
                            Severity::Info,
                            serde_json::json!({
                                "from_state": "PENDING",
                                "to_state": "READY",
                                "capability": child_node.capability.as_str(),
                                "reason": "dependencies_satisfied",
                            }),
                        ));
                        unlocked.push(child);
                    }
                }
            }

            if !unlocked.is_empty() {
                state.dispatch_notify.notify_waiters();
            }

            if let Err(err) = reconcile_job_status(&state, result.job_id).await {
                return json_error(StatusCode::INTERNAL_SERVER_ERROR, err);
            }

            (
                StatusCode::OK,
                Json(serde_json::json!({
                    "status": "COMPLETED",
                    "committed_versions": committed,
                    "unlocked_tasks": unlocked,
                })),
            )
                .into_response()
        }
    }
}

async fn list_mcp_servers_handler(State(state): State<AppState>) -> impl IntoResponse {
    (StatusCode::OK, Json(state.mcp.list_servers().await)).into_response()
}

async fn reload_mcp_handler(
    State(state): State<AppState>,
    body: axum::body::Bytes,
) -> impl IntoResponse {
    let config: silicore_mcp::McpBusConfig = if body.iter().all(u8::is_ascii_whitespace) {
        let Ok(path) = std::env::var("SILICORE_MCP_CONFIG") else {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "empty body requires SILICORE_MCP_CONFIG to be set",
            );
        };
        if path.trim().is_empty() {
            return json_error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "empty body requires SILICORE_MCP_CONFIG to be non-empty",
            );
        }
        match crate::mcp::load_manifest_from_path(&path) {
            Ok(cfg) => cfg,
            Err(err) => return json_error(StatusCode::UNPROCESSABLE_ENTITY, err),
        }
    } else {
        match serde_json::from_slice::<silicore_mcp::McpBusConfig>(&body) {
            Ok(cfg) => cfg,
            Err(err) => {
                return json_error(
                    StatusCode::UNPROCESSABLE_ENTITY,
                    format!("invalid MCP bus config JSON: {err}"),
                );
            }
        }
    };

    match state.mcp.apply_config(config).await {
        Ok(summaries) => (StatusCode::OK, Json(summaries)).into_response(),
        Err(err) => json_error(StatusCode::UNPROCESSABLE_ENTITY, err.to_string()),
    }
}

#[derive(Debug, Deserialize)]
struct ListJobsQuery {
    #[serde(default = "default_list_jobs_limit")]
    limit: i64,
}

fn default_list_jobs_limit() -> i64 {
    20
}

#[derive(Debug, Serialize)]
struct RecentJobSummary {
    job_id: Uuid,
    goal: String,
    status: String,
    tokens_used: i64,
    cost_usd: f64,
    created_at: String,
    updated_at: String,
}

async fn list_jobs_handler(
    State(state): State<AppState>,
    Query(query): Query<ListJobsQuery>,
) -> impl IntoResponse {
    let limit = query.limit.clamp(1, 100);
    let rows = match sqlx::query(
        r#"
        SELECT
            job_id,
            goal,
            status,
            tokens_used,
            cost_usd,
            to_char(created_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS created_at,
            to_char(updated_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"') AS updated_at
        FROM silicore_jobs
        ORDER BY created_at DESC
        LIMIT $1
        "#,
    )
    .bind(limit)
    .fetch_all(&state.pg)
    .await
    {
        Ok(r) => r,
        Err(e) => {
            return json_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                format!("postgres error: {e}"),
            );
        }
    };

    let mut jobs = Vec::with_capacity(rows.len());
    for row in rows {
        let Ok(job_id) = row.try_get::<Uuid, _>("job_id") else {
            continue;
        };
        jobs.push(RecentJobSummary {
            job_id,
            goal: row.try_get("goal").unwrap_or_default(),
            status: row.try_get("status").unwrap_or_default(),
            tokens_used: row.try_get("tokens_used").unwrap_or(0),
            cost_usd: row.try_get("cost_usd").unwrap_or(0.0),
            created_at: row.try_get("created_at").unwrap_or_default(),
            updated_at: row.try_get("updated_at").unwrap_or_default(),
        });
    }

    (StatusCode::OK, Json(serde_json::json!({ "jobs": jobs }))).into_response()
}

fn build_cors_layer() -> CorsLayer {
    let raw = std::env::var("SILICORE_CORS_ORIGIN")
        .unwrap_or_else(|_| "http://localhost:5173".to_owned());
    let origins: Vec<HeaderValue> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .filter_map(|s| HeaderValue::from_str(s).ok())
        .collect();
    let allow_origin = if origins.is_empty() {
        AllowOrigin::exact(HeaderValue::from_static("http://localhost:5173"))
    } else {
        AllowOrigin::list(origins)
    };
    CorsLayer::new()
        .allow_origin(allow_origin)
        .allow_methods([Method::GET, Method::POST, Method::DELETE, Method::OPTIONS])
        .allow_headers([CONTENT_TYPE, HeaderName::from_static("last-event-id")])
        .expose_headers([CONTENT_TYPE])
}

/// Builds a stateless router exposing only `/healthz` and `/v1/dags/validate` (for unit tests).
pub fn build_validation_router() -> Router {
    Router::new()
        .route("/healthz", get(healthz_static))
        .route("/v1/dags/validate", post(validate_dag_handler))
}

/// Builds the full `v0.4.0` kernel HTTP router backed by Redis and PostgreSQL.
pub fn build_router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz_live))
        .route("/v1/dags/validate", post(validate_dag_handler))
        .route("/v1/cores", get(list_cores_handler))
        .route("/v1/cores/register", post(register_core_handler))
        .route(
            "/v1/cores/{worker_id}/heartbeat",
            post(heartbeat_core_handler),
        )
        .route("/v1/cores/{worker_id}", delete(delete_core_handler))
        .route("/v1/cores/{worker_id}/next", get(next_task_handler))
        .route("/v1/jobs", get(list_jobs_handler).post(submit_job_handler))
        .route("/v1/jobs/{job_id}", get(get_job_handler))
        .route(
            "/v1/jobs/{job_id}/events",
            get(telemetry_http::get_job_events_handler),
        )
        .route("/v1/tasks/result", post(submit_task_result_handler))
        .route("/v1/mcp/servers", get(list_mcp_servers_handler))
        .route("/v1/mcp/reload", post(reload_mcp_handler))
        .route(
            "/v1/telemetry/stream",
            get(telemetry_http::telemetry_stream_handler),
        )
        .route("/metrics", get(telemetry_http::prometheus_metrics_handler))
        .layer(build_cors_layer())
        .with_state(state)
}
