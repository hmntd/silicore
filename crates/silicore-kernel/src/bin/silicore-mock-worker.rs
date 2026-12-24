use std::collections::BTreeMap;
use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, Ordering};
use std::time::Duration;

use serde_json::{Map, json};
use silicore_dag::CapabilityClass;
use silicore_kernel::state::now_ms;
use silicore_kernel::worker::{
    CoreHealth, CoreHeartbeat, CorePricing, CoreRegistration, ExecutionErrorCode, McpToolCall,
    SupportedFeatures, TokenUsage, WorkerExecutionResult, WorkerOutcome,
};
use silicore_mem::L1Frame;
use tokio::sync::{Semaphore, watch};
use tracing::{info, warn};
use uuid::Uuid;

struct WorkerArgs {
    kernel_url: String,
    capability: CapabilityClass,
    model_id: String,
    threads: u16,
    latency_ms: u64,
    fail_first_n: u32,
    exercise_mcp: bool,
    mcp_delay_ms: u64,
}

fn parse_args() -> Result<WorkerArgs, String> {
    let mut kernel_url =
        env::var("KERNEL_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned());
    let mut capability =
        env::var("WORKER_CAPABILITY").unwrap_or_else(|_| "fast_extract".to_owned());
    let mut model_id = env::var("WORKER_MODEL_ID").unwrap_or_else(|_| "mock-model-v1".to_owned());
    let mut threads: u16 = env::var("WORKER_THREADS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(4);
    let mut latency_ms: u64 = env::var("WORKER_LATENCY_MS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(100);
    let mut fail_first_n: u32 = env::var("WORKER_FAIL_FIRST_N")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(0);
    let mut exercise_mcp = false;
    let mut mcp_delay_ms: u64 = 1200;

    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        if flag == "--exercise-mcp" {
            exercise_mcp = true;
            continue;
        }
        let value = args
            .next()
            .ok_or_else(|| format!("missing value for flag {flag}"))?;
        match flag.as_str() {
            "--kernel-url" => kernel_url = value,
            "--capability" => capability = value,
            "--model-id" => model_id = value,
            "--threads" => {
                threads = value
                    .parse()
                    .map_err(|_| format!("invalid --threads: {value}"))?
            }
            "--latency-ms" => {
                latency_ms = value
                    .parse()
                    .map_err(|_| format!("invalid --latency-ms: {value}"))?
            }
            "--fail-first-n" => {
                fail_first_n = value
                    .parse()
                    .map_err(|_| format!("invalid --fail-first-n: {value}"))?
            }
            "--mcp-delay-ms" => {
                mcp_delay_ms = value
                    .parse()
                    .map_err(|_| format!("invalid --mcp-delay-ms: {value}"))?
            }
            other => return Err(format!("unknown flag: {other}")),
        }
    }

    let capability = CapabilityClass::from_str(&capability)?;
    Ok(WorkerArgs {
        kernel_url: kernel_url.trim_end_matches('/').to_owned(),
        capability,
        model_id,
        threads,
        latency_ms,
        fail_first_n,
        exercise_mcp,
        mcp_delay_ms,
    })
}

fn pricing_for_capability(capability: CapabilityClass) -> CorePricing {
    match capability {
        CapabilityClass::Reasoning => CorePricing {
            input_usd_per_1m: 3.0,
            cached_input_usd_per_1m: 0.3,
            output_usd_per_1m: 15.0,
        },
        CapabilityClass::CodeGen => CorePricing {
            input_usd_per_1m: 2.0,
            cached_input_usd_per_1m: 0.2,
            output_usd_per_1m: 8.0,
        },
        _ => CorePricing {
            input_usd_per_1m: 0.25,
            cached_input_usd_per_1m: 0.05,
            output_usd_per_1m: 1.0,
        },
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let args = parse_args()?;
    let client = reqwest::Client::new();
    let worker_id = Uuid::now_v7();

    let reg = CoreRegistration {
        worker_id,
        capability: args.capability,
        provider: "mock".to_owned(),
        model_id: args.model_id.clone(),
        max_concurrent_threads: args.threads,
        max_l1_tokens: 32_768,
        reserved_output_tokens: 4_096,
        pricing: pricing_for_capability(args.capability),
        supported_features: SupportedFeatures {
            strict_json_schema: true,
            tool_calling: false,
            prompt_caching: true,
        },
    };

    let reg_url = format!("{}/v1/cores/register", args.kernel_url);
    let resp = client.post(&reg_url).json(&reg).send().await?;
    if !resp.status().is_success() {
        let status = resp.status();
        let body = resp.text().await.unwrap_or_default();
        return Err(format!("failed to register core ({status}): {body}").into());
    }
    info!(%worker_id, capability = %args.capability, model_id = %args.model_id, "mock worker registered");

    let active_threads = Arc::new(AtomicU16::new(0));
    let drain_mode = Arc::new(AtomicBool::new(false));
    let fail_remaining = Arc::new(AtomicU32::new(args.fail_first_n));
    let semaphore = Arc::new(Semaphore::new(usize::from(args.threads)));
    let (shutdown_tx, shutdown_rx) = watch::channel(false);

    // Spawn heartbeat loop (2000 ms interval per RFC-002 §3.1).
    let hb_client = client.clone();
    let hb_url = format!("{}/v1/cores/{worker_id}/heartbeat", args.kernel_url);
    let hb_active = active_threads.clone();
    let hb_drain = drain_mode.clone();
    let mut hb_shutdown = shutdown_rx;
    let hb_handle = tokio::spawn(async move {
        let mut interval = tokio::time::interval(Duration::from_millis(2_000));
        loop {
            tokio::select! {
                _ = hb_shutdown.changed() => {
                    if *hb_shutdown.borrow() {
                        break;
                    }
                }
                _ = interval.tick() => {
                    let hb = CoreHeartbeat {
                        worker_id,
                        timestamp_ms: now_ms(),
                        active_threads: hb_active.load(Ordering::Relaxed),
                        drain_mode: hb_drain.load(Ordering::Relaxed),
                        health: CoreHealth {
                            upstream_error_rate_1m: 0.0,
                            avg_ttft_ms: 42,
                        },
                    };
                    if let Err(err) = hb_client.post(&hb_url).json(&hb).send().await {
                        warn!(error = %err, "heartbeat failed");
                    }
                }
            }
        }
    });

    // Spawn graceful signal handler.
    let sig_drain = drain_mode.clone();
    tokio::spawn(async move {
        let ctrl_c = async {
            let _ = tokio::signal::ctrl_c().await;
        };
        #[cfg(unix)]
        let terminate = async {
            if let Ok(mut sigterm) =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            {
                sigterm.recv().await;
            }
        };
        #[cfg(not(unix))]
        let terminate = std::future::pending::<()>();

        tokio::select! {
            () = ctrl_c => {}
            () = terminate => {}
        }
        info!(%worker_id, "entering drain_mode");
        sig_drain.store(true, Ordering::Relaxed);
    });

    let next_url = format!(
        "{}/v1/cores/{worker_id}/next?timeout_ms=1000",
        args.kernel_url
    );
    let result_url = format!("{}/v1/tasks/result", args.kernel_url);

    loop {
        if drain_mode.load(Ordering::Relaxed) {
            break;
        }

        let permit = match semaphore.clone().try_acquire_owned() {
            Ok(p) => p,
            Err(_) => {
                tokio::time::sleep(Duration::from_millis(25)).await;
                continue;
            }
        };

        let resp = match client.get(&next_url).send().await {
            Ok(r) => r,
            Err(err) => {
                warn!(error = %err, "poll /next failed");
                drop(permit);
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
        };

        if resp.status() == reqwest::StatusCode::NO_CONTENT {
            drop(permit);
            continue;
        }
        if !resp.status().is_success() {
            warn!(status = %resp.status(), "unexpected status from /next");
            drop(permit);
            tokio::time::sleep(Duration::from_millis(250)).await;
            continue;
        }

        let frame: L1Frame = match resp.json().await {
            Ok(f) => f,
            Err(err) => {
                warn!(error = %err, "failed to decode L1Frame");
                drop(permit);
                continue;
            }
        };

        active_threads.fetch_add(1, Ordering::Relaxed);
        let task_client = client.clone();
        let task_result_url = result_url.clone();
        let task_active = active_threads.clone();
        let task_fail = fail_remaining.clone();
        let task_model = args.model_id.clone();
        let latency_ms = args.latency_ms;
        let exercise_mcp = args.exercise_mcp;
        let mcp_delay_ms = args.mcp_delay_ms;

        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(latency_ms)).await;

            let should_fail = task_fail
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                    if n > 0 { Some(n - 1) } else { None }
                })
                .is_ok();

            let outcome = if should_fail {
                WorkerOutcome::ExecutionError {
                    error_code: ExecutionErrorCode::SchemaViolation,
                    message: "simulated mock schema violation".to_owned(),
                    retryable: true,
                }
            } else if exercise_mcp
                && !frame.allowed_tools.is_empty()
                && frame.continuation.is_empty()
            {
                let tool = &frame.allowed_tools[0];
                let mut call_args = Map::new();
                if tool.name == "echo" {
                    call_args.insert(
                        "text".to_owned(),
                        json!(format!("hello from {}", frame.task_id)),
                    );
                    call_args.insert("delay_ms".to_owned(), json!(mcp_delay_ms));
                }
                let mut assistant_message = Map::new();
                assistant_message.insert("role".to_owned(), json!("assistant"));
                assistant_message.insert(
                    "content".to_owned(),
                    json!(format!("calling {}:{}", tool.server, tool.name)),
                );
                WorkerOutcome::McpToolCall {
                    assistant_message,
                    tool_calls: vec![McpToolCall {
                        call_id: format!("mock_{}", frame.task_id),
                        server: tool.server.clone(),
                        tool: tool.name.clone(),
                        arguments: call_args,
                    }],
                }
            } else {
                let continuation_summary: Vec<_> = frame
                    .continuation
                    .iter()
                    .flat_map(|turn| &turn.tool_results)
                    .map(|res| {
                        json!({
                            "call_id": res.call_id,
                            "status": res.status,
                            "truncated": res.truncated,
                            "spill_key": res.spill_key,
                            "content": res.content,
                        })
                    })
                    .collect();
                let mut artifacts = BTreeMap::new();
                for key in frame.expected_write_versions.keys() {
                    artifacts.insert(
                        key.clone(),
                        json!({
                            "task_id": frame.task_id,
                            "worker_id": worker_id,
                            "model_id": task_model,
                            "attempt": frame.attempt,
                            "read_slices": frame.read_versions,
                            "tool_results": continuation_summary,
                        }),
                    );
                }
                WorkerOutcome::FinalOutput { artifacts }
            };

            let prompt_tokens = (frame.instruction.split_whitespace().count() as u64) + 128;
            let result = WorkerExecutionResult {
                job_id: frame.job_id,
                task_id: frame.task_id.clone(),
                worker_id,
                attempt: frame.attempt,
                usage: TokenUsage {
                    prompt_tokens,
                    cached_tokens: prompt_tokens / 4,
                    completion_tokens: 64,
                    latency_ms,
                },
                outcome,
            };

            if let Err(err) = task_client
                .post(&task_result_url)
                .json(&result)
                .send()
                .await
            {
                warn!(error = %err, task_id = %frame.task_id, "failed to submit task result");
            }

            task_active.fetch_sub(1, Ordering::Relaxed);
            drop(permit);
        });
    }

    // Wait for in-flight tasks to finish draining.
    while active_threads.load(Ordering::Relaxed) > 0 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = hb_handle.await;

    let del_url = format!("{}/v1/cores/{worker_id}", args.kernel_url);
    let _ = client.delete(&del_url).send().await;
    info!(%worker_id, "mock worker exited cleanly");
    Ok(())
}
