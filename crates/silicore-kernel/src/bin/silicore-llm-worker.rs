use std::env;
use std::str::FromStr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering};
use std::time::Duration;

use silicore_dag::CapabilityClass;
use silicore_kernel::llm_adapter::{LlmClientConfig, execute_l1_frame};
use silicore_kernel::state::now_ms;
use silicore_kernel::worker::{
    CoreHealth, CoreHeartbeat, CorePricing, CoreRegistration, SupportedFeatures, WorkerOutcome,
};
use silicore_mem::L1Frame;
use tokio::sync::{Semaphore, watch};
use tracing::{info, warn};
use uuid::Uuid;

struct CliArgs {
    kernel_url: String,
    base_url: String,
    api_key_env: String,
    provider: String,
    model_id: String,
    capability: CapabilityClass,
    threads: u16,
    max_l1_tokens: u32,
    reserved_output_tokens: u32,
    input_usd_per_1m: f64,
    cached_input_usd_per_1m: f64,
    output_usd_per_1m: f64,
    temperature: f32,
    strict_json_schema: bool,
    request_timeout_ms: u64,
}

fn parse_args() -> Result<CliArgs, String> {
    let mut kernel_url =
        env::var("SILICORE_KERNEL_URL").unwrap_or_else(|_| "http://127.0.0.1:8080".to_owned());
    let mut base_url =
        env::var("OPENAI_BASE_URL").unwrap_or_else(|_| "https://api.openai.com/v1".to_owned());
    let mut api_key_env = "OPENAI_API_KEY".to_owned();
    let mut provider = "openai-compatible".to_owned();
    let mut model_id: Option<String> = None;
    let mut capability: Option<String> = None;
    let mut threads: u16 = 4;
    let mut max_l1_tokens: u32 = 32_768;
    let mut reserved_output_tokens: u32 = 4_096;
    let mut input_usd_per_1m: f64 = 0.0;
    let mut cached_input_usd_per_1m: f64 = 0.0;
    let mut output_usd_per_1m: f64 = 0.0;
    let mut temperature: f32 = 0.1;
    let mut strict_json_schema = false;
    let mut request_timeout_ms: u64 = 60_000;

    let mut args = env::args().skip(1);
    while let Some(flag) = args.next() {
        match flag.as_str() {
            "--strict-json-schema" => strict_json_schema = true,
            "--kernel-url" => kernel_url = next_val(&mut args, &flag)?,
            "--base-url" => base_url = next_val(&mut args, &flag)?,
            "--api-key-env" => api_key_env = next_val(&mut args, &flag)?,
            "--provider" => provider = next_val(&mut args, &flag)?,
            "--model-id" => model_id = Some(next_val(&mut args, &flag)?),
            "--capability" => capability = Some(next_val(&mut args, &flag)?),
            "--threads" => {
                threads = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --threads")?
            }
            "--max-l1-tokens" => {
                max_l1_tokens = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --max-l1-tokens")?
            }
            "--reserved-output-tokens" => {
                reserved_output_tokens = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --reserved-output-tokens")?
            }
            "--input-usd-per-1m" => {
                input_usd_per_1m = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --input-usd-per-1m")?
            }
            "--cached-input-usd-per-1m" => {
                cached_input_usd_per_1m = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --cached-input-usd-per-1m")?
            }
            "--output-usd-per-1m" => {
                output_usd_per_1m = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --output-usd-per-1m")?
            }
            "--temperature" => {
                temperature = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --temperature")?
            }
            "--request-timeout-ms" => {
                request_timeout_ms = next_val(&mut args, &flag)?
                    .parse()
                    .map_err(|_| "invalid --request-timeout-ms")?
            }
            other => return Err(format!("unknown flag: {other}")),
        }
    }

    let model_id = model_id.ok_or_else(|| "missing required flag --model-id".to_owned())?;
    let cap_str = capability.ok_or_else(|| "missing required flag --capability".to_owned())?;
    let capability = CapabilityClass::from_str(&cap_str)?;

    Ok(CliArgs {
        kernel_url: kernel_url.trim_end_matches('/').to_owned(),
        base_url: base_url.trim_end_matches('/').to_owned(),
        api_key_env,
        provider,
        model_id,
        capability,
        threads,
        max_l1_tokens,
        reserved_output_tokens,
        input_usd_per_1m,
        cached_input_usd_per_1m,
        output_usd_per_1m,
        temperature,
        strict_json_schema,
        request_timeout_ms,
    })
}

fn next_val(args: &mut impl Iterator<Item = String>, flag: &str) -> Result<String, String> {
    args.next()
        .ok_or_else(|| format!("missing value for flag {flag}"))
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
    let api_key = env::var(&args.api_key_env)
        .ok()
        .filter(|k| !k.trim().is_empty());
    let llm_cfg = Arc::new(LlmClientConfig {
        base_url: args.base_url.clone(),
        api_key,
        model_id: args.model_id.clone(),
        temperature: args.temperature,
        strict_json_schema: args.strict_json_schema,
        request_timeout_ms: args.request_timeout_ms,
    });

    let client = reqwest::Client::new();
    let worker_id = Uuid::now_v7();
    let reg = CoreRegistration {
        worker_id,
        capability: args.capability,
        provider: args.provider.clone(),
        model_id: args.model_id.clone(),
        max_concurrent_threads: args.threads,
        max_l1_tokens: args.max_l1_tokens,
        reserved_output_tokens: args.reserved_output_tokens,
        pricing: CorePricing {
            input_usd_per_1m: args.input_usd_per_1m,
            cached_input_usd_per_1m: args.cached_input_usd_per_1m,
            output_usd_per_1m: args.output_usd_per_1m,
        },
        supported_features: SupportedFeatures {
            strict_json_schema: args.strict_json_schema,
            tool_calling: true,
            prompt_caching: true,
        },
    };

    let reg_resp = client
        .post(format!("{}/v1/cores/register", args.kernel_url))
        .json(&reg)
        .send()
        .await?;
    if !reg_resp.status().is_success() {
        let status = reg_resp.status();
        let body = reg_resp.text().await.unwrap_or_default();
        return Err(format!("failed to register core ({status}): {body}").into());
    }
    info!(
        %worker_id,
        capability = %args.capability,
        model_id = %args.model_id,
        base_url = %args.base_url,
        "silicore-llm-worker registered"
    );

    let active_threads = Arc::new(AtomicU16::new(0));
    let drain_mode = Arc::new(AtomicBool::new(false));
    let total_calls = Arc::new(AtomicU64::new(0));
    let error_calls = Arc::new(AtomicU64::new(0));
    let total_latency_ms = Arc::new(AtomicU64::new(0));
    let semaphore = Arc::new(Semaphore::new(usize::from(args.threads)));
    let (shutdown_tx, mut hb_shutdown) = watch::channel(false);

    // Heartbeat loop (2000 ms interval per RFC-002 §3.1).
    let hb_client = client.clone();
    let hb_url = format!("{}/v1/cores/{worker_id}/heartbeat", args.kernel_url);
    let hb_active = active_threads.clone();
    let hb_drain = drain_mode.clone();
    let hb_total = total_calls.clone();
    let hb_errors = error_calls.clone();
    let hb_lat = total_latency_ms.clone();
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
                    let calls = hb_total.load(Ordering::Relaxed);
                    let errs = hb_errors.load(Ordering::Relaxed);
                    let avg_ttft_ms = hb_lat
                        .load(Ordering::Relaxed)
                        .checked_div(calls)
                        .unwrap_or(0);
                    let upstream_error_rate_1m = if calls > 0 {
                        (errs as f64) / (calls as f64)
                    } else {
                        0.0
                    };
                    let hb = CoreHeartbeat {
                        worker_id,
                        timestamp_ms: now_ms(),
                        active_threads: hb_active.load(Ordering::Relaxed),
                        drain_mode: hb_drain.load(Ordering::Relaxed),
                        health: CoreHealth {
                            upstream_error_rate_1m,
                            avg_ttft_ms,
                        },
                    };
                    if let Err(err) = hb_client.post(&hb_url).json(&hb).send().await {
                        warn!(error = %err, "heartbeat failed");
                    }
                }
            }
        }
    });

    // Graceful signal handler.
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
            () = ctrl_c => {},
            () = terminate => {},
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
        let task_cfg = Arc::clone(&llm_cfg);
        let task_result_url = result_url.clone();
        let task_active = active_threads.clone();
        let task_total = total_calls.clone();
        let task_errors = error_calls.clone();
        let task_lat = total_latency_ms.clone();

        tokio::spawn(async move {
            let result = execute_l1_frame(&task_client, &task_cfg, worker_id, &frame).await;
            task_total.fetch_add(1, Ordering::Relaxed);
            task_lat.fetch_add(result.usage.latency_ms, Ordering::Relaxed);
            if matches!(result.outcome, WorkerOutcome::ExecutionError { .. }) {
                task_errors.fetch_add(1, Ordering::Relaxed);
            }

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

    while active_threads.load(Ordering::Relaxed) > 0 {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = shutdown_tx.send(true);
    let _ = hb_handle.await;

    let _ = client
        .delete(format!("{}/v1/cores/{worker_id}", args.kernel_url))
        .send()
        .await;
    info!(%worker_id, "silicore-llm-worker exited cleanly");
    Ok(())
}
