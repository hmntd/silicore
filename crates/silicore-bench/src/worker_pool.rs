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
use tokio::sync::{Notify, Semaphore, watch};
use tokio::task::JoinHandle;
use uuid::Uuid;

/// Configuration for an in-process worker core attached to the kernel daemon.
#[derive(Clone)]
pub struct BenchWorkerConfig {
    pub kernel_url: String,
    pub base_url: String,
    pub api_key: Option<String>,
    pub provider: String,
    pub model_id: String,
    pub capability: CapabilityClass,
    pub threads: u16,
    pub pricing: CorePricing,
    pub strict_json_schema: bool,
    pub request_timeout_ms: u64,
    /// When set (for `B4` chaos testing), the worker notifies and silently dies on its first claim
    /// without submitting a result or calling `DELETE /v1/cores/{id}`.
    pub chaos_kill_on_claim: Option<Arc<Notify>>,
}

/// Handle managing an active in-process worker core.
pub struct BenchWorkerHandle {
    pub worker_id: Uuid,
    kernel_url: String,
    http: reqwest::Client,
    drain_mode: Arc<AtomicBool>,
    shutdown_tx: watch::Sender<bool>,
    loop_handle: JoinHandle<()>,
    hb_handle: JoinHandle<()>,
}

impl BenchWorkerHandle {
    pub async fn spawn(cfg: BenchWorkerConfig) -> Result<Self, String> {
        let http = reqwest::Client::new();
        let worker_id = Uuid::now_v7();
        let reg = CoreRegistration {
            worker_id,
            capability: cfg.capability,
            provider: cfg.provider.clone(),
            model_id: cfg.model_id.clone(),
            max_concurrent_threads: cfg.threads,
            max_l1_tokens: 32_768,
            reserved_output_tokens: 4_096,
            pricing: cfg.pricing.clone(),
            supported_features: SupportedFeatures {
                strict_json_schema: cfg.strict_json_schema,
                tool_calling: true,
                prompt_caching: true,
            },
        };

        let kernel_url = cfg.kernel_url.trim_end_matches('/').to_owned();
        let resp = http
            .post(format!("{kernel_url}/v1/cores/register"))
            .json(&reg)
            .send()
            .await
            .map_err(|e| format!("register worker failed: {e}"))?;
        if !resp.status().is_success() {
            let status = resp.status();
            let body = resp.text().await.unwrap_or_default();
            return Err(format!("register worker HTTP {status}: {body}"));
        }

        let active_threads = Arc::new(AtomicU16::new(0));
        let drain_mode = Arc::new(AtomicBool::new(false));
        let total_calls = Arc::new(AtomicU64::new(0));
        let error_calls = Arc::new(AtomicU64::new(0));
        let total_latency_ms = Arc::new(AtomicU64::new(0));
        let semaphore = Arc::new(Semaphore::new(usize::from(cfg.threads)));
        let (shutdown_tx, mut hb_shutdown) = watch::channel(false);

        let hb_http = http.clone();
        let hb_url = format!("{kernel_url}/v1/cores/{worker_id}/heartbeat");
        let hb_active = active_threads.clone();
        let hb_drain = drain_mode.clone();
        let hb_total = total_calls.clone();
        let hb_errors = error_calls.clone();
        let hb_lat = total_latency_ms.clone();
        let hb_handle = tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(1_500));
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
                        let avg_ttft_ms = hb_lat.load(Ordering::Relaxed).checked_div(calls).unwrap_or(0);
                        let err_rate = if calls > 0 { errs as f64 / calls as f64 } else { 0.0 };
                        let hb = CoreHeartbeat {
                            worker_id,
                            timestamp_ms: now_ms(),
                            active_threads: hb_active.load(Ordering::Relaxed),
                            drain_mode: hb_drain.load(Ordering::Relaxed),
                            health: CoreHealth {
                                upstream_error_rate_1m: err_rate,
                                avg_ttft_ms,
                            },
                        };
                        let _ = hb_http.post(&hb_url).json(&hb).send().await;
                    }
                }
            }
        });

        let llm_cfg = Arc::new(LlmClientConfig {
            base_url: cfg.base_url.trim_end_matches('/').to_owned(),
            api_key: cfg.api_key.clone(),
            model_id: cfg.model_id.clone(),
            temperature: 0.1,
            strict_json_schema: cfg.strict_json_schema,
            request_timeout_ms: cfg.request_timeout_ms,
        });

        let loop_http = http.clone();
        let loop_drain = drain_mode.clone();
        let loop_active = active_threads.clone();
        let loop_shutdown_tx = shutdown_tx.clone();
        let next_url = format!("{kernel_url}/v1/cores/{worker_id}/next?timeout_ms=250");
        let result_url = format!("{kernel_url}/v1/tasks/result");
        let chaos_kill = cfg.chaos_kill_on_claim.clone();

        let loop_handle = tokio::spawn(async move {
            loop {
                if loop_drain.load(Ordering::Relaxed) {
                    break;
                }
                let permit = match semaphore.clone().try_acquire_owned() {
                    Ok(p) => p,
                    Err(_) => {
                        tokio::time::sleep(Duration::from_millis(10)).await;
                        continue;
                    }
                };
                let resp = match loop_http.get(&next_url).send().await {
                    Ok(r) => r,
                    Err(_) => {
                        drop(permit);
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                if resp.status() == reqwest::StatusCode::NO_CONTENT {
                    drop(permit);
                    continue;
                }
                if !resp.status().is_success() {
                    drop(permit);
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    continue;
                }
                let Ok(frame) = resp.json::<L1Frame>().await else {
                    drop(permit);
                    continue;
                };

                if let Some(notify) = &chaos_kill {
                    // Simulate abrupt worker crash: stop heartbeats immediately and never report result.
                    let _ = loop_shutdown_tx.send(true);
                    notify.notify_waiters();
                    drop(permit);
                    break;
                }

                loop_active.fetch_add(1, Ordering::Relaxed);
                let task_http = loop_http.clone();
                let task_cfg = Arc::clone(&llm_cfg);
                let task_result_url = result_url.clone();
                let task_active = loop_active.clone();
                let task_total = total_calls.clone();
                let task_errors = error_calls.clone();
                let task_lat = total_latency_ms.clone();

                tokio::spawn(async move {
                    let result = execute_l1_frame(&task_http, &task_cfg, worker_id, &frame).await;
                    task_total.fetch_add(1, Ordering::Relaxed);
                    task_lat.fetch_add(result.usage.latency_ms, Ordering::Relaxed);
                    if matches!(result.outcome, WorkerOutcome::ExecutionError { .. }) {
                        task_errors.fetch_add(1, Ordering::Relaxed);
                    }
                    let _ = task_http.post(&task_result_url).json(&result).send().await;
                    task_active.fetch_sub(1, Ordering::Relaxed);
                    drop(permit);
                });
            }

            if chaos_kill.is_none() {
                while loop_active.load(Ordering::Relaxed) > 0 {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            }
        });

        Ok(Self {
            worker_id,
            kernel_url,
            http,
            drain_mode,
            shutdown_tx,
            loop_handle,
            hb_handle,
        })
    }

    pub async fn shutdown(self) {
        self.drain_mode.store(true, Ordering::Relaxed);
        let _ = self.loop_handle.await;
        let _ = self.shutdown_tx.send(true);
        let _ = self.hb_handle.await;
        let _ = self
            .http
            .delete(format!("{}/v1/cores/{}", self.kernel_url, self.worker_id))
            .send()
            .await;
    }

    /// Stops waiting on a chaos-killed worker handle without deregistering it.
    pub async fn finish_killed(self) {
        let _ = self.shutdown_tx.send(true);
        let _ = self.loop_handle.await;
        let _ = self.hb_handle.await;
    }
}
