use std::collections::BTreeMap;
use std::fmt::Write;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use silicore_dag::CapabilityClass;

/// Lock-free kernel metrics registry exposing all 7 RFC-004 derived metrics plus
/// telemetry backpressure health in Prometheus text exposition format (`0.0.4`).
#[derive(Debug, Default)]
pub struct KernelMetrics {
    dispatch_overhead_us_total: AtomicU64,
    l1_assemble_us_total: AtomicU64,
    cas_commit_us_total: AtomicU64,
    job_wall_time_ms_total: AtomicU64,

    suspended_io_active: AtomicU64,
    suspended_io_ms_total: AtomicU64,
    core_busy_during_suspended_io_ms_total: AtomicU64,

    prompt_tokens_total: AtomicU64,
    cached_tokens_total: AtomicU64,

    l3_reads_total: AtomicU64,
    ram_page_ins_total: AtomicU64,

    l3_cas_attempts_total: AtomicU64,
    l3_cas_conflicts_total: AtomicU64,

    telemetry_dropped_total: AtomicU64,
}

impl KernelMetrics {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn record_dispatch_overhead(&self, d: Duration) {
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        self.dispatch_overhead_us_total
            .fetch_add(us, Ordering::Relaxed);
    }

    pub fn record_l1_assemble(&self, d: Duration) {
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        self.l1_assemble_us_total.fetch_add(us, Ordering::Relaxed);
    }

    pub fn record_cas_commit(&self, d: Duration, conflict: bool) {
        let us = u64::try_from(d.as_micros()).unwrap_or(u64::MAX);
        self.cas_commit_us_total.fetch_add(us, Ordering::Relaxed);
        self.l3_cas_attempts_total.fetch_add(1, Ordering::Relaxed);
        if conflict {
            self.l3_cas_conflicts_total.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub fn record_job_wall_time_ms(&self, wall_ms: u64) {
        self.job_wall_time_ms_total
            .fetch_add(wall_ms, Ordering::Relaxed);
    }

    pub fn inc_suspended_io_active(&self) {
        self.suspended_io_active.fetch_add(1, Ordering::Relaxed);
    }

    pub fn dec_suspended_io_active(&self) {
        let _ = self
            .suspended_io_active
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |v| {
                Some(v.saturating_sub(1))
            });
    }

    pub fn record_suspended_io_duration_ms(&self, ms: u64) {
        self.suspended_io_ms_total.fetch_add(ms, Ordering::Relaxed);
    }

    pub fn record_core_task_latency_ms(&self, ms: u64) {
        if self.suspended_io_active.load(Ordering::Relaxed) > 0 {
            self.core_busy_during_suspended_io_ms_total
                .fetch_add(ms, Ordering::Relaxed);
        }
    }

    pub fn record_prompt_tokens(&self, prompt_tokens: u64, cached_tokens: u64) {
        self.prompt_tokens_total
            .fetch_add(prompt_tokens, Ordering::Relaxed);
        self.cached_tokens_total
            .fetch_add(cached_tokens.min(prompt_tokens), Ordering::Relaxed);
    }

    pub fn record_l3_reads(&self, count: u64) {
        self.l3_reads_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_ram_page_ins(&self, count: u64) {
        self.ram_page_ins_total.fetch_add(count, Ordering::Relaxed);
    }

    pub fn record_telemetry_dropped(&self) {
        self.telemetry_dropped_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn telemetry_dropped_total(&self) -> u64 {
        self.telemetry_dropped_total.load(Ordering::Relaxed)
    }

    pub fn sched_overhead_ratio(&self) -> f64 {
        let wall_ms = self.job_wall_time_ms_total.load(Ordering::Relaxed);
        if wall_ms == 0 {
            return 0.0;
        }
        let overhead_us = self
            .dispatch_overhead_us_total
            .load(Ordering::Relaxed)
            .saturating_add(self.l1_assemble_us_total.load(Ordering::Relaxed))
            .saturating_add(self.cas_commit_us_total.load(Ordering::Relaxed));
        sanitize_ratio((overhead_us as f64) / ((wall_ms as f64) * 1000.0))
    }

    pub fn smt_io_hiding_ratio(&self) -> f64 {
        let suspended_ms = self.suspended_io_ms_total.load(Ordering::Relaxed);
        if suspended_ms == 0 {
            return 0.0;
        }
        let busy_ms = self
            .core_busy_during_suspended_io_ms_total
            .load(Ordering::Relaxed);
        sanitize_ratio((busy_ms as f64) / (suspended_ms as f64)).clamp(0.0, 1.0)
    }

    pub fn prompt_cache_hit_ratio(&self) -> f64 {
        let prompt = self.prompt_tokens_total.load(Ordering::Relaxed);
        if prompt == 0 {
            return 0.0;
        }
        let cached = self.cached_tokens_total.load(Ordering::Relaxed);
        sanitize_ratio((cached as f64) / (prompt as f64)).clamp(0.0, 1.0)
    }

    pub fn l3_hit_ratio(&self) -> f64 {
        let l3 = self.l3_reads_total.load(Ordering::Relaxed);
        let ram = self.ram_page_ins_total.load(Ordering::Relaxed);
        let denom = l3.saturating_add(ram);
        if denom == 0 {
            return 0.0;
        }
        sanitize_ratio((l3 as f64) / (denom as f64)).clamp(0.0, 1.0)
    }

    pub fn cas_conflict_rate(&self) -> f64 {
        let attempts = self.l3_cas_attempts_total.load(Ordering::Relaxed);
        if attempts == 0 {
            return 0.0;
        }
        let conflicts = self.l3_cas_conflicts_total.load(Ordering::Relaxed);
        sanitize_ratio((conflicts as f64) / (attempts as f64)).clamp(0.0, 1.0)
    }

    pub const fn routing_tokens_total(&self) -> u64 {
        0
    }

    /// Renders all RFC-004 derived kernel metrics in Prometheus exposition format (`0.0.4`).
    pub fn render_prometheus(&self, core_util_by_cap: &BTreeMap<CapabilityClass, f64>) -> String {
        let mut out = String::with_capacity(1024);

        let _ = writeln!(
            out,
            "# HELP silicore_sched_overhead_ratio Ratio of deterministic kernel scheduling, L1 assembly, and CAS commit time to total job wall time."
        );
        let _ = writeln!(out, "# TYPE silicore_sched_overhead_ratio gauge");
        let _ = writeln!(
            out,
            "silicore_sched_overhead_ratio {:.6}",
            self.sched_overhead_ratio()
        );

        let _ = writeln!(
            out,
            "# HELP silicore_core_utilization_ratio Active threads divided by max concurrent threads per capability pool."
        );
        let _ = writeln!(out, "# TYPE silicore_core_utilization_ratio gauge");
        for cap in CapabilityClass::ALL {
            let ratio = core_util_by_cap
                .get(&cap)
                .copied()
                .map(|r| sanitize_ratio(r).clamp(0.0, 1.0))
                .unwrap_or(0.0);
            let _ = writeln!(
                out,
                "silicore_core_utilization_ratio{{capability=\"{}\"}} {:.6}",
                cap.as_str(),
                ratio
            );
        }

        let _ = writeln!(
            out,
            "# HELP silicore_smt_io_hiding_ratio Fraction of SUSPENDED_IO wait time overlapped by active core compute."
        );
        let _ = writeln!(out, "# TYPE silicore_smt_io_hiding_ratio gauge");
        let _ = writeln!(
            out,
            "silicore_smt_io_hiding_ratio {:.6}",
            self.smt_io_hiding_ratio()
        );

        let _ = writeln!(
            out,
            "# HELP silicore_prompt_cache_hit_ratio Ratio of cached prompt tokens to total prompt tokens."
        );
        let _ = writeln!(out, "# TYPE silicore_prompt_cache_hit_ratio gauge");
        let _ = writeln!(
            out,
            "silicore_prompt_cache_hit_ratio {:.6}",
            self.prompt_cache_hit_ratio()
        );

        let _ = writeln!(
            out,
            "# HELP silicore_l3_hit_ratio Ratio of inline Redis L3 reads to total L3 + PostgreSQL RAM page-in reads."
        );
        let _ = writeln!(out, "# TYPE silicore_l3_hit_ratio gauge");
        let _ = writeln!(out, "silicore_l3_hit_ratio {:.6}", self.l3_hit_ratio());

        let _ = writeln!(
            out,
            "# HELP silicore_cas_conflict_rate Ratio of L3 CAS commit conflicts to total CAS attempts."
        );
        let _ = writeln!(out, "# TYPE silicore_cas_conflict_rate gauge");
        let _ = writeln!(
            out,
            "silicore_cas_conflict_rate {:.6}",
            self.cas_conflict_rate()
        );

        let _ = writeln!(
            out,
            "# HELP silicore_routing_tokens_total Cumulative tokens spent on scheduling after DAG compilation (invariant: always 0)."
        );
        let _ = writeln!(out, "# TYPE silicore_routing_tokens_total counter");
        let _ = writeln!(
            out,
            "silicore_routing_tokens_total {}",
            self.routing_tokens_total()
        );

        let _ = writeln!(
            out,
            "# HELP silicore_telemetry_dropped_total Telemetry events dropped because the bounded emitter channel was saturated or closed."
        );
        let _ = writeln!(out, "# TYPE silicore_telemetry_dropped_total counter");
        let _ = writeln!(
            out,
            "silicore_telemetry_dropped_total {}",
            self.telemetry_dropped_total()
        );

        out
    }
}

fn sanitize_ratio(v: f64) -> f64 {
    if v.is_finite() && v >= 0.0 { v } else { 0.0 }
}
