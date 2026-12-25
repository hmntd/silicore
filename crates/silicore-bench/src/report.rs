use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

/// Nearest-rank percentile over a slice of millisecond durations (`p` in `0.0..=100.0`).
pub fn percentile_u64(values: &[u64], pct: f64) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut sorted = values.to_vec();
    sorted.sort_unstable();
    let clamped = pct.clamp(0.0, 100.0);
    if clamped == 0.0 {
        return sorted[0];
    }
    let rank = ((clamped / 100.0) * sorted.len() as f64).ceil() as usize;
    let idx = rank.saturating_sub(1).min(sorted.len() - 1);
    sorted[idx]
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct LatencyPercentiles {
    pub p50: u64,
    pub p95: u64,
    pub p99: u64,
}

impl LatencyPercentiles {
    pub fn from_samples(samples: &[u64]) -> Self {
        Self {
            p50: percentile_u64(samples, 50.0),
            p95: percentile_u64(samples, 95.0),
            p99: percentile_u64(samples, 99.0),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HardwareProfile {
    pub os: String,
    pub kernel_cores: usize,
    pub redis_version: String,
    pub postgres_version: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SilicoreWorkloadMetrics {
    pub wall_time_ms: LatencyPercentiles,
    pub planner_tokens_mean: f64,
    pub routing_tokens_mean: u64,
    pub total_tokens_mean: f64,
    pub cost_usd_mean: f64,
    pub prompt_cache_hit_ratio: f64,
    pub cas_conflicts_total: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub core_utilization_during_io: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub silent_overwrites_total: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub core_evicted_seen: Option<bool>,
    pub rubric_accuracy: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BaselineWorkloadMetrics {
    pub wall_time_ms: LatencyPercentiles,
    pub routing_tokens_mean: f64,
    pub total_tokens_mean: f64,
    pub cost_usd_mean: f64,
    pub rubric_accuracy: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadDelta {
    pub speedup_p50: f64,
    pub token_reduction_pct: f64,
    pub cost_reduction_pct: f64,
    pub accuracy_parity_passed: bool,
}

impl WorkloadDelta {
    pub fn compute(sil: &SilicoreWorkloadMetrics, base: &BaselineWorkloadMetrics) -> Self {
        let speedup_p50 = if sil.wall_time_ms.p50 > 0 {
            round2(base.wall_time_ms.p50 as f64 / sil.wall_time_ms.p50 as f64)
        } else {
            0.0
        };
        let token_reduction_pct = if base.total_tokens_mean > 0.0 {
            round2(
                ((base.total_tokens_mean - sil.total_tokens_mean) / base.total_tokens_mean) * 100.0,
            )
        } else {
            0.0
        };
        let cost_reduction_pct = if base.cost_usd_mean > 0.0 {
            round2(((base.cost_usd_mean - sil.cost_usd_mean) / base.cost_usd_mean) * 100.0)
        } else {
            0.0
        };
        let accuracy_parity_passed = sil.rubric_accuracy + 0.02 >= base.rubric_accuracy;
        Self {
            speedup_p50,
            token_reduction_pct,
            cost_reduction_pct,
            accuracy_parity_passed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WorkloadReport {
    pub workload_id: String,
    pub silicore: SilicoreWorkloadMetrics,
    pub baseline: BaselineWorkloadMetrics,
    pub delta: WorkloadDelta,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BenchmarkReport {
    pub run_id: String,
    pub silicore_commit: String,
    pub mode: String,
    pub trials_per_workload: usize,
    pub hardware_profile: HardwareProfile,
    pub workloads: Vec<WorkloadReport>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct ThresholdCheck {
    pub name: String,
    pub workload: String,
    pub target: String,
    pub actual: String,
    pub passed: bool,
}

/// Evaluates all 7 `RFC-004 §4.4` acceptance thresholds present in `report`.
pub fn evaluate_thresholds(report: &BenchmarkReport) -> Vec<ThresholdCheck> {
    let mut checks = Vec::new();

    for w in &report.workloads {
        let id = w.workload_id.as_str();
        if matches!(id, "B1" | "B2") {
            checks.push(ThresholdCheck {
                name: "End-to-End p50 Speedup".to_owned(),
                workload: id.to_owned(),
                target: ">= 2.00x".to_owned(),
                actual: format!("{:.2}x", w.delta.speedup_p50),
                passed: w.delta.speedup_p50 >= 2.0,
            });
        }
        if matches!(id, "B1" | "B3") {
            checks.push(ThresholdCheck {
                name: "Total Token Reduction (incl. Planner)".to_owned(),
                workload: id.to_owned(),
                target: ">= 40.0%".to_owned(),
                actual: format!("{:.2}%", w.delta.token_reduction_pct),
                passed: w.delta.token_reduction_pct >= 40.0,
            });
        }
        if id == "B3" {
            checks.push(ThresholdCheck {
                name: "Total Inference Cost Reduction".to_owned(),
                workload: id.to_owned(),
                target: ">= 50.0%".to_owned(),
                actual: format!("{:.2}%", w.delta.cost_reduction_pct),
                passed: w.delta.cost_reduction_pct >= 50.0,
            });
        }

        checks.push(ThresholdCheck {
            name: "Post-Plan Routing Tokens".to_owned(),
            workload: id.to_owned(),
            target: "== 0".to_owned(),
            actual: w.silicore.routing_tokens_mean.to_string(),
            passed: w.silicore.routing_tokens_mean == 0,
        });

        if id == "B2" {
            let util = w.silicore.core_utilization_during_io.unwrap_or(0.0);
            checks.push(ThresholdCheck {
                name: "Core Utilization During I/O Stalls".to_owned(),
                workload: id.to_owned(),
                target: ">= 75.0%".to_owned(),
                actual: format!("{:.1}%", util * 100.0),
                passed: util >= 0.75,
            });
        }

        if id == "B4" {
            let overwrites = w.silicore.silent_overwrites_total.unwrap_or(u64::MAX);
            checks.push(ThresholdCheck {
                name: "Silent State Overwrites".to_owned(),
                workload: id.to_owned(),
                target: "== 0".to_owned(),
                actual: overwrites.to_string(),
                passed: overwrites == 0,
            });
        }

        checks.push(ThresholdCheck {
            name: "Accuracy Parity Gate (+-2%)".to_owned(),
            workload: id.to_owned(),
            target: "silicore + 0.02 >= baseline".to_owned(),
            actual: format!(
                "{:.2} vs {:.2}",
                w.silicore.rubric_accuracy, w.baseline.rubric_accuracy
            ),
            passed: w.delta.accuracy_parity_passed,
        });
    }

    checks
}

/// Renders a GitHub-flavored Markdown comparison scorecard and `RFC-004 §4.4` PASS/FAIL table.
pub fn render_markdown_scorecard(report: &BenchmarkReport) -> String {
    let mut out = String::new();
    let _ = writeln!(out, "### Benchmark Scorecard (`{}`)", report.mode);
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "- **Run ID:** `{}`\n- **Commit:** `{}`\n- **Trials / Workload:** `{}`\n- **Hardware:** {} (`{}` cores), Redis `{}`, PostgreSQL `{}`",
        report.run_id,
        report.silicore_commit,
        report.trials_per_workload,
        report.hardware_profile.os,
        report.hardware_profile.kernel_cores,
        report.hardware_profile.redis_version,
        report.hardware_profile.postgres_version
    );
    let _ = writeln!(out);
    let _ = writeln!(
        out,
        "| Workload | Silicore p50 (ms) | Baseline p50 (ms) | Speedup | Silicore Tokens (Planner) | Baseline Tokens | Token Δ | Silicore Cost | Baseline Cost | Cost Δ | Routing Tok | Accuracy (S / B) |"
    );
    let _ = writeln!(
        out,
        "| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | :---: |"
    );
    for w in &report.workloads {
        let _ = writeln!(
            out,
            "| **`{}`** | {} | {} | **{:.2}×** | {:.0} ({:.0}) | {:.0} | {:+.1}% | ${:.4} | ${:.4} | {:+.1}% | {} | {:.2} / {:.2} |",
            w.workload_id,
            w.silicore.wall_time_ms.p50,
            w.baseline.wall_time_ms.p50,
            w.delta.speedup_p50,
            w.silicore.total_tokens_mean,
            w.silicore.planner_tokens_mean,
            w.baseline.total_tokens_mean,
            -w.delta.token_reduction_pct,
            w.silicore.cost_usd_mean,
            w.baseline.cost_usd_mean,
            -w.delta.cost_reduction_pct,
            w.silicore.routing_tokens_mean,
            w.silicore.rubric_accuracy,
            w.baseline.rubric_accuracy,
        );
    }

    let _ = writeln!(out);
    let _ = writeln!(out, "#### `RFC-004 §4.4` Threshold Checks");
    let _ = writeln!(out);
    let _ = writeln!(out, "| Workload | Metric | Target | Actual | Status |");
    let _ = writeln!(out, "| :--- | :--- | :--- | :--- | :---: |");
    for c in evaluate_thresholds(report) {
        let _ = writeln!(
            out,
            "| `{}` | {} | `{}` | `{}` | {} |",
            c.workload,
            c.name,
            c.target,
            c.actual,
            if c.passed { "PASS" } else { "FAIL" }
        );
    }
    out
}

fn round2(v: f64) -> f64 {
    (v * 100.0).round() / 100.0
}
