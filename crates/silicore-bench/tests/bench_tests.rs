use std::collections::BTreeMap;

use serde_json::{Value, json};
use silicore_bench::{
    BaselineWorkloadMetrics, BenchmarkReport, HardwareProfile, LatencyPercentiles,
    SilicoreWorkloadMetrics, WorkloadDelta, WorkloadReport, b1_expected, b1_fixtures, b2_fixtures,
    b3_fixtures, b4_fixtures, evaluate_thresholds, percentile_u64, render_markdown_scorecard,
    score_b1, score_b2, score_b3, score_b4,
};

fn sample_report(sil_acc: f64, base_acc: f64, overwrites: u64, io_util: f64) -> BenchmarkReport {
    let make_workload = |id: &str,
                         s_p50: u64,
                         b_p50: u64,
                         s_tok: f64,
                         b_tok: f64,
                         s_cost: f64,
                         b_cost: f64,
                         routing: u64,
                         util: Option<f64>,
                         ow: Option<u64>| {
        let sil = SilicoreWorkloadMetrics {
            wall_time_ms: LatencyPercentiles {
                p50: s_p50,
                p95: s_p50 + 100,
                p99: s_p50 + 200,
            },
            planner_tokens_mean: 1000.0,
            routing_tokens_mean: routing,
            total_tokens_mean: s_tok,
            cost_usd_mean: s_cost,
            prompt_cache_hit_ratio: 0.42,
            cas_conflicts_total: u64::from(id == "B4") * 3,
            core_utilization_during_io: util,
            silent_overwrites_total: ow,
            core_evicted_seen: (id == "B4").then_some(true),
            rubric_accuracy: sil_acc,
        };
        let base = BaselineWorkloadMetrics {
            wall_time_ms: LatencyPercentiles {
                p50: b_p50,
                p95: b_p50 + 200,
                p99: b_p50 + 300,
            },
            routing_tokens_mean: 5000.0,
            total_tokens_mean: b_tok,
            cost_usd_mean: b_cost,
            rubric_accuracy: base_acc,
        };
        let delta = WorkloadDelta::compute(&sil, &base);
        WorkloadReport {
            workload_id: id.to_owned(),
            silicore: sil,
            baseline: base,
            delta,
        }
    };

    BenchmarkReport {
        run_id: "019b5010-9c44-7000-8000-000000000007".to_owned(),
        silicore_commit: "abc1234".to_owned(),
        mode: "deterministic-mock".to_owned(),
        trials_per_workload: 3,
        hardware_profile: HardwareProfile {
            os: "linux x86_64".to_owned(),
            kernel_cores: 8,
            redis_version: "7.4".to_owned(),
            postgres_version: "17".to_owned(),
        },
        workloads: vec![
            make_workload(
                "B1", 1000, 3000, 10000.0, 25000.0, 0.02, 0.09, 0, None, None,
            ),
            make_workload(
                "B2",
                2800,
                6800,
                8000.0,
                10000.0,
                0.02,
                0.05,
                0,
                Some(io_util),
                None,
            ),
            make_workload(
                "B3", 1200, 3200, 12000.0, 30000.0, 0.02, 0.10, 0, None, None,
            ),
            make_workload(
                "B4",
                7500,
                1500,
                9000.0,
                11000.0,
                0.02,
                0.04,
                0,
                None,
                Some(overwrites),
            ),
        ],
    }
}

#[test]
fn percentile_and_delta_math() {
    assert_eq!(percentile_u64(&[], 50.0), 0);
    let samples = [500, 100, 300, 200, 400];
    assert_eq!(percentile_u64(&samples, 50.0), 300);
    assert_eq!(percentile_u64(&samples, 95.0), 500);
    assert_eq!(percentile_u64(&samples, 99.0), 500);

    let report = sample_report(1.0, 1.0, 0, 0.85);
    let b1 = &report.workloads[0];
    assert_eq!(b1.delta.speedup_p50, 3.0);
    assert_eq!(b1.delta.token_reduction_pct, 60.0);
    assert_eq!(b1.delta.cost_reduction_pct, 77.78);
    assert!(b1.delta.accuracy_parity_passed);
}

#[test]
fn threshold_evaluator_passes_and_catches_parity_and_chaos_failures() {
    let passing = sample_report(1.0, 1.0, 0, 0.82);
    let checks = evaluate_thresholds(&passing);
    assert!(
        checks.iter().all(|c| c.passed),
        "unexpected failures: {checks:?}"
    );

    // Accuracy drop > 2% must fail Accuracy Parity Gate.
    let bad_acc = sample_report(0.95, 1.0, 0, 0.82);
    let checks = evaluate_thresholds(&bad_acc);
    assert!(
        checks
            .iter()
            .any(|c| c.name.contains("Accuracy Parity") && !c.passed)
    );

    // Silent overwrite or low IO utilization must fail.
    let bad_chaos = sample_report(1.0, 1.0, 1, 0.60);
    let checks = evaluate_thresholds(&bad_chaos);
    assert!(
        checks
            .iter()
            .any(|c| c.name == "Silent State Overwrites" && !c.passed)
    );
    assert!(
        checks
            .iter()
            .any(|c| c.name == "Core Utilization During I/O Stalls" && !c.passed)
    );
}

#[test]
fn rubrics_score_perfect_and_corrupted_outputs() {
    // B1
    let (ids, total, counts) = b1_expected();
    let perfect_b1 = json!({
        "audited_ids": ids.into_iter().collect::<Vec<_>>(),
        "total_findings": total,
        "severity_counts": counts,
    });
    assert_eq!(score_b1(&perfect_b1), 1.0);
    let corrupt_b1 =
        json!({ "audited_ids": ["doc.01"], "total_findings": 999, "severity_counts": {} });
    assert!(score_b1(&corrupt_b1) < 1.0);
    assert_eq!(b1_fixtures().len(), 12);

    // B2
    let (io_items, fast_items) = b2_fixtures();
    let mut io_map = serde_json::Map::new();
    for i in &io_items {
        io_map.insert(i.id.clone(), Value::String(i.text.clone()));
    }
    let mut fast_map = serde_json::Map::new();
    for f in &fast_items {
        fast_map.insert(f.id.clone(), json!({ "tag": f.tag, "score": f.score }));
    }
    assert_eq!(
        score_b2(&json!({ "io_results": io_map, "fast_results": fast_map })),
        1.0
    );
    assert!(score_b2(&json!({ "io_results": {}, "fast_results": {} })) < 1.0);

    // B3
    let (records, cohorts) = b3_fixtures();
    let mut cls = BTreeMap::new();
    for r in &records {
        cls.insert(r.id.clone(), r.expected_label.clone());
    }
    let mut dec = BTreeMap::new();
    for c in &cohorts {
        dec.insert(c.cohort.clone(), c.expected_decision.clone());
    }
    assert_eq!(
        score_b3(&json!({ "classifications": cls, "decisions": dec })),
        1.0
    );
    assert!(score_b3(&json!({ "classifications": {}, "decisions": {} })) < 1.0);

    // B4
    let mut entries = BTreeMap::new();
    for f in b4_fixtures() {
        entries.insert(f.branch_id, f.echo_token);
    }
    let (s, matched) = score_b4(&json!({ "entries": entries, "branch_count": 6 }));
    assert_eq!(s, 1.0);
    assert_eq!(matched, 6);
    let (s_bad, matched_bad) = score_b4(&json!({ "entries": {}, "branch_count": 0 }));
    assert!(s_bad < 1.0);
    assert_eq!(matched_bad, 0);
}

#[test]
fn report_json_and_markdown_match_rfc004_shape() {
    let report = sample_report(1.0, 1.0, 0, 0.85);
    let json_val = serde_json::to_value(&report).expect("serialize report");
    for key in [
        "run_id",
        "silicore_commit",
        "mode",
        "trials_per_workload",
        "hardware_profile",
        "workloads",
    ] {
        assert!(json_val.get(key).is_some(), "missing key {key}");
    }
    let w0 = &json_val["workloads"][0];
    assert!(w0["silicore"]["planner_tokens_mean"].is_number());
    assert!(w0["silicore"]["routing_tokens_mean"].is_number());
    assert!(w0["baseline"]["routing_tokens_mean"].is_number());
    assert!(w0["delta"]["accuracy_parity_passed"].is_boolean());

    let md = render_markdown_scorecard(&report);
    assert!(md.contains("### Benchmark Scorecard (`deterministic-mock`)"));
    assert!(md.contains("#### `RFC-004 §4.4` Threshold Checks"));
    assert!(md.contains("| PASS |"));
}
