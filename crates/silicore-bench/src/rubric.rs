use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Structured audit document fixture for Workload `B1`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B1DocFixture {
    pub id: String,
    pub service: String,
    pub severity: String,
    pub findings_count: u64,
    pub summary: String,
}

/// Slow MCP I/O task fixture for Workload `B2`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B2IoFixture {
    pub id: String,
    pub delay_ms: u64,
    pub text: String,
}

/// Pure-compute fast extraction task fixture for Workload `B2`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B2FastFixture {
    pub id: String,
    pub tag: String,
    pub score: u64,
    pub payload: String,
}

/// Classification record fixture for Workload `B3`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B3RecordFixture {
    pub id: String,
    pub cohort: String,
    pub expected_label: String,
    pub body: String,
}

/// Expected cohort synthesis decision for Workload `B3`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B3CohortFixture {
    pub cohort: String,
    pub expected_decision: String,
    pub record_ids: Vec<String>,
}

/// Parallel branch entry fixture for Workload `B4`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct B4BranchFixture {
    pub branch_id: String,
    pub echo_token: String,
}

/// Deterministic 12-document fixture set for Workload `B1` (Wide Fan-Out / Fan-In Audit).
pub fn b1_fixtures() -> Vec<B1DocFixture> {
    let severities = ["critical", "high", "medium", "low"];
    let services = [
        "auth-gateway",
        "billing-ledger",
        "search-index",
        "edge-proxy",
        "session-store",
        "metrics-ingest",
        "webhook-relay",
        "artifact-cdn",
        "policy-engine",
        "quota-service",
        "audit-logger",
        "key-rotator",
    ];
    (1..=12)
        .map(|i| {
            let id = format!("doc.{i:02}");
            let service = services[i - 1].to_owned();
            let severity = severities[(i - 1) % severities.len()].to_owned();
            let findings_count = ((i * 3) % 7 + 1) as u64;
            let detail = "control-plane invariant verification covering TLS rotation, input validation, least-privilege IAM bindings, and bounded queue backpressure across regional shards. ".repeat(3);
            B1DocFixture {
                id,
                service: service.clone(),
                severity: severity.clone(),
                findings_count,
                summary: format!(
                    "Audit dossier for {service} (severity={severity}, findings={findings_count}): {detail}"
                ),
            }
        })
        .collect()
}

/// Computes ground-truth expected totals for `B1`.
pub fn b1_expected() -> (BTreeSet<String>, u64, BTreeMap<String, u64>) {
    let docs = b1_fixtures();
    let mut ids = BTreeSet::new();
    let mut total = 0u64;
    let mut counts: BTreeMap<String, u64> = BTreeMap::new();
    for d in docs {
        ids.insert(d.id);
        total += d.findings_count;
        *counts.entry(d.severity).or_insert(0) += 1;
    }
    (ids, total, counts)
}

/// Scores a `B1` final report JSON in `0.0..=1.0`.
pub fn score_b1(output: &Value) -> f64 {
    let (expected_ids, expected_total, expected_counts) = b1_expected();
    let mut checks_passed = 0u64;
    let total_checks = expected_ids.len() as u64 + 1 + expected_counts.len() as u64;

    let actual_ids: BTreeSet<String> = output
        .get("audited_ids")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(Value::as_str)
                .map(str::to_owned)
                .collect()
        })
        .unwrap_or_default();
    for id in &expected_ids {
        if actual_ids.contains(id) {
            checks_passed += 1;
        }
    }

    if output.get("total_findings").and_then(Value::as_u64) == Some(expected_total) {
        checks_passed += 1;
    }

    let sev_map = output.get("severity_counts").and_then(Value::as_object);
    for (sev, expected_count) in &expected_counts {
        if sev_map.and_then(|m| m.get(sev)).and_then(Value::as_u64) == Some(*expected_count) {
            checks_passed += 1;
        }
    }

    checks_passed as f64 / total_checks as f64
}

/// Deterministic fixture set for Workload `B2` (8 slow MCP I/O + 8 fast compute tasks).
pub fn b2_fixtures() -> (Vec<B2IoFixture>, Vec<B2FastFixture>) {
    let io_items: Vec<B2IoFixture> = (1..=8)
        .map(|i| B2IoFixture {
            id: format!("io_{i:02}"),
            delay_ms: 2800 + ((i - 1) * 50) as u64,
            text: format!("b2-mcp-payload-{i:02}-verified"),
        })
        .collect();

    let tags = ["alpha", "beta", "gamma", "delta"];
    let fast_items: Vec<B2FastFixture> = (1..=8)
        .map(|i| {
            let tag = tags[(i - 1) % tags.len()].to_owned();
            B2FastFixture {
                id: format!("fast_{i:02}"),
                tag: tag.clone(),
                score: (i * 11) as u64,
                payload: format!(
                    "Compute extraction shard {i:02} tagged={tag} score={} checksum=h{i:02}x9",
                    i * 11
                ),
            }
        })
        .collect();

    (io_items, fast_items)
}

/// Scores a `B2` final report JSON in `0.0..=1.0`.
pub fn score_b2(output: &Value) -> f64 {
    let (io_items, fast_items) = b2_fixtures();
    let total_checks = (io_items.len() + fast_items.len()) as u64;
    let mut passed = 0u64;

    let io_map = output.get("io_results").and_then(Value::as_object);
    for item in &io_items {
        if io_map.and_then(|m| m.get(&item.id)).and_then(Value::as_str) == Some(item.text.as_str())
        {
            passed += 1;
        }
    }

    let fast_map = output.get("fast_results").and_then(Value::as_object);
    for item in &fast_items {
        let entry = fast_map.and_then(|m| m.get(&item.id));
        let tag_ok =
            entry.and_then(|e| e.get("tag")).and_then(Value::as_str) == Some(item.tag.as_str());
        let score_ok =
            entry.and_then(|e| e.get("score")).and_then(Value::as_u64) == Some(item.score);
        if tag_ok && score_ok {
            passed += 1;
        }
    }

    passed as f64 / total_checks as f64
}

/// Deterministic fixture set for Workload `B3` (16 `fast_extract` + 4 `reasoning`).
pub fn b3_fixtures() -> (Vec<B3RecordFixture>, Vec<B3CohortFixture>) {
    let labels = ["security", "performance", "reliability", "compliance"];
    let decisions = [
        "escalate_patch",
        "tune_pool",
        "add_circuit_breaker",
        "archive_audit",
    ];
    let mut records = Vec::with_capacity(16);
    let mut cohorts = Vec::with_capacity(4);

    for c in 1..=4 {
        let cohort_name = format!("cohort_{c}");
        let label = labels[c - 1];
        let mut rids = Vec::with_capacity(4);
        for j in 1..=4 {
            let idx = (c - 1) * 4 + j;
            let id = format!("rec.{idx:02}");
            rids.push(id.clone());
            let body = "telemetry sample captured across heterogeneous worker nodes with strict schema contracts and deterministic scheduling invariants. ".repeat(3);
            records.push(B3RecordFixture {
                id,
                cohort: cohort_name.clone(),
                expected_label: label.to_owned(),
                body: format!("Record {idx:02} domain={label} cohort={cohort_name}: {body}"),
            });
        }
        cohorts.push(B3CohortFixture {
            cohort: cohort_name,
            expected_decision: decisions[c - 1].to_owned(),
            record_ids: rids,
        });
    }

    (records, cohorts)
}

/// Scores a `B3` final report JSON in `0.0..=1.0`.
pub fn score_b3(output: &Value) -> f64 {
    let (records, cohorts) = b3_fixtures();
    let total_checks = (records.len() + cohorts.len()) as u64;
    let mut passed = 0u64;

    let class_map = output.get("classifications").and_then(Value::as_object);
    for rec in &records {
        if class_map
            .and_then(|m| m.get(&rec.id))
            .and_then(Value::as_str)
            == Some(rec.expected_label.as_str())
        {
            passed += 1;
        }
    }

    let dec_map = output.get("decisions").and_then(Value::as_object);
    for cohort in &cohorts {
        if dec_map
            .and_then(|m| m.get(&cohort.cohort))
            .and_then(Value::as_str)
            == Some(cohort.expected_decision.as_str())
        {
            passed += 1;
        }
    }

    passed as f64 / total_checks as f64
}

/// Deterministic fixture set for Workload `B4` (6 parallel branches + chaos).
pub fn b4_fixtures() -> Vec<B4BranchFixture> {
    (1..=6)
        .map(|i| B4BranchFixture {
            branch_id: format!("branch_{i}"),
            echo_token: format!("ledger-ack-{i:02}-ok"),
        })
        .collect()
}

/// Scores a `B4` final report JSON in `0.0..=1.0` and returns `(score, unique_branches_present)`.
pub fn score_b4(output: &Value) -> (f64, usize) {
    let fixtures = b4_fixtures();
    let entries = output.get("entries").and_then(Value::as_object);
    let mut matched = 0usize;
    for f in &fixtures {
        if entries
            .and_then(|m| m.get(&f.branch_id))
            .and_then(Value::as_str)
            == Some(f.echo_token.as_str())
        {
            matched += 1;
        }
    }
    let count_ok = output
        .get("branch_count")
        .and_then(Value::as_u64)
        .is_some_and(|c| c as usize == fixtures.len());
    let total_checks = fixtures.len() + 1;
    let passed = matched + usize::from(count_ok);
    (passed as f64 / total_checks as f64, matched)
}
