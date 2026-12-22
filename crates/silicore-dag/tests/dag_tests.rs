use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use serde_json::{Value, json};
use silicore_dag::{
    CapabilityClass, DagValidationError, GlobalBudget, MemorySliceRef, RetryPolicy, TaskDag,
    TaskNode, TaskState, validate_dag,
};
use uuid::Uuid;

fn load_schema(name: &str) -> Value {
    let path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../../schemas")
        .join(name);
    let raw = fs::read_to_string(&path).expect("schema file should exist");
    serde_json::from_str(&raw).expect("schema should be valid JSON")
}

fn rfc001_example_dag() -> TaskDag {
    TaskDag {
        job_id: Uuid::parse_str("019b4a10-7c2e-7000-8000-000000000001").unwrap(),
        goal: "Audit repository dependencies for CVEs and generate a prioritized upgrade patch plan."
            .to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 45_000,
            max_wall_time_ms: 120_000,
            max_cost_usd: 0.25,
        },
        nodes: vec![
            TaskNode {
                id: "fetch_manifests".to_owned(),
                capability: CapabilityClass::McpIo,
                priority: 180,
                depends_on: vec![],
                instruction: "Read Cargo.toml, Cargo.lock, and package.json via the filesystem MCP server and extract exact dependency versions.".to_owned(),
                memory_reads: vec![],
                memory_writes: vec!["deps.manifest_summary".to_owned()],
                mcp_permissions: vec![
                    "filesystem:read_file".to_owned(),
                    "filesystem:list_directory".to_owned(),
                ],
                timeout_ms: 10_000,
                retry_policy: RetryPolicy {
                    max_attempts: 2,
                    backoff_ms: 250,
                    escalate_capability: None,
                },
            },
            TaskNode {
                id: "query_advisories".to_owned(),
                capability: CapabilityClass::FastExtract,
                priority: 150,
                depends_on: vec!["fetch_manifests".to_owned()],
                instruction: "Cross-reference extracted dependencies against advisory feeds and output structured CVE records.".to_owned(),
                memory_reads: vec![MemorySliceRef {
                    key: "deps.manifest_summary".to_owned(),
                    max_tokens: 4000,
                    required: true,
                }],
                memory_writes: vec!["security.cve_findings".to_owned()],
                mcp_permissions: vec!["osv_api:query_batch".to_owned()],
                timeout_ms: 15_000,
                retry_policy: RetryPolicy {
                    max_attempts: 3,
                    backoff_ms: 500,
                    escalate_capability: Some(CapabilityClass::Reasoning),
                },
            },
            TaskNode {
                id: "synthesize_upgrade_plan".to_owned(),
                capability: CapabilityClass::Reasoning,
                priority: 120,
                depends_on: vec![
                    "fetch_manifests".to_owned(),
                    "query_advisories".to_owned(),
                ],
                instruction: "Produce a minimal, breaking-change-aware upgrade sequence ranked by CVSS severity.".to_owned(),
                memory_reads: vec![
                    MemorySliceRef {
                        key: "deps.manifest_summary".to_owned(),
                        max_tokens: 3000,
                        required: true,
                    },
                    MemorySliceRef {
                        key: "security.cve_findings".to_owned(),
                        max_tokens: 6000,
                        required: true,
                    },
                ],
                memory_writes: vec!["report.upgrade_plan".to_owned()],
                mcp_permissions: vec![],
                timeout_ms: 45_000,
                retry_policy: RetryPolicy {
                    max_attempts: 2,
                    backoff_ms: 1000,
                    escalate_capability: None,
                },
            },
        ],
    }
}

fn minimal_node(id: &str, depends_on: Vec<&str>) -> TaskNode {
    TaskNode {
        id: id.to_owned(),
        capability: CapabilityClass::FastExtract,
        priority: 100,
        depends_on: depends_on.into_iter().map(str::to_owned).collect(),
        instruction: "Do work".to_owned(),
        memory_reads: vec![],
        memory_writes: vec![],
        mcp_permissions: vec![],
        timeout_ms: 30_000,
        retry_policy: RetryPolicy::default(),
    }
}

#[test]
fn task_dag_conforms_to_json_schema() {
    let schema = load_schema("task-dag.schema.json");
    let validator = jsonschema::draft202012::options()
        .should_validate_formats(true)
        .build(&schema)
        .expect("task-dag schema should compile");

    let dag = rfc001_example_dag();
    let instance = serde_json::to_value(&dag).expect("serialize TaskDag");
    let errors: Vec<String> = validator
        .iter_errors(&instance)
        .map(|e| e.to_string())
        .collect();
    assert!(errors.is_empty(), "schema errors: {errors:#?}");

    let mut dag_with_ctx = dag;
    dag_with_ctx
        .initial_context
        .insert("input.repo_path".to_owned(), json!("/workspace/repo"));
    let instance_ctx = serde_json::to_value(&dag_with_ctx).expect("serialize TaskDag with ctx");
    let ctx_errors: Vec<String> = validator
        .iter_errors(&instance_ctx)
        .map(|e| e.to_string())
        .collect();
    assert!(ctx_errors.is_empty(), "schema errors: {ctx_errors:#?}");
}

#[test]
fn task_dag_defaults_deserialize_correctly() {
    let raw = json!({
        "job_id": "019b4a10-7c2e-7000-8000-000000000002",
        "goal": "Check defaults",
        "global_budget": {
            "max_tokens": 1000,
            "max_wall_time_ms": 5000,
            "max_cost_usd": 0.05
        },
        "nodes": [{
            "id": "step_1",
            "capability": "reasoning",
            "priority": 100,
            "depends_on": [],
            "instruction": "Execute step 1",
            "memory_reads": [{ "key": "seed.data", "max_tokens": 128 }],
            "memory_writes": ["out.result"],
            "timeout_ms": 30000
        }]
    });
    let dag: TaskDag = serde_json::from_value(raw).expect("deserialize defaults");
    assert!(dag.initial_context.is_empty());
    assert!(dag.nodes[0].memory_reads[0].required);
    assert!(dag.nodes[0].mcp_permissions.is_empty());
    assert_eq!(dag.nodes[0].retry_policy.max_attempts, 2);
    assert_eq!(dag.nodes[0].retry_policy.backoff_ms, 500);
    assert_eq!(dag.nodes[0].retry_policy.escalate_capability, None);
}

#[test]
fn enum_casing_matches_spec() {
    assert_eq!(
        serde_json::to_value(CapabilityClass::McpIo).unwrap(),
        json!("mcp_io")
    );
    assert_eq!(
        serde_json::to_value(TaskState::SuspendedIo).unwrap(),
        json!("SUSPENDED_IO")
    );
    assert_eq!(
        serde_json::to_value(TaskState::RetryWait).unwrap(),
        json!("RETRY_WAIT")
    );
}

#[test]
fn valid_rfc001_dag_returns_expected_topological_order() {
    let dag = rfc001_example_dag();
    let order = validate_dag(&dag).expect("RFC-001 example DAG should be valid");
    assert_eq!(
        order,
        vec![
            "fetch_manifests".to_owned(),
            "query_advisories".to_owned(),
            "synthesize_upgrade_plan".to_owned(),
        ]
    );
}

#[test]
fn detects_cycle() {
    let dag = TaskDag {
        job_id: Uuid::now_v7(),
        goal: "Cycle test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 5000,
            max_cost_usd: 0.1,
        },
        nodes: vec![minimal_node("a", vec!["b"]), minimal_node("b", vec!["a"])],
    };

    match validate_dag(&dag) {
        Err(DagValidationError::CycleDetected { nodes }) => {
            assert!(nodes.contains(&"a".to_owned()));
            assert!(nodes.contains(&"b".to_owned()));
        }
        other => panic!("expected CycleDetected, got {other:?}"),
    }
}

#[test]
fn rejects_missing_dependency() {
    let dag = TaskDag {
        job_id: Uuid::now_v7(),
        goal: "Unknown dep test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 5000,
            max_cost_usd: 0.1,
        },
        nodes: vec![minimal_node("child", vec!["missing_parent"])],
    };

    assert_eq!(
        validate_dag(&dag),
        Err(DagValidationError::UnknownDependency {
            node_id: "child".to_owned(),
            dependency: "missing_parent".to_owned(),
        })
    );
}

#[test]
fn rejects_duplicate_node_id() {
    let dag = TaskDag {
        job_id: Uuid::now_v7(),
        goal: "Duplicate id test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 5000,
            max_cost_usd: 0.1,
        },
        nodes: vec![minimal_node("dup", vec![]), minimal_node("dup", vec![])],
    };

    assert_eq!(
        validate_dag(&dag),
        Err(DagValidationError::DuplicateNodeId("dup".to_owned()))
    );
}

#[test]
fn rejects_invalid_budget() {
    let mut dag = rfc001_example_dag();
    dag.global_budget.max_tokens = 99;
    assert!(matches!(
        validate_dag(&dag),
        Err(DagValidationError::InvalidBudget {
            field: "max_tokens",
            ..
        })
    ));

    let mut dag = rfc001_example_dag();
    dag.global_budget.max_wall_time_ms = 500;
    assert!(matches!(
        validate_dag(&dag),
        Err(DagValidationError::InvalidBudget {
            field: "max_wall_time_ms",
            ..
        })
    ));

    let mut dag = rfc001_example_dag();
    dag.global_budget.max_cost_usd = f64::NAN;
    assert!(matches!(
        validate_dag(&dag),
        Err(DagValidationError::InvalidBudget {
            field: "max_cost_usd",
            ..
        })
    ));
}

#[test]
fn rejects_unresolved_required_memory_read() {
    let mut node = minimal_node("consumer", vec![]);
    node.memory_reads.push(MemorySliceRef {
        key: "ghost.artifact".to_owned(),
        max_tokens: 256,
        required: true,
    });

    let dag = TaskDag {
        job_id: Uuid::now_v7(),
        goal: "Unresolved read test".to_owned(),
        initial_context: BTreeMap::new(),
        global_budget: GlobalBudget {
            max_tokens: 1000,
            max_wall_time_ms: 5000,
            max_cost_usd: 0.1,
        },
        nodes: vec![node],
    };

    assert_eq!(
        validate_dag(&dag),
        Err(DagValidationError::UnresolvedMemoryRead {
            node_id: "consumer".to_owned(),
            key: "ghost.artifact".to_owned(),
        })
    );
}

#[test]
fn allows_optional_missing_read_and_initial_context_and_transitive_ancestor() {
    let mut root = minimal_node("root", vec![]);
    root.memory_reads.push(MemorySliceRef {
        key: "seed.cfg".to_owned(),
        max_tokens: 128,
        required: true,
    });
    root.memory_reads.push(MemorySliceRef {
        key: "optional.hint".to_owned(),
        max_tokens: 128,
        required: false,
    });
    root.memory_writes.push("stage1.out".to_owned());

    let middle = minimal_node("middle", vec!["root"]);

    let mut leaf = minimal_node("leaf", vec!["middle"]);
    leaf.memory_reads.push(MemorySliceRef {
        key: "stage1.out".to_owned(),
        max_tokens: 256,
        required: true,
    });

    let mut initial_context = BTreeMap::new();
    initial_context.insert("seed.cfg".to_owned(), json!({"env": "test"}));

    let dag = TaskDag {
        job_id: Uuid::now_v7(),
        goal: "Transitive memory test".to_owned(),
        initial_context,
        global_budget: GlobalBudget {
            max_tokens: 5000,
            max_wall_time_ms: 10_000,
            max_cost_usd: 0.1,
        },
        nodes: vec![root, middle, leaf],
    };

    let order = validate_dag(&dag).expect("DAG should be valid");
    assert_eq!(order, vec!["root", "middle", "leaf"]);
}
