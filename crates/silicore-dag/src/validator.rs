use std::collections::{HashMap, HashSet, VecDeque};

use thiserror::Error;

use crate::schema::TaskDag;

#[derive(Debug, Clone, PartialEq, Error)]
pub enum DagValidationError {
    #[error("DAG goal must not be empty")]
    EmptyGoal,

    #[error("DAG must contain at least one task node")]
    EmptyNodes,

    #[error("invalid global_budget.{field}: {reason}")]
    InvalidBudget { field: &'static str, reason: String },

    #[error("invalid {field} identifier: {value:?}")]
    InvalidIdentifier { field: &'static str, value: String },

    #[error("invalid field {field} on node {node_id:?}: {reason}")]
    InvalidField {
        node_id: String,
        field: &'static str,
        reason: String,
    },

    #[error("duplicate node id: {0:?}")]
    DuplicateNodeId(String),

    #[error("duplicate entry {value:?} in {field} on node {node_id:?}")]
    DuplicateEntry {
        node_id: String,
        field: &'static str,
        value: String,
    },

    #[error("node {node_id:?} depends on unknown node {dependency:?}")]
    UnknownDependency { node_id: String, dependency: String },

    #[error("dependency cycle detected involving nodes: {nodes:?}")]
    CycleDetected { nodes: Vec<String> },

    #[error(
        "node {node_id:?} requires memory key {key:?} not produced by any upstream ancestor or initial_context"
    )]
    UnresolvedMemoryRead { node_id: String, key: String },
}

/// Matches `^[a-zA-Z0-9_-]+$`.
fn is_valid_node_id(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Matches `^[a-z0-9_.:-]+$`.
fn is_valid_artifact_key(s: &str) -> bool {
    !s.is_empty()
        && s.bytes().all(|b| {
            b.is_ascii_lowercase()
                || b.is_ascii_digit()
                || b == b'_'
                || b == b'.'
                || b == b':'
                || b == b'-'
        })
}

/// Matches `^[a-z0-9_-]+:[a-z0-9_*-]+$`.
fn is_valid_mcp_permission(s: &str) -> bool {
    let Some((server, tool)) = s.split_once(':') else {
        return false;
    };
    !server.is_empty()
        && !tool.is_empty()
        && !tool.contains(':')
        && server
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
        && tool.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'*' || b == b'-'
        })
}

/// Validates a `TaskDag` against all `RFC-001 §2.3` and `task-dag.schema.json` invariants.
///
/// On success, returns a deterministic topological execution order of node IDs.
pub fn validate_dag(dag: &TaskDag) -> Result<Vec<String>, DagValidationError> {
    if dag.goal.is_empty() {
        return Err(DagValidationError::EmptyGoal);
    }

    if dag.nodes.is_empty() {
        return Err(DagValidationError::EmptyNodes);
    }

    // 1. Validate global budget bounds.
    if dag.global_budget.max_tokens < 100 {
        return Err(DagValidationError::InvalidBudget {
            field: "max_tokens",
            reason: format!("must be >= 100, got {}", dag.global_budget.max_tokens),
        });
    }
    if dag.global_budget.max_wall_time_ms < 1000 {
        return Err(DagValidationError::InvalidBudget {
            field: "max_wall_time_ms",
            reason: format!(
                "must be >= 1000, got {}",
                dag.global_budget.max_wall_time_ms
            ),
        });
    }
    if !dag.global_budget.max_cost_usd.is_finite() || dag.global_budget.max_cost_usd < 0.001 {
        return Err(DagValidationError::InvalidBudget {
            field: "max_cost_usd",
            reason: format!(
                "must be a finite number >= 0.001, got {}",
                dag.global_budget.max_cost_usd
            ),
        });
    }

    // 2. Validate initial_context keys and values (null is forbidden by schema).
    for (key, value) in &dag.initial_context {
        if !is_valid_artifact_key(key) {
            return Err(DagValidationError::InvalidIdentifier {
                field: "initial_context",
                value: key.clone(),
            });
        }
        if value.is_null() {
            return Err(DagValidationError::InvalidField {
                node_id: "<initial_context>".to_owned(),
                field: "initial_context",
                reason: format!("value for key {key:?} must not be null"),
            });
        }
    }

    // 3. Validate individual nodes and build node ID index.
    let mut node_index: HashMap<&str, usize> = HashMap::with_capacity(dag.nodes.len());
    for (idx, node) in dag.nodes.iter().enumerate() {
        if !is_valid_node_id(&node.id) {
            return Err(DagValidationError::InvalidIdentifier {
                field: "node.id",
                value: node.id.clone(),
            });
        }
        if node_index.insert(node.id.as_str(), idx).is_some() {
            return Err(DagValidationError::DuplicateNodeId(node.id.clone()));
        }
        if node.instruction.is_empty() {
            return Err(DagValidationError::InvalidField {
                node_id: node.id.clone(),
                field: "instruction",
                reason: "must not be empty".to_owned(),
            });
        }
        if node.timeout_ms < 500 {
            return Err(DagValidationError::InvalidField {
                node_id: node.id.clone(),
                field: "timeout_ms",
                reason: format!("must be >= 500, got {}", node.timeout_ms),
            });
        }
        if !(1..=10).contains(&node.retry_policy.max_attempts) {
            return Err(DagValidationError::InvalidField {
                node_id: node.id.clone(),
                field: "retry_policy.max_attempts",
                reason: format!("must be in 1..=10, got {}", node.retry_policy.max_attempts),
            });
        }
        if node.retry_policy.backoff_ms < 50 {
            return Err(DagValidationError::InvalidField {
                node_id: node.id.clone(),
                field: "retry_policy.backoff_ms",
                reason: format!("must be >= 50, got {}", node.retry_policy.backoff_ms),
            });
        }

        let mut seen_deps = HashSet::with_capacity(node.depends_on.len());
        for dep in &node.depends_on {
            if !is_valid_node_id(dep) {
                return Err(DagValidationError::InvalidIdentifier {
                    field: "depends_on",
                    value: dep.clone(),
                });
            }
            if !seen_deps.insert(dep.as_str()) {
                return Err(DagValidationError::DuplicateEntry {
                    node_id: node.id.clone(),
                    field: "depends_on",
                    value: dep.clone(),
                });
            }
        }

        for read in &node.memory_reads {
            if !is_valid_artifact_key(&read.key) {
                return Err(DagValidationError::InvalidIdentifier {
                    field: "memory_reads.key",
                    value: read.key.clone(),
                });
            }
            if read.max_tokens < 64 {
                return Err(DagValidationError::InvalidField {
                    node_id: node.id.clone(),
                    field: "memory_reads.max_tokens",
                    reason: format!(
                        "must be >= 64 for key {:?}, got {}",
                        read.key, read.max_tokens
                    ),
                });
            }
        }

        let mut seen_writes = HashSet::with_capacity(node.memory_writes.len());
        for write_key in &node.memory_writes {
            if !is_valid_artifact_key(write_key) {
                return Err(DagValidationError::InvalidIdentifier {
                    field: "memory_writes",
                    value: write_key.clone(),
                });
            }
            if !seen_writes.insert(write_key.as_str()) {
                return Err(DagValidationError::DuplicateEntry {
                    node_id: node.id.clone(),
                    field: "memory_writes",
                    value: write_key.clone(),
                });
            }
        }

        let mut seen_perms = HashSet::with_capacity(node.mcp_permissions.len());
        for perm in &node.mcp_permissions {
            if !is_valid_mcp_permission(perm) {
                return Err(DagValidationError::InvalidIdentifier {
                    field: "mcp_permissions",
                    value: perm.clone(),
                });
            }
            if !seen_perms.insert(perm.as_str()) {
                return Err(DagValidationError::DuplicateEntry {
                    node_id: node.id.clone(),
                    field: "mcp_permissions",
                    value: perm.clone(),
                });
            }
        }
    }

    // 4. Verify dependency references and build adjacency lists.
    let n = dag.nodes.len();
    let mut in_degree = vec![0usize; n];
    let mut dependents: Vec<Vec<usize>> = vec![Vec::new(); n];

    for (idx, node) in dag.nodes.iter().enumerate() {
        for dep in &node.depends_on {
            let Some(&dep_idx) = node_index.get(dep.as_str()) else {
                return Err(DagValidationError::UnknownDependency {
                    node_id: node.id.clone(),
                    dependency: dep.clone(),
                });
            };
            dependents[dep_idx].push(idx);
            in_degree[idx] += 1;
        }
    }

    // 5. Kahn's topological sort (deterministic order preserving input order on ties).
    let mut queue: VecDeque<usize> = VecDeque::new();
    for (idx, &deg) in in_degree.iter().enumerate() {
        if deg == 0 {
            queue.push_back(idx);
        }
    }

    let mut topo_indices = Vec::with_capacity(n);
    while let Some(u) = queue.pop_front() {
        topo_indices.push(u);
        for &v in &dependents[u] {
            in_degree[v] -= 1;
            if in_degree[v] == 0 {
                queue.push_back(v);
            }
        }
    }

    if topo_indices.len() != n {
        let cycle_nodes = dag
            .nodes
            .iter()
            .enumerate()
            .filter(|(idx, _)| in_degree[*idx] > 0)
            .map(|(_, node)| node.id.clone())
            .collect();
        return Err(DagValidationError::CycleDetected { nodes: cycle_nodes });
    }

    // 6. Referential integrity for required memory_reads across transitive ancestors.
    let initial_keys: HashSet<&str> = dag.initial_context.keys().map(String::as_str).collect();
    let mut available_after: Vec<HashSet<&str>> = vec![HashSet::new(); n];

    for &idx in &topo_indices {
        let node = &dag.nodes[idx];
        let mut available: HashSet<&str> = initial_keys.clone();
        for dep in &node.depends_on {
            let dep_idx = node_index[dep.as_str()];
            available.extend(available_after[dep_idx].iter().copied());
        }

        for read in &node.memory_reads {
            if read.required && !available.contains(read.key.as_str()) {
                return Err(DagValidationError::UnresolvedMemoryRead {
                    node_id: node.id.clone(),
                    key: read.key.clone(),
                });
            }
        }

        for write_key in &node.memory_writes {
            available.insert(write_key.as_str());
        }
        available_after[idx] = available;
    }

    Ok(topo_indices
        .into_iter()
        .map(|idx| dag.nodes[idx].id.clone())
        .collect())
}
