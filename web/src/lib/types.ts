export type CapabilityClass =
  | 'reasoning'
  | 'fast_extract'
  | 'code_gen'
  | 'mcp_io'
  | 'local_embed';

export type TaskState =
  | 'PENDING'
  | 'READY'
  | 'RUNNING'
  | 'SUSPENDED_IO'
  | 'RETRY_WAIT'
  | 'COMPLETED'
  | 'FAILED'
  | 'CANCELLED';

export type EventCategory =
  | 'JOB'
  | 'SCHEDULER'
  | 'CORE'
  | 'MEMORY'
  | 'MCP_BUS'
  | 'SECURITY';

export type EventSeverity = 'DEBUG' | 'INFO' | 'WARN' | 'ERROR' | 'CRITICAL';

export type ConnectionStatus = 'CONNECTING' | 'CONNECTED' | 'RECONNECTING' | 'DISCONNECTED';

export interface CoreSummary {
  worker_id: string;
  model_id: string;
  provider: string;
  active_threads: number;
  max_concurrent_threads: number;
  drain_mode: boolean;
  avg_ttft_ms: number;
}

export interface McpServerSummary {
  server_id: string;
  transport_type: string;
  status: string;
  cached_tool_count: number;
  last_probe_ms: number;
  failure_count: number;
  active_calls: number;
}

export interface SnapshotNode {
  id: string;
  state: TaskState | string;
  capability: CapabilityClass | string;
  attempt: number;
  worker_id: string | null;
  depends_on: string[];
}

export interface SnapshotJob {
  job_id: string;
  status: string;
  tokens_used: number;
  cost_usd: number;
  routing_tokens: number;
  abort_reason?: string | null;
  nodes: SnapshotNode[];
}

export interface TelemetrySnapshot {
  snapshot_seq_id: number;
  timestamp_ms: number;
  cores: Record<string, CoreSummary[]>;
  run_queues: Record<string, number>;
  mcp_servers: McpServerSummary[];
  jobs: SnapshotJob[];
}

export interface KernelTelemetryEvent {
  event_id: string;
  seq_id: number;
  timestamp_ms: number;
  trace_id: string;
  span_id: string;
  parent_span_id: string | null;
  job_id: string | null;
  task_id: string | null;
  worker_id: string | null;
  category: EventCategory;
  event_type: string;
  severity: EventSeverity;
  payload: Record<string, unknown>;
}

export interface RecentJobItem {
  job_id: string;
  goal: string;
  status: string;
  tokens_used: number;
  cost_usd: number;
  created_at: string;
  updated_at: string;
}

export interface KernelMetricsSnapshot {
  schedOverheadRatio: number;
  coreUtilizationByCapability: Record<string, number>;
  smtIoHidingRatio: number;
  promptCacheHitRatio: number;
  l3HitRatio: number;
  casConflictRate: number;
  routingTokensTotal: number;
  telemetryDroppedTotal: number;
}
