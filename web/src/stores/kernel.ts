import { computed, reactive, ref } from 'vue';
import { emptyMetricsSnapshot, parsePrometheusMetrics } from '../lib/metrics';
import { KernelStreamClient } from '../lib/sse';
import type {
  ConnectionStatus,
  CoreSummary,
  KernelMetricsSnapshot,
  KernelTelemetryEvent,
  McpServerSummary,
  RecentJobItem,
  SnapshotJob,
  TelemetrySnapshot,
} from '../lib/types';

export const MAX_FIREHOSE_EVENTS = 500;

export function createKernelStore(kernelUrl: string) {
  const connectionStatus = ref<ConnectionStatus>('DISCONNECTED');
  const lastSeqId = ref(0);
  const cores = reactive<Record<string, CoreSummary[]>>({});
  const runQueues = reactive<Record<string, number>>({});
  const mcpServers = ref<McpServerSummary[]>([]);
  const jobs = reactive<Record<string, SnapshotJob>>({});
  const recentJobs = ref<RecentJobItem[]>([]);
  const selectedJobId = ref<string | null>(null);
  const events = ref<KernelTelemetryEvent[]>([]);
  const metrics = ref<KernelMetricsSnapshot>(emptyMetricsSnapshot());
  const casConflictsTotal = ref(0);
  const spillKeys = ref<string[]>([]);

  let streamClient: KernelStreamClient | null = null;
  let metricsTimer: ReturnType<typeof setInterval> | null = null;
  let jobsTimer: ReturnType<typeof setInterval> | null = null;

  const selectedJob = computed<SnapshotJob | null>(() => {
    if (selectedJobId.value && jobs[selectedJobId.value]) {
      return jobs[selectedJobId.value];
    }
    const list = Object.values(jobs);
    return list.length > 0 ? list[0] : null;
  });

  const jobOptions = computed(() => {
    const map = new Map<string, { job_id: string; label: string; status: string }>();
    for (const j of Object.values(jobs)) {
      map.set(j.job_id, {
        job_id: j.job_id,
        label: `${j.job_id.slice(0, 8)} (${j.status})`,
        status: j.status,
      });
    }
    for (const r of recentJobs.value) {
      if (!map.has(r.job_id)) {
        map.set(r.job_id, {
          job_id: r.job_id,
          label: `${r.job_id.slice(0, 8)} — ${r.goal.slice(0, 28)}`,
          status: r.status,
        });
      }
    }
    return Array.from(map.values());
  });

  function applySnapshot(snapshot: TelemetrySnapshot): void {
    if (snapshot.snapshot_seq_id > lastSeqId.value) {
      lastSeqId.value = snapshot.snapshot_seq_id;
    }

    for (const key of Object.keys(cores)) {
      delete cores[key];
    }
    for (const [cap, list] of Object.entries(snapshot.cores)) {
      cores[cap] = list.map((c) => ({ ...c }));
    }

    for (const key of Object.keys(runQueues)) {
      delete runQueues[key];
    }
    for (const [cap, depth] of Object.entries(snapshot.run_queues)) {
      runQueues[cap] = depth;
    }

    mcpServers.value = snapshot.mcp_servers.map((s) => ({ ...s }));

    for (const job of snapshot.jobs) {
      jobs[job.job_id] = {
        ...job,
        nodes: job.nodes.map((n) => ({ ...n, depends_on: [...n.depends_on] })),
      };
    }

    if (!selectedJobId.value && snapshot.jobs.length > 0) {
      selectedJobId.value = snapshot.jobs[0].job_id;
    }
  }

  /**
   * Applies a live telemetry delta strictly deduplicated by `seq_id > lastSeqId`.
   * Returns `true` when accepted, `false` when ignored as duplicate/out-of-order.
   */
  function applyEvent(event: KernelTelemetryEvent): boolean {
    if (event.seq_id <= lastSeqId.value) {
      return false;
    }
    lastSeqId.value = event.seq_id;

    // Prepend newest event into bounded 500-event ring buffer.
    events.value = [event, ...events.value].slice(0, MAX_FIREHOSE_EVENTS);

    const p = event.payload;

    if (event.category === 'JOB' && event.job_id) {
      const existing = jobs[event.job_id];
      const nextStatus =
        event.event_type === 'JOB_COMPLETED'
          ? 'COMPLETED'
          : event.event_type === 'JOB_FAILED' || event.event_type === 'JOB_BUDGET_ABORTED'
            ? 'FAILED'
            : 'RUNNING';
      jobs[event.job_id] = {
        job_id: event.job_id,
        status: nextStatus,
        tokens_used: typeof p.tokens_used === 'number' ? p.tokens_used : (existing?.tokens_used ?? 0),
        cost_usd: typeof p.cost_usd === 'number' ? p.cost_usd : (existing?.cost_usd ?? 0),
        routing_tokens: existing?.routing_tokens ?? 0,
        abort_reason: typeof p.abort_reason === 'string' ? p.abort_reason : existing?.abort_reason,
        nodes: existing ? existing.nodes : [],
      };
      if (!selectedJobId.value) {
        selectedJobId.value = event.job_id;
      }
    }

    if (event.category === 'SCHEDULER' && event.job_id && event.task_id) {
      const job = jobs[event.job_id];
      const toState = typeof p.to_state === 'string' ? p.to_state : undefined;
      const cap =
        typeof p.escalated_to === 'string'
          ? p.escalated_to
          : typeof p.capability === 'string'
            ? p.capability
            : undefined;
      const attempt = typeof p.attempt === 'number' ? p.attempt : undefined;

      if (job) {
        let node = job.nodes.find((n) => n.id === event.task_id);
        if (!node) {
          node = {
            id: event.task_id,
            state: toState ?? 'PENDING',
            capability: cap ?? 'fast_extract',
            attempt: attempt ?? 0,
            worker_id: event.worker_id,
            depends_on: [],
          };
          job.nodes.push(node);
        } else {
          if (toState) node.state = toState;
          if (cap) node.capability = cap;
          if (attempt !== undefined) node.attempt = attempt;
          if (event.worker_id !== undefined) node.worker_id = event.worker_id;
        }
      }
    }

    if (event.category === 'CORE' && event.worker_id) {
      const cap = typeof p.capability === 'string' ? p.capability : 'fast_extract';
      if (!cores[cap]) {
        cores[cap] = [];
      }
      if (event.event_type === 'CORE_EVICTED') {
        cores[cap] = cores[cap].filter((c) => c.worker_id !== event.worker_id);
      } else {
        const list = cores[cap];
        const existing = list.find((c) => c.worker_id === event.worker_id);
        const updated: CoreSummary = {
          worker_id: event.worker_id,
          model_id: typeof p.model_id === 'string' ? p.model_id : (existing?.model_id ?? 'unknown'),
          provider: typeof p.provider === 'string' ? p.provider : (existing?.provider ?? 'unknown'),
          active_threads:
            typeof p.active_threads === 'number' ? p.active_threads : (existing?.active_threads ?? 0),
          max_concurrent_threads:
            typeof p.max_threads === 'number'
              ? p.max_threads
              : (existing?.max_concurrent_threads ?? 1),
          drain_mode: event.event_type === 'CORE_DRAINING' ? true : (existing?.drain_mode ?? false),
          avg_ttft_ms:
            typeof p.avg_ttft_ms === 'number' ? p.avg_ttft_ms : (existing?.avg_ttft_ms ?? 0),
        };
        if (existing) {
          Object.assign(existing, updated);
        } else {
          list.push(updated);
        }
      }
    }

    if (event.category === 'MEMORY' && event.event_type === 'L3_CAS_CONFLICT') {
      casConflictsTotal.value += 1;
    }

    if (event.category === 'MCP_BUS') {
      const serverId = typeof p.server_id === 'string' ? p.server_id : null;
      if (event.event_type === 'MCP_CIRCUIT_TRANSITION' && serverId) {
        const status = typeof p.circuit_state === 'string' ? p.circuit_state : 'UNKNOWN';
        const existing = mcpServers.value.find((s) => s.server_id === serverId);
        if (existing) {
          existing.status = status;
        } else {
          mcpServers.value = [
            ...mcpServers.value,
            {
              server_id: serverId,
              transport_type: 'unknown',
              status,
              cached_tool_count: 0,
              last_probe_ms: event.timestamp_ms,
              failure_count: 0,
              active_calls: 0,
            },
          ];
        }
      }
      if (event.event_type === 'MCP_RESPONSE_SPILLED' && typeof p.spill_key === 'string') {
        if (!spillKeys.value.includes(p.spill_key)) {
          spillKeys.value = [p.spill_key, ...spillKeys.value].slice(0, 12);
        }
      }
    }

    return true;
  }

  async function refreshMetrics(): Promise<void> {
    try {
      const resp = await fetch(`${kernelUrl.replace(/\/+$/, '')}/metrics`);
      if (!resp.ok) return;
      const text = await resp.text();
      metrics.value = parsePrometheusMetrics(text);
    } catch {
      // Transient fetch failures are expected when kernel is offline.
    }
  }

  async function refreshRecentJobs(): Promise<void> {
    try {
      const resp = await fetch(`${kernelUrl.replace(/\/+$/, '')}/v1/jobs?limit=20`);
      if (!resp.ok) return;
      const data = (await resp.json()) as { jobs?: RecentJobItem[] };
      if (Array.isArray(data.jobs)) {
        recentJobs.value = data.jobs;
      }
    } catch {
      // Ignore transient offline failures.
    }
  }

  async function selectJob(jobId: string | null): Promise<void> {
    selectedJobId.value = jobId;
    if (!jobId || jobs[jobId]) {
      return;
    }
    try {
      const resp = await fetch(`${kernelUrl.replace(/\/+$/, '')}/v1/jobs/${encodeURIComponent(jobId)}`);
      if (!resp.ok) return;
      const detail = (await resp.json()) as {
        job_id: string;
        status: string;
        tokens_used: number;
        cost_usd: number;
        routing_tokens: number;
        abort_reason?: string | null;
        nodes: Array<{
          id: string;
          state: string;
          attempt: number;
          capability: string;
          worker_id: string | null;
        }>;
      };
      jobs[detail.job_id] = {
        job_id: detail.job_id,
        status: detail.status,
        tokens_used: detail.tokens_used,
        cost_usd: detail.cost_usd,
        routing_tokens: detail.routing_tokens,
        abort_reason: detail.abort_reason,
        nodes: detail.nodes.map((n) => ({ ...n, depends_on: [] })),
      };
    } catch {
      // Ignore transient fetch errors.
    }
  }

  function start(): void {
    stop();
    streamClient = new KernelStreamClient({
      kernelUrl,
      onSnapshot: applySnapshot,
      onTelemetry: applyEvent,
      onStatusChange: (status) => {
        connectionStatus.value = status;
      },
    });
    streamClient.connect();
    void refreshMetrics();
    void refreshRecentJobs();
    metricsTimer = setInterval(() => void refreshMetrics(), 2_000);
    jobsTimer = setInterval(() => void refreshRecentJobs(), 5_000);
  }

  function stop(): void {
    if (streamClient) {
      streamClient.disconnect();
      streamClient = null;
    }
    if (metricsTimer !== null) {
      clearInterval(metricsTimer);
      metricsTimer = null;
    }
    if (jobsTimer !== null) {
      clearInterval(jobsTimer);
      jobsTimer = null;
    }
  }

  return {
    connectionStatus,
    lastSeqId,
    cores,
    runQueues,
    mcpServers,
    jobs,
    recentJobs,
    selectedJobId,
    selectedJob,
    jobOptions,
    events,
    metrics,
    casConflictsTotal,
    spillKeys,
    applySnapshot,
    applyEvent,
    refreshMetrics,
    refreshRecentJobs,
    selectJob,
    start,
    stop,
  };
}

export type KernelStore = ReturnType<typeof createKernelStore>;
