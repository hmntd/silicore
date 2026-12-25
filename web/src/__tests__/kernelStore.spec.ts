import { describe, expect, it } from 'vitest';
import { parsePrometheusMetrics } from '../lib/metrics';
import { createKernelStore, MAX_FIREHOSE_EVENTS } from '../stores/kernel';
import type { KernelTelemetryEvent } from '../lib/types';

function makeEvent(
  seq_id: number,
  category: KernelTelemetryEvent['category'],
  event_type: string,
  payload: Record<string, unknown>,
  overrides: Partial<KernelTelemetryEvent> = {},
): KernelTelemetryEvent {
  return {
    event_id: `ev-${seq_id}`,
    seq_id,
    timestamp_ms: 1000 + seq_id,
    trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
    span_id: '00f067aa0ba902b7',
    parent_span_id: null,
    job_id: 'job-1',
    task_id: 'task_a',
    worker_id: null,
    category,
    event_type,
    severity: 'INFO',
    payload,
    ...overrides,
  };
}

describe('kernelStore', () => {
  it('hydrates snapshots, deduplicates seq_id <= lastSeqId, and updates DAG transitions', () => {
    const store = createKernelStore('http://127.0.0.1:8080');
    store.applySnapshot({
      snapshot_seq_id: 10,
      timestamp_ms: 100,
      cores: {},
      run_queues: { fast_extract: 1 },
      mcp_servers: [],
      jobs: [
        {
          job_id: 'job-1',
          status: 'RUNNING',
          tokens_used: 0,
          cost_usd: 0,
          routing_tokens: 0,
          nodes: [
            {
              id: 'task_a',
              state: 'PENDING',
              capability: 'fast_extract',
              attempt: 0,
              worker_id: null,
              depends_on: [],
            },
          ],
        },
      ],
    });

    expect(store.lastSeqId.value).toBe(10);
    // Duplicate and stale events must be ignored.
    expect(store.applyEvent(makeEvent(9, 'SCHEDULER', 'TASK_STATE_CHANGED', { to_state: 'FAILED' }))).toBe(false);
    expect(store.applyEvent(makeEvent(10, 'SCHEDULER', 'TASK_STATE_CHANGED', { to_state: 'FAILED' }))).toBe(false);
    expect(store.selectedJob.value?.nodes[0].state).toBe('PENDING');

    for (const [seq, st] of [
      [11, 'READY'],
      [12, 'RUNNING'],
      [13, 'SUSPENDED_IO'],
      [14, 'COMPLETED'],
    ] as const) {
      expect(
        store.applyEvent(
          makeEvent(seq, 'SCHEDULER', 'TASK_STATE_CHANGED', {
            to_state: st,
            capability: 'fast_extract',
            attempt: 1,
          }),
        ),
      ).toBe(true);
      expect(store.selectedJob.value?.nodes[0].state).toBe(st);
    }

    expect(store.lastSeqId.value).toBe(14);
  });

  it('caps the firehose ring buffer at 500 events', () => {
    const store = createKernelStore('http://127.0.0.1:8080');
    for (let i = 1; i <= MAX_FIREHOSE_EVENTS + 40; i++) {
      store.applyEvent(makeEvent(i, 'MEMORY', 'L1_ASSEMBLED', { token_count: i }));
    }
    expect(store.events.value).toHaveLength(MAX_FIREHOSE_EVENTS);
    expect(store.events.value[0].seq_id).toBe(MAX_FIREHOSE_EVENTS + 40);
  });
});

describe('parsePrometheusMetrics', () => {
  it('parses all 7 RFC-004 metrics and telemetry drop counter', () => {
    const raw = `
# HELP silicore_sched_overhead_ratio Overhead
# TYPE silicore_sched_overhead_ratio gauge
silicore_sched_overhead_ratio 0.015000
silicore_core_utilization_ratio{capability="reasoning"} 0.250000
silicore_core_utilization_ratio{capability="fast_extract"} 0.875000
silicore_smt_io_hiding_ratio 0.820000
silicore_prompt_cache_hit_ratio 0.410000
silicore_l3_hit_ratio 0.930000
silicore_cas_conflict_rate 0.020000
silicore_routing_tokens_total 0
silicore_telemetry_dropped_total 3
`;
    const m = parsePrometheusMetrics(raw);
    expect(m.schedOverheadRatio).toBeCloseTo(0.015);
    expect(m.coreUtilizationByCapability.reasoning).toBeCloseTo(0.25);
    expect(m.coreUtilizationByCapability.fast_extract).toBeCloseTo(0.875);
    expect(m.smtIoHidingRatio).toBeCloseTo(0.82);
    expect(m.promptCacheHitRatio).toBeCloseTo(0.41);
    expect(m.l3HitRatio).toBeCloseTo(0.93);
    expect(m.casConflictRate).toBeCloseTo(0.02);
    expect(m.routingTokensTotal).toBe(0);
    expect(m.telemetryDroppedTotal).toBe(3);
  });
});
