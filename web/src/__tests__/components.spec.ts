import { describe, expect, it } from 'vitest';
import { mount } from '@vue/test-utils';
import PrimeVue from 'primevue/config';
import CorePoolGrid from '../components/CorePoolGrid.vue';
import DagGraphView from '../components/DagGraphView.vue';
import EventFirehose from '../components/EventFirehose.vue';
import type { KernelMetricsSnapshot, KernelTelemetryEvent, SnapshotJob } from '../lib/types';

function makeMetrics(overrides: Partial<KernelMetricsSnapshot> = {}): KernelMetricsSnapshot {
  return {
    schedOverheadRatio: 0.01,
    coreUtilizationByCapability: {},
    smtIoHidingRatio: 0,
    promptCacheHitRatio: 0,
    l3HitRatio: 0,
    casConflictRate: 0,
    routingTokensTotal: 0,
    telemetryDroppedTotal: 0,
    ...overrides,
  };
}

function makeEvent(overrides: Partial<KernelTelemetryEvent> = {}): KernelTelemetryEvent {
  return {
    event_id: 'ev-1',
    seq_id: 1,
    timestamp_ms: 1700000000123,
    trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
    span_id: '00f067aa0ba902b7',
    parent_span_id: null,
    job_id: 'job-12345678',
    task_id: 'root',
    worker_id: null,
    category: 'JOB',
    event_type: 'JOB_ADMITTED',
    severity: 'INFO',
    payload: { node_count: 2 },
    ...overrides,
  };
}

describe('PrimeVue components', () => {
  it('DagGraphView opens inspector Drawer and toggles aria-expanded on node click', async () => {
    const job: SnapshotJob = {
      job_id: 'job-12345678',
      status: 'RUNNING',
      tokens_used: 120,
      cost_usd: 0.001,
      routing_tokens: 0,
      nodes: [
        {
          id: 'root',
          state: 'COMPLETED',
          capability: 'fast_extract',
          attempt: 1,
          worker_id: 'worker-1',
          depends_on: [],
        },
        {
          id: 'child',
          state: 'READY',
          capability: 'reasoning',
          attempt: 0,
          worker_id: null,
          depends_on: ['root'],
        },
      ],
    };

    const wrapper = mount(DagGraphView, {
      props: {
        job,
        events: [makeEvent({ task_id: 'root', event_type: 'TASK_STATE_CHANGED', category: 'SCHEDULER' })],
      },
      global: {
        plugins: [PrimeVue],
      },
    });

    const nodeButtons = wrapper.findAll('button.slc-node-card');
    expect(nodeButtons).toHaveLength(2);
    expect(nodeButtons[0].attributes('aria-expanded')).toBe('false');
    expect(nodeButtons[1].attributes('aria-expanded')).toBe('false');

    const rootBtn = nodeButtons.find((b) => b.text().includes('root'));
    expect(rootBtn).toBeDefined();
    await rootBtn!.trigger('click');

    expect(rootBtn!.attributes('aria-expanded')).toBe('true');
    const childBtn = nodeButtons.find((b) => b.text().includes('child'));
    expect(childBtn!.attributes('aria-expanded')).toBe('false');
  });

  it('CorePoolGrid renders utilization ProgressBar and SMT I/O hiding ratio', () => {
    const wrapper = mount(CorePoolGrid, {
      props: {
        cores: {
          fast_extract: [
            {
              worker_id: 'w-1',
              model_id: 'qwen-fast',
              provider: 'openai-compatible',
              active_threads: 2,
              max_concurrent_threads: 4,
              drain_mode: false,
              avg_ttft_ms: 42,
            },
          ],
        },
        runQueues: { fast_extract: 3 },
        metrics: makeMetrics({ smtIoHidingRatio: 0.75 }),
      },
      global: {
        plugins: [PrimeVue],
      },
    });

    expect(wrapper.text()).toContain('50%');
    expect(wrapper.text()).toContain('75.0%');

    const fastBar = wrapper.find('[aria-label="fast_extract utilization 50%"]');
    expect(fastBar.exists()).toBe(true);
    expect(fastBar.attributes('aria-valuenow')).toBe('50');
  });

  it('EventFirehose renders events and narrows rows with search filtering', async () => {
    const events: KernelTelemetryEvent[] = [
      makeEvent({
        event_id: 'ev-1',
        seq_id: 1,
        category: 'JOB',
        event_type: 'JOB_ADMITTED',
        task_id: null,
        payload: { node_count: 2 },
      }),
      makeEvent({
        event_id: 'ev-2',
        seq_id: 2,
        category: 'MCP_BUS',
        event_type: 'MCP_CALL_COMPLETED',
        task_id: 'fetch_doc',
        payload: { server_id: 'mock', tool: 'echo', status: 'OK' },
      }),
    ];

    const wrapper = mount(EventFirehose, {
      props: { events },
      global: {
        plugins: [PrimeVue],
      },
    });

    expect(wrapper.text()).toContain('JOB_ADMITTED');
    expect(wrapper.text()).toContain('MCP_CALL_COMPLETED');

    const searchInput = wrapper.find('input[aria-label="Search telemetry events"]');
    await searchInput.setValue('MCP_CALL_COMPLETED');

    expect(wrapper.text()).toContain('MCP_CALL_COMPLETED');
    expect(wrapper.text()).not.toContain('JOB_ADMITTED');
  });
});
