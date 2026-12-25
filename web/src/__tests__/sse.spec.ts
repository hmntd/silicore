import { describe, expect, it, vi } from 'vitest';
import { IncrementalSseParser, KernelStreamClient } from '../lib/sse';
import type { KernelTelemetryEvent, TelemetrySnapshot } from '../lib/types';

function makeChunkStream(chunks: string[]): ReadableStream<Uint8Array> {
  const enc = new TextEncoder();
  return new ReadableStream({
    start(controller) {
      for (const c of chunks) {
        controller.enqueue(enc.encode(c));
      }
      controller.close();
    },
  });
}

describe('IncrementalSseParser', () => {
  it('parses split chunks, CRLF, keepalive comments, and multi-line data', () => {
    const parser = new IncrementalSseParser();
    expect(parser.push(': keepalive\r\n\r\n')).toEqual([]);
    const f1 = parser.push('event: snapshot\r\nid: 5\r\ndata: {"snapshot_seq_id":5}\r\n');
    expect(f1).toEqual([]);
    const f2 = parser.push('\r\nevent: telemetry\nid: 6\ndata: line1\ndata: line2\n\n');
    expect(f2).toEqual([
      { event: 'snapshot', id: 5, data: '{"snapshot_seq_id":5}' },
      { event: 'telemetry', id: 6, data: 'line1\nline2' },
    ]);
  });
});

describe('KernelStreamClient', () => {
  it('sends Last-Event-ID on reconnect matching the last applied seq_id', async () => {
    const recordedHeaders: Array<Record<string, string>> = [];
    let callCount = 0;

    const snap: TelemetrySnapshot = {
      snapshot_seq_id: 10,
      timestamp_ms: 1,
      cores: {},
      run_queues: {},
      mcp_servers: [],
      jobs: [],
    };
    const ev: KernelTelemetryEvent = {
      event_id: '019b4d80-2a1c-7000-8000-000000000001',
      seq_id: 11,
      timestamp_ms: 2,
      trace_id: '4bf92f3577b34da6a3ce929d0e0e4736',
      span_id: '00f067aa0ba902b7',
      parent_span_id: null,
      job_id: null,
      task_id: null,
      worker_id: null,
      category: 'CORE',
      event_type: 'CORE_REGISTERED',
      severity: 'INFO',
      payload: {},
    };

    const mockFetch = vi.fn(async (_url: RequestInfo | URL, init?: RequestInit) => {
      recordedHeaders.push({ ...(init?.headers as Record<string, string>) });
      callCount += 1;
      if (callCount === 1) {
        return new Response(
          makeChunkStream([
            `: keepalive\n\n`,
            `event: snapshot\nid: 10\ndata: ${JSON.stringify(snap)}\n\n`,
            `event: telemetry\nid: 11\ndata: ${JSON.stringify(ev)}\n\n`,
          ]),
          { status: 200, headers: { 'Content-Type': 'text/event-stream' } },
        );
      }
      return new Response(makeChunkStream([`: keepalive\n\n`]), {
        status: 200,
        headers: { 'Content-Type': 'text/event-stream' },
      });
    }) as unknown as typeof fetch;

    const snapshots: TelemetrySnapshot[] = [];
    const telemetry: KernelTelemetryEvent[] = [];

    const client = new KernelStreamClient({
      kernelUrl: 'http://127.0.0.1:8080',
      fetchImpl: mockFetch,
      initialBackoffMs: 10,
      maxBackoffMs: 20,
      onSnapshot: (s) => snapshots.push(s),
      onTelemetry: (e) => telemetry.push(e),
    });

    client.connect();
    await new Promise((r) => setTimeout(r, 80));
    client.disconnect();

    expect(snapshots).toHaveLength(1);
    expect(telemetry).toHaveLength(1);
    expect(client.currentLastSeqId).toBe(11);
    expect(recordedHeaders.length).toBeGreaterThanOrEqual(2);
    expect(recordedHeaders[0]['Last-Event-ID']).toBeUndefined();
    expect(recordedHeaders[1]['Last-Event-ID']).toBe('11');
  });
});
