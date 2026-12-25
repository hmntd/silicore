import type { ConnectionStatus, KernelTelemetryEvent, TelemetrySnapshot } from './types';

export interface ParsedSseFrame {
  event: string;
  id: number | null;
  data: string;
}

/**
 * Incremental SSE frame parser handling arbitrary chunk boundaries, CRLF/LF newlines,
 * multi-line `data:` concatenation, and `:comment` keepalive frames.
 */
export class IncrementalSseParser {
  private buffer = '';

  push(chunk: string): ParsedSseFrame[] {
    this.buffer += chunk.replace(/\r\n/g, '\n');
    const frames: ParsedSseFrame[] = [];

    let sepIndex = this.buffer.indexOf('\n\n');
    while (sepIndex !== -1) {
      const rawBlock = this.buffer.slice(0, sepIndex);
      this.buffer = this.buffer.slice(sepIndex + 2);

      let event = 'message';
      let id: number | null = null;
      const dataLines: string[] = [];

      for (const line of rawBlock.split('\n')) {
        if (!line || line.startsWith(':')) {
          continue;
        }
        if (line.startsWith('event:')) {
          event = line.slice(6).trim();
        } else if (line.startsWith('id:')) {
          const parsed = Number(line.slice(3).trim());
          if (Number.isInteger(parsed) && parsed >= 0) {
            id = parsed;
          }
        } else if (line.startsWith('data:')) {
          dataLines.push(line.slice(5).trimStart());
        }
      }

      if (dataLines.length > 0) {
        frames.push({ event, id, data: dataLines.join('\n') });
      }
      sepIndex = this.buffer.indexOf('\n\n');
    }

    return frames;
  }

  reset(): void {
    this.buffer = '';
  }
}

export interface KernelStreamOptions {
  kernelUrl: string;
  jobId?: string | null;
  fetchImpl?: typeof fetch;
  onSnapshot: (snapshot: TelemetrySnapshot) => void;
  onTelemetry: (event: KernelTelemetryEvent) => void;
  onStatusChange?: (status: ConnectionStatus) => void;
  initialBackoffMs?: number;
  maxBackoffMs?: number;
}

/**
 * Fetch-based SSE client sending explicit `Last-Event-ID` on reconnect with bounded
 * exponential backoff (`500 ms` -> `10,000 ms` cap).
 */
export class KernelStreamClient {
  private readonly kernelUrl: string;
  private readonly jobId: string | null;
  private readonly fetchImpl: typeof fetch;
  private readonly onSnapshot: (snapshot: TelemetrySnapshot) => void;
  private readonly onTelemetry: (event: KernelTelemetryEvent) => void;
  private readonly onStatusChange?: (status: ConnectionStatus) => void;
  private readonly initialBackoffMs: number;
  private readonly maxBackoffMs: number;

  private abortController: AbortController | null = null;
  private reconnectTimer: ReturnType<typeof setTimeout> | null = null;
  private disposed = true;
  private lastSeqId = 0;
  private backoffMs: number;

  constructor(options: KernelStreamOptions) {
    this.kernelUrl = options.kernelUrl.replace(/\/+$/, '');
    this.jobId = options.jobId ?? null;
    this.fetchImpl = options.fetchImpl ?? ((...args) => fetch(...args));
    this.onSnapshot = options.onSnapshot;
    this.onTelemetry = options.onTelemetry;
    this.onStatusChange = options.onStatusChange;
    this.initialBackoffMs = options.initialBackoffMs ?? 500;
    this.maxBackoffMs = options.maxBackoffMs ?? 10_000;
    this.backoffMs = this.initialBackoffMs;
  }

  get currentLastSeqId(): number {
    return this.lastSeqId;
  }

  setLastSeqId(seqId: number): void {
    if (seqId > this.lastSeqId) {
      this.lastSeqId = seqId;
    }
  }

  connect(): void {
    this.disposed = false;
    this.backoffMs = this.initialBackoffMs;
    void this.openStream(false);
  }

  disconnect(): void {
    this.disposed = true;
    if (this.reconnectTimer !== null) {
      clearTimeout(this.reconnectTimer);
      this.reconnectTimer = null;
    }
    if (this.abortController) {
      this.abortController.abort();
      this.abortController = null;
    }
    this.onStatusChange?.('DISCONNECTED');
  }

  private buildUrl(): string {
    const base = `${this.kernelUrl}/v1/telemetry/stream`;
    if (this.jobId) {
      return `${base}?job_id=${encodeURIComponent(this.jobId)}`;
    }
    return base;
  }

  private scheduleReconnect(): void {
    if (this.disposed) {
      return;
    }
    this.onStatusChange?.('RECONNECTING');
    const delay = this.backoffMs;
    this.backoffMs = Math.min(this.backoffMs * 2, this.maxBackoffMs);
    this.reconnectTimer = setTimeout(() => {
      this.reconnectTimer = null;
      if (!this.disposed) {
        void this.openStream(true);
      }
    }, delay);
  }

  private async openStream(isReconnect: boolean): Promise<void> {
    if (this.disposed) {
      return;
    }

    this.onStatusChange?.(isReconnect ? 'RECONNECTING' : 'CONNECTING');
    const controller = new AbortController();
    this.abortController = controller;

    const headers: Record<string, string> = {
      Accept: 'text/event-stream',
    };
    if (this.lastSeqId > 0) {
      headers['Last-Event-ID'] = String(this.lastSeqId);
    }

    try {
      const response = await this.fetchImpl(this.buildUrl(), {
        method: 'GET',
        headers,
        signal: controller.signal,
      });

      if (!response.ok || !response.body) {
        throw new Error(`SSE HTTP ${response.status}`);
      }

      this.backoffMs = this.initialBackoffMs;
      this.onStatusChange?.('CONNECTED');

      const reader = response.body.getReader();
      const decoder = new TextDecoder();
      const parser = new IncrementalSseParser();

      while (!this.disposed) {
        const { done, value } = await reader.read();
        if (done) {
          break;
        }
        const chunk = decoder.decode(value, { stream: true });
        for (const frame of parser.push(chunk)) {
          this.handleFrame(frame);
        }
      }

      if (!this.disposed) {
        this.scheduleReconnect();
      }
    } catch {
      if (!this.disposed && !controller.signal.aborted) {
        this.scheduleReconnect();
      }
    } finally {
      if (this.abortController === controller) {
        this.abortController = null;
      }
    }
  }

  private handleFrame(frame: ParsedSseFrame): void {
    try {
      if (frame.event === 'snapshot') {
        const snapshot = JSON.parse(frame.data) as TelemetrySnapshot;
        if (snapshot.snapshot_seq_id > this.lastSeqId) {
          this.lastSeqId = snapshot.snapshot_seq_id;
        }
        this.onSnapshot(snapshot);
      } else if (frame.event === 'telemetry') {
        const event = JSON.parse(frame.data) as KernelTelemetryEvent;
        if (event.seq_id > this.lastSeqId) {
          this.lastSeqId = event.seq_id;
        }
        this.onTelemetry(event);
      }
    } catch {
      // Ignore malformed SSE JSON frames without dropping the live stream.
    }
  }
}
