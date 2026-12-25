import type { KernelMetricsSnapshot } from './types';

export function emptyMetricsSnapshot(): KernelMetricsSnapshot {
  return {
    schedOverheadRatio: 0,
    coreUtilizationByCapability: {
      reasoning: 0,
      fast_extract: 0,
      code_gen: 0,
      mcp_io: 0,
      local_embed: 0,
    },
    smtIoHidingRatio: 0,
    promptCacheHitRatio: 0,
    l3HitRatio: 0,
    casConflictRate: 0,
    routingTokensTotal: 0,
    telemetryDroppedTotal: 0,
  };
}

/**
 * Parses Prometheus text exposition format (`0.0.4`) returned by `GET /metrics`.
 */
export function parsePrometheusMetrics(text: string): KernelMetricsSnapshot {
  const snapshot = emptyMetricsSnapshot();
  const lines = text.split(/\r?\n/);

  for (const rawLine of lines) {
    const line = rawLine.trim();
    if (!line || line.startsWith('#')) {
      continue;
    }

    const labeledMatch = line.match(
      /^([a-zA-Z_:][a-zA-Z0-9_:]*)\{([^}]*)\}\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)$/,
    );
    if (labeledMatch) {
      const [, name, labelStr, rawVal] = labeledMatch;
      const val = Number(rawVal);
      if (!Number.isFinite(val)) {
        continue;
      }
      if (name === 'silicore_core_utilization_ratio') {
        const capMatch = labelStr.match(/capability="([^"]+)"/);
        if (capMatch) {
          snapshot.coreUtilizationByCapability[capMatch[1]] = val;
        }
      }
      continue;
    }

    const simpleMatch = line.match(
      /^([a-zA-Z_:][a-zA-Z0-9_:]*)\s+([-+]?(?:\d+\.?\d*|\.\d+)(?:[eE][-+]?\d+)?)$/,
    );
    if (!simpleMatch) {
      continue;
    }
    const [, name, rawVal] = simpleMatch;
    const val = Number(rawVal);
    if (!Number.isFinite(val)) {
      continue;
    }

    switch (name) {
      case 'silicore_sched_overhead_ratio':
        snapshot.schedOverheadRatio = val;
        break;
      case 'silicore_smt_io_hiding_ratio':
        snapshot.smtIoHidingRatio = val;
        break;
      case 'silicore_prompt_cache_hit_ratio':
        snapshot.promptCacheHitRatio = val;
        break;
      case 'silicore_l3_hit_ratio':
        snapshot.l3HitRatio = val;
        break;
      case 'silicore_cas_conflict_rate':
        snapshot.casConflictRate = val;
        break;
      case 'silicore_routing_tokens_total':
        snapshot.routingTokensTotal = val;
        break;
      case 'silicore_telemetry_dropped_total':
        snapshot.telemetryDroppedTotal = val;
        break;
    }
  }

  return snapshot;
}
