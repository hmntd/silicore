<script setup lang="ts">
import { computed } from 'vue';
import Card from 'primevue/card';
import Column from 'primevue/column';
import DataTable from 'primevue/datatable';
import ProgressBar from 'primevue/progressbar';
import Tag from 'primevue/tag';
import type { CoreSummary, KernelMetricsSnapshot } from '../lib/types';

const CAPABILITY_ORDER = [
  'reasoning',
  'fast_extract',
  'code_gen',
  'mcp_io',
  'local_embed',
] as const;

const props = defineProps<{
  cores: Record<string, CoreSummary[]>;
  runQueues: Record<string, number>;
  metrics: KernelMetricsSnapshot;
}>();

const pools = computed(() =>
  CAPABILITY_ORDER.map((capability) => {
    const workers = props.cores[capability] ?? [];
    const activeThreads = workers.reduce((sum, w) => sum + w.active_threads, 0);
    const maxThreads = workers.reduce((sum, w) => sum + w.max_concurrent_threads, 0);
    const utilFromWorkers = maxThreads > 0 ? Math.round((activeThreads / maxThreads) * 100) : 0;
    const utilFromMetrics = Math.round(
      (props.metrics.coreUtilizationByCapability[capability] ?? 0) * 100,
    );
    const utilizationPct = maxThreads > 0 ? utilFromWorkers : utilFromMetrics;
    return {
      capability,
      workers,
      activeThreads,
      maxThreads,
      utilizationPct: Math.max(0, Math.min(100, utilizationPct)),
      queueDepth: props.runQueues[capability] ?? 0,
    };
  }),
);

const smtRatioPct = computed(() => (props.metrics.smtIoHidingRatio * 100).toFixed(1));
const schedOverheadPct = computed(() => (props.metrics.schedOverheadRatio * 100).toFixed(2));
const capSeverity = (cap: string) => {
  switch (cap) {
    case 'reasoning':
      return 'warn';
    case 'fast_extract':
      return 'success';
    case 'code_gen':
      return 'info';
    case 'mcp_io':
      return 'contrast';
    default:
      return 'secondary';
  }
};
</script>

<template>
  <section aria-labelledby="core-pool-heading" class="flex flex-col gap-3">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex items-center gap-2">
        <i class="pi pi-microchip text-emerald-500" aria-hidden="true" />
        <h2 id="core-pool-heading" class="text-sm font-semibold uppercase tracking-wider">
          Core Pool Grid (big.LITTLE)
        </h2>
      </div>
      <div class="flex flex-wrap items-center gap-3 text-xs font-mono-tabular">
        <span class="slc-subpanel px-2.5 py-1">
          SMT I/O Hiding:
          <strong class="text-emerald-500">{{ smtRatioPct }}%</strong>
        </span>
        <span class="slc-subpanel px-2.5 py-1">
          Sched Overhead:
          <strong :class="metrics.schedOverheadRatio > 0.05 ? 'text-amber-500' : 'text-emerald-500'">
            {{ schedOverheadPct }}%
          </strong>
        </span>
      </div>
    </div>

    <div class="grid grid-cols-1 gap-3 md:grid-cols-2 xl:grid-cols-5">
      <Card
        v-for="pool in pools"
        :key="pool.capability"
        class="slc-panel slc-theme-transition"
        :pt="{ body: { class: 'p-3' }, content: { class: 'p-0 flex flex-col gap-2.5' } }"
      >
        <template #content>
          <div class="flex items-center justify-between gap-2">
            <Tag :value="pool.capability" :severity="capSeverity(pool.capability)" class="font-mono-tabular text-[11px]" />
            <span class="font-mono-tabular text-[11px] text-neutral-500 dark:text-neutral-400">
              Q: {{ pool.queueDepth }}
            </span>
          </div>

          <div class="flex flex-col gap-1">
            <div class="flex items-center justify-between text-xs font-mono-tabular">
              <span>{{ pool.activeThreads }} / {{ pool.maxThreads }} thr</span>
              <span>{{ pool.utilizationPct }}%</span>
            </div>
            <ProgressBar
              :value="pool.utilizationPct"
              :show-value="false"
              class="slc-meter-fill h-2"
              :aria-label="`${pool.capability} utilization ${pool.utilizationPct}%`"
            />
          </div>

          <DataTable
            v-if="pool.workers.length > 0"
            :value="pool.workers"
            size="small"
            class="text-[11px] font-mono-tabular"
          >
            <Column field="model_id" header="Model">
              <template #body="{ data }">
                <div class="flex items-center gap-1.5 min-w-0">
                  <span class="truncate" :title="data.model_id">{{ data.model_id }}</span>
                  <Tag
                    v-if="data.drain_mode"
                    value="DRAIN"
                    severity="warn"
                    class="text-[9px] px-1 py-0"
                  />
                </div>
              </template>
            </Column>
            <Column header="Thr" class="w-12 text-right">
              <template #body="{ data }">
                {{ data.active_threads }}/{{ data.max_concurrent_threads }}
              </template>
            </Column>
            <Column field="avg_ttft_ms" header="TTFT" class="w-14 text-right">
              <template #body="{ data }">{{ data.avg_ttft_ms }}ms</template>
            </Column>
          </DataTable>
          <p v-else class="text-[11px] font-mono-tabular text-neutral-500 dark:text-neutral-500">
            No registered cores
          </p>
        </template>
      </Card>
    </div>
  </section>
</template>
