<script setup lang="ts">
import Card from 'primevue/card';
import Column from 'primevue/column';
import DataTable from 'primevue/datatable';
import Tag from 'primevue/tag';
import type { KernelMetricsSnapshot, McpServerSummary } from '../lib/types';

defineProps<{
  metrics: KernelMetricsSnapshot;
  mcpServers: McpServerSummary[];
  casConflictsTotal: number;
  spillKeys: string[];
}>();

function serverSeverity(status: string): 'success' | 'warn' | 'danger' | 'info' | 'secondary' {
  switch (status) {
    case 'READY':
      return 'success';
    case 'DEGRADED':
    case 'HALF_OPEN':
    case 'BACKOFF':
      return 'warn';
    case 'CIRCUIT_OPEN':
      return 'danger';
    case 'INITIALIZING':
      return 'info';
    default:
      return 'secondary';
  }
}
</script>

<template>
  <section aria-labelledby="memory-mcp-heading" class="slc-panel slc-theme-transition p-4 flex flex-col gap-4">
    <div class="flex items-center gap-2">
      <i class="pi pi-database text-emerald-500" aria-hidden="true" />
      <h2 id="memory-mcp-heading" class="text-sm font-semibold uppercase tracking-wider">
        Memory &amp; MCP System Bus
      </h2>
    </div>

    <div class="grid grid-cols-1 gap-3 sm:grid-cols-3">
      <Card
        class="slc-subpanel"
        :pt="{ body: { class: 'p-3' }, content: { class: 'p-0 flex flex-col gap-1' } }"
      >
        <template #content>
          <span class="text-[11px] uppercase tracking-wider text-neutral-500">L3 Hit Ratio</span>
          <span class="font-mono-tabular text-xl font-semibold text-emerald-500">
            {{ (metrics.l3HitRatio * 100).toFixed(1) }}%
          </span>
        </template>
      </Card>

      <Card
        class="slc-subpanel"
        :pt="{ body: { class: 'p-3' }, content: { class: 'p-0 flex flex-col gap-1' } }"
      >
        <template #content>
          <span class="text-[11px] uppercase tracking-wider text-neutral-500">Prompt Cache Hit</span>
          <span class="font-mono-tabular text-xl font-semibold">
            {{ (metrics.promptCacheHitRatio * 100).toFixed(1) }}%
          </span>
        </template>
      </Card>

      <Card
        class="slc-subpanel"
        :pt="{ body: { class: 'p-3' }, content: { class: 'p-0 flex flex-col gap-1' } }"
      >
        <template #content>
          <span class="text-[11px] uppercase tracking-wider text-neutral-500">CAS Conflict Rate</span>
          <div class="flex items-baseline justify-between gap-2">
            <span
              class="font-mono-tabular text-xl font-semibold"
              :class="metrics.casConflictRate > 0 ? 'text-amber-500' : 'text-emerald-500'"
            >
              {{ (metrics.casConflictRate * 100).toFixed(1) }}%
            </span>
            <span class="font-mono-tabular text-[11px] text-neutral-500">
              {{ casConflictsTotal }} conflicts
            </span>
          </div>
        </template>
      </Card>
    </div>

    <div v-if="spillKeys.length > 0" class="flex flex-wrap items-center gap-2">
      <span class="text-[11px] uppercase tracking-wider text-neutral-500">Spilled Artifacts:</span>
      <Tag
        v-for="key in spillKeys"
        :key="key"
        :value="key"
        severity="warn"
        class="font-mono-tabular text-[11px]"
      />
    </div>

    <DataTable :value="mcpServers" size="small" class="font-mono-tabular text-xs" striped-rows>
      <template #empty>
        <div class="py-3 text-center text-neutral-500">No MCP peripherals configured.</div>
      </template>
      <Column field="server_id" header="Server" />
      <Column field="transport_type" header="Transport" />
      <Column header="Status">
        <template #body="{ data }">
          <Tag :value="data.status" :severity="serverSeverity(data.status)" class="text-[10px]" />
        </template>
      </Column>
      <Column field="active_calls" header="Active" class="text-right" />
      <Column field="cached_tool_count" header="Tools" class="text-right" />
      <Column field="failure_count" header="Failures" class="text-right" />
    </DataTable>
  </section>
</template>
