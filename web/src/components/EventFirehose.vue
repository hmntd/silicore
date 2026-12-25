<script setup lang="ts">
import { computed, ref } from 'vue';
import Column from 'primevue/column';
import DataTable from 'primevue/datatable';
import InputText from 'primevue/inputtext';
import MultiSelect from 'primevue/multiselect';
import Select from 'primevue/select';
import Tag from 'primevue/tag';
import type { EventCategory, KernelTelemetryEvent } from '../lib/types';

const props = defineProps<{
  events: KernelTelemetryEvent[];
}>();

const CATEGORIES: EventCategory[] = ['JOB', 'SCHEDULER', 'CORE', 'MEMORY', 'MCP_BUS', 'SECURITY'];
const SEVERITIES = ['ALL', 'DEBUG', 'INFO', 'WARN', 'ERROR', 'CRITICAL'] as const;

const selectedCategories = ref<EventCategory[]>([]);
const selectedSeverity = ref<string>('ALL');
const searchQuery = ref('');
const expandedRows = ref<Record<string, boolean>>({});

const filteredEvents = computed(() => {
  const q = searchQuery.value.trim().toLowerCase();
  return props.events.filter((ev) => {
    if (selectedCategories.value.length > 0 && !selectedCategories.value.includes(ev.category)) {
      return false;
    }
    if (selectedSeverity.value !== 'ALL' && ev.severity !== selectedSeverity.value) {
      return false;
    }
    if (q) {
      const hay = `${ev.task_id ?? ''} ${ev.event_type} ${ev.job_id ?? ''} ${ev.category}`.toLowerCase();
      if (!hay.includes(q)) return false;
    }
    return true;
  });
});

function formatTimestamp(ms: number): string {
  const d = new Date(ms);
  const hh = String(d.getHours()).padStart(2, '0');
  const mm = String(d.getMinutes()).padStart(2, '0');
  const ss = String(d.getSeconds()).padStart(2, '0');
  const frac = String(d.getMilliseconds()).padStart(3, '0');
  return `${hh}:${mm}:${ss}.${frac}`;
}

function severityTag(sev: string): 'info' | 'warn' | 'danger' | 'secondary' {
  switch (sev) {
    case 'ERROR':
    case 'CRITICAL':
      return 'danger';
    case 'WARN':
      return 'warn';
    case 'DEBUG':
      return 'secondary';
    default:
      return 'info';
  }
}

function compactPayload(payload: Record<string, unknown>): string {
  const raw = JSON.stringify(payload);
  return raw.length > 88 ? `${raw.slice(0, 85)}...` : raw;
}
</script>

<template>
  <section aria-labelledby="firehose-heading" class="slc-panel slc-theme-transition p-4 flex flex-col gap-3">
    <div class="flex flex-wrap items-center justify-between gap-3">
      <div class="flex items-center gap-2">
        <i class="pi pi-list text-emerald-500" aria-hidden="true" />
        <h2 id="firehose-heading" class="text-sm font-semibold uppercase tracking-wider">
          Kernel Event Firehose
        </h2>
        <Tag :value="`${filteredEvents.length}`" severity="secondary" class="font-mono-tabular text-[10px]" />
      </div>

      <div class="flex flex-wrap items-center gap-2">
        <MultiSelect
          v-model="selectedCategories"
          :options="CATEGORIES"
          placeholder="All Categories"
          display="chip"
          :max-selected-labels="2"
          class="w-48 text-xs"
          aria-label="Filter by event category"
        />
        <Select
          v-model="selectedSeverity"
          :options="[...SEVERITIES]"
          placeholder="Severity"
          class="w-32 text-xs"
          aria-label="Filter by event severity"
        />
        <InputText
          v-model="searchQuery"
          placeholder="Search task / event / job..."
          class="w-56 text-xs font-mono-tabular"
          aria-label="Search telemetry events"
        />
      </div>
    </div>

    <DataTable
      v-model:expanded-rows="expandedRows"
      :value="filteredEvents"
      data-key="event_id"
      size="small"
      scrollable
      scroll-height="360px"
      class="font-mono-tabular text-xs"
    >
      <template #empty>
        <div class="py-4 text-center text-neutral-500">
          No telemetry events match the active filters.
        </div>
      </template>
      <Column expander class="w-10" />
      <Column field="seq_id" header="Seq" class="w-16 text-right" />
      <Column header="Time" class="w-28">
        <template #body="{ data }">{{ formatTimestamp(data.timestamp_ms) }}</template>
      </Column>
      <Column header="Sev" class="w-20">
        <template #body="{ data }">
          <Tag :value="data.severity" :severity="severityTag(data.severity)" class="text-[10px]" />
        </template>
      </Column>
      <Column field="category" header="Category" class="w-24" />
      <Column field="event_type" header="Event" class="w-48" />
      <Column header="Task" class="w-32">
        <template #body="{ data }">{{ data.task_id ?? '—' }}</template>
      </Column>
      <Column header="Payload">
        <template #body="{ data }">
          <span class="text-neutral-500 dark:text-neutral-400">
            {{ compactPayload(data.payload) }}
          </span>
        </template>
      </Column>
      <template #expansion="{ data }">
        <div class="slc-subpanel p-3 text-[11px] overflow-x-auto">
          <div class="mb-2 flex flex-wrap gap-4 text-neutral-500">
            <span>trace: {{ data.trace_id }}</span>
            <span>span: {{ data.span_id }}</span>
            <span>parent: {{ data.parent_span_id ?? 'root' }}</span>
          </div>
          <pre>{{ JSON.stringify(data.payload, null, 2) }}</pre>
        </div>
      </template>
    </DataTable>
  </section>
</template>
