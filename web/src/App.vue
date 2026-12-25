<script setup lang="ts">
import { computed, onMounted, onUnmounted, ref } from 'vue';
import Button from 'primevue/button';
import ProgressBar from 'primevue/progressbar';
import Select from 'primevue/select';
import Tag from 'primevue/tag';
import CorePoolGrid from './components/CorePoolGrid.vue';
import DagGraphView from './components/DagGraphView.vue';
import EventFirehose from './components/EventFirehose.vue';
import MemoryMcpPanel from './components/MemoryMcpPanel.vue';
import { applyTheme, loadInitialTheme, type ThemeMode } from './lib/theme';
import { createKernelStore } from './stores/kernel';

const kernelUrl =
  (import.meta.env.VITE_KERNEL_URL as string | undefined) ?? 'http://127.0.0.1:8080';
const store = createKernelStore(kernelUrl);

const theme = ref<ThemeMode>(loadInitialTheme());

function toggleTheme(): void {
  const next: ThemeMode = theme.value === 'dark' ? 'light' : 'dark';
  theme.value = next;
  applyTheme(next, true);
}

const connectionSeverity = computed(() => {
  switch (store.connectionStatus.value) {
    case 'CONNECTED':
      return 'success';
    case 'CONNECTING':
    case 'RECONNECTING':
      return 'warn';
    default:
      return 'danger';
  }
});

const routingTokens = computed(() => store.metrics.value.routingTokensTotal);
const tokenDisplay = computed(() => store.selectedJob.value?.tokens_used ?? 0);
const costDisplay = computed(() => (store.selectedJob.value?.cost_usd ?? 0).toFixed(4));
const tokenBarPct = computed(() => Math.min(100, Math.round((tokenDisplay.value / 50_000) * 100)));
const costBarPct = computed(() =>
  Math.min(100, Math.round(((store.selectedJob.value?.cost_usd ?? 0) / 1.0) * 100)),
);

onMounted(() => {
  applyTheme(theme.value, false);
  store.start();
});

onUnmounted(() => {
  store.stop();
});
</script>

<template>
  <div class="min-h-screen slc-theme-transition bg-white text-neutral-900 dark:bg-black dark:text-neutral-100">
    <header class="sticky top-0 z-20 border-b border-neutral-200 bg-white/95 px-4 py-3 backdrop-blur dark:border-neutral-800 dark:bg-black/95">
      <div class="mx-auto flex max-w-[1600px] flex-wrap items-center justify-between gap-3">
        <div class="flex items-center gap-3">
          <span class="font-mono-tabular text-lg font-bold tracking-tight">silicore</span>
          <Tag
            :value="store.connectionStatus.value"
            :severity="connectionSeverity"
            class="font-mono-tabular text-[11px]"
          />
          <span class="font-mono-tabular text-xs text-neutral-500">
            seq #{{ store.lastSeqId.value }}
          </span>
          <Tag
            v-tooltip.bottom="'Deterministic scheduler invariant: strictly 0 post-plan routing tokens'"
            :value="`Routing Tokens: ${routingTokens}`"
            :severity="routingTokens === 0 ? 'success' : 'danger'"
            class="font-mono-tabular text-xs font-semibold"
          />
        </div>

        <div class="flex flex-wrap items-center gap-3">
          <Select
            :model-value="store.selectedJobId.value"
            :options="store.jobOptions.value"
            option-label="label"
            option-value="job_id"
            placeholder="Select job..."
            class="w-56 text-xs font-mono-tabular"
            aria-label="Active or recent job selector"
            @update:model-value="(val: string | null) => store.selectJob(val)"
          />

          <div class="flex items-center gap-2 font-mono-tabular text-[11px]">
            <div class="w-28">
              <div class="flex justify-between text-neutral-500">
                <span>Tokens</span>
                <span>{{ tokenDisplay }}</span>
              </div>
              <ProgressBar :value="tokenBarPct" :show-value="false" class="slc-meter-fill h-1.5" />
            </div>
            <div class="w-24">
              <div class="flex justify-between text-neutral-500">
                <span>USD</span>
                <span>${{ costDisplay }}</span>
              </div>
              <ProgressBar :value="costBarPct" :show-value="false" class="slc-meter-fill h-1.5" />
            </div>
          </div>

          <Button
            icon="pi pi-refresh"
            severity="secondary"
            text
            rounded
            aria-label="Refresh metrics and recent jobs"
            v-tooltip.bottom="'Refresh'"
            @click="() => { store.refreshMetrics(); store.refreshRecentJobs(); }"
          />
          <Button
            :icon="theme === 'dark' ? 'pi pi-sun' : 'pi pi-moon'"
            severity="secondary"
            text
            rounded
            :aria-label="theme === 'dark' ? 'Switch to light mode' : 'Switch to dark mode'"
            :aria-pressed="theme === 'dark'"
            v-tooltip.bottom="theme === 'dark' ? 'Light mode' : 'Dark mode'"
            @click="toggleTheme"
          />
        </div>
      </div>
    </header>

    <main class="mx-auto flex max-w-[1600px] flex-col gap-4 p-4">
      <CorePoolGrid
        :cores="store.cores"
        :run-queues="store.runQueues"
        :metrics="store.metrics.value"
      />

      <div class="grid grid-cols-1 gap-4 xl:grid-cols-12">
        <div class="xl:col-span-7">
          <DagGraphView :job="store.selectedJob.value" :events="store.events.value" />
        </div>
        <div class="xl:col-span-5">
          <MemoryMcpPanel
            :metrics="store.metrics.value"
            :mcp-servers="store.mcpServers.value"
            :cas-conflicts-total="store.casConflictsTotal.value"
            :spill-keys="store.spillKeys.value"
          />
        </div>
      </div>

      <EventFirehose :events="store.events.value" />
    </main>
  </div>
</template>
