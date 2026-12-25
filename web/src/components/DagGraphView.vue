<script setup lang="ts">
import { computed, nextTick, ref } from 'vue';
import Drawer from 'primevue/drawer';
import Tag from 'primevue/tag';
import type { KernelTelemetryEvent, SnapshotJob, SnapshotNode } from '../lib/types';

const props = defineProps<{
  job: SnapshotJob | null;
  events: KernelTelemetryEvent[];
}>();

const selectedNodeId = ref<string | null>(null);
const drawerVisible = ref(false);
const lastTriggerEl = ref<HTMLElement | null>(null);

interface LayoutNode extends SnapshotNode {
  layer: number;
  x: number;
  y: number;
}

const NODE_W = 196;
const NODE_H = 74;
const COL_GAP = 68;
const ROW_GAP = 22;
const PAD_X = 20;
const PAD_Y = 20;

const layout = computed(() => {
  const nodes = props.job?.nodes ?? [];
  if (nodes.length === 0) {
    return { items: [] as LayoutNode[], edges: [] as Array<{ from: LayoutNode; to: LayoutNode }>, width: 300, height: 120 };
  }

  const byId = new Map<string, SnapshotNode>(nodes.map((n) => [n.id, n]));
  const depthMemo = new Map<string, number>();

  function getDepth(id: string, visiting = new Set<string>()): number {
    if (depthMemo.has(id)) return depthMemo.get(id)!;
    if (visiting.has(id)) return 0;
    visiting.add(id);
    const node = byId.get(id);
    if (!node || node.depends_on.length === 0) {
      depthMemo.set(id, 0);
      return 0;
    }
    let maxParent = 0;
    for (const dep of node.depends_on) {
      if (byId.has(dep)) {
        maxParent = Math.max(maxParent, getDepth(dep, visiting) + 1);
      }
    }
    depthMemo.set(id, maxParent);
    return maxParent;
  }

  const layers = new Map<number, SnapshotNode[]>();
  let maxLayer = 0;
  for (const node of nodes) {
    const d = getDepth(node.id);
    maxLayer = Math.max(maxLayer, d);
    if (!layers.has(d)) layers.set(d, []);
    layers.get(d)!.push(node);
  }

  let maxRows = 1;
  const items: LayoutNode[] = [];
  const laidOutById = new Map<string, LayoutNode>();

  for (let col = 0; col <= maxLayer; col++) {
    const colNodes = (layers.get(col) ?? []).sort((a, b) => a.id.localeCompare(b.id));
    maxRows = Math.max(maxRows, colNodes.length);
    colNodes.forEach((node, rowIdx) => {
      const item: LayoutNode = {
        ...node,
        layer: col,
        x: PAD_X + col * (NODE_W + COL_GAP),
        y: PAD_Y + rowIdx * (NODE_H + ROW_GAP),
      };
      items.push(item);
      laidOutById.set(node.id, item);
    });
  }

  const edges: Array<{ from: LayoutNode; to: LayoutNode }> = [];
  for (const item of items) {
    for (const dep of item.depends_on) {
      const parent = laidOutById.get(dep);
      if (parent) {
        edges.push({ from: parent, to: item });
      }
    }
  }

  const width = PAD_X * 2 + (maxLayer + 1) * NODE_W + maxLayer * COL_GAP;
  const height = PAD_Y * 2 + maxRows * NODE_H + (maxRows - 1) * ROW_GAP;
  return { items, edges, width, height };
});

const selectedNode = computed<SnapshotNode | null>(() => {
  if (!props.job || !selectedNodeId.value) return null;
  return props.job.nodes.find((n) => n.id === selectedNodeId.value) ?? null;
});

const selectedNodeEvents = computed(() => {
  if (!props.job || !selectedNodeId.value) return [];
  return props.events
    .filter((e) => e.job_id === props.job!.job_id && e.task_id === selectedNodeId.value)
    .slice(0, 20);
});

function stateSeverity(state: string): 'success' | 'info' | 'warn' | 'danger' | 'secondary' | 'contrast' {
  switch (state) {
    case 'COMPLETED':
      return 'success';
    case 'RUNNING':
      return 'info';
    case 'SUSPENDED_IO':
    case 'RETRY_WAIT':
      return 'warn';
    case 'FAILED':
      return 'danger';
    case 'READY':
      return 'contrast';
    default:
      return 'secondary';
  }
}

function edgePath(from: LayoutNode, to: LayoutNode): string {
  const x1 = from.x + NODE_W;
  const y1 = from.y + NODE_H / 2;
  const x2 = to.x;
  const y2 = to.y + NODE_H / 2;
  const mx = (x1 + x2) / 2;
  return `M ${x1} ${y1} C ${mx} ${y1}, ${mx} ${y2}, ${x2} ${y2}`;
}

function openInspector(nodeId: string, event: Event): void {
  lastTriggerEl.value = event.currentTarget as HTMLElement | null;
  selectedNodeId.value = nodeId;
  drawerVisible.value = true;
}

function onDrawerHide(): void {
  drawerVisible.value = false;
  void nextTick(() => {
    lastTriggerEl.value?.focus();
  });
}
</script>

<template>
  <section aria-labelledby="dag-heading" class="slc-panel slc-theme-transition p-4 flex flex-col gap-3">
    <div class="flex flex-wrap items-center justify-between gap-2">
      <div class="flex items-center gap-2">
        <i class="pi pi-sitemap text-emerald-500" aria-hidden="true" />
        <h2 id="dag-heading" class="text-sm font-semibold uppercase tracking-wider">
          DAG Execution Graph
        </h2>
      </div>
      <div v-if="job" class="flex items-center gap-2 font-mono-tabular text-xs">
        <span class="text-neutral-500 dark:text-neutral-400">job: {{ job.job_id.slice(0, 8) }}</span>
        <Tag :value="job.status" :severity="stateSeverity(job.status)" />
      </div>
    </div>

    <div v-if="!job || layout.items.length === 0" class="py-8 text-center text-xs font-mono-tabular text-neutral-500">
      No active DAG selected. Submit a job to inspect live execution topology.
    </div>

    <div v-else class="overflow-x-auto pb-2">
      <div
        class="relative"
        :style="{ width: `${layout.width}px`, height: `${layout.height}px` }"
      >
        <svg
          :width="layout.width"
          :height="layout.height"
          class="pointer-events-none absolute inset-0"
          aria-hidden="true"
        >
          <path
            v-for="(edge, idx) in layout.edges"
            :key="`${edge.from.id}-${edge.to.id}-${idx}`"
            :d="edgePath(edge.from, edge.to)"
            fill="none"
            class="stroke-neutral-400 dark:stroke-neutral-700"
            stroke-width="1.5"
          />
        </svg>

        <button
          v-for="node in layout.items"
          :key="node.id"
          type="button"
          class="slc-node-card slc-subpanel absolute flex flex-col justify-between p-2.5 text-left cursor-pointer hover:border-emerald-500"
          :style="{
            left: `${node.x}px`,
            top: `${node.y}px`,
            width: `${NODE_W}px`,
            height: `${NODE_H}px`,
          }"
          :aria-label="`Inspect task ${node.id}, state ${node.state}, attempt ${node.attempt}`"
          :aria-expanded="drawerVisible && selectedNodeId === node.id"
          @click="openInspector(node.id, $event)"
        >
          <div class="flex items-center justify-between gap-2 w-full min-w-0">
            <span class="truncate font-mono-tabular text-xs font-semibold">{{ node.id }}</span>
            <Tag :value="node.state" :severity="stateSeverity(node.state)" class="text-[10px] shrink-0" />
          </div>
          <div class="flex items-center justify-between text-[11px] font-mono-tabular text-neutral-500 dark:text-neutral-400">
            <span>{{ node.capability }}</span>
            <span>att #{{ node.attempt }}</span>
          </div>
        </button>
      </div>
    </div>

    <Drawer
      v-model:visible="drawerVisible"
      position="right"
      :header="selectedNode ? `Task: ${selectedNode.id}` : 'Task Inspector'"
      class="w-full sm:w-[26rem]"
      @hide="onDrawerHide"
    >
      <div v-if="selectedNode" class="flex flex-col gap-4 font-mono-tabular text-xs">
        <div class="slc-subpanel p-3 grid grid-cols-2 gap-2">
          <div class="text-neutral-500">State</div>
          <div><Tag :value="selectedNode.state" :severity="stateSeverity(selectedNode.state)" /></div>
          <div class="text-neutral-500">Capability</div>
          <div>{{ selectedNode.capability }}</div>
          <div class="text-neutral-500">Attempt</div>
          <div>{{ selectedNode.attempt }}</div>
          <div class="text-neutral-500">Worker</div>
          <div class="truncate">{{ selectedNode.worker_id ?? '—' }}</div>
          <div class="text-neutral-500">Depends On</div>
          <div>{{ selectedNode.depends_on.length ? selectedNode.depends_on.join(', ') : 'root' }}</div>
        </div>

        <div class="flex flex-col gap-2">
          <h3 class="text-[11px] font-semibold uppercase tracking-wider text-neutral-500">
            Recent Events ({{ selectedNodeEvents.length }})
          </h3>
          <div v-if="selectedNodeEvents.length === 0" class="text-neutral-500">
            No events recorded for this task in current buffer.
          </div>
          <div
            v-for="ev in selectedNodeEvents"
            :key="ev.event_id"
            class="slc-subpanel p-2 flex flex-col gap-1"
          >
            <div class="flex items-center justify-between">
              <span class="font-semibold">{{ ev.event_type }}</span>
              <span class="text-neutral-500">#{{ ev.seq_id }}</span>
            </div>
            <pre class="overflow-x-auto text-[10px] text-neutral-600 dark:text-neutral-400">{{ JSON.stringify(ev.payload, null, 2) }}</pre>
          </div>
        </div>
      </div>
    </Drawer>
  </section>
</template>
