use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use redis::aio::ConnectionManager;
use silicore_mcp::McpBus;
use sqlx::PgPool;
use tokio::sync::Notify;

use crate::io_barrier::IoBarrierManager;
use crate::mcp::McpRegistry;
use crate::metrics::KernelMetrics;
use crate::telemetry::TelemetryEmitter;

/// Runtime timing configuration for the kernel scheduler daemon.
#[derive(Debug, Clone)]
pub struct KernelConfig {
    pub lease_ttl_ms: u64,
    pub reaper_interval_ms: u64,
    pub sweeper_interval_ms: u64,
    pub io_sweeper_interval_ms: u64,
    pub dispatch_poll_ms: u64,
}

impl Default for KernelConfig {
    fn default() -> Self {
        Self {
            lease_ttl_ms: 6_000,
            reaper_interval_ms: 1_000,
            sweeper_interval_ms: 250,
            io_sweeper_interval_ms: 1_000,
            dispatch_poll_ms: 50,
        }
    }
}

/// Shared application state held by axum handlers and background scheduler tasks.
#[derive(Clone)]
pub struct AppState {
    pub redis: ConnectionManager,
    pub pg: PgPool,
    pub mcp: McpRegistry,
    pub mcp_bus: McpBus,
    pub io_barrier: IoBarrierManager,
    pub metrics: Arc<KernelMetrics>,
    pub telemetry: TelemetryEmitter,
    pub dispatch_notify: Arc<Notify>,
    pub inbox_notify: Arc<Notify>,
    pub config: KernelConfig,
}

impl AppState {
    pub fn new(redis: ConnectionManager, pg: PgPool, config: KernelConfig) -> Self {
        let mcp = McpRegistry::empty(redis.clone());
        Self::with_mcp(redis, pg, config, mcp)
    }

    pub fn with_mcp(
        redis: ConnectionManager,
        pg: PgPool,
        config: KernelConfig,
        mcp: McpRegistry,
    ) -> Self {
        let mcp_bus = mcp.bus();
        let metrics = Arc::new(KernelMetrics::new());
        let telemetry = TelemetryEmitter::spawn(redis.clone(), Arc::clone(&metrics));
        mcp.attach_telemetry(telemetry.clone());
        Self {
            redis,
            pg,
            mcp,
            mcp_bus,
            io_barrier: IoBarrierManager::new(),
            metrics,
            telemetry,
            dispatch_notify: Arc::new(Notify::new()),
            inbox_notify: Arc::new(Notify::new()),
            config,
        }
    }
}

/// Current Unix epoch timestamp in milliseconds.
pub fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| u64::try_from(d.as_millis()).unwrap_or(u64::MAX))
        .unwrap_or(0)
}
