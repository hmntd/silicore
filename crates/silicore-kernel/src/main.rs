use std::env;

use silicore_kernel::build_router;
use silicore_kernel::mcp::McpRegistry;
use silicore_kernel::scheduler::spawn_background_tasks;
use silicore_kernel::state::{AppState, KernelConfig};
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tracing::info;
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let bind_addr = env::var("SILICORE_BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8080".to_owned());
    let redis_url = env::var("REDIS_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379".to_owned());
    let database_url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://silicore:silicore@127.0.0.1:5432/silicore".to_owned());

    let redis_client = redis::Client::open(redis_url.as_str())?;
    let redis = redis_client.get_connection_manager().await?;

    let pg = PgPoolOptions::new()
        .max_connections(16)
        .connect(&database_url)
        .await?;
    silicore_kernel::archiver::ensure_telemetry_schema(&pg).await?;

    let mcp = McpRegistry::from_env(redis.clone()).await?;
    let state = AppState::with_mcp(redis, pg, KernelConfig::default(), mcp);
    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let mut bg_tasks = spawn_background_tasks(state.clone(), shutdown_rx.clone());
    if let Some(otel_cfg) = silicore_kernel::otel::OtelConfig::from_env() {
        info!(
            endpoint = %otel_cfg.endpoint,
            protocol = %otel_cfg.protocol,
            schema_url = %otel_cfg.schema_url,
            "starting opt-in OpenTelemetry GenAI OTLP exporter"
        );
        bg_tasks.push(silicore_kernel::otel::spawn_otel_exporter(
            state.clone(),
            otel_cfg,
            shutdown_rx,
        ));
    }

    let listener = TcpListener::bind(&bind_addr).await?;
    info!(%bind_addr, version = env!("CARGO_PKG_VERSION"), "silicore-kernel listening");

    axum::serve(listener, build_router(state.clone()))
        .with_graceful_shutdown(shutdown_signal())
        .await?;

    let _ = shutdown_tx.send(true);
    for handle in bg_tasks {
        let _ = handle.await;
    }
    state.io_barrier.cancel_all();
    state.mcp.shutdown_all().await;
    state.telemetry.shutdown().await;

    Ok(())
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sigterm) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sigterm.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        () = ctrl_c => {},
        () = terminate => {},
    }
    info!("silicore-kernel shutting down");
}
