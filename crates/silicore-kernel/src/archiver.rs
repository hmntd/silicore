use std::time::Duration;

use redis::Value as RedisValue;
use redis::aio::ConnectionManager;
use silicore_mem::TELEMETRY_GLOBAL_STREAM;
use sqlx::{PgPool, Row};
use tokio::sync::watch;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::state::AppState;
use crate::telemetry::{EventCategory, EventType, KernelTelemetryEvent, Severity};

/// Redis Streams consumer group name for PostgreSQL telemetry archiving (`RFC-004 §2.1`).
pub const ARCHIVER_CONSUMER_GROUP: &str = "archiver";

/// Idempotently creates the `silicore_telemetry_events` table and `(job_id, seq_id)` index.
pub async fn ensure_telemetry_schema(pg: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS silicore_telemetry_events (
            seq_id BIGINT PRIMARY KEY,
            event_id UUID NOT NULL,
            timestamp_ms BIGINT NOT NULL,
            trace_id TEXT NOT NULL,
            span_id TEXT NOT NULL,
            parent_span_id TEXT,
            job_id UUID,
            task_id TEXT,
            worker_id UUID,
            category TEXT NOT NULL,
            event_type TEXT NOT NULL,
            severity TEXT NOT NULL,
            payload JSONB NOT NULL
        )
        "#,
    )
    .execute(pg)
    .await?;

    sqlx::query(
        r#"
        CREATE INDEX IF NOT EXISTS idx_silicore_telemetry_job_seq
            ON silicore_telemetry_events (job_id, seq_id)
        "#,
    )
    .execute(pg)
    .await?;

    Ok(())
}

/// Ensures the `archiver` consumer group exists on `silicore:telemetry:events`.
async fn ensure_consumer_group(redis: &mut ConnectionManager) -> Result<(), redis::RedisError> {
    let res: Result<String, redis::RedisError> = redis::cmd("XGROUP")
        .arg("CREATE")
        .arg(TELEMETRY_GLOBAL_STREAM)
        .arg(ARCHIVER_CONSUMER_GROUP)
        .arg("0")
        .arg("MKSTREAM")
        .query_async(redis)
        .await;
    match res {
        Ok(_) => Ok(()),
        Err(err) if err.to_string().contains("BUSYGROUP") => Ok(()),
        Err(err) => Err(err),
    }
}

/// Background Redis Streams consumer-group archiver inserting events into PostgreSQL.
///
/// Uses non-blocking `XREADGROUP` calls woken by the telemetry broadcast channel and a short
/// poll timer so it never blocks the shared Redis `ConnectionManager`.
pub async fn run_archiver_loop(state: AppState, mut shutdown: watch::Receiver<bool>) {
    if let Err(err) = ensure_telemetry_schema(&state.pg).await {
        warn!(error = %err, "archiver failed to ensure silicore_telemetry_events schema");
    }

    let mut redis = state.redis.clone();
    if let Err(err) = ensure_consumer_group(&mut redis).await {
        warn!(error = %err, "archiver failed to create consumer group");
        return;
    }

    let consumer_name = format!("archiver-{}", Uuid::now_v7());
    let mut rx = state.telemetry.subscribe();

    // Drain any previously pending entries assigned to this consumer (none for fresh UUID).
    let _ = drain_stream(&mut redis, &state.pg, &consumer_name, "0").await;

    let poll = Duration::from_millis(100);
    loop {
        if let Err(err) = drain_stream(&mut redis, &state.pg, &consumer_name, ">").await {
            warn!(error = %err, "archiver drain_stream failed");
        }

        tokio::select! {
            _ = shutdown.changed() => {
                if *shutdown.borrow() {
                    let _ = drain_stream(&mut redis, &state.pg, &consumer_name, ">").await;
                    break;
                }
            }
            _ = rx.recv() => {}
            () = tokio::time::sleep(poll) => {}
        }
    }

    debug!("telemetry archiver loop exited");
}

async fn drain_stream(
    redis: &mut ConnectionManager,
    pg: &PgPool,
    consumer_name: &str,
    stream_id: &str,
) -> Result<usize, String> {
    let mut total_archived = 0usize;

    loop {
        let raw: RedisValue = redis::cmd("XREADGROUP")
            .arg("GROUP")
            .arg(ARCHIVER_CONSUMER_GROUP)
            .arg(consumer_name)
            .arg("COUNT")
            .arg(64)
            .arg("STREAMS")
            .arg(TELEMETRY_GLOBAL_STREAM)
            .arg(stream_id)
            .query_async(redis)
            .await
            .map_err(|e| {
                if e.to_string().contains("NOGROUP") {
                    // Caller will recreate on next cycle if needed.
                    format!("NOGROUP: {e}")
                } else {
                    e.to_string()
                }
            })?;

        let entries = parse_xreadgroup_entries(raw);
        if entries.is_empty() {
            break;
        }

        let mut ack_ids = Vec::with_capacity(entries.len());
        let mut parsed = Vec::with_capacity(entries.len());
        for (entry_id, event_json) in entries {
            ack_ids.push(entry_id);
            if let Some(raw_json) = event_json {
                match serde_json::from_str::<KernelTelemetryEvent>(&raw_json) {
                    Ok(ev) => parsed.push(ev),
                    Err(err) => {
                        warn!(error = %err, "archiver skipped unparseable telemetry event");
                    }
                }
            }
        }

        if !parsed.is_empty() {
            let mut tx = pg.begin().await.map_err(|e| e.to_string())?;
            for ev in &parsed {
                let payload_json = serde_json::to_value(&ev.payload)
                    .unwrap_or(serde_json::Value::Object(Default::default()));
                sqlx::query(
                    r#"
                    INSERT INTO silicore_telemetry_events (
                        seq_id, event_id, timestamp_ms, trace_id, span_id, parent_span_id,
                        job_id, task_id, worker_id, category, event_type, severity, payload
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
                    ON CONFLICT (seq_id) DO NOTHING
                    "#,
                )
                .bind(ev.seq_id as i64)
                .bind(ev.event_id)
                .bind(ev.timestamp_ms as i64)
                .bind(&ev.trace_id)
                .bind(&ev.span_id)
                .bind(ev.parent_span_id.as_deref())
                .bind(ev.job_id)
                .bind(ev.task_id.as_deref())
                .bind(ev.worker_id)
                .bind(ev.category.as_str())
                .bind(ev.event_type.as_str())
                .bind(ev.severity.as_str())
                .bind(payload_json)
                .execute(&mut *tx)
                .await
                .map_err(|e| e.to_string())?;
            }
            tx.commit().await.map_err(|e| e.to_string())?;
        }

        if !ack_ids.is_empty() {
            let mut cmd = redis::cmd("XACK");
            cmd.arg(TELEMETRY_GLOBAL_STREAM)
                .arg(ARCHIVER_CONSUMER_GROUP);
            for id in &ack_ids {
                cmd.arg(id);
            }
            let _: i64 = cmd.query_async(redis).await.map_err(|e| e.to_string())?;
            total_archived += parsed.len();
        }

        if ack_ids.len() < 64 {
            break;
        }
    }

    Ok(total_archived)
}

/// Queries archived telemetry events for `job_id` strictly after `after_seq`.
pub async fn query_job_events(
    pg: &PgPool,
    job_id: Uuid,
    after_seq: i64,
    limit: i64,
) -> Result<Vec<KernelTelemetryEvent>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        SELECT
            seq_id, event_id, timestamp_ms, trace_id, span_id, parent_span_id,
            job_id, task_id, worker_id, category, event_type, severity, payload
        FROM silicore_telemetry_events
        WHERE job_id = $1 AND seq_id > $2
        ORDER BY seq_id ASC
        LIMIT $3
        "#,
    )
    .bind(job_id)
    .bind(after_seq)
    .bind(limit)
    .fetch_all(pg)
    .await?;

    let mut events = Vec::with_capacity(rows.len());
    for row in rows {
        let cat_str: String = row.try_get("category")?;
        let type_str: String = row.try_get("event_type")?;
        let sev_str: String = row.try_get("severity")?;
        let category: EventCategory = serde_json::from_value(serde_json::Value::String(cat_str))
            .unwrap_or(EventCategory::Scheduler);
        let event_type: EventType = serde_json::from_value(serde_json::Value::String(type_str))
            .unwrap_or(EventType::TaskStateChanged);
        let severity: Severity =
            serde_json::from_value(serde_json::Value::String(sev_str)).unwrap_or(Severity::Info);

        events.push(KernelTelemetryEvent {
            event_id: row.try_get("event_id")?,
            seq_id: row.try_get::<i64, _>("seq_id")?.max(1) as u64,
            timestamp_ms: row.try_get::<i64, _>("timestamp_ms")?.max(0) as u64,
            trace_id: row.try_get("trace_id")?,
            span_id: row.try_get("span_id")?,
            parent_span_id: row.try_get("parent_span_id")?,
            job_id: row.try_get("job_id")?,
            task_id: row.try_get("task_id")?,
            worker_id: row.try_get("worker_id")?,
            category,
            event_type,
            severity,
            payload: row.try_get("payload")?,
        });
    }

    Ok(events)
}

fn parse_xreadgroup_entries(raw: RedisValue) -> Vec<(String, Option<String>)> {
    let RedisValue::Array(streams) = raw else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for stream in streams {
        let RedisValue::Array(stream_parts) = stream else {
            continue;
        };
        if stream_parts.len() != 2 {
            continue;
        }
        let RedisValue::Array(entries) = &stream_parts[1] else {
            continue;
        };
        for entry in entries {
            let RedisValue::Array(parts) = entry else {
                continue;
            };
            if parts.len() != 2 {
                continue;
            }
            let id = match &parts[0] {
                RedisValue::BulkString(b) => String::from_utf8_lossy(b).into_owned(),
                _ => continue,
            };
            let mut event_json = None;
            if let RedisValue::Array(kvs) = &parts[1] {
                for [k, v] in kvs.as_chunks::<2>().0 {
                    if let (RedisValue::BulkString(kb), RedisValue::BulkString(vb)) = (k, v)
                        && kb.as_slice() == b"event"
                    {
                        event_json = Some(String::from_utf8_lossy(vb).into_owned());
                    }
                }
            }
            out.push((id, event_json));
        }
    }
    out
}
