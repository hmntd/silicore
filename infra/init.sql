CREATE TABLE IF NOT EXISTS silicore_jobs (
    job_id UUID PRIMARY KEY,
    goal TEXT NOT NULL,
    dag_json JSONB NOT NULL,
    status TEXT NOT NULL,
    tokens_used BIGINT NOT NULL DEFAULT 0,
    cost_usd DOUBLE PRECISION NOT NULL DEFAULT 0,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS silicore_artifacts (
    job_id UUID NOT NULL REFERENCES silicore_jobs(job_id) ON DELETE CASCADE,
    artifact_key TEXT NOT NULL,
    version BIGINT NOT NULL,
    writer_task_id TEXT NOT NULL,
    token_count INTEGER NOT NULL,
    payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (job_id, artifact_key, version)
);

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
);

CREATE INDEX IF NOT EXISTS idx_silicore_telemetry_job_seq
    ON silicore_telemetry_events (job_id, seq_id);
