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
