CREATE TABLE jobs(
    job_id UUID PRIMARY KEY,
    upload_id UUID NOT NULL,
    status TEXT NOT NULL DEFAULT 'queued',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    error TEXT
);