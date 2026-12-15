CREATE TABLE job_changes (
    job_id BIGINT NOT NULL,
    seq BIGINT NOT NULL,
    type VARCHAR(24) NOT NULL,
    payload JSONB NOT NULL,
    ts TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (job_id, seq)
);
