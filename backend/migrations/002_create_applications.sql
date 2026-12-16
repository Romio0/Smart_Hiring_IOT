CREATE TABLE applications (
    application_id VARCHAR(64) PRIMARY KEY,
    job_id BIGINT NOT NULL REFERENCES jobs(job_id) ON DELETE CASCADE,
    name VARCHAR(120) NOT NULL,
    email VARCHAR(254) NOT NULL,
    phone VARCHAR(40) NULL,
    location VARCHAR(120) NULL,
    cv_text TEXT NOT NULL,
    cv_sha256 CHAR(64) NOT NULL,
    skills TEXT[] NOT NULL DEFAULT '{}',
    years_experience NUMERIC(4,1) NOT NULL DEFAULT 0,
    education VARCHAR(12) NOT NULL DEFAULT 'NONE',
    processing_status VARCHAR(8) NOT NULL DEFAULT 'QUEUED',
    score NUMERIC(5,2) NULL,
    breakdown JSONB NULL,
    matched_skills TEXT[] NULL,
    missing_skills TEXT[] NULL,
    knocked_out BOOLEAN NOT NULL DEFAULT FALSE,
    decision VARCHAR(12) NOT NULL DEFAULT 'NEW',
    decision_note TEXT NULL,
    scored_version INT NULL,
    applied_at TIMESTAMPTZ NOT NULL,
    scored_at TIMESTAMPTZ NULL,
    UNIQUE (job_id, email)
);

CREATE INDEX idx_app_rank
ON applications (job_id, score DESC, applied_at ASC)
WHERE knocked_out = FALSE;

CREATE INDEX idx_app_decision
ON applications (job_id, decision);
