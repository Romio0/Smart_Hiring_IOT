CREATE TABLE jobs (
    job_id BIGINT PRIMARY KEY,
    title VARCHAR(200) NOT NULL,
    description TEXT NOT NULL,
    location VARCHAR(120) NULL,
    remote BOOLEAN NOT NULL DEFAULT FALSE,
    requirements JSONB NOT NULL,
    weights JSONB NOT NULL,
    top_n SMALLINT NOT NULL DEFAULT 10,
    blind_review BOOLEAN NOT NULL DEFAULT FALSE,
    status VARCHAR(10) NOT NULL DEFAULT 'OPEN',
    version INT NOT NULL DEFAULT 1,
    closes_at TIMESTAMPTZ NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
