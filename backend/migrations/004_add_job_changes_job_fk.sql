-- Keep the event history scoped to an existing job. Existing orphan rows must
-- be resolved before this migration can be applied.
ALTER TABLE job_changes
    ADD CONSTRAINT fk_job_changes_job
    FOREIGN KEY (job_id) REFERENCES jobs(job_id) ON DELETE CASCADE;
