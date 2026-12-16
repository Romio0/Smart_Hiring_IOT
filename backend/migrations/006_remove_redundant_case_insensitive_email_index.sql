-- The lowercase CHECK constraint plus UNIQUE (job_id, email) already enforce
-- case-insensitive uniqueness because application emails are normalized before
-- persistence. Remove the redundant functional index.
DROP INDEX IF EXISTS uq_applications_job_email_ci;
