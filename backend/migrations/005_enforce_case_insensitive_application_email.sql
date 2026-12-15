-- Normalize existing values first. If two applications for the same job have
-- emails differing only by case, the unique index below will fail; resolve
-- those conflicting records explicitly rather than deleting application data.
UPDATE applications SET email = lower(btrim(email));

ALTER TABLE applications
    ADD CONSTRAINT chk_applications_email_lowercase
    CHECK (email = lower(btrim(email)));

CREATE UNIQUE INDEX uq_applications_job_email_ci
    ON applications (job_id, lower(email));
