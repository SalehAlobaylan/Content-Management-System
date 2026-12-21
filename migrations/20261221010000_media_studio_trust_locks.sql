-- Canonical migration: Media Studio per-code trust locks (Plan 044).
-- Allows operators to manually lock an individual review-reason code off from
-- Safe Auto auto-publication without disabling Media Studio or pausing all lanes.

CREATE TABLE IF NOT EXISTS media_studio_trust_locks (
    tenant_id   VARCHAR(64)  NOT NULL,
    review_code VARCHAR(32)  NOT NULL,
    locked_by   VARCHAR(255) NOT NULL DEFAULT '',
    reason      TEXT         NOT NULL DEFAULT '',
    created_at  TIMESTAMP    NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMP    NOT NULL DEFAULT NOW(),
    PRIMARY KEY (tenant_id, review_code)
);
