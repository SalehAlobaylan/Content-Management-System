-- Plan 03: Pods Pre-Screening, Outlier Cold-Start Prior & Hook-Aware Atomization.
-- Idempotent canonical migration (Neon PostgreSQL 15+).

CREATE TABLE IF NOT EXISTS media_upstream_signals (
    content_item_id      UUID PRIMARY KEY REFERENCES content_items(public_id) ON DELETE CASCADE,
    tenant_id            VARCHAR(64) NOT NULL,
    comparable_format    VARCHAR(32) NOT NULL DEFAULT 'unknown',
    sample_size          INTEGER NOT NULL DEFAULT 0,
    channel_median_views BIGINT,
    item_views           BIGINT,
    channel_subscribers  BIGINT,
    outlier_multiplier   DOUBLE PRECISION,
    breakout_ratio       DOUBLE PRECISION,
    prescreen_status     VARCHAR(32) NOT NULL DEFAULT 'not_run',
    prescreen_reason     TEXT,
    observed_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_media_upstream_signals_tenant
    ON media_upstream_signals (tenant_id, outlier_multiplier DESC NULLS LAST);

ALTER TABLE chapters
    ADD COLUMN IF NOT EXISTS hook_score           DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS hook_type            VARCHAR(24),
    ADD COLUMN IF NOT EXISTS hook_payoff_sec      INTEGER,
    ADD COLUMN IF NOT EXISTS comment_anchor_count INTEGER NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS comment_anchors      JSONB,
    ADD COLUMN IF NOT EXISTS hook_audit_version   VARCHAR(24);

ALTER TABLE media_intelligence_configs
    ADD COLUMN IF NOT EXISTS outlier_prior_weight    DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS outlier_prior_k         DOUBLE PRECISION NOT NULL DEFAULT 1.5,
    ADD COLUMN IF NOT EXISTS outlier_min_sample_size INTEGER NOT NULL DEFAULT 5;

ALTER TABLE media_atomization_policies
    ADD COLUMN IF NOT EXISTS prescreen_enabled BOOLEAN NOT NULL DEFAULT FALSE;
