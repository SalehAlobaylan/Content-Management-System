-- Plan 04: System-One Calibrated Decision Engine Governance & Calibration Ledger.
-- Idempotent canonical migration (Neon PostgreSQL 15+).

CREATE TABLE IF NOT EXISTS decision_task_policies (
    id                 BIGSERIAL PRIMARY KEY,
    tenant_id          VARCHAR(64) NOT NULL,
    task_key           VARCHAR(64) NOT NULL,
    mode               VARCHAR(16) NOT NULL DEFAULT 'disabled',
    backend_preference VARCHAR(32) NOT NULL DEFAULT 'monid_jev',
    s2_cascade_low_p   DOUBLE PRECISION NOT NULL DEFAULT 0.35,
    s2_cascade_high_p  DOUBLE PRECISION NOT NULL DEFAULT 0.75,
    daily_cap_usd      NUMERIC(30,12),
    version            BIGINT NOT NULL DEFAULT 1,
    updated_by         VARCHAR(128),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, task_key)
);

CREATE TABLE IF NOT EXISTS decision_calibration_observations (
    id                   BIGSERIAL PRIMARY KEY,
    tenant_id            VARCHAR(64) NOT NULL,
    task_key             VARCHAR(64) NOT NULL,
    task_version         VARCHAR(24) NOT NULL,
    subject_id           VARCHAR(128) NOT NULL,
    backend_provider     VARCHAR(64) NOT NULL,
    backend_model        VARCHAR(128) NOT NULL,
    predicted_label      VARCHAR(64) NOT NULL,
    predicted_prob       DOUBLE PRECISION NOT NULL,
    full_outcome         JSONB NOT NULL,
    human_label          VARCHAR(64),
    human_actor_id       VARCHAR(128),
    excluded_self_graded BOOLEAN NOT NULL DEFAULT FALSE,
    observed_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at          TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_decision_calib_task_resolved
    ON decision_calibration_observations (tenant_id, task_key, resolved_at DESC)
    WHERE human_label IS NOT NULL AND excluded_self_graded = FALSE;

CREATE INDEX IF NOT EXISTS idx_decision_calib_subject
    ON decision_calibration_observations (tenant_id, task_key, subject_id)
    WHERE resolved_at IS NULL;

-- Idempotent seed entries for decision_s1 pricing in ai_price_book ($0.042 / 1M tokens)
INSERT INTO ai_price_book (spend_class, provider, model_pattern, input_usd_per_1m, output_usd_per_1m, unit_usd, effective_from, note, created_by)
SELECT v.spend_class, v.provider, v.model_pattern, v.input_usd_per_1m, v.output_usd_per_1m, 0.0::double precision, '2026-12-01T00:00:00Z'::timestamptz, v.note, 'migration:20261215040000'
FROM (VALUES
    ('decision_s1', 'monid_typesafe', 'jev-', 0.042::double precision, 0.042::double precision, 'Monid TypeSafe Jev System-One calibrated decision layer ($0.042/1M tokens, 0% markup)'),
    ('decision_s1', '*',              '*',    0.042::double precision, 0.042::double precision, 'Fallback System-One calibrated decision pricing')
) AS v(spend_class, provider, model_pattern, input_usd_per_1m, output_usd_per_1m, note)
WHERE NOT EXISTS (
    SELECT 1 FROM ai_price_book p
    WHERE p.spend_class = v.spend_class
      AND p.provider = v.provider
      AND p.model_pattern = v.model_pattern
);
