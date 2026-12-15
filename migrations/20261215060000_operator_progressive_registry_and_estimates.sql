-- Plan 06: Wahb Operator Progressive Discovery, Pre-Flight Cost Estimates & Adapter Provenance
-- Extends operator_investigations with progressive collector hydration telemetry
-- and operator_action_plans with signed pre-flight cost estimates.

ALTER TABLE operator_investigations
    ADD COLUMN IF NOT EXISTS selected_collectors JSONB NOT NULL DEFAULT '[]'::jsonb,
    ADD COLUMN IF NOT EXISTS packet_token_estimate INTEGER;

ALTER TABLE operator_action_plans
    ADD COLUMN IF NOT EXISTS cost_estimate JSONB,
    ADD COLUMN IF NOT EXISTS estimation_basis VARCHAR(24),
    ADD COLUMN IF NOT EXISTS estimate_digest CHAR(64);

CREATE INDEX IF NOT EXISTS idx_operator_action_plans_estimate_digest
    ON operator_action_plans (estimate_digest)
    WHERE estimate_digest IS NOT NULL;
