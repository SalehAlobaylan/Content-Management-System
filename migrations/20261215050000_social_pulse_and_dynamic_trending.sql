-- Plan 05: Social Pulse, Comment Demand & Dynamic Interest Graph.
-- Idempotent canonical migration (Neon PostgreSQL 15+).

CREATE TABLE IF NOT EXISTS social_demand_signals (
    id                    BIGSERIAL PRIMARY KEY,
    public_id             UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    tenant_id             VARCHAR(64) NOT NULL,
    window_bucket         TIMESTAMPTZ NOT NULL,
    intent_kind           VARCHAR(32) NOT NULL,
    label_ar              TEXT NOT NULL,
    label_en              TEXT NOT NULL,
    embedding             vector(1024),
    embedding_model       VARCHAR(80),
    mention_count         INTEGER NOT NULL DEFAULT 0,
    source_platform_count SMALLINT NOT NULL DEFAULT 1,
    source_platforms      JSONB NOT NULL DEFAULT '[]'::jsonb,
    momentum_score        DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    mapped_topic_id       UUID REFERENCES topics(public_id) ON DELETE SET NULL,
    mapped_story_id       UUID,
    sanitized_examples    JSONB NOT NULL DEFAULT '[]'::jsonb,
    expires_at            TIMESTAMPTZ NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_social_demand_tenant_window
    ON social_demand_signals (tenant_id, window_bucket DESC, momentum_score DESC);

CREATE TABLE IF NOT EXISTS search_trending_snapshots (
    id           BIGSERIAL PRIMARY KEY,
    tenant_id    VARCHAR(64) NOT NULL,
    locale       VARCHAR(8) NOT NULL DEFAULT 'ar',
    items        JSONB NOT NULL DEFAULT '[]'::jsonb,
    as_of        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at   TIMESTAMPTZ NOT NULL,
    UNIQUE (tenant_id, locale)
);

CREATE TABLE IF NOT EXISTS search_trending_overrides (
    id           BIGSERIAL PRIMARY KEY,
    public_id    UUID NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    tenant_id    VARCHAR(64) NOT NULL,
    action       VARCHAR(16) NOT NULL,
    query_key    TEXT NOT NULL,
    label_ar     TEXT,
    label_en     TEXT,
    reason       TEXT NOT NULL,
    expires_at   TIMESTAMPTZ NOT NULL,
    actor_id     VARCHAR(128) NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS social_pulse_policies (
    id                     BIGSERIAL PRIMARY KEY,
    tenant_id              VARCHAR(64) NOT NULL UNIQUE,
    enabled                BOOLEAN NOT NULL DEFAULT FALSE,
    sweep_interval_minutes INTEGER NOT NULL DEFAULT 300,
    min_mention_threshold  INTEGER NOT NULL DEFAULT 10,
    min_platform_count     INTEGER NOT NULL DEFAULT 2,
    weight_internal        DOUBLE PRECISION NOT NULL DEFAULT 0.40,
    weight_news            DOUBLE PRECISION NOT NULL DEFAULT 0.35,
    weight_pulse           DOUBLE PRECISION NOT NULL DEFAULT 0.25,
    updated_by             VARCHAR(128),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

ALTER TABLE topic_proposals
    ADD COLUMN IF NOT EXISTS origin VARCHAR(32) NOT NULL DEFAULT 'corpus_tags';
