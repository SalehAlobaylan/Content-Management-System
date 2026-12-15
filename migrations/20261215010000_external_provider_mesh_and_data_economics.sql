-- External Provider Mesh, Declarative Capability Router & Data Economics (Plan 01)
-- Canonical CMS migration. Apply explicitly via ./scripts/cms-migrate.sh --env ID apply.

CREATE TABLE IF NOT EXISTS external_provider_policies (
    id                     BIGSERIAL PRIMARY KEY,
    tenant_id              VARCHAR(64) NOT NULL,
    capability             VARCHAR(64) NOT NULL,
    tier0_enabled          BOOLEAN NOT NULL DEFAULT TRUE,
    tier1_free_enabled     BOOLEAN NOT NULL DEFAULT FALSE,
    tier2_paid_enabled     BOOLEAN NOT NULL DEFAULT FALSE,
    tier3_official_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    pinned_adapters        JSONB NOT NULL DEFAULT '[]'::jsonb,
    max_cost_per_call_usd  NUMERIC(30,12) NOT NULL DEFAULT 0.005000000000,
    daily_free_soft_cap    INTEGER NOT NULL DEFAULT 180,
    raw_cache_ttl_sec      INTEGER NOT NULL DEFAULT 1800,
    breaker_fail_threshold INTEGER NOT NULL DEFAULT 5,
    breaker_cooldown_sec   INTEGER NOT NULL DEFAULT 300,
    version                BIGINT NOT NULL DEFAULT 1,
    updated_by             VARCHAR(128),
    created_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, capability)
);

CREATE TABLE IF NOT EXISTS external_adapter_health_rollups (
    id                   BIGSERIAL PRIMARY KEY,
    tenant_id            VARCHAR(64) NOT NULL,
    window_start         TIMESTAMPTZ NOT NULL,
    capability           VARCHAR(64) NOT NULL,
    adapter_id           VARCHAR(160) NOT NULL,
    tier                 SMALLINT NOT NULL,
    calls_total          BIGINT NOT NULL DEFAULT 0,
    calls_ok             BIGINT NOT NULL DEFAULT 0,
    calls_empty          BIGINT NOT NULL DEFAULT 0,
    calls_rate_limited   BIGINT NOT NULL DEFAULT 0,
    calls_schema_drift   BIGINT NOT NULL DEFAULT 0,
    calls_provider_err   BIGINT NOT NULL DEFAULT 0,
    calls_budget_blocked BIGINT NOT NULL DEFAULT 0,
    calls_cached         BIGINT NOT NULL DEFAULT 0,
    p50_latency_ms       INTEGER,
    p95_latency_ms       INTEGER,
    settled_cost_usd     NUMERIC(30,12) NOT NULL DEFAULT 0,
    ready_items_yielded  BIGINT NOT NULL DEFAULT 0,
    updated_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tenant_id, window_start, capability, adapter_id)
);

CREATE INDEX IF NOT EXISTS idx_ext_adapter_health_lookup
    ON external_adapter_health_rollups (tenant_id, capability, window_start DESC);

-- Idempotent seed entries for external_data providers in ai_price_book
INSERT INTO ai_price_book (spend_class, provider, model_pattern, input_usd_per_1m, output_usd_per_1m, unit_usd, effective_from, note, created_by)
SELECT v.spend_class, v.provider, v.model_pattern, 0, 0, v.unit_usd, '2026-12-01T00:00:00Z'::timestamptz, v.note, 'migration:20261215010000'
FROM (VALUES
    ('external_data', 'monid:sft',            '*', 0.00000::double precision, 'Monid Simple Free Tools ($0.00 free tier)'),
    ('external_data', 'monid:tinyfish',       '*', 0.00000::double precision, 'Monid TinyFish free web search & fetch'),
    ('external_data', 'monid:crawl4ai',       '*', 0.00014::double precision, 'Monid Crawl4AI sub-millicent social/web'),
    ('external_data', 'monid:litescrape',     '*', 0.00015::double precision, 'Monid Litescrape ($0.00015/call)'),
    ('external_data', 'monid:search1api',     '*', 0.00050::double precision, 'Monid Search1API ($0.00050/call)'),
    ('external_data', 'monid:firecrawl',      '*', 0.00100::double precision, 'Monid Firecrawl ($0.00100/call)'),
    ('external_data', 'monid:tikhub',         '*', 0.00150::double precision, 'Monid TikHub social endpoints'),
    ('external_data', 'monid:scrapecreators', '*', 0.00190::double precision, 'Monid ScrapeCreators ($0.00190/call)')
) AS v(spend_class, provider, model_pattern, unit_usd, note)
WHERE NOT EXISTS (
    SELECT 1 FROM ai_price_book p
    WHERE p.spend_class = v.spend_class
      AND p.provider = v.provider
      AND p.model_pattern = v.model_pattern
);
