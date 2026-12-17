-- Plan 01 (Short-Form Normalization): Short-form source foundation & System-One intake router policies.
-- Expand content_sources_type_check safely (NOT VALID -> VALIDATE -> swap)
ALTER TABLE content_sources ADD CONSTRAINT content_sources_type_shortform_check
 CHECK (type IN ('RSS','WEBSITE','TELEGRAM','TWITTER','REDDIT','PODCAST','YOUTUBE','TIKTOK','INSTAGRAM','UPLOAD','MANUAL')) NOT VALID;
ALTER TABLE content_sources VALIDATE CONSTRAINT content_sources_type_shortform_check;
ALTER TABLE content_sources DROP CONSTRAINT IF EXISTS content_sources_type_check;
ALTER TABLE content_sources RENAME CONSTRAINT content_sources_type_shortform_check TO content_sources_type_check;

ALTER TABLE content_sources
    ADD COLUMN IF NOT EXISTS normalization_mode VARCHAR(32);

ALTER TABLE content_sources ADD CONSTRAINT content_sources_normalization_mode_check
 CHECK (normalization_mode IS NULL OR normalization_mode IN (
   'auto_route','news_dispatches_only','long_pods_only','clip_radar_only'
 )) NOT VALID;
ALTER TABLE content_sources VALIDATE CONSTRAINT content_sources_normalization_mode_check;

CREATE TABLE IF NOT EXISTS short_form_intake_policies (
    tenant_id                  VARCHAR(64) PRIMARY KEY,
    enabled                    BOOLEAN NOT NULL DEFAULT false,
    min_transcript_words_news  INTEGER NOT NULL DEFAULT 35,
    min_speech_wpm_pods        INTEGER NOT NULL DEFAULT 70,
    max_daily_posts_per_source INTEGER NOT NULL DEFAULT 25,
    rehost_cover_images        BOOLEAN NOT NULL DEFAULT true,
    updated_by                 VARCHAR(128),
    updated_at                 TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS short_form_intake_decisions (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id        VARCHAR(64) NOT NULL,
    source_id        UUID NOT NULL,
    platform         VARCHAR(16) NOT NULL,
    external_id      VARCHAR(160) NOT NULL,
    route_class      VARCHAR(32) NOT NULL,
    confidence       DOUBLE PRECISION,
    decided_by       VARCHAR(32) NOT NULL,
    downloaded_media BOOLEAN NOT NULL DEFAULT false,
    content_item_id  UUID,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, platform, external_id)
);

CREATE INDEX IF NOT EXISTS idx_sf_intake_decisions_tenant_route
    ON short_form_intake_decisions (tenant_id, route_class, created_at DESC);
