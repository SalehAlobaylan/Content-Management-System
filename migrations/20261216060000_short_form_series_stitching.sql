-- Plan 06: Multi-Part Series Stitching (Part 1..N) & Multi-Voice Audio Briefings (V2 Pods)

CREATE TABLE IF NOT EXISTS short_form_series_buffers (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id               VARCHAR(64) NOT NULL,
    mode                    VARCHAR(32) NOT NULL CHECK (mode IN ('stitched_series','multi_voice_briefing')),
    platform                VARCHAR(16) NOT NULL CHECK (platform IN ('TIKTOK','INSTAGRAM','MIXED')),
    creator_handle          VARCHAR(160),
    story_id                UUID,
    series_key              VARCHAR(255) NOT NULL,
    declared_total_parts    INTEGER,
    state                   VARCHAR(32) NOT NULL DEFAULT 'collecting'
                            CHECK (state IN ('collecting','ready_to_stitch','stitching','published','expired_insufficient','failed')),
    total_duration_sec      INTEGER NOT NULL DEFAULT 0,
    min_pairwise_cohesion   DOUBLE PRECISION,
    closes_at               TIMESTAMPTZ NOT NULL,
    published_content_id    UUID,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, mode, series_key)
);

CREATE INDEX IF NOT EXISTS idx_sf_series_buffers_state_closes
    ON short_form_series_buffers (tenant_id, state, closes_at ASC);

CREATE TABLE IF NOT EXISTS short_form_series_parts (
    id                      UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    buffer_id               UUID NOT NULL REFERENCES short_form_series_buffers(id) ON DELETE CASCADE,
    part_ordinal            INTEGER NOT NULL CHECK (part_ordinal >= 1),
    platform                VARCHAR(16) NOT NULL,
    external_id             VARCHAR(160) NOT NULL,
    creator_handle          VARCHAR(160) NOT NULL,
    creator_display_name    VARCHAR(200),
    original_url            TEXT NOT NULL,
    s3_audio_key            TEXT NOT NULL,
    duration_ms             INTEGER NOT NULL CHECK (duration_ms > 0),
    transcript_segments     JSONB NOT NULL DEFAULT '[]'::jsonb,
    published_at            TIMESTAMPTZ NOT NULL,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (buffer_id, platform, external_id)
);

CREATE INDEX IF NOT EXISTS idx_sf_series_parts_buffer_ordinal
    ON short_form_series_parts (buffer_id, part_ordinal ASC, published_at ASC);

ALTER TABLE content_items
    ADD COLUMN IF NOT EXISTS synthesis_mode VARCHAR(32) NOT NULL DEFAULT 'raw'
        CHECK (synthesis_mode IN ('raw','stitched_series','multi_voice_briefing')),
    ADD COLUMN IF NOT EXISTS stitched_part_manifest JSONB;

ALTER TABLE short_form_intake_policies
    ADD COLUMN IF NOT EXISTS enable_series_stitching BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS enable_multi_voice_briefings BOOLEAN NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS series_buffer_window_hours INTEGER NOT NULL DEFAULT 48,
    ADD COLUMN IF NOT EXISTS min_series_cohesion DOUBLE PRECISION NOT NULL DEFAULT 0.75;
