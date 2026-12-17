-- Plan 02: Spoken Dispatches & Official News Alerts (format = DISPATCH)
-- Adds official-source verification flag, dispatch provenance & companion audio
-- columns on content_items, and tenant-level companion audio policy knobs.

ALTER TABLE content_sources
    ADD COLUMN IF NOT EXISTS is_verified_official BOOLEAN NOT NULL DEFAULT false;

ALTER TABLE content_items
    ADD COLUMN IF NOT EXISTS source_provenance JSONB,
    ADD COLUMN IF NOT EXISTS companion_audio_url TEXT,
    ADD COLUMN IF NOT EXISTS companion_audio_duration_sec INTEGER
        CHECK (companion_audio_duration_sec IS NULL OR companion_audio_duration_sec > 0),
    ADD COLUMN IF NOT EXISTS is_verified_official_source BOOLEAN NOT NULL DEFAULT false;

ALTER TABLE short_form_intake_policies
    ADD COLUMN IF NOT EXISTS enable_dispatch_companion_audio BOOLEAN NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS max_companion_audio_sec INTEGER NOT NULL DEFAULT 180
        CHECK (max_companion_audio_sec >= 0);

CREATE INDEX IF NOT EXISTS idx_content_items_verified_official_news
    ON content_items (tenant_id, published_at DESC)
    WHERE type = 'NEWS' AND is_verified_official_source = true;
