-- Multi-Platform Feeds Finding, Source Intelligence Graph & Outlier-Smart Backfill (Plan 02)
-- Canonical CMS migration. Apply explicitly via ./scripts/cms-migrate.sh --env ID apply.

ALTER TABLE discovery_configs
    ADD COLUMN IF NOT EXISTS reddit_discovery_enabled        BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS spotify_discovery_enabled       BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS short_form_bridge_enabled       BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS weight_outlier                  DOUBLE PRECISION NOT NULL DEFAULT 0.0,
    ADD COLUMN IF NOT EXISTS media_initial_backfill_strategy VARCHAR(24) NOT NULL DEFAULT 'newest_only',
    ADD COLUMN IF NOT EXISTS media_initial_newest_count      INTEGER NOT NULL DEFAULT 2,
    ADD COLUMN IF NOT EXISTS media_initial_outlier_count     INTEGER NOT NULL DEFAULT 3,
    ADD COLUMN IF NOT EXISTS outlier_min_sample_size         INTEGER NOT NULL DEFAULT 5,
    ADD COLUMN IF NOT EXISTS outlier_min_multiplier          DOUBLE PRECISION NOT NULL DEFAULT 2.0;

ALTER TABLE source_suggestions
    ADD COLUMN IF NOT EXISTS outlier_hit_rate    DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS breakout_ratio      DOUBLE PRECISION,
    ADD COLUMN IF NOT EXISTS outlier_sample_size INTEGER,
    ADD COLUMN IF NOT EXISTS bridge_provenance   JSONB;
