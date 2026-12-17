-- Plan 04: Shared-Audio & Creator Perspectives Layer (format = REACTION)
-- Adds shared_audio_id column + partial index on content_items and tenant-scoped
-- story_perspectives_policies controls.

ALTER TABLE content_items
  ADD COLUMN IF NOT EXISTS shared_audio_id VARCHAR(160);

CREATE INDEX IF NOT EXISTS idx_content_items_shared_audio
  ON content_items (tenant_id, shared_audio_id, published_at DESC)
  WHERE shared_audio_id IS NOT NULL;

CREATE TABLE IF NOT EXISTS story_perspectives_policies (
  tenant_id                 VARCHAR(64) PRIMARY KEY,
  enabled                   BOOLEAN NOT NULL DEFAULT false,
  max_reactions_per_story   INTEGER NOT NULL DEFAULT 5 CHECK (max_reactions_per_story BETWEEN 1 AND 20),
  max_per_creator_per_story INTEGER NOT NULL DEFAULT 1 CHECK (max_per_creator_per_story BETWEEN 1 AND 3),
  min_cosine_attach         DOUBLE PRECISION NOT NULL DEFAULT 0.72 CHECK (min_cosine_attach BETWEEN 0.50 AND 0.95),
  allow_standalone_story    BOOLEAN NOT NULL DEFAULT false,
  updated_by                VARCHAR(128),
  updated_at                TIMESTAMPTZ NOT NULL DEFAULT now()
);
