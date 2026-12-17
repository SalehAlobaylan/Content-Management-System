-- Plan 05: Long-Form Direct Pods & Viral Clip-to-Chapter Hook Anchors
-- Additive schema only; preserves expired processing history.

CREATE TABLE IF NOT EXISTS short_form_clip_anchors (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    tenant_id VARCHAR(64) NOT NULL,
    parent_content_item_id UUID NOT NULL REFERENCES content_items(public_id) ON DELETE CASCADE,
    clip_platform VARCHAR(16) NOT NULL CHECK (clip_platform IN ('TIKTOK', 'INSTAGRAM')),
    clip_external_id VARCHAR(160) NOT NULL,
    clip_url TEXT NOT NULL,
    clip_creator_handle VARCHAR(160),
    clip_views BIGINT NOT NULL DEFAULT 0,
    clip_likes BIGINT NOT NULL DEFAULT 0,
    matched_start_ms INTEGER NOT NULL CHECK (matched_start_ms >= 0),
    matched_end_ms INTEGER NOT NULL CHECK (matched_end_ms >= matched_start_ms),
    match_confidence DOUBLE PRECISION NOT NULL CHECK (match_confidence BETWEEN 0 AND 1),
    consumed_by_generation_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (tenant_id, parent_content_item_id, clip_platform, clip_external_id)
);

CREATE INDEX IF NOT EXISTS idx_sf_clip_anchors_parent
    ON short_form_clip_anchors (tenant_id, parent_content_item_id, match_confidence DESC);

ALTER TABLE content_items
    ADD COLUMN IF NOT EXISTS clip_anchor_boost_score DOUBLE PRECISION NOT NULL DEFAULT 0.0;
