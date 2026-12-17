-- Additive schema expansion for Dual-Lane Creator Digest Pods:
-- 1. Allow 'news_and_digest_pods' in content_sources_normalization_mode_check
-- 2. Allow 'creator_digest' in short_form_series_buffers.mode CHECK constraint
-- 3. Allow 'creator_digest' in content_items.synthesis_mode CHECK constraint

ALTER TABLE content_sources ADD CONSTRAINT content_sources_normalization_mode_v2_check
 CHECK (normalization_mode IS NULL OR normalization_mode IN (
   'auto_route','news_dispatches_only','news_and_digest_pods','long_pods_only','clip_radar_only'
 )) NOT VALID;
ALTER TABLE content_sources VALIDATE CONSTRAINT content_sources_normalization_mode_v2_check;
ALTER TABLE content_sources DROP CONSTRAINT IF EXISTS content_sources_normalization_mode_check;
ALTER TABLE content_sources RENAME CONSTRAINT content_sources_normalization_mode_v2_check TO content_sources_normalization_mode_check;

ALTER TABLE short_form_series_buffers ADD CONSTRAINT short_form_series_buffers_mode_v2_check
 CHECK (mode IN ('stitched_series','multi_voice_briefing','creator_digest')) NOT VALID;
ALTER TABLE short_form_series_buffers VALIDATE CONSTRAINT short_form_series_buffers_mode_v2_check;
ALTER TABLE short_form_series_buffers DROP CONSTRAINT IF EXISTS short_form_series_buffers_mode_check;
ALTER TABLE short_form_series_buffers RENAME CONSTRAINT short_form_series_buffers_mode_v2_check TO short_form_series_buffers_mode_check;

ALTER TABLE content_items ADD CONSTRAINT content_items_synthesis_mode_v2_check
 CHECK (synthesis_mode IN ('raw','stitched_series','multi_voice_briefing','creator_digest')) NOT VALID;
ALTER TABLE content_items VALIDATE CONSTRAINT content_items_synthesis_mode_v2_check;
ALTER TABLE content_items DROP CONSTRAINT IF EXISTS content_items_synthesis_mode_check;
ALTER TABLE content_items RENAME CONSTRAINT content_items_synthesis_mode_v2_check TO content_items_synthesis_mode_check;
