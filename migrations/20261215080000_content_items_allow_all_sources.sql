-- Expand content_items_source_check so REDDIT, TWITTER, TELEGRAM, WEBSITE, TIKTOK, and INSTAGRAM
-- content items can be persisted alongside RSS, PODCAST, YOUTUBE, UPLOAD, MANUAL.
ALTER TABLE content_items ADD CONSTRAINT content_items_source_expanded_check
 CHECK (source IN ('RSS','PODCAST','YOUTUBE','TWITTER','TELEGRAM','REDDIT','WEBSITE','UPLOAD','MANUAL','TIKTOK','INSTAGRAM')) NOT VALID;
ALTER TABLE content_items VALIDATE CONSTRAINT content_items_source_expanded_check;
ALTER TABLE content_items DROP CONSTRAINT IF EXISTS content_items_source_check;
ALTER TABLE content_items RENAME CONSTRAINT content_items_source_expanded_check TO content_items_source_check;
