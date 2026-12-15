-- Expand content_sources_type_check to allow REDDIT sources (Plan 01/02).
-- Add and validate the wider replacement before dropping the old constraint.
ALTER TABLE content_sources ADD CONSTRAINT content_sources_type_reddit_check
 CHECK (type IN ('RSS','WEBSITE','TELEGRAM','TWITTER','REDDIT','PODCAST','YOUTUBE','UPLOAD','MANUAL')) NOT VALID;
ALTER TABLE content_sources VALIDATE CONSTRAINT content_sources_type_reddit_check;
ALTER TABLE content_sources DROP CONSTRAINT IF EXISTS content_sources_type_check;
ALTER TABLE content_sources RENAME CONSTRAINT content_sources_type_reddit_check TO content_sources_type_check;
