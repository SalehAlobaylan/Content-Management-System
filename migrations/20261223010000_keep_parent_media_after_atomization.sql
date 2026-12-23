ALTER TABLE media_atomization_policies
    ADD COLUMN IF NOT EXISTS keep_parent_media_after_atomization BOOLEAN NOT NULL DEFAULT FALSE;
