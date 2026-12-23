-- Allow operators to toggle per-phase singleton admission (1 active episode per
-- heavy phase: media, transcript, atomization) on or off from Media Studio Controls
-- without restarting workers.
ALTER TABLE content_stage_controls
    ADD COLUMN IF NOT EXISTS phase_singleton_enabled BOOLEAN NOT NULL DEFAULT TRUE;
