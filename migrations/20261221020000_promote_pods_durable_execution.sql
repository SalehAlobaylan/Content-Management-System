-- Promote Pods durable content-stage execution from legacy to durable_required.
-- Without durable_required, contentstage.executionAllowed() returns false on every
-- worker claim poll (204 No Content), leaving approved episodes stuck in media queued
-- indefinitely even when media-executor is healthy and pods_episode_execution_slot is empty.

INSERT INTO content_stage_cutovers (
    tenant_id,
    lane,
    mode,
    protocol_version,
    promoted_by,
    promoted_at,
    updated_at
)
VALUES (
    'default',
    'pods',
    'durable_required',
    'content-stage/v1',
    'migration:20261221020000_promote_pods_durable_execution',
    NOW(),
    NOW()
)
ON CONFLICT (tenant_id, lane) DO UPDATE
SET mode = 'durable_required',
    promoted_by = CASE
        WHEN COALESCE(content_stage_cutovers.promoted_by, '') = ''
            THEN 'migration:20261221020000_promote_pods_durable_execution'
        ELSE content_stage_cutovers.promoted_by
    END,
    promoted_at = COALESCE(content_stage_cutovers.promoted_at, NOW()),
    updated_at = NOW()
WHERE content_stage_cutovers.mode = 'legacy';

UPDATE content_stage_cutovers
SET mode = 'durable_required',
    promoted_by = CASE
        WHEN COALESCE(promoted_by, '') = ''
            THEN 'migration:20261221020000_promote_pods_durable_execution'
        ELSE promoted_by
    END,
    promoted_at = COALESCE(promoted_at, NOW()),
    updated_at = NOW()
WHERE lane = 'pods'
  AND mode = 'legacy';
