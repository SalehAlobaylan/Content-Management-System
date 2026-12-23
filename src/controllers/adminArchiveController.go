package controllers

import (
	"content-management-system/src/lifecycle"
	"content-management-system/src/models"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	archiveIDsLimit                   = 500
	archiveModeAll                    = "archive_all"
	archiveModeReclaimParentMediaOnly = "reclaim_parent_media_only"
)

func normalizeArchiveMode(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", archiveModeAll:
		return archiveModeAll, nil
	case archiveModeReclaimParentMediaOnly:
		return archiveModeReclaimParentMediaOnly, nil
	default:
		return "", fmt.Errorf("invalid archive mode %q", raw)
	}
}

type archivePreviewRequest struct {
	IDs             []string `json:"ids" binding:"required,min=1"`
	CascadeChildren *bool    `json:"cascade_children"`
}

type archivePreviewResponse struct {
	SelectedCount       int      `json:"selected_count"`
	ChildCount          int      `json:"child_count"`
	TotalCount          int      `json:"total_count"`
	TotalBytes          int64    `json:"total_bytes"`
	ParentBytes         int64    `json:"parent_bytes"`
	ChildBytes          int64    `json:"child_bytes"`
	ParentMediaCount    int      `json:"parent_media_count"`
	ChildMediaCount     int      `json:"child_media_count"`
	AvailableChildCount int      `json:"available_child_count"`
	AvailableChildBytes int64    `json:"available_child_bytes"`
	MediaItemCount      int      `json:"media_item_count"`
	AlreadyArchived     int      `json:"already_archived_count"`
	ActiveStageCount    int      `json:"active_stage_count"`
	ActiveStageItemIDs  []string `json:"active_stage_item_ids"`
}

type archiveAndPurgeRequest struct {
	IDs                []string `json:"ids" binding:"required,min=1"`
	Mode               string   `json:"mode"`
	CascadeChildren    *bool    `json:"cascade_children"`
	PurgeMedia         *bool    `json:"purge_media"`
	PreserveThumbnails *bool    `json:"preserve_thumbnails"`
}

type archiveAndPurgeResponse struct {
	ArchivedCount         int    `json:"archived_count"`
	CascadedChildrenCount int    `json:"cascaded_children_count"`
	CancelledStagesCount  int64  `json:"cancelled_stages_count"`
	PurgedCount           int    `json:"purged_count"`
	DeletedObjects        int    `json:"deleted_objects"`
	FreedBytes            int64  `json:"freed_bytes"`
	Message               string `json:"message"`
}

func summarizeStorageFootprint(items []models.ContentItem, preserveThumbs bool) (totalBytes int64, mediaCount int) {
	for _, item := range items {
		if itemHoldsPurgeableStorage(item, preserveThumbs) {
			mediaCount++
			if item.FileSizeBytes > 0 {
				totalBytes += item.FileSizeBytes
			}
		}
	}
	return totalBytes, mediaCount
}

var inFlightStageStates = []string{
	models.ContentStageClaimed,
	models.ContentStageRunning,
	models.ContentStageVerifying,
	models.ContentStageReconciling,
}

var cancellableStageStates = []string{
	models.ContentStageAwaitingApproval,
	models.ContentStageBlocked,
	models.ContentStageQueued,
	models.ContentStageDeferred,
	models.ContentStageUncertain,
}

func itemHoldsPurgeableStorage(it models.ContentItem, preserveThumbs bool) bool {
	switch it.StorageState {
	case models.StorageStateMissing, models.StorageStateRecoverableDeleted, models.StorageStateUnrecoverable:
		return false
	}
	if it.FileSizeBytes > 0 {
		return true
	}
	if strings.TrimSpace(stringValue(it.MediaURL)) != "" {
		return true
	}
	if strings.TrimSpace(stringValue(it.PlaybackURL)) != "" {
		return true
	}
	if strings.TrimSpace(stringValue(it.FallbackPlaybackURL)) != "" {
		return true
	}
	if !preserveThumbs && strings.TrimSpace(stringValue(it.ThumbnailURL)) != "" {
		return true
	}
	return false
}

func resolveArchiveTargets(db *gorm.DB, tenantID string, rawIDs []string, cascadeChildren bool) (selected []models.ContentItem, children []models.ContentItem, all []models.ContentItem, err error) {
	if len(rawIDs) == 0 {
		return nil, nil, nil, errors.New("ids is required")
	}
	if len(rawIDs) > archiveIDsLimit {
		return nil, nil, nil, fmt.Errorf("too many ids; maximum is %d", archiveIDsLimit)
	}
	seen := make(map[uuid.UUID]struct{}, len(rawIDs))
	parsedIDs := make([]uuid.UUID, 0, len(rawIDs))
	for _, raw := range rawIDs {
		id, parseErr := uuid.Parse(strings.TrimSpace(raw))
		if parseErr != nil {
			return nil, nil, nil, fmt.Errorf("invalid id %q", raw)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		parsedIDs = append(parsedIDs, id)
	}

	if err := db.Where("tenant_id = ? AND public_id IN ?", tenantID, parsedIDs).Find(&selected).Error; err != nil {
		return nil, nil, nil, err
	}

	all = make([]models.ContentItem, 0, len(selected))
	selectedSet := make(map[uuid.UUID]struct{}, len(selected))
	for _, item := range selected {
		selectedSet[item.PublicID] = struct{}{}
		all = append(all, item)
	}

	if cascadeChildren && len(selected) > 0 {
		parentPublicIDs := make([]uuid.UUID, 0, len(selected))
		for _, item := range selected {
			parentPublicIDs = append(parentPublicIDs, item.PublicID)
		}
		var childRows []models.ContentItem
		if err := db.Where("tenant_id = ? AND parent_content_item_id IN ?", tenantID, parentPublicIDs).Find(&childRows).Error; err != nil {
			return nil, nil, nil, err
		}
		for _, child := range childRows {
			if _, already := selectedSet[child.PublicID]; already {
				continue
			}
			selectedSet[child.PublicID] = struct{}{}
			children = append(children, child)
			all = append(all, child)
		}
	}

	return selected, children, all, nil
}

func findInFlightStageItemIDs(db *gorm.DB, tenantID string, items []models.ContentItem) ([]string, int, error) {
	if len(items) == 0 {
		return []string{}, 0, nil
	}
	ids := make([]uuid.UUID, len(items))
	for i, it := range items {
		ids[i] = it.PublicID
	}
	var rows []struct {
		ContentItemID uuid.UUID
	}
	if err := db.Model(&models.ContentStageRequest{}).
		Select("content_item_id").
		Where("tenant_id = ? AND content_item_id IN ? AND state IN ?", tenantID, ids, inFlightStageStates).
		Find(&rows).Error; err != nil {
		return nil, 0, err
	}
	seen := make(map[string]struct{}, len(rows))
	itemIDs := make([]string, 0, len(rows))
	for _, r := range rows {
		s := r.ContentItemID.String()
		if _, ok := seen[s]; !ok {
			seen[s] = struct{}{}
			itemIDs = append(itemIDs, s)
		}
	}
	return itemIDs, len(rows), nil
}

// PreviewArchiveContent handles POST /admin/content/archive-preview.
// Reports exact storage bytes, cascaded chapter count, and any in-flight stage
// conflicts before archiving and freeing R2 media.
func PreviewArchiveContent(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	var req archivePreviewRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}

	cascade := true
	if req.CascadeChildren != nil {
		cascade = *req.CascadeChildren
	}

	selected, availableChildren, allWithChildren, err := resolveArchiveTargets(db, principal.TenantID, req.IDs, true)
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: err.Error(), Code: "INVALID_IDS"})
		return
	}

	parentBytes, parentMediaCount := summarizeStorageFootprint(selected, true)
	availableChildBytes, availableChildMediaCount := summarizeStorageFootprint(availableChildren, true)

	children := availableChildren
	all := allWithChildren
	childBytes := availableChildBytes
	childMediaCount := availableChildMediaCount
	if !cascade {
		children = nil
		all = selected
		childBytes = 0
		childMediaCount = 0
	}

	alreadyArchived := 0
	for _, item := range all {
		if item.Status == models.ContentStatusArchived {
			alreadyArchived++
		}
	}

	// Always check active stages across parent + children so we warn before freeing parent media while chapters are still cutting.
	activeIDs, activeCount, err := findInFlightStageItemIDs(db, principal.TenantID, allWithChildren)
	if err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to check active stages", Code: "STAGE_CHECK_FAILED"})
		return
	}

	c.JSON(http.StatusOK, archivePreviewResponse{
		SelectedCount:       len(selected),
		ChildCount:          len(children),
		TotalCount:          len(all),
		TotalBytes:          parentBytes + childBytes,
		ParentBytes:         parentBytes,
		ChildBytes:          childBytes,
		ParentMediaCount:    parentMediaCount,
		ChildMediaCount:     childMediaCount,
		AvailableChildCount: len(availableChildren),
		AvailableChildBytes: availableChildBytes,
		MediaItemCount:      parentMediaCount + childMediaCount,
		AlreadyArchived:     alreadyArchived,
		ActiveStageCount:    activeCount,
		ActiveStageItemIDs:  activeIDs,
	})
}

// ArchiveAndPurgeContent handles POST /admin/content/archive-and-purge.
// Atomically archives selected items (and optionally cascades ARCHIVED to all
// child chapters), cancels queued/waiting stages, and when purge_media is true
// deletes R2 objects via the durable StorageOperationSaga while preserving DB
// rows and idempotency_key so RSS/YouTube never re-ingests them.
func ArchiveAndPurgeContent(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	var req archiveAndPurgeRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}

	mode, modeErr := normalizeArchiveMode(req.Mode)
	if modeErr != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: modeErr.Error(), Code: "INVALID_MODE"})
		return
	}

	reclaimParentOnly := mode == archiveModeReclaimParentMediaOnly
	cascade := true
	if req.CascadeChildren != nil {
		cascade = *req.CascadeChildren
	}
	purgeMedia := true
	if req.PurgeMedia != nil {
		purgeMedia = *req.PurgeMedia
	}
	policy := loadEffectiveStoragePolicy(db, principal.TenantID)
	preserveThumbs := policy.PreserveThumbnails
	if req.PreserveThumbnails != nil {
		preserveThumbs = *req.PreserveThumbnails
	}
	if reclaimParentOnly {
		cascade = false
		purgeMedia = true
		preserveThumbs = true
	}

	selected, availableChildren, allWithChildren, err := resolveArchiveTargets(db, principal.TenantID, req.IDs, true)
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: err.Error(), Code: "INVALID_IDS"})
		return
	}
	children := availableChildren
	all := allWithChildren
	if !cascade {
		children = nil
		all = selected
	}
	if len(all) == 0 {
		c.JSON(http.StatusOK, archiveAndPurgeResponse{
			Message: "No matching items found",
		})
		return
	}

	// Refuse to archive/purge items while the parent or any child chapter has active pipeline work.
	stageCheckItems := all
	if reclaimParentOnly {
		stageCheckItems = allWithChildren
	}
	activeIDs, activeCount, err := findInFlightStageItemIDs(db, principal.TenantID, stageCheckItems)
	if err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to check active stages", Code: "STAGE_CHECK_FAILED"})
		return
	}
	if activeCount > 0 {
		c.JSON(http.StatusConflict, gin.H{
			"message":               fmt.Sprintf("%d item(s) have active pipeline work running right now; wait for them to finish or pause them before archiving", len(activeIDs)),
			"code":                  "ACTIVE_STAGE_IN_FLIGHT",
			"active_stage_item_ids": activeIDs,
		})
		return
	}

	// Check lifecycle campaign holds across all targets.
	allPublicIDs := make([]uuid.UUID, 0, len(all))
	for _, it := range all {
		allPublicIDs = append(allPublicIDs, it.PublicID)
		if err := checkContentLifecycleMutation(db, it); err != nil {
			if lifecycle.IsConflict(err) {
				c.JSON(http.StatusConflict, authErrorResponse{
					Message: "An active lifecycle campaign holds one or more selected items",
					Code:    "OPERATION_CONFLICT",
				})
				return
			}
			c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to verify lifecycle locks", Code: "LIFECYCLE_CHECK_FAILED"})
			return
		}
	}

	// Identify which targets actually hold R2 objects to purge.
	purgeTargets := make([]models.ContentItem, 0, len(all))
	if purgeMedia {
		for _, it := range all {
			if itemHoldsPurgeableStorage(it, preserveThumbs) {
				purgeTargets = append(purgeTargets, it)
			}
		}
	}
	if reclaimParentOnly && len(purgeTargets) == 0 {
		c.JSON(http.StatusOK, archiveAndPurgeResponse{
			Message: "Full episode media is already freed; child chapters remain live",
		})
		return
	}

	artifacts := []string{"processed", "original"}
	if !preserveThumbs {
		artifacts = append(artifacts, "thumbnail")
	}
	storageReason := "archive_and_purge"
	triggerName := "manual_archive"
	eventReason := "Archived and purged storage"
	if reclaimParentOnly {
		storageReason = "reclaim_parent_media_only"
		triggerName = "manual_parent_reclaim"
		eventReason = "Reclaimed full episode copy while keeping child chapters live"
	}

	// Step A: Prepare durable StorageOperationSagas for purge targets.
	sagas := make(map[uuid.UUID]*models.StorageOperationSaga, len(purgeTargets))
	if len(purgeTargets) > 0 {
		if err := db.Transaction(func(tx *gorm.DB) error {
			for _, selectedTarget := range purgeTargets {
				var current models.ContentItem
				if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
					Where("tenant_id = ? AND public_id = ?", principal.TenantID, selectedTarget.PublicID).
					First(&current).Error; err != nil {
					return err
				}
				if !current.UpdatedAt.Equal(selectedTarget.UpdatedAt) ||
					current.FileSizeBytes != selectedTarget.FileSizeBytes ||
					stringValue(current.MediaURL) != stringValue(selectedTarget.MediaURL) ||
					stringValue(current.PlaybackURL) != stringValue(selectedTarget.PlaybackURL) {
					return errStorageItemChanged
				}
				if err := checkContentLifecycleMutation(tx, current); err != nil {
					return err
				}
				idempotencyKey := "archive-purge:" + retentionSHA256(
					"archive-purge/v1",
					current.PublicID.String(),
					current.UpdatedAt.UTC().Format(time.RFC3339Nano),
					fmt.Sprint(current.FileSizeBytes),
					strings.Join(artifacts, ","),
				)
				saga, err := createPreparedStorageSaga(tx, principal.TenantID, current, "recoverable_delete", idempotencyKey, "", "", "", map[string]interface{}{
					"manual":              true,
					"archive_and_purge":   true,
					"requested_artifacts": artifacts,
					"preserve_thumbnails": preserveThumbs,
					"old_size_bytes":      current.FileSizeBytes,
					"old_media_url":       stringValue(current.MediaURL),
					"old_playback_url":    stringValue(current.PlaybackURL),
				})
				if err != nil {
					return err
				}
				if !saga.Created {
					return fmt.Errorf("storage operation already exists in %s; reconciliation required", saga.State)
				}
				sagas[current.PublicID] = saga
			}
			return nil
		}); err != nil {
			if lifecycle.IsConflict(err) {
				c.JSON(http.StatusConflict, authErrorResponse{Message: "An active lifecycle campaign holds one or more selected items", Code: "OPERATION_CONFLICT"})
				return
			}
			if errors.Is(err, errStorageItemChanged) {
				c.JSON(http.StatusConflict, authErrorResponse{Message: "One or more items changed while preparing archive; please retry", Code: "STORAGE_CANDIDATE_STALE"})
				return
			}
			c.JSON(http.StatusConflict, authErrorResponse{Message: "Storage effect is already recorded or requires reconciliation: " + err.Error(), Code: "STORAGE_RECONCILIATION_REQUIRED"})
			return
		}
	}

	// Step B: Delete R2 objects via Aggregation-Service for purge targets.
	receipts := make(map[uuid.UUID]aggDeleteItemReceipt, len(purgeTargets))
	deletedObjects := 0
	var providerFreedBytes int64
	if len(purgeTargets) > 0 {
		purgeContentIDs := make([]string, 0, len(purgeTargets))
		for _, it := range purgeTargets {
			purgeContentIDs = append(purgeContentIDs, it.PublicID.String())
		}
		delResp, err := callAggregationDeleteObjects(c.GetHeader("Authorization"), aggDeleteRequest{
			ContentIDs: purgeContentIDs,
			Artifacts:  artifacts,
		})
		if err != nil {
			c.JSON(http.StatusBadGateway, authErrorResponse{
				Message: "Aggregation refused media deletion: " + err.Error(),
				Code:    "AGGREGATION_DELETE_FAILED",
			})
			return
		}
		deletedObjects = delResp.DeletedCount
		providerFreedBytes = delResp.FreedBytes

		for _, receipt := range delResp.Results {
			contentID, parseErr := uuid.Parse(receipt.ContentID)
			if parseErr != nil {
				c.JSON(http.StatusConflict, authErrorResponse{Message: "Aggregation returned an invalid per-item deletion receipt; reconciliation is required", Code: "STORAGE_RECEIPT_UNCERTAIN"})
				return
			}
			if _, duplicate := receipts[contentID]; duplicate {
				c.JSON(http.StatusConflict, authErrorResponse{Message: "Aggregation returned duplicate per-item deletion receipts; reconciliation is required", Code: "STORAGE_RECEIPT_UNCERTAIN"})
				return
			}
			receipts[contentID] = receipt
		}
		for _, item := range purgeTargets {
			receipt, ok := receipts[item.PublicID]
			if !ok || !receipt.RequestedArtifactsAbsent || len(receipt.Errors) > 0 {
				c.JSON(http.StatusConflict, authErrorResponse{Message: "One or more object deletions lack exact absence evidence; recovery is required", Code: "STORAGE_RECEIPT_UNCERTAIN"})
				return
			}
		}
	}

	// Step C: Commit CMS state atomically — archive all targets, cancel queued
	// stages, and zero storage metadata on purged items.
	now := time.Now().UTC()
	var trackedFreedBytes int64
	for _, it := range purgeTargets {
		if it.FileSizeBytes > 0 {
			trackedFreedBytes += it.FileSizeBytes
		}
	}
	var cancelledStages int64

	if err := db.Transaction(func(tx *gorm.DB) error {
		if !reclaimParentOnly {
			// 1. Cancel any queued/waiting/deferred stages so workers never pick up archived items.
			cancelRes := tx.Model(&models.ContentStageRequest{}).
				Where("tenant_id = ? AND content_item_id IN ? AND state IN ?", principal.TenantID, allPublicIDs, cancellableStageStates).
				Updates(map[string]interface{}{
					"state":                     models.ContentStageCancelled,
					"cancellation_requested_at": now,
					"cancellation_reason":       "archived_by_operator",
					"finished_at":               now,
				})
			if cancelRes.Error != nil {
				return cancelRes.Error
			}
			cancelledStages = cancelRes.RowsAffected

			// 2. Archive all target rows (parents + cascaded children) and hide from feeds.
			// DB rows and idempotency_key are preserved so RSS/YouTube never re-ingests.
			if err := tx.Model(&models.ContentItem{}).
				Where("tenant_id = ? AND public_id IN ?", principal.TenantID, allPublicIDs).
				Updates(map[string]interface{}{
					"status":          models.ContentStatusArchived,
					"feed_visibility": "hidden",
					"archived_at":     now,
				}).Error; err != nil {
				return err
			}
		}

		// 3. Finalize storage sagas & clear media references on purged targets.
		for _, item := range purgeTargets {
			receipt := receipts[item.PublicID]
			saga := sagas[item.PublicID]
			objectEvidence := storageJSON(map[string]interface{}{
				"deleted_count":              receipt.DeletedCount,
				"freed_bytes":                receipt.FreedBytes,
				"objects_absent":             receipt.ObjectsAbsent,
				"requested_artifacts_absent": receipt.RequestedArtifactsAbsent,
				"artifacts":                  artifacts,
			})
			marked := tx.Model(&models.StorageOperationSaga{}).
				Where("id = ? AND state = ?", saga.ID, "prepared").
				Updates(map[string]interface{}{
					"state":           "object_applied",
					"object_evidence": objectEvidence,
				})
			if marked.Error != nil {
				return marked.Error
			}
			if marked.RowsAffected != 1 {
				return errors.New("storage saga lost its prepared state")
			}

			updates := map[string]interface{}{
				"file_size_bytes":         0,
				"media_url":               nil,
				"playback_url":            nil,
				"fallback_playback_url":   nil,
				"storage_state":           models.StorageStateRecoverableDeleted,
				"storage_state_reason":    storageReason,
				"storage_recovery_status": models.StorageRecoveryRecoverable,
				"storage_deleted_at":      &now,
			}
			if !preserveThumbs {
				updates["thumbnail_url"] = nil
			}
			updated := tx.Model(&models.ContentItem{}).
				Where("id = ? AND tenant_id = ? AND public_id = ?", item.ID, item.TenantID, item.PublicID).
				Updates(updates)
			if updated.Error != nil {
				return updated.Error
			}
			if updated.RowsAffected != 1 {
				return errStorageItemChanged
			}

			if _, err := createStorageArtifactEvent(tx, storageArtifactEventInput{
				TenantID:              item.TenantID,
				ContentItemID:         item.PublicID,
				ParentContentItemID:   item.ParentContentItemID,
				EventType:             models.StorageArtifactEventRecoverableDeleted,
				Status:                models.StorageArtifactEventStatusSuccess,
				Reason:                eventReason,
				Trigger:               triggerName,
				Source:                "cms_admin",
				OldMediaURL:           stringValue(item.MediaURL),
				OldSizeBytes:          item.FileSizeBytes,
				DeletedBytes:          receipt.FreedBytes,
				FreedBytes:            receipt.FreedBytes,
				ArtifactKeys:          storageJSON(map[string]interface{}{"requested_artifacts": artifacts}),
				RecoveryPayload:       storageRecoveryPayloadForItem(item),
				StorageState:          models.StorageStateRecoverableDeleted,
				StorageStateReason:    storageReason,
				StorageRecoveryStatus: models.StorageRecoveryRecoverable,
			}); err != nil {
				return err
			}

			committedStatus := models.ContentStatusArchived
			if reclaimParentOnly {
				committedStatus = item.Status
			}
			completed := tx.Model(&models.StorageOperationSaga{}).
				Where("id = ? AND state = ?", saga.ID, "object_applied").
				Updates(map[string]interface{}{
					"state": "cms_committed",
					"cms_evidence": storageJSON(map[string]interface{}{
						"status":        committedStatus,
						"storage_state": models.StorageStateRecoverableDeleted,
						"freed_bytes":   receipt.FreedBytes,
						"mode":          mode,
					}),
					"completed_at": now,
				})
			if completed.Error != nil {
				return completed.Error
			}
			if completed.RowsAffected != 1 {
				return errors.New("storage saga lost its object-applied state")
			}
		}
		return nil
	}); err != nil {
		c.JSON(http.StatusConflict, authErrorResponse{
			Message: "Object deletion completed but CMS did not commit the archive state; reconciliation is required",
			Code:    "STORAGE_RECONCILIATION_REQUIRED",
		})
		return
	}

	freedBytes := providerFreedBytes
	if freedBytes == 0 && trackedFreedBytes > 0 {
		freedBytes = trackedFreedBytes
	}

	if len(purgeTargets) > 0 {
		finished := time.Now().UTC()
		_ = db.Create(&models.StorageSweepRun{
			TenantID:     principal.TenantID,
			StartedAt:    now,
			FinishedAt:   &finished,
			DeletedCount: deletedObjects,
			FreedBytes:   freedBytes,
			Trigger:      triggerName,
		}).Error
	}

	var msg string
	archivedCount := len(selected) + len(children)
	if reclaimParentOnly {
		archivedCount = 0
		if freedBytes > 0 {
			msg = fmt.Sprintf("Freed %s from %d full episode copy; child chapters remain live", formatBytesHuman(freedBytes), len(purgeTargets))
		} else {
			msg = fmt.Sprintf("Cleaned up full episode copy for %d episode(s); child chapters remain live", len(purgeTargets))
		}
	} else {
		msg = fmt.Sprintf("Archived %d item(s)", len(all))
		if len(children) > 0 {
			msg = fmt.Sprintf("Archived %d item(s) including %d chapter(s)", len(all), len(children))
		}
		if len(purgeTargets) > 0 && freedBytes > 0 {
			msg += fmt.Sprintf(" and freed %s", formatBytesHuman(freedBytes))
		} else if len(purgeTargets) > 0 {
			msg += " and cleaned up R2 media"
		}
	}

	c.JSON(http.StatusOK, archiveAndPurgeResponse{
		ArchivedCount:         archivedCount,
		CascadedChildrenCount: len(children),
		CancelledStagesCount:  cancelledStages,
		PurgedCount:           len(purgeTargets),
		DeletedObjects:        deletedObjects,
		FreedBytes:            freedBytes,
		Message:               msg,
	})
}

// StartPostAtomizationParentReclaimWorker runs a lightweight background loop
// that automatically reclaims the full episode R2 copy after atomization
// finishes publishing its chapters whenever the effective policy has
// keep_parent_media_after_atomization == false (the default). The parent DB
// row, idempotency_key, transcript, thumbnail, and READY status remain intact.
func StartPostAtomizationParentReclaimWorker(db *gorm.DB) {
	go func() {
		time.Sleep(15 * time.Second)
		runPostAtomizationParentReclaimTick(db, 10)
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for range ticker.C {
			runPostAtomizationParentReclaimTick(db, 10)
		}
	}()
}

func runPostAtomizationParentReclaimTick(db *gorm.DB, limit int) {
	if strings.TrimSpace(os.Getenv("AGGREGATION_SERVICE_TOKEN")) == "" {
		return
	}
	var parents []models.ContentItem
	err := db.Where("parent_content_item_id IS NULL").
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("status = ?", models.ContentStatusReady).
		Where("is_feed_unit = FALSE").
		Where("duration_sec IS NOT NULL AND duration_sec > ?", podsHardMaxDurationSec).
		Where("chaptering_status IN ?", []string{"completed", "published"}).
		Where("(media_url IS NOT NULL OR playback_url IS NOT NULL OR file_size_bytes > 0)").
		Where("COALESCE(storage_state, 'hot') NOT IN ?", []string{
			models.StorageStateMissing,
			models.StorageStateRecoverableDeleted,
			models.StorageStateUnrecoverable,
		}).
		Where("EXISTS (SELECT 1 FROM content_items child WHERE child.parent_content_item_id = content_items.public_id AND child.status = ? AND child.is_feed_unit = TRUE AND child.feed_visibility = 'visible' AND child.media_url IS NOT NULL)", models.ContentStatusReady).
		Where("NOT EXISTS (SELECT 1 FROM content_items child WHERE child.parent_content_item_id = content_items.public_id AND (child.status IN ? OR child.feed_visibility IN ?))",
			[]models.ContentStatus{models.ContentStatusPending, models.ContentStatusProcessing},
			[]string{"review", "embedding_pending"},
		).
		Where("NOT EXISTS (SELECT 1 FROM content_stage_requests csr WHERE (csr.content_item_id = content_items.public_id OR csr.content_item_id IN (SELECT child.public_id FROM content_items child WHERE child.parent_content_item_id = content_items.public_id)) AND csr.state IN ?)",
			[]string{
				models.ContentStageQueued,
				models.ContentStageDeferred,
				models.ContentStageClaimed,
				models.ContentStageRunning,
				models.ContentStageVerifying,
				models.ContentStageUncertain,
				models.ContentStageReconciling,
			},
		).
		Order("updated_at ASC").
		Limit(limit).
		Find(&parents).Error
	if err != nil || len(parents) == 0 {
		return
	}

	for _, parent := range parents {
		if effectiveAtomizationPolicyForItem(db, &parent).Policy.KeepParentMediaAfterAtomization {
			continue
		}
		if err := reclaimAtomizedParentMedia(db, parent); err != nil {
			log.Printf("[post-atomize-reclaim] skipped parent %s: %v", parent.PublicID, err)
		}
	}
}

func reclaimAtomizedParentMedia(db *gorm.DB, parent models.ContentItem) error {
	if !itemHoldsPurgeableStorage(parent, true) {
		return nil
	}
	artifacts := []string{"processed", "original"}
	var saga *models.StorageOperationSaga
	var lockedParent models.ContentItem
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND public_id = ?", parent.TenantID, parent.PublicID).
			First(&lockedParent).Error; err != nil {
			return err
		}
		if !itemHoldsPurgeableStorage(lockedParent, true) {
			return nil
		}
		if err := checkContentLifecycleMutation(tx, lockedParent); err != nil {
			return err
		}
		idempotencyKey := "post-atomize-reclaim:" + retentionSHA256(
			"post-atomize-reclaim/v1",
			lockedParent.PublicID.String(),
			lockedParent.UpdatedAt.UTC().Format(time.RFC3339Nano),
			fmt.Sprint(lockedParent.FileSizeBytes),
			strings.Join(artifacts, ","),
		)
		created, err := createPreparedStorageSaga(tx, lockedParent.TenantID, lockedParent, "recoverable_delete", idempotencyKey, "", "", "", map[string]interface{}{
			"manual":                    false,
			"post_atomization_reclaim":  true,
			"requested_artifacts":       artifacts,
			"preserve_thumbnails":       true,
			"old_size_bytes":            lockedParent.FileSizeBytes,
			"old_media_url":             stringValue(lockedParent.MediaURL),
			"old_playback_url":          stringValue(lockedParent.PlaybackURL),
		})
		if err != nil {
			return err
		}
		if !created.Created {
			return fmt.Errorf("reclaim saga already exists in %s", created.State)
		}
		saga = created
		return nil
	}); err != nil {
		return err
	}
	if saga == nil {
		return nil
	}

	delResp, err := callAggregationDeleteObjectsInternal(aggDeleteRequest{
		ContentIDs: []string{lockedParent.PublicID.String()},
		Artifacts:  artifacts,
	})
	if err != nil {
		return err
	}
	var matchedReceipt *aggDeleteItemReceipt
	for i := range delResp.Results {
		if strings.EqualFold(delResp.Results[i].ContentID, lockedParent.PublicID.String()) {
			matchedReceipt = &delResp.Results[i]
			break
		}
	}
	if matchedReceipt == nil || !matchedReceipt.RequestedArtifactsAbsent || len(matchedReceipt.Errors) > 0 {
		return errors.New("missing exact absence receipt from aggregation")
	}

	now := time.Now().UTC()
	if err := db.Transaction(func(tx *gorm.DB) error {
		objectEvidence := storageJSON(map[string]interface{}{
			"deleted_count":              matchedReceipt.DeletedCount,
			"freed_bytes":                matchedReceipt.FreedBytes,
			"objects_absent":             matchedReceipt.ObjectsAbsent,
			"requested_artifacts_absent": matchedReceipt.RequestedArtifactsAbsent,
			"artifacts":                  artifacts,
		})
		marked := tx.Model(&models.StorageOperationSaga{}).
			Where("id = ? AND state = ?", saga.ID, "prepared").
			Updates(map[string]interface{}{
				"state":           "object_applied",
				"object_evidence": objectEvidence,
			})
		if marked.Error != nil {
			return marked.Error
		}
		if marked.RowsAffected != 1 {
			return errors.New("storage saga lost prepared state")
		}

		updated := tx.Model(&models.ContentItem{}).
			Where("id = ? AND tenant_id = ? AND public_id = ?", lockedParent.ID, lockedParent.TenantID, lockedParent.PublicID).
			Updates(map[string]interface{}{
				"file_size_bytes":         0,
				"media_url":               nil,
				"playback_url":            nil,
				"fallback_playback_url":   nil,
				"storage_state":           models.StorageStateRecoverableDeleted,
				"storage_state_reason":    "post_atomization_parent_reclaim",
				"storage_recovery_status": models.StorageRecoveryRecoverable,
				"storage_deleted_at":      &now,
			})
		if updated.Error != nil {
			return updated.Error
		}
		if updated.RowsAffected != 1 {
			return errStorageItemChanged
		}

		if _, err := createStorageArtifactEvent(tx, storageArtifactEventInput{
			TenantID:              lockedParent.TenantID,
			ContentItemID:         lockedParent.PublicID,
			ParentContentItemID:   lockedParent.ParentContentItemID,
			EventType:             models.StorageArtifactEventRecoverableDeleted,
			Status:                models.StorageArtifactEventStatusSuccess,
			Reason:                "Auto-reclaimed full episode copy after chapter publication",
			Trigger:               "post_atomization_reclaim",
			Source:                "cms_worker",
			OldMediaURL:           stringValue(lockedParent.MediaURL),
			OldSizeBytes:          lockedParent.FileSizeBytes,
			DeletedBytes:          matchedReceipt.FreedBytes,
			FreedBytes:            matchedReceipt.FreedBytes,
			ArtifactKeys:          storageJSON(map[string]interface{}{"requested_artifacts": artifacts}),
			RecoveryPayload:       storageRecoveryPayloadForItem(lockedParent),
			StorageState:          models.StorageStateRecoverableDeleted,
			StorageStateReason:    "post_atomization_parent_reclaim",
			StorageRecoveryStatus: models.StorageRecoveryRecoverable,
		}); err != nil {
			return err
		}

		completed := tx.Model(&models.StorageOperationSaga{}).
			Where("id = ? AND state = ?", saga.ID, "object_applied").
			Updates(map[string]interface{}{
				"state": "cms_committed",
				"cms_evidence": storageJSON(map[string]interface{}{
					"status":        lockedParent.Status,
					"storage_state": models.StorageStateRecoverableDeleted,
					"freed_bytes":   matchedReceipt.FreedBytes,
				}),
				"completed_at": now,
			})
		if completed.Error != nil {
			return completed.Error
		}
		if completed.RowsAffected != 1 {
			return errors.New("storage saga lost object_applied state")
		}
		return nil
	}); err != nil {
		return err
	}

	freedBytes := matchedReceipt.FreedBytes
	if freedBytes == 0 && lockedParent.FileSizeBytes > 0 {
		freedBytes = lockedParent.FileSizeBytes
	}
	finished := time.Now().UTC()
	_ = db.Create(&models.StorageSweepRun{
		TenantID:     lockedParent.TenantID,
		StartedAt:    now,
		FinishedAt:   &finished,
		DeletedCount: matchedReceipt.DeletedCount,
		FreedBytes:   freedBytes,
		Trigger:      "post_atomization_reclaim",
	}).Error
	log.Printf("[post-atomize-reclaim] reclaimed %s from parent %s (chapters remain live)", formatBytesHuman(freedBytes), lockedParent.PublicID)
	return nil
}

func formatBytesHuman(b int64) string {
	const (
		kb = 1024
		mb = 1024 * kb
		gb = 1024 * mb
	)
	switch {
	case b >= gb:
		return fmt.Sprintf("%.2f GB", float64(b)/float64(gb))
	case b >= mb:
		return fmt.Sprintf("%.1f MB", float64(b)/float64(mb))
	case b >= kb:
		return fmt.Sprintf("%.0f KB", float64(b)/float64(kb))
	default:
		return fmt.Sprintf("%d B", b)
	}
}
