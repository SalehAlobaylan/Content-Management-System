package controllers

import (
	"content-management-system/src/feedcontract"
	"content-management-system/src/feedstate"
	"content-management-system/src/lifecycle"
	"content-management-system/src/models"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	defaultQuarantineMissingReason = "storage_reconcile_missing_objects"
	maxReconcileMissingItemsReturn = 500
	reconcileScanPageSize          = 500
)

type aggStorageTierInventory struct {
	Tier        string   `json:"tier"`
	Bucket      string   `json:"bucket"`
	PublicURL   string   `json:"public_url"`
	ObjectCount int      `json:"object_count"`
	UsedBytes   int64    `json:"used_bytes"`
	Keys        []string `json:"keys"`
}

type aggStorageInventoryResponse struct {
	Complete           bool                      `json:"complete"`
	Tiers              []aggStorageTierInventory `json:"tiers"`
	ScannedObjectCount int                       `json:"scanned_object_count"`
	ColdEnabled        bool                      `json:"cold_enabled"`
}

type reconcileMissingItem struct {
	ContentItemID        string   `json:"content_item_id"`
	Title                string   `json:"title,omitempty"`
	Type                 string   `json:"type"`
	Status               string   `json:"status"`
	IsFeedUnit           bool     `json:"is_feed_unit"`
	FeedVisibility       string   `json:"feed_visibility"`
	FileSizeBytes        int64    `json:"file_size_bytes"`
	MissingKeys          []string `json:"missing_keys"`
	MissingManifestCount int      `json:"missing_manifest_count"`
	MissingMedia         bool     `json:"missing_media"`
	MissingThumbnailOnly bool     `json:"missing_thumbnail_only"`
	Quarantinable        bool     `json:"quarantinable"`

	// Internal tracking for quarantine execution (not serialized).
	missingManifestIDs []uuid.UUID
}

type storageReconcileReport struct {
	OrphanKeys             []string               `json:"orphan_keys"`
	MissingObjects         []string               `json:"missing_objects"`
	OrphanCount            int                    `json:"orphan_count"`
	MissingCount           int                    `json:"missing_count"`
	ScannedObjectCount     int                    `json:"scanned_object_count"`
	ScannedCMSItemCount    int                    `json:"scanned_cms_item_count"`
	Partial                bool                   `json:"partial"`
	TruncatedReason        string                 `json:"truncated_reason,omitempty"`
	MissingItemCount       int                    `json:"missing_item_count"`
	QuarantinableItemCount int                    `json:"quarantinable_item_count"`
	MissingTrackedBytes    int64                  `json:"missing_tracked_bytes"`
	ReconcileDigest        string                 `json:"reconcile_digest"`
	MissingItems           []reconcileMissingItem `json:"missing_items"`
}

type quarantineMissingRequest struct {
	ContentIDs []string `json:"content_ids"`
	DryRun     bool     `json:"dry_run"`
	Reason     string   `json:"reason"`
}

type quarantineSkippedItem struct {
	ContentItemID string `json:"content_item_id"`
	Reason        string `json:"reason"`
}

type quarantineMissingResponse struct {
	DryRun                   bool                    `json:"dry_run"`
	QuarantinedCount         int                     `json:"quarantined_count"`
	DeactivatedManifestCount int64                   `json:"deactivated_manifest_count"`
	ReconciledBytes          int64                   `json:"reconciled_bytes"`
	SkippedCount             int                     `json:"skipped_count"`
	QuarantinedIDs           []string                `json:"quarantined_ids"`
	SkippedItems             []quarantineSkippedItem `json:"skipped_items,omitempty"`
	Message                  string                  `json:"message"`
}

func fetchAggregationStorageInventory(_ context.Context) (aggStorageInventoryResponse, error) {
	body, status, err := callAggregationInternalWithTimeout(http.MethodGet, "/internal/storage/inventory", nil, 60*time.Second)
	if err != nil {
		return aggStorageInventoryResponse{}, fmt.Errorf("storage inventory request failed: %w", err)
	}
	if status < 200 || status >= 300 {
		return aggStorageInventoryResponse{}, fmt.Errorf("aggregation storage inventory responded with HTTP %d", status)
	}
	var out aggStorageInventoryResponse
	if err := json.Unmarshal(body, &out); err != nil {
		return aggStorageInventoryResponse{}, fmt.Errorf("storage inventory payload is invalid: %w", err)
	}
	if !out.Complete || len(out.Tiers) == 0 {
		return aggStorageInventoryResponse{}, errors.New("storage inventory is incomplete; refusing reconciliation")
	}
	return out, nil
}

func extractStorageRefFromURL(rawURL string, tiers []aggStorageTierInventory) (string, string, bool) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return "", "", false
	}
	if idx := strings.IndexByte(trimmed, '#'); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	if idx := strings.IndexByte(trimmed, '?'); idx >= 0 {
		trimmed = trimmed[:idx]
	}
	trimmed = strings.TrimSpace(trimmed)
	if trimmed == "" {
		return "", "", false
	}

	for _, tier := range tiers {
		prefix := strings.TrimRight(strings.TrimSpace(tier.PublicURL), "/")
		if prefix == "" {
			continue
		}
		if !strings.HasPrefix(trimmed, prefix+"/") {
			continue
		}
		rawRemainder := trimmed[len(prefix)+1:]
		decoded, err := url.PathUnescape(rawRemainder)
		if err != nil {
			decoded = rawRemainder
		}
		key := strings.TrimLeft(decoded, "/")
		if key != "" {
			return tier.Tier, key, true
		}
	}
	return "", "", false
}

var renditionURLFieldSet = map[string]bool{
	"url":                   true,
	"playback_url":          true,
	"fallback_playback_url": true,
	"master_url":            true,
	"progressive_url":       true,
	"manifest_url":          true,
}

func extractURLsFromRenditions(raw datatypes.JSON) []string {
	if len(raw) == 0 {
		return nil
	}
	var parsed interface{}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		return nil
	}
	out := []string{}
	var walk func(node interface{})
	walk = func(node interface{}) {
		switch typed := node.(type) {
		case []interface{}:
			for _, elem := range typed {
				walk(elem)
			}
		case map[string]interface{}:
			for k, v := range typed {
				if str, ok := v.(string); ok && renditionURLFieldSet[k] {
					if trimmed := strings.TrimSpace(str); trimmed != "" {
						out = append(out, trimmed)
					}
					continue
				}
				walk(v)
			}
		}
	}
	walk(parsed)
	return out
}

func formatTierObjectKey(tier, key string) string {
	if tier == "cold" {
		return "cold:" + key
	}
	return key
}

func parseContentKeyUUID(key string) (uuid.UUID, bool) {
	parts := strings.Split(key, "/")
	if len(parts) < 3 || parts[0] != "content" {
		return uuid.Nil, false
	}
	id, err := uuid.Parse(parts[1])
	if err != nil {
		return uuid.Nil, false
	}
	return id, true
}

func evaluateStorageReconciliation(db *gorm.DB, tenantID string, inventory aggStorageInventoryResponse) (storageReconcileReport, error) {
	report := storageReconcileReport{
		OrphanKeys:         []string{},
		MissingObjects:     []string{},
		MissingItems:       []reconcileMissingItem{},
		ScannedObjectCount: inventory.ScannedObjectCount,
	}

	liveKeysByTier := make(map[string]map[string]struct{}, len(inventory.Tiers))
	bucketByTier := make(map[string]string, len(inventory.Tiers))
	contentIDsInBucket := map[uuid.UUID]struct{}{}

	for _, tier := range inventory.Tiers {
		keySet := make(map[string]struct{}, len(tier.Keys))
		for _, key := range tier.Keys {
			keySet[key] = struct{}{}
			if id, ok := parseContentKeyUUID(key); ok {
				contentIDsInBucket[id] = struct{}{}
			}
		}
		liveKeysByTier[tier.Tier] = keySet
		bucketByTier[tier.Tier] = tier.Bucket
	}

	// 1) Platform-wide orphan check for content/<uuid>/... keys so another
	// tenant's objects are never misclassified as orphans.
	existingContentIDs := map[uuid.UUID]struct{}{}
	if len(contentIDsInBucket) > 0 {
		allIDs := make([]uuid.UUID, 0, len(contentIDsInBucket))
		for id := range contentIDsInBucket {
			allIDs = append(allIDs, id)
		}
		for i := 0; i < len(allIDs); i += reconcileScanPageSize {
			end := i + reconcileScanPageSize
			if end > len(allIDs) {
				end = len(allIDs)
			}
			var found []uuid.UUID
			if err := db.Model(&models.ContentItem{}).
				Where("public_id IN ?", allIDs[i:end]).
				Pluck("public_id", &found).Error; err != nil {
				return report, fmt.Errorf("failed to resolve content ids for orphan check: %w", err)
			}
			for _, id := range found {
				existingContentIDs[id] = struct{}{}
			}
		}
	}

	for _, tier := range inventory.Tiers {
		for _, key := range tier.Keys {
			if strings.HasPrefix(key, "system/") {
				continue
			}
			if id, ok := parseContentKeyUUID(key); ok {
				if _, exists := existingContentIDs[id]; !exists {
					report.OrphanKeys = append(report.OrphanKeys, formatTierObjectKey(tier.Tier, key))
				}
				continue
			}
			report.OrphanKeys = append(report.OrphanKeys, formatTierObjectKey(tier.Tier, key))
		}
	}
	sort.Strings(report.OrphanKeys)
	report.OrphanCount = len(report.OrphanKeys)

	// 2) Tenant-scoped missing media_artifact_manifests check.
	type missingManifestBucket struct {
		manifestIDs []uuid.UUID
		keys        map[string]struct{}
		hasMedia    bool
		hasThumb    bool
	}
	missingManifestsByItem := map[uuid.UUID]*missingManifestBucket{}
	if db.Migrator().HasTable(&models.MediaArtifactManifest{}) {
		var lastManifestID uint
		for {
			var manifests []models.MediaArtifactManifest
			if err := db.Model(&models.MediaArtifactManifest{}).
				Where("tenant_id = ? AND deleted_at IS NULL AND state IN ? AND id > ?", tenantID, []string{"verified", "active", "cleanup_eligible"}, lastManifestID).
				Order("id ASC").
				Limit(reconcileScanPageSize).
				Find(&manifests).Error; err != nil {
				return report, fmt.Errorf("failed to scan artifact manifests: %w", err)
			}
			if len(manifests) == 0 {
				break
			}
			lastManifestID = manifests[len(manifests)-1].ID
			for _, m := range manifests {
				expectedBucket, tierListed := bucketByTier[m.StorageTier]
				if !tierListed || expectedBucket != m.Bucket {
					continue
				}
				if _, present := liveKeysByTier[m.StorageTier][m.ObjectKey]; present {
					continue
				}
				ownerID := uuid.Nil
				if m.ContentItemID != nil && *m.ContentItemID != uuid.Nil {
					ownerID = *m.ContentItemID
				} else if m.ParentContentItemID != nil && *m.ParentContentItemID != uuid.Nil {
					ownerID = *m.ParentContentItemID
				}
				if ownerID == uuid.Nil {
					continue
				}
				entry := missingManifestsByItem[ownerID]
				if entry == nil {
					entry = &missingManifestBucket{keys: map[string]struct{}{}}
					missingManifestsByItem[ownerID] = entry
				}
				entry.manifestIDs = append(entry.manifestIDs, m.PublicID)
				entry.keys[formatTierObjectKey(m.StorageTier, m.ObjectKey)] = struct{}{}
				if m.ArtifactRole == "thumbnail" {
					entry.hasThumb = true
				} else {
					entry.hasMedia = true
				}
			}
			if len(manifests) < reconcileScanPageSize {
				break
			}
		}
	}

	// 3) Tenant-scoped content_items scan for missing storage-hosted references.
	hasStorageState := feedcontract.SupportsStorageStateSchema(db)
	unavailableStates := []string{
		models.StorageStateMissing,
		models.StorageStateRecoverableDeleted,
		models.StorageStateUnrecoverable,
	}

	missingObjectSet := map[string]struct{}{}
	quarantinableIDs := []string{}
	var lastItemID uint
	for {
		q := db.Model(&models.ContentItem{}).
			Where("tenant_id = ? AND status NOT IN ? AND retired_payload_at IS NULL AND id > ?", tenantID, []models.ContentStatus{
				models.ContentStatusArchived,
				models.ContentStatusPending,
				models.ContentStatusProcessing,
			}, lastItemID)
		if hasStorageState {
			q = q.Where("(storage_state IS NULL OR storage_state NOT IN ?)", unavailableStates)
		}
		var items []models.ContentItem
		if err := q.Order("id ASC").Limit(reconcileScanPageSize).Find(&items).Error; err != nil {
			return report, fmt.Errorf("failed to scan content items: %w", err)
		}
		if len(items) == 0 {
			break
		}
		lastItemID = items[len(items)-1].ID
		report.ScannedCMSItemCount += len(items)

		for _, item := range items {
			itemMissingKeys := map[string]struct{}{}
			missingMedia := false
			missingThumb := false

			mediaURLs := make([]string, 0, 6)
			if item.MediaURL != nil {
				mediaURLs = append(mediaURLs, *item.MediaURL)
			}
			if item.PlaybackURL != nil {
				mediaURLs = append(mediaURLs, *item.PlaybackURL)
			}
			if item.FallbackPlaybackURL != nil {
				mediaURLs = append(mediaURLs, *item.FallbackPlaybackURL)
			}
			mediaURLs = append(mediaURLs, extractURLsFromRenditions(item.MediaRenditions)...)

			for _, raw := range mediaURLs {
				tier, key, ok := extractStorageRefFromURL(raw, inventory.Tiers)
				if !ok {
					continue
				}
				if _, present := liveKeysByTier[tier][key]; !present {
					itemMissingKeys[formatTierObjectKey(tier, key)] = struct{}{}
					missingMedia = true
				}
			}

			if item.ThumbnailURL != nil {
				if tier, key, ok := extractStorageRefFromURL(*item.ThumbnailURL, inventory.Tiers); ok {
					if _, present := liveKeysByTier[tier][key]; !present {
						itemMissingKeys[formatTierObjectKey(tier, key)] = struct{}{}
						missingThumb = true
					}
				}
			}

			var missingManifestIDs []uuid.UUID
			if manifestEntry := missingManifestsByItem[item.PublicID]; manifestEntry != nil {
				missingManifestIDs = append(missingManifestIDs, manifestEntry.manifestIDs...)
				for k := range manifestEntry.keys {
					itemMissingKeys[k] = struct{}{}
				}
				if manifestEntry.hasMedia {
					missingMedia = true
				}
				if manifestEntry.hasThumb {
					missingThumb = true
				}
			}

			if len(itemMissingKeys) == 0 {
				continue
			}

			sortedKeys := make([]string, 0, len(itemMissingKeys))
			for k := range itemMissingKeys {
				sortedKeys = append(sortedKeys, k)
				missingObjectSet[k] = struct{}{}
			}
			sort.Strings(sortedKeys)

			title := ""
			if item.Title != nil {
				title = *item.Title
			}
			quarantinable := missingMedia
			if quarantinable {
				report.QuarantinableItemCount++
				report.MissingTrackedBytes += item.FileSizeBytes
				quarantinableIDs = append(quarantinableIDs, item.PublicID.String())
			}

			report.MissingItems = append(report.MissingItems, reconcileMissingItem{
				ContentItemID:        item.PublicID.String(),
				Title:                title,
				Type:                 string(item.Type),
				Status:               string(item.Status),
				IsFeedUnit:           item.IsFeedUnit,
				FeedVisibility:       item.FeedVisibility,
				FileSizeBytes:        item.FileSizeBytes,
				MissingKeys:          sortedKeys,
				MissingManifestCount: len(missingManifestIDs),
				MissingMedia:         missingMedia,
				MissingThumbnailOnly: !missingMedia && missingThumb,
				Quarantinable:        quarantinable,
				missingManifestIDs:   missingManifestIDs,
			})
		}

		if len(items) < reconcileScanPageSize {
			break
		}
	}

	sort.Slice(report.MissingItems, func(i, j int) bool {
		return report.MissingItems[i].ContentItemID < report.MissingItems[j].ContentItemID
	})
	report.MissingObjects = make([]string, 0, len(missingObjectSet))
	for k := range missingObjectSet {
		report.MissingObjects = append(report.MissingObjects, k)
	}
	sort.Strings(report.MissingObjects)
	report.MissingCount = len(report.MissingObjects)
	report.MissingItemCount = len(report.MissingItems)

	sort.Strings(quarantinableIDs)
	tierCounts := make([]string, 0, len(inventory.Tiers))
	for _, tier := range inventory.Tiers {
		tierCounts = append(tierCounts, fmt.Sprintf("%s:%s:%d", tier.Tier, tier.Bucket, tier.ObjectCount))
	}
	sort.Strings(tierCounts)
	digestInput := strings.Join([]string{
		"storage-reconcile/v1",
		tenantID,
		strings.Join(tierCounts, ","),
		strings.Join(quarantinableIDs, ","),
	}, "\n")
	sum := sha256.Sum256([]byte(digestInput))
	report.ReconcileDigest = hex.EncodeToString(sum[:])

	return report, nil
}

// ReconcileStorage handles POST /admin/storage/reconcile.
// Fetches a complete live object inventory from Aggregation and evaluates
// orphan keys + tenant-scoped missing content/manifest references in CMS.
func ReconcileStorage(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB).WithContext(c.Request.Context())

	inventory, err := fetchAggregationStorageInventory(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusBadGateway, authErrorResponse{Message: err.Error(), Code: "RECONCILE_FAILED"})
		return
	}

	report, err := evaluateStorageReconciliation(db, principal.TenantID, inventory)
	if err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to reconcile storage metadata", Code: "RECONCILE_FAILED"})
		return
	}

	if len(report.MissingItems) > maxReconcileMissingItemsReturn {
		report.MissingItems = report.MissingItems[:maxReconcileMissingItemsReturn]
	}

	c.JSON(http.StatusOK, report)
}

// QuarantineMissingStorageItems handles POST /admin/storage/reconcile/quarantine-missing.
// Re-verifies live object absence against Aggregation, transitions missing-media
// items to storage_state='missing', zeroes tracked bytes, deactivates missing
// artifact manifests, evicts them from active Pods feed generations, and records
// artifact ledger + audit events while preserving metadata, sources, and News.
func QuarantineMissingStorageItems(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB).WithContext(c.Request.Context())

	var req quarantineMissingRequest
	if c.Request.ContentLength > 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request: " + err.Error(), Code: "INVALID_REQUEST"})
			return
		}
	}

	reason := strings.TrimSpace(req.Reason)
	if reason == "" {
		reason = defaultQuarantineMissingReason
	}
	if len(reason) > 300 {
		reason = reason[:300]
	}

	var requestedSet map[string]bool
	if len(req.ContentIDs) > 0 {
		requestedSet = make(map[string]bool, len(req.ContentIDs))
		for _, raw := range req.ContentIDs {
			id, err := uuid.Parse(strings.TrimSpace(raw))
			if err != nil || id == uuid.Nil {
				c.JSON(http.StatusBadRequest, authErrorResponse{Message: fmt.Sprintf("invalid content_id %q", raw), Code: "INVALID_REQUEST"})
				return
			}
			requestedSet[id.String()] = true
		}
	}

	inventory, err := fetchAggregationStorageInventory(c.Request.Context())
	if err != nil {
		c.JSON(http.StatusBadGateway, authErrorResponse{Message: err.Error(), Code: "RECONCILE_FAILED"})
		return
	}

	report, err := evaluateStorageReconciliation(db, principal.TenantID, inventory)
	if err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to evaluate missing storage items", Code: "RECONCILE_FAILED"})
		return
	}

	targets := make([]reconcileMissingItem, 0, report.QuarantinableItemCount)
	matchedRequested := map[string]bool{}
	for _, candidate := range report.MissingItems {
		if !candidate.Quarantinable {
			continue
		}
		if requestedSet != nil && !requestedSet[candidate.ContentItemID] {
			continue
		}
		targets = append(targets, candidate)
		matchedRequested[candidate.ContentItemID] = true
	}

	skipped := []quarantineSkippedItem{}
	if requestedSet != nil {
		unmatched := make([]string, 0)
		for id := range requestedSet {
			if !matchedRequested[id] {
				unmatched = append(unmatched, id)
			}
		}
		sort.Strings(unmatched)
		for _, id := range unmatched {
			skipped = append(skipped, quarantineSkippedItem{
				ContentItemID: id,
				Reason:        "not_missing_or_ineligible",
			})
		}
	}

	if req.DryRun {
		var totalBytes int64
		var manifestCount int64
		ids := make([]string, 0, len(targets))
		for _, t := range targets {
			totalBytes += t.FileSizeBytes
			manifestCount += int64(len(t.missingManifestIDs))
			ids = append(ids, t.ContentItemID)
		}
		c.JSON(http.StatusOK, quarantineMissingResponse{
			DryRun:                   true,
			QuarantinedCount:         len(targets),
			DeactivatedManifestCount: manifestCount,
			ReconciledBytes:          totalBytes,
			SkippedCount:             len(skipped),
			QuarantinedIDs:           ids,
			SkippedItems:             skipped,
			Message:                  fmt.Sprintf("Dry run: %d missing media items would be quarantined.", len(targets)),
		})
		return
	}

	hasManifestsTable := db.Migrator().HasTable(&models.MediaArtifactManifest{})
	quarantinedIDs := make([]string, 0, len(targets))
	var deactivatedManifestCount int64
	var reconciledBytes int64
	now := time.Now().UTC()

	for _, target := range targets {
		itemUUID, parseErr := uuid.Parse(target.ContentItemID)
		if parseErr != nil {
			skipped = append(skipped, quarantineSkippedItem{ContentItemID: target.ContentItemID, Reason: "invalid_id"})
			continue
		}

		var itemManifestsDeactivated int64
		var itemOldBytes int64
		var skipReason string

		txErr := db.Transaction(func(tx *gorm.DB) error {
			var item models.ContentItem
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("tenant_id = ? AND public_id = ?", principal.TenantID, itemUUID).
				First(&item).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					skipReason = "not_found"
					return nil
				}
				return err
			}

			if item.Status == models.ContentStatusArchived ||
				item.Status == models.ContentStatusPending ||
				item.Status == models.ContentStatusProcessing ||
				item.RetiredPayloadAt != nil ||
				item.StorageState == models.StorageStateMissing ||
				item.StorageState == models.StorageStateRecoverableDeleted ||
				item.StorageState == models.StorageStateUnrecoverable {
				skipReason = "state_changed"
				return nil
			}

			if err := checkContentLifecycleMutation(tx, item); err != nil {
				if lifecycle.IsConflict(err) {
					skipReason = "lifecycle_conflict"
					return nil
				}
				return err
			}

			recoveryStatus := models.StorageRecoveryUnrecoverable
			if (item.OriginalURL != nil && strings.TrimSpace(*item.OriginalURL) != "") ||
				(item.SourceFeedURL != nil && strings.TrimSpace(*item.SourceFeedURL) != "") ||
				(item.SourceEpisodeID != nil && strings.TrimSpace(*item.SourceEpisodeID) != "") {
				recoveryStatus = models.StorageRecoveryAtRisk
			}

			itemOldBytes = item.FileSizeBytes
			updates := map[string]interface{}{
				"storage_state":            models.StorageStateMissing,
				"storage_state_reason":     reason,
				"storage_recovery_status":  recoveryStatus,
				"file_size_bytes":          0,
				"last_storage_check":       &now,
				"storage_last_verified_at": &now,
			}
			if err := tx.Model(&models.ContentItem{}).
				Where("id = ? AND tenant_id = ? AND public_id = ?", item.ID, item.TenantID, item.PublicID).
				Updates(updates).Error; err != nil {
				return err
			}

			if hasManifestsTable && len(target.missingManifestIDs) > 0 {
				proof := storageJSON(map[string]interface{}{
					"reconciled":     true,
					"object_present": false,
					"reason":         defaultQuarantineMissingReason,
					"observed_at":    now.Format(time.RFC3339),
				})
				res := tx.Model(&models.MediaArtifactManifest{}).
					Where("tenant_id = ? AND public_id IN ? AND deleted_at IS NULL AND state IN ?", principal.TenantID, target.missingManifestIDs, []string{"verified", "active", "cleanup_eligible"}).
					Updates(map[string]interface{}{
						"state":          "deleted",
						"deleted_at":     &now,
						"updated_at":     now,
						"terminal_proof": proof,
					})
				if res.Error != nil {
					return res.Error
				}
				itemManifestsDeactivated = res.RowsAffected
			}

			item.StorageState = models.StorageStateMissing
			item.FileSizeBytes = 0
			if err := feedstate.SyncMediaMembership(tx, item); err != nil {
				return err
			}

			manifestIDStrings := make([]string, 0, len(target.missingManifestIDs))
			for _, mid := range target.missingManifestIDs {
				manifestIDStrings = append(manifestIDStrings, mid.String())
			}
			if _, err := createStorageArtifactEvent(tx, storageArtifactEventInput{
				TenantID:              item.TenantID,
				ContentItemID:         item.PublicID,
				ParentContentItemID:   item.ParentContentItemID,
				EventType:             models.StorageArtifactEventMissingDetected,
				Status:                models.StorageArtifactEventStatusSuccess,
				Reason:                reason,
				Trigger:               "reconcile",
				Source:                "cms_admin",
				StorageTier:           tierFromItem(item),
				OldMediaURL:           stringValue(item.MediaURL),
				OldSizeBytes:          itemOldBytes,
				NewSizeBytes:          0,
				ArtifactKeys:          map[string]interface{}{"missing_keys": target.MissingKeys, "missing_manifest_ids": manifestIDStrings},
				RecoveryPayload:       storageRecoveryPayloadForItem(item),
				CreatedBy:             principal.Email,
				StorageState:          models.StorageStateMissing,
				StorageStateReason:    reason,
				StorageRecoveryStatus: recoveryStatus,
			}); err != nil {
				return err
			}
			return nil
		})

		if txErr != nil {
			skipped = append(skipped, quarantineSkippedItem{ContentItemID: target.ContentItemID, Reason: "transaction_error"})
			continue
		}
		if skipReason != "" {
			skipped = append(skipped, quarantineSkippedItem{ContentItemID: target.ContentItemID, Reason: skipReason})
			continue
		}

		quarantinedIDs = append(quarantinedIDs, target.ContentItemID)
		deactivatedManifestCount += itemManifestsDeactivated
		reconciledBytes += itemOldBytes
	}

	invalidateStorageHealthCache(principal.TenantID)
	retentionAudit(db, principal, "storage.reconcile.quarantine_missing", principal.TenantID, "success", map[string]interface{}{
		"quarantined_count":          len(quarantinedIDs),
		"deactivated_manifest_count": deactivatedManifestCount,
		"reconciled_bytes":           reconciledBytes,
		"skipped_count":              len(skipped),
		"reason":                     reason,
	})

	c.JSON(http.StatusOK, quarantineMissingResponse{
		DryRun:                   false,
		QuarantinedCount:         len(quarantinedIDs),
		DeactivatedManifestCount: deactivatedManifestCount,
		ReconciledBytes:          reconciledBytes,
		SkippedCount:             len(skipped),
		QuarantinedIDs:           quarantinedIDs,
		SkippedItems:             skipped,
		Message:                  fmt.Sprintf("Quarantined %d missing media items and removed them from active Pods feed generations.", len(quarantinedIDs)),
	})
}
