package controllers

import (
	"content-management-system/src/models"
	"content-management-system/src/utils"
	"encoding/json"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

type upsertMediaUpstreamSignalRequest struct {
	ComparableFormat   *string  `json:"comparable_format"`
	SampleSize         *int     `json:"sample_size"`
	ChannelMedianViews *int64   `json:"channel_median_views"`
	ItemViews          *int64   `json:"item_views"`
	ChannelSubscribers *int64   `json:"channel_subscribers"`
	OutlierMultiplier  *float64 `json:"outlier_multiplier"`
	BreakoutRatio      *float64 `json:"breakout_ratio"`
	PrescreenStatus    *string  `json:"prescreen_status"`
	PrescreenReason    *string  `json:"prescreen_reason"`
}

func isValidPrescreenStatus(status string) bool {
	switch status {
	case models.PrescreenStatusNotRun,
		models.PrescreenStatusPassed,
		models.PrescreenStatusSkippedUnsuitable,
		models.PrescreenStatusUnavailableBypassed,
		models.PrescreenStatusManualOverride:
		return true
	default:
		return false
	}
}

// InternalUpsertMediaUpstreamSignal handles PUT /internal/content-items/:id/upstream-signal.
// Persists channel outlier metrics and pre-screen decisions idempotently.
func InternalUpsertMediaUpstreamSignal(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid content_item_id"})
		return
	}

	var item models.ContentItem
	if err := db.Select("public_id", "tenant_id").Where("public_id = ?", id).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "content item not found"})
		return
	}

	var req upsertMediaUpstreamSignalRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request: " + err.Error()})
		return
	}

	var existing models.MediaUpstreamSignal
	hasExisting := db.Where("content_item_id = ?", item.PublicID).First(&existing).Error == nil

	row := models.MediaUpstreamSignal{
		ContentItemID:    item.PublicID,
		TenantID:         item.TenantID,
		ComparableFormat: "unknown",
		PrescreenStatus:  models.PrescreenStatusNotRun,
		ObservedAt:       time.Now().UTC(),
		UpdatedAt:        time.Now().UTC(),
	}
	if hasExisting {
		row = existing
		row.UpdatedAt = time.Now().UTC()
	}

	if req.ComparableFormat != nil && strings.TrimSpace(*req.ComparableFormat) != "" {
		row.ComparableFormat = strings.TrimSpace(*req.ComparableFormat)
	}
	if req.SampleSize != nil && *req.SampleSize >= 0 {
		row.SampleSize = *req.SampleSize
	}
	if req.ChannelMedianViews != nil {
		row.ChannelMedianViews = req.ChannelMedianViews
	}
	if req.ItemViews != nil {
		row.ItemViews = req.ItemViews
	}
	if req.ChannelSubscribers != nil {
		row.ChannelSubscribers = req.ChannelSubscribers
	}
	if req.OutlierMultiplier != nil && *req.OutlierMultiplier >= 0 {
		row.OutlierMultiplier = req.OutlierMultiplier
	}
	if req.BreakoutRatio != nil && *req.BreakoutRatio >= 0 {
		row.BreakoutRatio = req.BreakoutRatio
	}
	if req.PrescreenStatus != nil {
		s := strings.TrimSpace(*req.PrescreenStatus)
		if !isValidPrescreenStatus(s) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "invalid prescreen_status"})
			return
		}
		row.PrescreenStatus = s
	}
	if req.PrescreenReason != nil {
		trimmed := strings.TrimSpace(*req.PrescreenReason)
		if trimmed == "" {
			row.PrescreenReason = nil
		} else {
			row.PrescreenReason = &trimmed
		}
	}

	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "content_item_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"comparable_format", "sample_size", "channel_median_views", "item_views",
			"channel_subscribers", "outlier_multiplier", "breakout_ratio",
			"prescreen_status", "prescreen_reason", "observed_at", "updated_at",
		}),
	}).Create(&row).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to persist upstream signal"})
		return
	}

	c.JSON(http.StatusOK, row)
}

// AdminOverridePrescreen handles POST /admin/content/:id/prescreen-override.
// Allows an operator in Media Studio to override a skipped_unsuitable pre-screen.
func AdminOverridePrescreen(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid content ID"})
		return
	}

	var item models.ContentItem
	if err := db.Where("public_id = ? AND tenant_id = ?", id, principal.TenantID).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, utils.HTTPError{Code: http.StatusNotFound, Message: "Content item not found"})
		return
	}

	now := time.Now().UTC()
	row := models.MediaUpstreamSignal{
		ContentItemID:    item.PublicID,
		TenantID:         principal.TenantID,
		ComparableFormat: "unknown",
		PrescreenStatus:  models.PrescreenStatusManualOverride,
		PrescreenReason:  nil,
		ObservedAt:       now,
		UpdatedAt:        now,
	}

	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{{Name: "content_item_id"}},
			DoUpdates: clause.AssignmentColumns([]string{
				"prescreen_status", "prescreen_reason", "updated_at",
			}),
		}).Create(&row).Error; err != nil {
			return err
		}
		if item.MediaSuitability == models.MediaSuitabilityUnsuitable {
			if err := tx.Model(&models.ContentItem{}).
				Where("public_id = ? AND tenant_id = ?", item.PublicID, principal.TenantID).
				Update("media_suitability", models.MediaSuitabilityUnknown).Error; err != nil {
				return err
			}
		}
		return nil
	}); err != nil {
		c.JSON(http.StatusInternalServerError, utils.HTTPError{Code: http.StatusInternalServerError, Message: "Failed to override pre-screen"})
		return
	}

	c.JSON(http.StatusOK, utils.ResponseMessage{
		Code:    http.StatusOK,
		Message: "Pre-screen overridden",
		Data: gin.H{
			"content_item_id":  item.PublicID.String(),
			"prescreen_status": models.PrescreenStatusManualOverride,
		},
	})
}

// maybeUpsertUpstreamSignalFromMetadata extracts an optional metadata.upstream_signal
// object sent during content ingest and persists it into media_upstream_signals.
func maybeUpsertUpstreamSignalFromMetadata(db *gorm.DB, tenantID string, contentItemID uuid.UUID, rawMetadata []byte) {
	if db == nil || contentItemID == uuid.Nil || len(rawMetadata) == 0 {
		return
	}
	var wrapper struct {
		UpstreamSignal *upsertMediaUpstreamSignalRequest `json:"upstream_signal"`
	}
	if err := json.Unmarshal(rawMetadata, &wrapper); err != nil || wrapper.UpstreamSignal == nil {
		return
	}
	sig := wrapper.UpstreamSignal
	now := time.Now().UTC()
	row := models.MediaUpstreamSignal{
		ContentItemID:      contentItemID,
		TenantID:           tenantID,
		ComparableFormat:   "unknown",
		ChannelMedianViews: sig.ChannelMedianViews,
		ItemViews:          sig.ItemViews,
		ChannelSubscribers: sig.ChannelSubscribers,
		OutlierMultiplier:  sig.OutlierMultiplier,
		BreakoutRatio:      sig.BreakoutRatio,
		PrescreenStatus:    models.PrescreenStatusNotRun,
		PrescreenReason:    sig.PrescreenReason,
		ObservedAt:         now,
		UpdatedAt:          now,
	}
	if sig.ComparableFormat != nil && strings.TrimSpace(*sig.ComparableFormat) != "" {
		row.ComparableFormat = strings.TrimSpace(*sig.ComparableFormat)
	}
	if sig.SampleSize != nil && *sig.SampleSize >= 0 {
		row.SampleSize = *sig.SampleSize
	}
	if sig.PrescreenStatus != nil && isValidPrescreenStatus(strings.TrimSpace(*sig.PrescreenStatus)) {
		row.PrescreenStatus = strings.TrimSpace(*sig.PrescreenStatus)
	}
	_ = db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "content_item_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"comparable_format", "sample_size", "channel_median_views", "item_views",
			"channel_subscribers", "outlier_multiplier", "breakout_ratio", "observed_at", "updated_at",
		}),
	}).Create(&row).Error
}
