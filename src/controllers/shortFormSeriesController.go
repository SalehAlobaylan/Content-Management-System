package controllers

import (
	"content-management-system/src/models"
	"encoding/json"
	"errors"
	"math"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const (
	seriesMinParts              = 2
	seriesMaxParts              = 8
	seriesCreatorDigestMinParts = 3
	seriesCreatorDigestMaxParts = 6
	seriesMultiVoiceMinTakes    = 3
	seriesMultiVoiceMaxTakes    = 6
	seriesMultiVoiceMaxTakeMs   = 120_000
	seriesMinCombinedSec        = 270
	seriesMaxCombinedSec        = 2400
	seriesDefaultCohesionFloor  = 0.75
	seriesStitchLeaseTimeout    = 15 * time.Minute
	seriesMaxStitchRetries      = 2
)

var seriesRetryCounts sync.Map // map[uuid.UUID]int

type internalUpsertSeriesPartRequest struct {
	TenantID            string                   `json:"tenant_id"`
	Mode                string                   `json:"mode" binding:"required"`
	Platform            string                   `json:"platform" binding:"required"`
	CreatorHandle       *string                  `json:"creator_handle,omitempty"`
	StoryID             *uuid.UUID               `json:"story_id,omitempty"`
	SeriesKey           string                   `json:"series_key" binding:"required"`
	DeclaredTotalParts  *int                     `json:"declared_total_parts,omitempty"`
	IsExplicitFinal     *bool                    `json:"is_explicit_final,omitempty"`
	WindowHours         *int                     `json:"window_hours,omitempty"`
	PartOrdinal         int                      `json:"part_ordinal"`
	PartPlatform        string                   `json:"part_platform"`
	ExternalID          string                   `json:"external_id" binding:"required"`
	PartCreatorHandle   string                   `json:"part_creator_handle"`
	CreatorDisplayName  *string                  `json:"creator_display_name,omitempty"`
	OriginalURL         string                   `json:"original_url" binding:"required"`
	S3AudioKey          string                   `json:"s3_audio_key" binding:"required"`
	DurationMs          int                      `json:"duration_ms" binding:"required"`
	TranscriptSegments  []map[string]interface{} `json:"transcript_segments,omitempty"`
	MinPairwiseCohesion *float64                 `json:"min_pairwise_cohesion,omitempty"`
	PublishedAt         *string                  `json:"published_at,omitempty"`
}

func isValidSeriesMode(mode string) bool {
	return mode == models.SeriesSynthesisModeStitchedSeries ||
		mode == models.SeriesSynthesisModeMultiVoiceBriefing ||
		mode == models.SeriesSynthesisModeCreatorDigest
}

func isValidSeriesBufferPlatform(platform string) bool {
	switch platform {
	case string(models.SourceTypeTikTok), string(models.SourceTypeInstagram), "MIXED":
		return true
	default:
		return false
	}
}

func evaluateSeriesBufferReadiness(
	mode string,
	parts []models.ShortFormSeriesPart,
	declaredTotal *int,
	isExplicitFinal bool,
	minPairwiseCohesion *float64,
	minCohesion float64,
	closesAt time.Time,
	now time.Time,
) (totalDurationSec int, nextState string) {
	if minCohesion <= 0 {
		minCohesion = seriesDefaultCohesionFloor
	}
	totalMs := 0
	distinctCreators := make(map[string]struct{}, len(parts))
	allTakesWithinCap := true
	for _, p := range parts {
		if p.DurationMs > 0 {
			totalMs += p.DurationMs
		}
		if mode == models.SeriesSynthesisModeMultiVoiceBriefing && p.DurationMs > seriesMultiVoiceMaxTakeMs {
			allTakesWithinCap = false
		}
		creator := strings.ToLower(strings.TrimSpace(p.CreatorHandle))
		if creator != "" {
			distinctCreators[creator] = struct{}{}
		}
	}
	if len(parts) > 1 {
		totalMs += (len(parts) - 1) * 500
	}
	totalDurationSec = int(math.Round(float64(totalMs) / 1000.0))

	partCount := len(parts)
	declaredComplete := declaredTotal != nil && *declaredTotal >= seriesMinParts && partCount >= *declaredTotal
	reachedMax := partCount >= seriesMaxParts
	if mode == models.SeriesSynthesisModeMultiVoiceBriefing {
		reachedMax = partCount >= seriesMultiVoiceMaxTakes
	} else if mode == models.SeriesSynthesisModeCreatorDigest {
		reachedMax = partCount >= seriesCreatorDigestMaxParts
	}
	windowClosed := !now.Before(closesAt)
	cohesionRejected := minPairwiseCohesion != nil && *minPairwiseCohesion < minCohesion
	durationValid := totalDurationSec >= seriesMinCombinedSec && totalDurationSec <= seriesMaxCombinedSec

	if mode == models.SeriesSynthesisModeCreatorDigest {
		// Creator digests bundle 3-6 recent spoken dispatches from the same creator into
		// a chaptered briefing episode once duration crosses the 270s Pods floor.
		if partCount >= seriesCreatorDigestMinParts && partCount <= seriesCreatorDigestMaxParts && durationValid {
			return totalDurationSec, models.SeriesBufferStateReadyToStitch
		}
		if windowClosed || isExplicitFinal || reachedMax {
			return totalDurationSec, models.SeriesBufferStateExpiredInsufficient
		}
		return totalDurationSec, models.SeriesBufferStateCollecting
	}

	if mode == models.SeriesSynthesisModeMultiVoiceBriefing {
		creatorsValid := len(distinctCreators) >= seriesMultiVoiceMinTakes && len(distinctCreators) <= seriesMultiVoiceMaxTakes
		countValid := partCount >= seriesMultiVoiceMinTakes && partCount <= seriesMultiVoiceMaxTakes
		if countValid && creatorsValid && allTakesWithinCap && durationValid && !cohesionRejected {
			return totalDurationSec, models.SeriesBufferStateReadyToStitch
		}
		if (windowClosed || isExplicitFinal || reachedMax) && (cohesionRejected || !creatorsValid || !allTakesWithinCap || !durationValid || !countValid) {
			return totalDurationSec, models.SeriesBufferStateExpiredInsufficient
		}
		return totalDurationSec, models.SeriesBufferStateCollecting
	}

	if declaredComplete || isExplicitFinal || reachedMax || windowClosed {
		if cohesionRejected {
			return totalDurationSec, models.SeriesBufferStateExpiredInsufficient
		}
		if partCount >= seriesMinParts && partCount <= seriesMaxParts && durationValid {
			return totalDurationSec, models.SeriesBufferStateReadyToStitch
		}
		if windowClosed || isExplicitFinal {
			return totalDurationSec, models.SeriesBufferStateExpiredInsufficient
		}
	}
	return totalDurationSec, models.SeriesBufferStateCollecting
}

// InternalUpsertSeriesPart handles POST /internal/short-form/series/parts
func InternalUpsertSeriesPart(c *gin.Context) {
	var req internalUpsertSeriesPartRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid series part payload: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}

	mode := strings.TrimSpace(req.Mode)
	if !isValidSeriesMode(mode) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "mode must be stitched_series, creator_digest, or multi_voice_briefing", Code: "INVALID_MODE"})
		return
	}
	bufferPlatform := strings.ToUpper(strings.TrimSpace(req.Platform))
	if !isValidSeriesBufferPlatform(bufferPlatform) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "platform must be TIKTOK, INSTAGRAM, or MIXED", Code: "INVALID_PLATFORM"})
		return
	}
	partPlatform := strings.ToUpper(strings.TrimSpace(req.PartPlatform))
	if partPlatform == "" {
		partPlatform = bufferPlatform
	}
	if partPlatform != string(models.SourceTypeTikTok) && partPlatform != string(models.SourceTypeInstagram) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "part_platform must be TIKTOK or INSTAGRAM", Code: "INVALID_PLATFORM"})
		return
	}
	if req.PartOrdinal < 1 && mode != models.SeriesSynthesisModeCreatorDigest {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "part_ordinal must be >= 1", Code: "INVALID_ORDINAL"})
		return
	}
	if req.DurationMs <= 0 {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "duration_ms must be > 0", Code: "INVALID_DURATION"})
		return
	}
	if !isValidHTTPURL(req.OriginalURL) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "original_url must be a valid http(s) URL", Code: "INVALID_URL"})
		return
	}
	if strings.TrimSpace(req.S3AudioKey) == "" {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "s3_audio_key is required", Code: "INVALID_AUDIO_KEY"})
		return
	}

	seriesKey := strings.TrimSpace(req.SeriesKey)
	partCreator := strings.TrimSpace(req.PartCreatorHandle)
	if partCreator == "" && req.CreatorHandle != nil {
		partCreator = strings.TrimSpace(*req.CreatorHandle)
	}
	if seriesKey == "" || partCreator == "" {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "series_key and part_creator_handle (or creator_handle) are required", Code: "INVALID_REQUEST"})
		return
	}
	if (mode == models.SeriesSynthesisModeStitchedSeries || mode == models.SeriesSynthesisModeCreatorDigest) && (req.CreatorHandle == nil || strings.TrimSpace(*req.CreatorHandle) == "") {
		handle := partCreator
		req.CreatorHandle = &handle
	}
	if mode == models.SeriesSynthesisModeMultiVoiceBriefing {
		if req.StoryID == nil {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "story_id is required for multi_voice_briefing", Code: "MISSING_STORY_ID"})
			return
		}
		if req.DurationMs > seriesMultiVoiceMaxTakeMs {
			c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "multi_voice_briefing take duration must be <= 120000ms", Code: "TAKE_DURATION_EXCEEDED"})
			return
		}
	}

	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}

	policy := loadShortFormIntakePolicy(db, tenantID)
	minCohesion := policy.MinSeriesCohesion
	if minCohesion <= 0 {
		minCohesion = seriesDefaultCohesionFloor
	}
	windowHours := policy.SeriesBufferWindowHours
	if windowHours < 1 {
		windowHours = 48
	}
	if req.WindowHours != nil && *req.WindowHours >= 1 && *req.WindowHours <= 168 {
		windowHours = *req.WindowHours
	}

	publishedAt := time.Now().UTC()
	if req.PublishedAt != nil && strings.TrimSpace(*req.PublishedAt) != "" {
		if parsed, err := time.Parse(time.RFC3339, strings.TrimSpace(*req.PublishedAt)); err == nil {
			publishedAt = parsed.UTC()
		}
	}

	segmentsJSON := datatypes.JSON([]byte("[]"))
	if len(req.TranscriptSegments) > 0 {
		if encoded, err := json.Marshal(req.TranscriptSegments); err == nil {
			segmentsJSON = datatypes.JSON(encoded)
		}
	}

	isExplicitFinal := req.IsExplicitFinal != nil && *req.IsExplicitFinal
	var buffer models.ShortFormSeriesBuffer
	var part models.ShortFormSeriesPart
	var partCount int
	now := time.Now().UTC()

	if err := db.Transaction(func(tx *gorm.DB) error {
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND mode = ? AND series_key = ?", tenantID, mode, seriesKey).
			First(&buffer).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			buffer = models.ShortFormSeriesBuffer{
				TenantID:            tenantID,
				Mode:                mode,
				Platform:            bufferPlatform,
				CreatorHandle:       req.CreatorHandle,
				StoryID:             req.StoryID,
				SeriesKey:           seriesKey,
				DeclaredTotalParts:  req.DeclaredTotalParts,
				MinPairwiseCohesion: req.MinPairwiseCohesion,
				State:               models.SeriesBufferStateCollecting,
				ClosesAt:            now.Add(time.Duration(windowHours) * time.Hour),
			}
			if err := tx.Create(&buffer).Error; err != nil {
				return err
			}
		} else if err != nil {
			return err
		} else {
			if buffer.State == models.SeriesBufferStateStitching || buffer.State == models.SeriesBufferStatePublished {
				return errors.New("buffer_locked")
			}
			if req.DeclaredTotalParts != nil && *req.DeclaredTotalParts >= seriesMinParts && buffer.DeclaredTotalParts == nil {
				buffer.DeclaredTotalParts = req.DeclaredTotalParts
			}
			if req.MinPairwiseCohesion != nil {
				buffer.MinPairwiseCohesion = req.MinPairwiseCohesion
			}
			if buffer.Platform != bufferPlatform {
				buffer.Platform = "MIXED"
			}
		}

		// Anti-Frankenstein creator gate for stitched_series and creator_digest
		if (buffer.Mode == models.SeriesSynthesisModeStitchedSeries || buffer.Mode == models.SeriesSynthesisModeCreatorDigest) && buffer.CreatorHandle != nil {
			if !strings.EqualFold(strings.TrimSpace(*buffer.CreatorHandle), partCreator) {
				return errors.New("creator_handle_mismatch")
			}
		}

		// Enforce max parts bound before inserting a new distinct part
		var existingPart models.ShortFormSeriesPart
		extID := strings.TrimSpace(req.ExternalID)
		partExists := tx.Where("buffer_id = ? AND platform = ? AND external_id = ?", buffer.ID, partPlatform, extID).
			First(&existingPart).Error == nil
		resolvedOrdinal := req.PartOrdinal
		if !partExists {
			var currentCount int64
			tx.Model(&models.ShortFormSeriesPart{}).Where("buffer_id = ?", buffer.ID).Count(&currentCount)
			maxParts := seriesMaxParts
			if buffer.Mode == models.SeriesSynthesisModeMultiVoiceBriefing {
				maxParts = seriesMultiVoiceMaxTakes
			} else if buffer.Mode == models.SeriesSynthesisModeCreatorDigest {
				maxParts = seriesCreatorDigestMaxParts
			}
			if int(currentCount) >= maxParts {
				return errors.New("buffer_full")
			}
			if resolvedOrdinal < 1 {
				resolvedOrdinal = int(currentCount) + 1
			}
		} else if resolvedOrdinal < 1 {
			resolvedOrdinal = existingPart.PartOrdinal
		}

		part = models.ShortFormSeriesPart{
			BufferID:           buffer.ID,
			PartOrdinal:        resolvedOrdinal,
			Platform:           partPlatform,
			ExternalID:         extID,
			CreatorHandle:      partCreator,
			CreatorDisplayName: req.CreatorDisplayName,
			OriginalURL:        strings.TrimSpace(req.OriginalURL),
			S3AudioKey:         strings.TrimSpace(req.S3AudioKey),
			DurationMs:         req.DurationMs,
			TranscriptSegments: segmentsJSON,
			PublishedAt:        publishedAt,
		}
		if err := tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{{Name: "buffer_id"}, {Name: "platform"}, {Name: "external_id"}},
			DoUpdates: clause.AssignmentColumns([]string{
				"part_ordinal",
				"creator_display_name",
				"original_url",
				"s3_audio_key",
				"duration_ms",
				"transcript_segments",
				"published_at",
			}),
		}).Create(&part).Error; err != nil {
			return err
		}

		var parts []models.ShortFormSeriesPart
		if err := tx.Where("buffer_id = ?", buffer.ID).
			Order("part_ordinal ASC, published_at ASC").
			Find(&parts).Error; err != nil {
			return err
		}
		partCount = len(parts)

		if buffer.State == models.SeriesBufferStateCollecting || buffer.State == models.SeriesBufferStateReadyToStitch {
			totalSec, nextState := evaluateSeriesBufferReadiness(
				buffer.Mode,
				parts,
				buffer.DeclaredTotalParts,
				isExplicitFinal,
				buffer.MinPairwiseCohesion,
				minCohesion,
				buffer.ClosesAt,
				now,
			)
			buffer.TotalDurationSec = totalSec
			buffer.State = nextState
		}
		buffer.UpdatedAt = now
		if err := tx.Save(&buffer).Error; err != nil {
			return err
		}
		buffer.Parts = parts
		return nil
	}); err != nil {
		switch err.Error() {
		case "creator_handle_mismatch":
			c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "Part creator_handle does not match buffer creator_handle", Code: "SERIES_CREATOR_MISMATCH"})
			return
		case "buffer_locked":
			c.JSON(http.StatusConflict, authErrorResponse{Message: "Series buffer is already stitching or published", Code: "SERIES_BUFFER_LOCKED"})
			return
		case "buffer_full":
			c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "Series buffer has reached maximum part count", Code: "SERIES_BUFFER_FULL"})
			return
		default:
			c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to upsert series part", Code: "SAVE_FAILED"})
			return
		}
	}

	c.JSON(http.StatusCreated, gin.H{
		"buffer":     buffer,
		"part":       part,
		"part_count": partCount,
	})
}

// InternalListReadySeriesBuffers handles GET /internal/short-form/series/ready
// It reclaims stale stitching leases (>15m), settles expired collecting buffers,
// and atomically claims ready_to_stitch buffers using FOR UPDATE SKIP LOCKED.
func InternalListReadySeriesBuffers(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	now := time.Now().UTC()
	policy := loadShortFormIntakePolicy(db, tenantID)
	minCohesion := policy.MinSeriesCohesion
	if minCohesion <= 0 {
		minCohesion = seriesDefaultCohesionFloor
	}

	// Reclaim stale stitching leases older than 15 minutes (worker crash recovery).
	staleCutoff := now.Add(-seriesStitchLeaseTimeout)
	_ = db.Model(&models.ShortFormSeriesBuffer{}).
		Where("tenant_id = ? AND state = ? AND updated_at <= ?", tenantID, models.SeriesBufferStateStitching, staleCutoff).
		Updates(map[string]interface{}{
			"state":      models.SeriesBufferStateReadyToStitch,
			"updated_at": now,
		}).Error

	// Settle any collecting buffers whose window has elapsed.
	var expiredCollecting []models.ShortFormSeriesBuffer
	if err := db.Preload("Parts", func(tx *gorm.DB) *gorm.DB {
		return tx.Order("part_ordinal ASC, published_at ASC")
	}).Where("tenant_id = ? AND state = ? AND closes_at <= ?", tenantID, models.SeriesBufferStateCollecting, now).
		Find(&expiredCollecting).Error; err == nil {
		for i := range expiredCollecting {
			buf := &expiredCollecting[i]
			totalSec, nextState := evaluateSeriesBufferReadiness(
				buf.Mode,
				buf.Parts,
				buf.DeclaredTotalParts,
				false,
				buf.MinPairwiseCohesion,
				minCohesion,
				buf.ClosesAt,
				now,
			)
			_ = db.Model(&models.ShortFormSeriesBuffer{}).
				Where("id = ? AND state = ?", buf.ID, models.SeriesBufferStateCollecting).
				Updates(map[string]interface{}{
					"total_duration_sec": totalSec,
					"state":              nextState,
					"updated_at":         now,
				}).Error
		}
	}

	limit, _ := paginationParams(c, 20, 100)
	var claimed []models.ShortFormSeriesBuffer
	if err := db.Transaction(func(tx *gorm.DB) error {
		var ready []models.ShortFormSeriesBuffer
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("tenant_id = ? AND state = ?", tenantID, models.SeriesBufferStateReadyToStitch).
			Order("closes_at ASC").
			Limit(limit).
			Find(&ready).Error; err != nil {
			return err
		}
		if len(ready) == 0 {
			return nil
		}
		ids := make([]uuid.UUID, 0, len(ready))
		for i := range ready {
			ids = append(ids, ready[i].ID)
			ready[i].State = models.SeriesBufferStateStitching
			ready[i].UpdatedAt = now
		}
		if err := tx.Model(&models.ShortFormSeriesBuffer{}).
			Where("id IN ?", ids).
			Updates(map[string]interface{}{
				"state":      models.SeriesBufferStateStitching,
				"updated_at": now,
			}).Error; err != nil {
			return err
		}
		if err := tx.Preload("Parts", func(ptx *gorm.DB) *gorm.DB {
			return ptx.Order("part_ordinal ASC, published_at ASC")
		}).Where("id IN ?", ids).
			Order("closes_at ASC").
			Find(&claimed).Error; err != nil {
			return err
		}
		return nil
	}); err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to claim ready series buffers", Code: "FETCH_FAILED"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"buffers": claimed})
}

type internalCompleteSeriesBufferRequest struct {
	TenantID            string    `json:"tenant_id"`
	PublishedContentID  uuid.UUID `json:"published_content_id" binding:"required"`
	MinPairwiseCohesion *float64  `json:"min_pairwise_cohesion,omitempty"`
	TotalDurationSec    *int      `json:"total_duration_sec,omitempty"`
}

// InternalCompleteSeriesBuffer handles POST /internal/short-form/series/:id/complete
func InternalCompleteSeriesBuffer(c *gin.Context) {
	bufferID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid series buffer ID", Code: "INVALID_ID"})
		return
	}
	var req internalCompleteSeriesBufferRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid complete payload: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}

	var buffer models.ShortFormSeriesBuffer
	if err := db.Where("tenant_id = ? AND id = ?", tenantID, bufferID).First(&buffer).Error; err != nil {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Series buffer not found", Code: "NOT_FOUND"})
		return
	}

	policy := loadShortFormIntakePolicy(db, tenantID)
	minCohesion := policy.MinSeriesCohesion
	if minCohesion <= 0 {
		minCohesion = seriesDefaultCohesionFloor
	}
	effectiveCohesion := req.MinPairwiseCohesion
	if effectiveCohesion == nil {
		effectiveCohesion = buffer.MinPairwiseCohesion
	}
	if buffer.Mode != models.SeriesSynthesisModeCreatorDigest && (effectiveCohesion == nil || *effectiveCohesion < minCohesion) {
		c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "min_pairwise_cohesion missing or below Anti-Frankenstein threshold", Code: "COHESION_BELOW_THRESHOLD"})
		return
	}
	if req.TotalDurationSec != nil && (*req.TotalDurationSec < seriesMinCombinedSec || *req.TotalDurationSec > seriesMaxCombinedSec) {
		c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "total_duration_sec must be between 270 and 2400 seconds", Code: "INVALID_STITCHED_DURATION"})
		return
	}

	buffer.State = models.SeriesBufferStatePublished
	buffer.PublishedContentID = &req.PublishedContentID
	buffer.MinPairwiseCohesion = effectiveCohesion
	if req.TotalDurationSec != nil {
		buffer.TotalDurationSec = *req.TotalDurationSec
	}
	buffer.UpdatedAt = time.Now().UTC()

	if err := db.Save(&buffer).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to complete series buffer", Code: "SAVE_FAILED"})
		return
	}
	seriesRetryCounts.Delete(bufferID)
	c.JSON(http.StatusOK, gin.H{"buffer": buffer})
}

type internalFailSeriesBufferRequest struct {
	TenantID            string   `json:"tenant_id"`
	State               string   `json:"state"`
	MinPairwiseCohesion *float64 `json:"min_pairwise_cohesion,omitempty"`
	Reason              string   `json:"reason,omitempty"`
	Retryable           *bool    `json:"retryable,omitempty"`
}

// InternalFailSeriesBuffer handles POST /internal/short-form/series/:id/fail
func InternalFailSeriesBuffer(c *gin.Context) {
	bufferID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid series buffer ID", Code: "INVALID_ID"})
		return
	}
	var req internalFailSeriesBufferRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid fail payload", Code: "INVALID_REQUEST"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}

	var buffer models.ShortFormSeriesBuffer
	if err := db.Where("tenant_id = ? AND id = ?", tenantID, bufferID).First(&buffer).Error; err != nil {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Series buffer not found", Code: "NOT_FOUND"})
		return
	}

	targetState := strings.TrimSpace(req.State)
	if targetState != models.SeriesBufferStateExpiredInsufficient && targetState != models.SeriesBufferStateFailed {
		if req.Retryable != nil && *req.Retryable {
			prev := 0
			if v, ok := seriesRetryCounts.Load(bufferID); ok {
				if n, ok := v.(int); ok {
					prev = n
				}
			}
			if prev < seriesMaxStitchRetries {
				seriesRetryCounts.Store(bufferID, prev+1)
				targetState = models.SeriesBufferStateReadyToStitch
			} else {
				seriesRetryCounts.Delete(bufferID)
				targetState = models.SeriesBufferStateFailed
			}
		} else {
			seriesRetryCounts.Delete(bufferID)
			targetState = models.SeriesBufferStateFailed
		}
	} else {
		seriesRetryCounts.Delete(bufferID)
	}

	buffer.State = targetState
	if req.MinPairwiseCohesion != nil {
		buffer.MinPairwiseCohesion = req.MinPairwiseCohesion
	}
	buffer.UpdatedAt = time.Now().UTC()
	if err := db.Save(&buffer).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to update series buffer failure state", Code: "SAVE_FAILED"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"buffer": buffer})
}

// AdminListSeriesBuffers handles GET /admin/short-form/series
func AdminListSeriesBuffers(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	query := db.Model(&models.ShortFormSeriesBuffer{}).Where("tenant_id = ?", principal.TenantID)
	if state := strings.TrimSpace(c.Query("state")); state != "" {
		query = query.Where("state = ?", state)
	}
	if mode := strings.TrimSpace(c.Query("mode")); mode != "" {
		query = query.Where("mode = ?", mode)
	}

	limit, page := paginationParams(c, 25, 100)
	var total int64
	query.Count(&total)

	var buffers []models.ShortFormSeriesBuffer
	if err := query.Preload("Parts", func(tx *gorm.DB) *gorm.DB {
		return tx.Order("part_ordinal ASC, published_at ASC")
	}).Order("updated_at DESC").Limit(limit).Offset((page - 1) * limit).Find(&buffers).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to list series buffers", Code: "FETCH_FAILED"})
		return
	}

	c.JSON(http.StatusOK, gin.H{
		"data":  buffers,
		"total": total,
		"page":  page,
		"limit": limit,
	})
}
