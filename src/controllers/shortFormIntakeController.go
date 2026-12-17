package controllers

import (
	"content-management-system/src/models"
	"math"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func loadShortFormIntakePolicy(db *gorm.DB, tenantID string) models.ShortFormIntakePolicy {
	var policy models.ShortFormIntakePolicy
	if err := db.Where("tenant_id = ?", tenantID).First(&policy).Error; err != nil {
		return models.DefaultShortFormIntakePolicy(tenantID)
	}
	return policy
}

// AdminGetShortFormPolicy handles GET /admin/short-form/policy
func AdminGetShortFormPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	c.JSON(http.StatusOK, loadShortFormIntakePolicy(db, principal.TenantID))
}

type updateShortFormPolicyRequest struct {
	Enabled                      *bool    `json:"enabled"`
	MinTranscriptWordsNews       *int     `json:"min_transcript_words_news"`
	MinSpeechWPMPods             *int     `json:"min_speech_wpm_pods"`
	MaxDailyPostsPerSource       *int     `json:"max_daily_posts_per_source"`
	RehostCoverImages            *bool    `json:"rehost_cover_images"`
	EnableDispatchCompanionAudio *bool    `json:"enable_dispatch_companion_audio"`
	MaxCompanionAudioSec         *int     `json:"max_companion_audio_sec"`
	EnableCarouselOCR            *bool    `json:"enable_carousel_ocr"`
	MinCarouselOCRConfidence     *float64 `json:"min_carousel_ocr_confidence"`
	MinCarouselWordCount         *int     `json:"min_carousel_word_count"`
	MaxCarouselSlides            *int     `json:"max_carousel_slides"`
	EnableSeriesStitching        *bool    `json:"enable_series_stitching"`
	EnableMultiVoiceBriefings    *bool    `json:"enable_multi_voice_briefings"`
	SeriesBufferWindowHours      *int     `json:"series_buffer_window_hours"`
	MinSeriesCohesion            *float64 `json:"min_series_cohesion"`
}

// AdminUpdateShortFormPolicy handles PUT /admin/short-form/policy
func AdminUpdateShortFormPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	var req updateShortFormPolicyRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request", Code: "INVALID_REQUEST"})
		return
	}

	policy := loadShortFormIntakePolicy(db, principal.TenantID)
	policy.TenantID = principal.TenantID
	if req.Enabled != nil {
		policy.Enabled = *req.Enabled
	}
	if req.MinTranscriptWordsNews != nil {
		if *req.MinTranscriptWordsNews < 0 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_transcript_words_news must be >= 0", Code: "INVALID_RANGE"})
			return
		}
		policy.MinTranscriptWordsNews = *req.MinTranscriptWordsNews
	}
	if req.MinSpeechWPMPods != nil {
		if *req.MinSpeechWPMPods < 0 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_speech_wpm_pods must be >= 0", Code: "INVALID_RANGE"})
			return
		}
		policy.MinSpeechWPMPods = *req.MinSpeechWPMPods
	}
	if req.MaxDailyPostsPerSource != nil {
		if *req.MaxDailyPostsPerSource < 1 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "max_daily_posts_per_source must be >= 1", Code: "INVALID_RANGE"})
			return
		}
		policy.MaxDailyPostsPerSource = *req.MaxDailyPostsPerSource
	}
	if req.RehostCoverImages != nil {
		policy.RehostCoverImages = *req.RehostCoverImages
	}
	if req.EnableDispatchCompanionAudio != nil {
		policy.EnableDispatchCompanionAudio = *req.EnableDispatchCompanionAudio
	}
	if req.MaxCompanionAudioSec != nil {
		if *req.MaxCompanionAudioSec < 0 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "max_companion_audio_sec must be >= 0", Code: "INVALID_RANGE"})
			return
		}
		policy.MaxCompanionAudioSec = *req.MaxCompanionAudioSec
	}
	if req.EnableCarouselOCR != nil {
		policy.EnableCarouselOCR = *req.EnableCarouselOCR
	}
	if req.MinCarouselOCRConfidence != nil {
		if *req.MinCarouselOCRConfidence < 0 || *req.MinCarouselOCRConfidence > 1 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_carousel_ocr_confidence must be between 0 and 1", Code: "INVALID_RANGE"})
			return
		}
		policy.MinCarouselOCRConfidence = *req.MinCarouselOCRConfidence
	}
	if req.MinCarouselWordCount != nil {
		if *req.MinCarouselWordCount < 0 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_carousel_word_count must be >= 0", Code: "INVALID_RANGE"})
			return
		}
		policy.MinCarouselWordCount = *req.MinCarouselWordCount
	}
	if req.MaxCarouselSlides != nil {
		if *req.MaxCarouselSlides < 2 || *req.MaxCarouselSlides > 12 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "max_carousel_slides must be between 2 and 12", Code: "INVALID_RANGE"})
			return
		}
		policy.MaxCarouselSlides = *req.MaxCarouselSlides
	}
	if req.EnableSeriesStitching != nil {
		policy.EnableSeriesStitching = *req.EnableSeriesStitching
	}
	if req.EnableMultiVoiceBriefings != nil {
		policy.EnableMultiVoiceBriefings = *req.EnableMultiVoiceBriefings
	}
	if req.SeriesBufferWindowHours != nil {
		if *req.SeriesBufferWindowHours < 1 || *req.SeriesBufferWindowHours > 168 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "series_buffer_window_hours must be between 1 and 168", Code: "INVALID_RANGE"})
			return
		}
		policy.SeriesBufferWindowHours = *req.SeriesBufferWindowHours
	}
	if req.MinSeriesCohesion != nil {
		if *req.MinSeriesCohesion < 0.50 || *req.MinSeriesCohesion > 0.95 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_series_cohesion must be between 0.50 and 0.95", Code: "INVALID_RANGE"})
			return
		}
		policy.MinSeriesCohesion = *req.MinSeriesCohesion
	}
	actor := principal.UserID
	if actor == "" {
		actor = principal.Email
	}
	policy.UpdatedBy = &actor
	policy.UpdatedAt = time.Now().UTC()

	if err := db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}},
		UpdateAll: true,
	}).Create(&policy).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to save short-form intake policy", Code: "SAVE_FAILED"})
		return
	}
	c.JSON(http.StatusOK, policy)
}

// AdminListShortFormDecisions handles GET /admin/short-form/decisions
func AdminListShortFormDecisions(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	query := db.Model(&models.ShortFormIntakeDecision{}).Where("tenant_id = ?", principal.TenantID)
	if routeClass := strings.TrimSpace(c.Query("route_class")); routeClass != "" {
		query = query.Where("route_class = ?", routeClass)
	}
	if platform := strings.TrimSpace(c.Query("platform")); platform != "" {
		query = query.Where("UPPER(platform) = ?", strings.ToUpper(platform))
	}
	if sourceID := strings.TrimSpace(c.Query("source_id")); sourceID != "" {
		if uid, err := uuid.Parse(sourceID); err == nil {
			query = query.Where("source_id = ?", uid)
		}
	}

	limit, page := paginationParams(c, 50, 200)
	var total int64
	query.Count(&total)

	var decisions []models.ShortFormIntakeDecision
	if err := query.Order("created_at DESC").Limit(limit).Offset((page - 1) * limit).Find(&decisions).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to list short-form decisions", Code: "FETCH_FAILED"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": decisions, "total": total, "page": page, "limit": limit})
}

// InternalGetShortFormPolicy handles GET /internal/short-form/policy
func InternalGetShortFormPolicy(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	c.JSON(http.StatusOK, loadShortFormIntakePolicy(db, tenantID))
}

type internalShortFormDecisionInput struct {
	TenantID        string     `json:"tenant_id"`
	SourceID        uuid.UUID  `json:"source_id" binding:"required"`
	Platform        string     `json:"platform" binding:"required"`
	ExternalID      string     `json:"external_id" binding:"required"`
	RouteClass      string     `json:"route_class" binding:"required"`
	Confidence      *float64   `json:"confidence,omitempty"`
	DecidedBy       string     `json:"decided_by" binding:"required"`
	DownloadedMedia bool       `json:"downloaded_media"`
	ContentItemID   *uuid.UUID `json:"content_item_id,omitempty"`
}

var validShortFormRouteClasses = map[string]bool{
	"spoken_news_dispatch": true,
	"carousel_explainer":   true,
	"long_spoken_pod":      true,
	"multi_part_series":    true,
	"podcast_clip_pointer": true,
	"visual_noise_drop":    true,
}

var validShortFormDecidedBy = map[string]bool{
	"deterministic": true,
	"decision_s1":   true,
	"llm_s2":        true,
	"ocr_gate":      true,
}

// InternalCreateShortFormDecision handles POST /internal/short-form/decisions
func InternalCreateShortFormDecision(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	var req internalShortFormDecisionInput
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid decision payload: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}
	platform := strings.ToUpper(strings.TrimSpace(req.Platform))
	if platform != string(models.SourceTypeTikTok) && platform != string(models.SourceTypeInstagram) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "platform must be TIKTOK or INSTAGRAM", Code: "INVALID_REQUEST"})
		return
	}
	routeClass := strings.TrimSpace(req.RouteClass)
	if !validShortFormRouteClasses[routeClass] {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "route_class is invalid", Code: "INVALID_REQUEST"})
		return
	}
	decidedBy := strings.TrimSpace(req.DecidedBy)
	if !validShortFormDecidedBy[decidedBy] {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "decided_by must be deterministic, decision_s1, llm_s2, or ocr_gate", Code: "INVALID_REQUEST"})
		return
	}
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}
	row := models.ShortFormIntakeDecision{
		TenantID:        tenantID,
		SourceID:        req.SourceID,
		Platform:        platform,
		ExternalID:      strings.TrimSpace(req.ExternalID),
		RouteClass:      routeClass,
		Confidence:      req.Confidence,
		DecidedBy:       decidedBy,
		DownloadedMedia: req.DownloadedMedia,
		ContentItemID:   req.ContentItemID,
	}
	if err := db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "platform"}, {Name: "external_id"}},
		DoUpdates: clause.AssignmentColumns([]string{"route_class", "confidence", "decided_by", "downloaded_media", "content_item_id"}),
	}).Create(&row).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to persist short-form decision", Code: "SAVE_FAILED"})
		return
	}
	c.JSON(http.StatusCreated, row)
}

func loadStoryPerspectivesPolicy(db *gorm.DB, tenantID string) models.StoryPerspectivesPolicy {
	if db == nil {
		return models.DefaultStoryPerspectivesPolicy(tenantID)
	}
	var policy models.StoryPerspectivesPolicy
	if err := db.Where("tenant_id = ?", tenantID).First(&policy).Error; err != nil {
		return models.DefaultStoryPerspectivesPolicy(tenantID)
	}
	return policy
}

// AdminGetStoryPerspectivesPolicy handles GET /admin/short-form/perspectives-policy
func AdminGetStoryPerspectivesPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	c.JSON(http.StatusOK, loadStoryPerspectivesPolicy(db, principal.TenantID))
}

type updateStoryPerspectivesPolicyRequest struct {
	Enabled               *bool    `json:"enabled"`
	MaxReactionsPerStory  *int     `json:"max_reactions_per_story"`
	MaxPerCreatorPerStory *int     `json:"max_per_creator_per_story"`
	MinCosineAttach       *float64 `json:"min_cosine_attach"`
	AllowStandaloneStory  *bool    `json:"allow_standalone_story"`
}

// AdminUpdateStoryPerspectivesPolicy handles PUT /admin/short-form/perspectives-policy
func AdminUpdateStoryPerspectivesPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	var req updateStoryPerspectivesPolicyRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request", Code: "INVALID_REQUEST"})
		return
	}

	policy := loadStoryPerspectivesPolicy(db, principal.TenantID)
	policy.TenantID = principal.TenantID
	if req.Enabled != nil {
		policy.Enabled = *req.Enabled
	}
	if req.MaxReactionsPerStory != nil {
		if *req.MaxReactionsPerStory < 1 || *req.MaxReactionsPerStory > 20 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "max_reactions_per_story must be between 1 and 20", Code: "INVALID_RANGE"})
			return
		}
		policy.MaxReactionsPerStory = *req.MaxReactionsPerStory
	}
	if req.MaxPerCreatorPerStory != nil {
		if *req.MaxPerCreatorPerStory < 1 || *req.MaxPerCreatorPerStory > 3 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "max_per_creator_per_story must be between 1 and 3", Code: "INVALID_RANGE"})
			return
		}
		policy.MaxPerCreatorPerStory = *req.MaxPerCreatorPerStory
	}
	if req.MinCosineAttach != nil {
		if *req.MinCosineAttach < 0.50 || *req.MinCosineAttach > 0.95 {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "min_cosine_attach must be between 0.50 and 0.95", Code: "INVALID_RANGE"})
			return
		}
		policy.MinCosineAttach = *req.MinCosineAttach
	}
	if req.AllowStandaloneStory != nil {
		policy.AllowStandaloneStory = *req.AllowStandaloneStory
	}
	actor := principal.UserID
	if actor == "" {
		actor = principal.Email
	}
	policy.UpdatedBy = &actor
	policy.UpdatedAt = time.Now().UTC()

	if err := db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}},
		UpdateAll: true,
	}).Create(&policy).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to save story perspectives policy", Code: "SAVE_FAILED"})
		return
	}
	c.JSON(http.StatusOK, policy)
}

// InternalGetStoryPerspectivesPolicy handles GET /internal/short-form/perspectives-policy
func InternalGetStoryPerspectivesPolicy(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	c.JSON(http.StatusOK, loadStoryPerspectivesPolicy(db, tenantID))
}

const minClipAnchorMatchConfidence = 0.78

type internalUpsertClipAnchorRequest struct {
	TenantID               string     `json:"tenant_id"`
	ClipPlatform           string     `json:"clip_platform" binding:"required"`
	ClipExternalID         string     `json:"clip_external_id" binding:"required"`
	ClipURL                string     `json:"clip_url" binding:"required"`
	ClipCreatorHandle      *string    `json:"clip_creator_handle,omitempty"`
	ClipViews              int64      `json:"clip_views"`
	ClipLikes              int64      `json:"clip_likes"`
	MatchedStartMs         int        `json:"matched_start_ms"`
	MatchedEndMs           int        `json:"matched_end_ms"`
	MatchConfidence        float64    `json:"match_confidence"`
	ConsumedByGenerationID *uuid.UUID `json:"consumed_by_generation_id,omitempty"`
}

func isValidHTTPURL(raw string) bool {
	u := strings.TrimSpace(raw)
	if u == "" {
		return false
	}
	parsed, err := url.Parse(u)
	if err != nil || parsed.Host == "" {
		return false
	}
	scheme := strings.ToLower(parsed.Scheme)
	return scheme == "http" || scheme == "https"
}

// computeClipAnchorBoostScore produces a bounded [0, 1] editorial/ranking prior
// from verified viral clip anchors linked to a parent episode.
func computeClipAnchorBoostScore(anchors []models.ShortFormClipAnchor) float64 {
	if len(anchors) == 0 {
		return 0
	}
	total := 0.0
	for _, a := range anchors {
		views := float64(a.ClipViews)
		if views < 0 {
			views = 0
		}
		viewSignal := math.Min(1.0, math.Log10(1.0+views)/7.0)
		conf := math.Max(0, math.Min(1.0, a.MatchConfidence))
		total += (0.35 + 0.65*viewSignal) * conf
	}
	score := 1.0 - math.Exp(-total/1.5)
	return math.Round(score*10000) / 10000
}

// InternalUpsertClipAnchor handles POST /internal/content-items/:id/clip-anchors
func InternalUpsertClipAnchor(c *gin.Context) {
	parentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid parent content ID", Code: "INVALID_CONTENT_ID"})
		return
	}

	var req internalUpsertClipAnchorRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid clip anchor payload: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}

	platform := strings.ToUpper(strings.TrimSpace(req.ClipPlatform))
	if platform != string(models.SourceTypeTikTok) && platform != string(models.SourceTypeInstagram) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "clip_platform must be TIKTOK or INSTAGRAM", Code: "INVALID_PLATFORM"})
		return
	}
	if !isValidHTTPURL(req.ClipURL) {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "clip_url must be a valid http(s) URL", Code: "INVALID_CLIP_URL"})
		return
	}
	if req.MatchedStartMs < 0 || req.MatchedEndMs < req.MatchedStartMs {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "matched_start_ms and matched_end_ms must form a valid non-negative range", Code: "INVALID_TIMESTAMP_RANGE"})
		return
	}
	if req.MatchConfidence < minClipAnchorMatchConfidence || req.MatchConfidence > 1.0 {
		c.JSON(http.StatusUnprocessableEntity, authErrorResponse{Message: "match_confidence must be >= 0.78 and <= 1.0", Code: "CLIP_ANCHOR_CONFIDENCE_BELOW_THRESHOLD"})
		return
	}
	if req.ClipViews < 0 {
		req.ClipViews = 0
	}
	if req.ClipLikes < 0 {
		req.ClipLikes = 0
	}

	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}

	var parent models.ContentItem
	if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, parentID).First(&parent).Error; err != nil {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Parent content item not found", Code: "NOT_FOUND"})
		return
	}

	row := models.ShortFormClipAnchor{
		TenantID:               tenantID,
		ParentContentItemID:    parentID,
		ClipPlatform:           platform,
		ClipExternalID:         strings.TrimSpace(req.ClipExternalID),
		ClipURL:                strings.TrimSpace(req.ClipURL),
		ClipCreatorHandle:      req.ClipCreatorHandle,
		ClipViews:              req.ClipViews,
		ClipLikes:              req.ClipLikes,
		MatchedStartMs:         req.MatchedStartMs,
		MatchedEndMs:           req.MatchedEndMs,
		MatchConfidence:        req.MatchConfidence,
		ConsumedByGenerationID: req.ConsumedByGenerationID,
	}

	var boostScore float64
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Clauses(clause.OnConflict{
			Columns: []clause.Column{
				{Name: "tenant_id"},
				{Name: "parent_content_item_id"},
				{Name: "clip_platform"},
				{Name: "clip_external_id"},
			},
			DoUpdates: clause.AssignmentColumns([]string{
				"clip_url",
				"clip_creator_handle",
				"clip_views",
				"clip_likes",
				"matched_start_ms",
				"matched_end_ms",
				"match_confidence",
				"consumed_by_generation_id",
			}),
		}).Create(&row).Error; err != nil {
			return err
		}
		var anchors []models.ShortFormClipAnchor
		if err := tx.Where("tenant_id = ? AND parent_content_item_id = ?", tenantID, parentID).Find(&anchors).Error; err != nil {
			return err
		}
		boostScore = computeClipAnchorBoostScore(anchors)
		return tx.Model(&models.ContentItem{}).
			Where("tenant_id = ? AND public_id = ?", tenantID, parentID).
			UpdateColumn("clip_anchor_boost_score", boostScore).Error
	}); err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to persist clip anchor", Code: "SAVE_FAILED"})
		return
	}

	c.JSON(http.StatusCreated, gin.H{
		"anchor":                  row,
		"clip_anchor_boost_score": boostScore,
	})
}

// InternalListClipAnchors handles GET /internal/content-items/:id/clip-anchors
func InternalListClipAnchors(c *gin.Context) {
	parentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid parent content ID", Code: "INVALID_CONTENT_ID"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	anchors := make([]models.ShortFormClipAnchor, 0)
	if err := db.Where("tenant_id = ? AND parent_content_item_id = ?", tenantID, parentID).
		Order("match_confidence DESC, clip_views DESC").
		Find(&anchors).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to list clip anchors", Code: "FETCH_FAILED"})
		return
	}
	c.JSON(http.StatusOK, gin.H{
		"anchors":                 anchors,
		"clip_anchor_boost_score": computeClipAnchorBoostScore(anchors),
	})
}
