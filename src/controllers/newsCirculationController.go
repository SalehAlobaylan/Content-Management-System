package controllers

import (
	"content-management-system/src/models"
	"content-management-system/src/supply"
	"content-management-system/src/utils"
	"encoding/json"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

const defaultCirculationTenant = "default"

type circulationWindow struct {
	Name           string
	PrimaryStart   time.Time
	QueryStart     time.Time
	Now            time.Time
	Location       *time.Location
	CarryoverHours int
}

type circulationContext struct {
	Policy models.NewsCirculationPolicy
	Window circulationWindow
}

func normalizeNewsWindow(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case models.NewsWindowWeek:
		return models.NewsWindowWeek
	case models.NewsWindowMonth:
		return models.NewsWindowMonth
	default:
		return models.NewsWindowToday
	}
}

func loadCirculationPolicy(db *gorm.DB, tenantID string) models.NewsCirculationPolicy {
	var policy models.NewsCirculationPolicy
	if err := db.Where("tenant_id = ?", tenantID).First(&policy).Error; err != nil {
		return models.DefaultNewsCirculationPolicy(tenantID)
	}
	return sanitizeCirculationPolicy(policy)
}

func sanitizeCirculationPolicy(policy models.NewsCirculationPolicy) models.NewsCirculationPolicy {
	if strings.TrimSpace(policy.TenantID) == "" {
		policy.TenantID = defaultCirculationTenant
	}
	if strings.TrimSpace(policy.Preset) == "" {
		policy.Preset = models.NewsCirculationPresetLatestPlus
	}
	if strings.TrimSpace(policy.Timezone) == "" {
		policy.Timezone = "Asia/Riyadh"
	}
	if policy.MinTodayStories < 1 {
		policy.MinTodayStories = 8
	}
	if policy.CarryoverHours < 1 {
		policy.CarryoverHours = 72
	}
	policy.CarryoverMinScore = clampFloat(policy.CarryoverMinScore, 0, 1)
	if policy.BreakingMaxAgeMinutes < 1 {
		policy.BreakingMaxAgeMinutes = 180
	}
	if policy.BreakingMinMembers < 1 {
		policy.BreakingMinMembers = 3
	}
	policy.RecencyWeight = clampFloat(policy.RecencyWeight, 0, 1)
	policy.ImportanceWeight = clampFloat(policy.ImportanceWeight, 0, 1)
	policy.MomentumWeight = clampFloat(policy.MomentumWeight, 0, 1)
	policy.CoverageWeight = clampFloat(policy.CoverageWeight, 0, 1)
	policy.SourceQualityWeight = clampFloat(policy.SourceQualityWeight, 0, 1)
	policy.DiversityWeight = clampFloat(policy.DiversityWeight, 0, 1)
	policy.TrendingWeight = clampFloat(policy.TrendingWeight, 0, 1)
	if policy.SourceClaimIntervalMins < 1 {
		policy.SourceClaimIntervalMins = 15
	}
	if policy.SourceClaimBatchSize < 1 {
		policy.SourceClaimBatchSize = 20
	}
	if policy.SourceClaimBatchSize > 200 {
		policy.SourceClaimBatchSize = 200
	}
	if policy.SourceMinIntervalMinutes < 10 {
		policy.SourceMinIntervalMinutes = 10
	}
	if policy.SourceMinIntervalMinutes > 360 {
		policy.SourceMinIntervalMinutes = 360
	}
	if policy.SourceMaxIntervalMinutes < 10 {
		policy.SourceMaxIntervalMinutes = 360
	}
	if policy.SourceMaxIntervalMinutes > 360 {
		policy.SourceMaxIntervalMinutes = 360
	}
	if policy.SourceMaxIntervalMinutes < policy.SourceMinIntervalMinutes {
		policy.SourceMaxIntervalMinutes = policy.SourceMinIntervalMinutes
	}
	if policy.SourceMaxChangePercent < 1 {
		policy.SourceMaxChangePercent = 50
	}
	if policy.SourceMaxChangePercent > 50 {
		policy.SourceMaxChangePercent = 50
	}
	switch policy.SourceCadenceMode {
	case models.SourceCadenceModeSuggest, models.SourceCadenceModeAutoApply, models.SourceCadenceModeManual:
	default:
		policy.SourceCadenceMode = models.SourceCadenceModeSuggest
	}
	if policy.AutomationIntervalMinutes < 5 {
		policy.AutomationIntervalMinutes = 5
	}
	if policy.AutomationIntervalMinutes > 1440 {
		policy.AutomationIntervalMinutes = 1440
	}
	if policy.MaxAutoAppliesPerRun < 1 {
		policy.MaxAutoAppliesPerRun = 1
	}
	if policy.MaxAutoAppliesPerRun > 100 {
		policy.MaxAutoAppliesPerRun = 100
	}
	if policy.MinRunsForAuto < 2 {
		policy.MinRunsForAuto = 2
	}
	if policy.MinRunsForAuto > 100 {
		policy.MinRunsForAuto = 100
	}
	switch policy.AutopilotMode {
	case models.NewsAutopilotModeAssist, models.NewsAutopilotModeSafeAuto:
	default:
		policy.AutopilotMode = models.NewsAutopilotModeSafeAuto
	}
	if policy.AutopilotIntervalMinutes < 5 {
		policy.AutopilotIntervalMinutes = 5
	}
	if policy.AutopilotIntervalMinutes > 1440 {
		policy.AutopilotIntervalMinutes = 1440
	}
	if policy.AutopilotMaxQueueDepth < 1 {
		policy.AutopilotMaxQueueDepth = 100
	}
	if policy.AutopilotMaxQueueDepth > 10000 {
		policy.AutopilotMaxQueueDepth = 10000
	}
	if policy.AutopilotMaxActionsPerRun < 1 {
		policy.AutopilotMaxActionsPerRun = 8
	}
	if policy.AutopilotMaxActionsPerRun > 50 {
		policy.AutopilotMaxActionsPerRun = 50
	}
	return policy
}

func clampFloat(value, lower, upper float64) float64 {
	if value < lower {
		return lower
	}
	if value > upper {
		return upper
	}
	return value
}

func sanitizeOverrideBoost(value float64) float64 {
	if value <= 0 {
		return 1
	}
	return clampFloat(value, 0.1, 3)
}

func applyLatestPlusPolicy(config models.RankingConfig, policy models.NewsCirculationPolicy) models.RankingConfig {
	config.FreshnessWeight = policy.RecencyWeight
	config.EngagementWeight = policy.ImportanceWeight
	config.VelocityWeight = policy.MomentumWeight
	config.SimilarityWeight = 0
	config.QualityWeight = policy.SourceQualityWeight
	config.DiversityWeight = policy.DiversityWeight
	config.TrendingWeight = policy.TrendingWeight
	config.StoryCoverageWeight = policy.CoverageWeight
	config.FreshnessDecayHours = 24
	if config.VelocityWindowHours <= 0 {
		config.VelocityWindowHours = 6
	}
	return config
}

func circulationWindowFor(policy models.NewsCirculationPolicy, window string, now time.Time) circulationWindow {
	loc, err := time.LoadLocation(policy.Timezone)
	if err != nil {
		loc, _ = time.LoadLocation("Asia/Riyadh")
	}
	if loc == nil {
		loc = time.FixedZone("Asia/Riyadh", 3*60*60)
	}
	localNow := now.In(loc)
	startOfDay := time.Date(localNow.Year(), localNow.Month(), localNow.Day(), 0, 0, 0, 0, loc)

	primary := startOfDay
	switch window {
	case models.NewsWindowWeek:
		daysSinceSunday := int(localNow.Weekday())
		primary = startOfDay.AddDate(0, 0, -daysSinceSunday)
	case models.NewsWindowMonth:
		primary = time.Date(localNow.Year(), localNow.Month(), 1, 0, 0, 0, 0, loc)
	}

	queryStart := primary
	if window == models.NewsWindowToday {
		queryStart = primary.Add(-time.Duration(policy.CarryoverHours) * time.Hour)
	}

	return circulationWindow{
		Name:           window,
		PrimaryStart:   primary.UTC(),
		QueryStart:     queryStart.UTC(),
		Now:            now.UTC(),
		Location:       loc,
		CarryoverHours: policy.CarryoverHours,
	}
}

func circulationContextFor(db *gorm.DB, tenantID, rawWindow string, now time.Time) circulationContext {
	policy := loadCirculationPolicy(db, tenantID)
	window := normalizeNewsWindow(rawWindow)
	return circulationContextFromPolicy(policy, window, now)
}

func circulationContextFromPolicy(policy models.NewsCirculationPolicy, rawWindow string, now time.Time) circulationContext {
	window := normalizeNewsWindow(rawWindow)
	return circulationContext{
		Policy: policy,
		Window: circulationWindowFor(policy, window, now),
	}
}

func storyLifecycle(policy models.NewsCirculationPolicy, window circulationWindow, lastMemberAt time.Time, memberCount int, isCarryover bool) string {
	if lastMemberAt.IsZero() {
		return models.NewsLifecycleHistorical
	}
	age := window.Now.Sub(lastMemberAt)
	if age < 0 {
		age = 0
	}
	if isCarryover {
		return models.NewsLifecycleCooling
	}
	if age <= time.Duration(policy.BreakingMaxAgeMinutes)*time.Minute && memberCount >= policy.BreakingMinMembers {
		return models.NewsLifecycleBreaking
	}
	if !lastMemberAt.Before(window.PrimaryStart) {
		return models.NewsLifecycleActive
	}
	if age <= time.Duration(policy.CarryoverHours)*time.Hour {
		return models.NewsLifecycleCooling
	}
	return models.NewsLifecycleHistorical
}

func activeStoryOverrides(db *gorm.DB, tenantID string, storyIDs []uuid.UUID, now time.Time) map[uuid.UUID]models.NewsStoryOverride {
	out := make(map[uuid.UUID]models.NewsStoryOverride)
	if len(storyIDs) == 0 {
		return out
	}
	var rows []models.NewsStoryOverride
	db.Where("tenant_id = ? AND story_id IN ?", tenantID, storyIDs).
		Where("expires_at IS NULL OR expires_at > ?", now).
		Find(&rows)
	for _, row := range rows {
		out[row.StoryID] = row
	}
	return out
}

func markAllNewsSnapshotsDirty(db *gorm.DB, tenantID string) {
	db.Model(&models.NewsSnapshot{}).
		Where("tenant_id = ?", tenantID).
		UpdateColumn("dirty", true)
}

func writeCirculationAudit(db *gorm.DB, principal utils.AdminPrincipal, action, resource string, payload map[string]interface{}) {
	entry := models.AuditLog{
		TenantID:       principal.TenantID,
		UserID:         principal.UserID,
		UserEmail:      principal.Email,
		Action:         action,
		TargetService:  "news_circulation",
		TargetResource: resource,
		Status:         "success",
	}
	if payload != nil {
		if raw, err := json.Marshal(payload); err == nil {
			entry.Payload = datatypes.JSON(raw)
		}
	}
	_ = db.Create(&entry).Error
}

// ─── Admin API ─────────────────────────────────────────────────────────────

func GetCirculationPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	c.JSON(http.StatusOK, loadCirculationPolicy(db, principal.TenantID))
}

func UpdateCirculationPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	var req models.NewsCirculationPolicy
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request: " + err.Error(), Code: "INVALID_REQUEST"})
		return
	}
	req.TenantID = principal.TenantID
	req = sanitizeCirculationPolicy(req)
	if req.ID == 0 {
		var existing models.NewsCirculationPolicy
		if err := db.Where("tenant_id = ?", principal.TenantID).First(&existing).Error; err == nil {
			req.ID = existing.ID
			req.CreatedAt = existing.CreatedAt
		}
	}
	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "tenant_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"preset", "timezone", "min_today_stories", "carryover_hours", "carryover_min_score",
			"breaking_max_age_minutes", "breaking_min_members", "recency_weight", "importance_weight",
			"momentum_weight", "coverage_weight", "source_quality_weight", "diversity_weight",
			"trending_weight", "source_cadence_mode", "source_claim_interval_minutes",
			"source_claim_batch_size", "source_min_interval_minutes", "source_max_interval_minutes",
			"source_max_change_percent", "automation_enabled", "automation_interval_minutes",
			"auto_apply_speedups", "max_auto_applies_per_run", "min_runs_for_auto", "updated_at",
			"autopilot_enabled", "autopilot_mode", "autopilot_interval_minutes",
			"autopilot_boost_until", "autopilot_paused_until", "autopilot_max_queue_depth",
			"autopilot_max_actions_per_run",
		}),
	}).Create(&req).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to save policy", Code: "SAVE_FAILED"})
		return
	}
	markAllNewsSnapshotsDirty(db, principal.TenantID)
	writeCirculationAudit(db, principal, "circulation.policy.update", principal.TenantID, map[string]interface{}{
		"preset":              req.Preset,
		"timezone":            req.Timezone,
		"source_cadence_mode": req.SourceCadenceMode,
	})
	triggerCirculationResync(c.GetHeader("Authorization"))
	c.JSON(http.StatusOK, req)
}

func ApplyCirculationPreset(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	preset := strings.TrimSpace(c.Param("preset"))
	if preset == "" {
		preset = models.NewsCirculationPresetLatestPlus
	}
	if preset != models.NewsCirculationPresetLatestPlus {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Unknown circulation preset", Code: "UNKNOWN_PRESET"})
		return
	}
	policy := models.DefaultNewsCirculationPolicy(principal.TenantID)
	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "tenant_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"preset", "timezone", "min_today_stories", "carryover_hours", "carryover_min_score",
			"breaking_max_age_minutes", "breaking_min_members", "recency_weight", "importance_weight",
			"momentum_weight", "coverage_weight", "source_quality_weight", "diversity_weight",
			"trending_weight", "source_cadence_mode", "source_claim_interval_minutes",
			"source_claim_batch_size", "source_min_interval_minutes", "source_max_interval_minutes",
			"source_max_change_percent", "automation_enabled", "automation_interval_minutes",
			"auto_apply_speedups", "max_auto_applies_per_run", "min_runs_for_auto", "updated_at",
		}),
	}).Create(&policy).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to apply preset", Code: "SAVE_FAILED"})
		return
	}
	markAllNewsSnapshotsDirty(db, principal.TenantID)
	writeCirculationAudit(db, principal, "circulation.policy.preset", preset, map[string]interface{}{
		"preset": preset,
	})
	triggerCirculationResync(c.GetHeader("Authorization"))
	c.JSON(http.StatusOK, policy)
}

func PreviewCirculation(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)

	type previewRequest struct {
		Window string                        `json:"window"`
		Limit  int                           `json:"limit"`
		Policy *models.NewsCirculationPolicy `json:"policy"`
	}
	var req previewRequest
	if c.Request.Method == http.MethodPost {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request: " + err.Error(), Code: "INVALID_REQUEST"})
			return
		}
	}

	limit := req.Limit
	if limit == 0 {
		limit, _ = strconv.Atoi(c.DefaultQuery("limit", "20"))
	}
	if limit < 1 || limit > 60 {
		limit = 20
	}
	window := req.Window
	if window == "" {
		window = c.Query("window")
	}
	config := loadTenantConfig(db, principal.TenantID)
	ctx := circulationContextFor(db, principal.TenantID, window, time.Now())
	if req.Policy != nil {
		req.Policy.TenantID = principal.TenantID
		policy := sanitizeCirculationPolicy(*req.Policy)
		ctx = circulationContextFromPolicy(policy, window, time.Now())
	}
	slides, _, err := assembleStoryNewsFeed(db, principal.TenantID, config, ctx, time.Time{}, uuid.Nil, limit, nil, "", false)
	if err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to assemble circulation preview", Code: "ASSEMBLY_FAILED"})
		return
	}
	c.JSON(http.StatusOK, StoryNewsResponse{Cursor: nil, Slides: slides})
}

func GetCirculationMetrics(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	policy := loadCirculationPolicy(db, principal.TenantID)
	now := time.Now()
	config := loadTenantConfig(db, principal.TenantID)

	type windowMetric struct {
		Window      string `json:"window"`
		Stories     int64  `json:"stories"`
		Breaking    int64  `json:"breaking"`
		Active      int64  `json:"active"`
		Cooling     int64  `json:"cooling"`
		Historical  int64  `json:"historical"`
		Carryover   int64  `json:"carryover"`
		PrimaryFrom string `json:"primary_from"`
	}

	metrics := make([]windowMetric, 0, 3)
	for _, w := range []string{models.NewsWindowToday, models.NewsWindowWeek, models.NewsWindowMonth} {
		ctx := circulationContextFromPolicy(policy, w, now)
		slides, _, err := assembleStoryNewsFeed(db, principal.TenantID, config, ctx, time.Time{}, uuid.Nil, 60, nil, "", false)
		if err != nil {
			c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to assemble circulation metrics", Code: "ASSEMBLY_FAILED"})
			return
		}
		m := windowMetric{Window: w, PrimaryFrom: ctx.Window.PrimaryStart.Format(time.RFC3339)}
		for _, slide := range slides {
			story := slide.Featured.StorySummary
			m.Stories++
			if story.IsCarryover {
				m.Carryover++
			}
			switch story.Lifecycle {
			case models.NewsLifecycleBreaking:
				m.Breaking++
			case models.NewsLifecycleActive:
				m.Active++
			case models.NewsLifecycleCooling:
				m.Cooling++
			default:
				m.Historical++
			}
		}
		metrics = append(metrics, m)
	}

	var activeSources int64
	db.Model(&models.ContentSource{}).
		Where("tenant_id = ? AND category = ? AND is_active = ?", principal.TenantID, models.SourceCategoryNews, true).
		Count(&activeSources)
	var pendingRecommendations int64
	db.Model(&models.SourceCirculationRecommendation{}).
		Where("tenant_id = ? AND applied = false", principal.TenantID).
		Count(&pendingRecommendations)

	c.JSON(http.StatusOK, gin.H{
		"windows":                 metrics,
		"active_sources":          activeSources,
		"pending_recommendations": pendingRecommendations,
		"policy":                  policy,
	})
}

func ListStoryOverrides(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var rows []models.NewsStoryOverride
	db.Where("tenant_id = ?", principal.TenantID).Order("updated_at DESC").Find(&rows)
	c.JSON(http.StatusOK, gin.H{"data": rows})
}

type storyOverrideRequest struct {
	PinToTop        *bool    `json:"pin_to_top"`
	Suppress        *bool    `json:"suppress"`
	ExcludeFromFeed *bool    `json:"exclude_from_feed"`
	ImportanceBoost *float64 `json:"importance_boost"`
	Notes           string   `json:"notes"`
	ExpiresAt       *string  `json:"expires_at"`
}

func UpsertStoryOverride(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	storyID, err := uuid.Parse(c.Param("story_id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid story ID", Code: "INVALID_ID"})
		return
	}
	var topic models.Story
	if err := db.Where("tenant_id = ? AND public_id = ?", principal.TenantID, storyID).First(&topic).Error; err != nil {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Story not found", Code: "NOT_FOUND"})
		return
	}

	var req storyOverrideRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid request", Code: "INVALID_REQUEST"})
		return
	}

	var row models.NewsStoryOverride
	isNew := db.Where("tenant_id = ? AND story_id = ?", principal.TenantID, storyID).First(&row).Error != nil
	if isNew {
		row = models.NewsStoryOverride{TenantID: principal.TenantID, StoryID: storyID, ImportanceBoost: 1.0}
	}
	if req.PinToTop != nil {
		row.PinToTop = *req.PinToTop
	}
	if req.Suppress != nil {
		row.Suppress = *req.Suppress
	}
	if req.ExcludeFromFeed != nil {
		row.ExcludeFromFeed = *req.ExcludeFromFeed
	}
	if req.ImportanceBoost != nil {
		row.ImportanceBoost = *req.ImportanceBoost
	}
	row.ImportanceBoost = sanitizeOverrideBoost(row.ImportanceBoost)
	row.Notes = req.Notes
	row.SetBy = principal.Email
	if req.ExpiresAt != nil && strings.TrimSpace(*req.ExpiresAt) != "" {
		if t, err := time.Parse(time.RFC3339, *req.ExpiresAt); err == nil {
			row.ExpiresAt = &t
		}
	} else if req.ExpiresAt != nil {
		row.ExpiresAt = nil
	}

	if err := db.Save(&row).Error; err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to save override", Code: "SAVE_FAILED"})
		return
	}
	markAllNewsSnapshotsDirty(db, principal.TenantID)
	writeCirculationAudit(db, principal, "circulation.override.upsert", storyID.String(), map[string]interface{}{
		"pin_to_top":         row.PinToTop,
		"suppress":           row.Suppress,
		"exclude_from_feed":  row.ExcludeFromFeed,
		"importance_boost":   row.ImportanceBoost,
		"expires_at_present": row.ExpiresAt != nil,
	})
	c.JSON(http.StatusOK, row)
}

func DeleteStoryOverride(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	storyID, err := uuid.Parse(c.Param("story_id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid story ID", Code: "INVALID_ID"})
		return
	}
	result := db.Where("tenant_id = ? AND story_id = ?", principal.TenantID, storyID).Delete(&models.NewsStoryOverride{})
	if result.RowsAffected == 0 {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Override not found", Code: "NOT_FOUND"})
		return
	}
	markAllNewsSnapshotsDirty(db, principal.TenantID)
	writeCirculationAudit(db, principal, "circulation.override.delete", storyID.String(), nil)
	c.JSON(http.StatusOK, gin.H{"message": "Override deleted"})
}

func ListSourceRecommendations(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var rows []models.SourceCirculationRecommendation
	db.Where("tenant_id = ?", principal.TenantID).
		Order("applied ASC, updated_at DESC").
		Limit(100).
		Find(&rows)
	c.JSON(http.StatusOK, gin.H{"data": rows})
}

func GenerateSourceRecommendations(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	policy := loadCirculationPolicy(db, principal.TenantID)
	rows, applied := generateSourceRecommendations(db, policy)
	writeCirculationAudit(db, principal, "circulation.recommendations.generate", principal.TenantID, map[string]interface{}{
		"count":        len(rows),
		"auto_applied": applied,
	})
	c.JSON(http.StatusOK, gin.H{"data": rows, "auto_applied": applied})
}

func ApplySourceRecommendation(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	recID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, authErrorResponse{Message: "Invalid recommendation ID", Code: "INVALID_ID"})
		return
	}
	var rec models.SourceCirculationRecommendation
	if err := db.Where("tenant_id = ? AND public_id = ?", principal.TenantID, recID).First(&rec).Error; err != nil {
		c.JSON(http.StatusNotFound, authErrorResponse{Message: "Recommendation not found", Code: "NOT_FOUND"})
		return
	}
	if err := applySourceRecommendation(db, &rec); err != nil {
		c.JSON(http.StatusInternalServerError, authErrorResponse{Message: "Failed to apply recommendation", Code: "APPLY_FAILED"})
		return
	}
	triggerCirculationResync(c.GetHeader("Authorization"))
	writeCirculationAudit(db, principal, "circulation.recommendation.apply", rec.PublicID.String(), map[string]interface{}{
		"source_id":                    rec.SourceID.String(),
		"current_interval_minutes":     rec.CurrentIntervalMinutes,
		"recommended_interval_minutes": rec.RecommendedIntervalMinutes,
	})
	c.JSON(http.StatusOK, rec)
}

func RunCirculationSweepNow(c *gin.Context) {
	if _, ok := requireAdminPrincipal(c); !ok {
		return
	}
	aggregationBaseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("AGGREGATION_BASE_URL")), "/")
	if aggregationBaseURL == "" {
		c.JSON(http.StatusServiceUnavailable, authErrorResponse{Message: "Aggregation service URL is not configured", Code: "AGGREGATION_NOT_CONFIGURED"})
		return
	}
	body, status, err := proxyAggregationRequest(aggregationBaseURL, "/admin/circulation/sweep-now", c.GetHeader("Authorization"), map[string]interface{}{})
	if err != nil {
		c.JSON(http.StatusBadGateway, authErrorResponse{Message: "Aggregation request failed: " + err.Error(), Code: "AGGREGATION_FAILED"})
		return
	}
	c.Data(status, "application/json", body)
}

// ─── Internal API used by Aggregation ──────────────────────────────────────

func circulationPolicyLane(raw string) (string, bool) {
	lane := strings.ToLower(strings.TrimSpace(raw))
	if lane == "" {
		return models.SourceCategoryNews, true
	}
	if lane != models.SourceCategoryNews && lane != models.SourceCategoryMedia {
		return "", false
	}
	return lane, true
}

func InternalGetCirculationPolicy(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = defaultCirculationTenant
	}
	lane, validLane := circulationPolicyLane(c.Query("lane"))
	if !validLane {
		c.JSON(http.StatusBadRequest, gin.H{"message": "Source admission lane is invalid"})
		return
	}
	mode, err := supply.ResolveAdmissionMode(db, tenantID, lane)
	if err != nil {
		c.JSON(http.StatusServiceUnavailable, gin.H{"message": "Source admission mode is unavailable"})
		return
	}
	type response struct {
		models.NewsCirculationPolicy
		Lane                   string               `json:"lane"`
		SourceRunAdmissionMode supply.AdmissionMode `json:"source_run_admission_mode"`
	}
	c.JSON(http.StatusOK, response{
		NewsCirculationPolicy:  loadCirculationPolicy(db, tenantID),
		Lane:                   lane,
		SourceRunAdmissionMode: mode,
	})
}

// boundedIntakeAllocation divides a cycle budget fairly and deterministically.
// Callers constrain sourceCount to total before using it, so every selected
// source receives a positive, policy-capped provider limit.
func boundedIntakeAllocation(total, maxPerSource, sourceCount int) []int {
	if total < 1 || maxPerSource < 1 || sourceCount < 1 {
		return nil
	}
	allocations := make([]int, sourceCount)
	remaining := total
	for index := range allocations {
		remainingSources := sourceCount - index
		allocation := remaining / remainingSources
		if remaining%remainingSources != 0 {
			allocation++
		}
		if allocation > maxPerSource {
			allocation = maxPerSource
		}
		if allocation < 1 {
			return nil
		}
		allocations[index] = allocation
		remaining -= allocation
	}
	return allocations
}

const podsMinFeedDurationMinutes = 4.5

func numericProviderSetting(settings map[string]interface{}, keys ...string) float64 {
	maximum := float64(0)
	for _, key := range keys {
		candidate := float64(0)
		switch value := settings[key].(type) {
		case float64:
			candidate = value
		case float32:
			candidate = float64(value)
		case int:
			candidate = float64(value)
		case int64:
			candidate = float64(value)
		}
		if candidate > maximum {
			maximum = candidate
		}
	}
	return maximum
}

// applyMediaProviderBounds canonicalizes aliases before handing settings to
// Aggregation. This prevents a source-level camel-case value from bypassing
// the CMS intake cap and keeps media below the Pods visibility floor out of
// the expensive download/transcription pipeline.
func applyMediaProviderBounds(settings map[string]interface{}, maxResults int) {
	configuredMinimum := numericProviderSetting(settings, "minDurationMinutes", "min_duration_minutes")
	if configuredMinimum < podsMinFeedDurationMinutes {
		configuredMinimum = podsMinFeedDurationMinutes
	}
	delete(settings, "maxResults")
	delete(settings, "minDurationMinutes")
	settings["max_results"] = maxResults
	settings["min_duration_minutes"] = configuredMinimum
	// Compatibility execution must remain bounded even when every provider page
	// contains Shorts or other filtered candidates. Durable execution receives
	// the same limits from its CMS-owned reservation.
	settings["max_provider_calls"] = 8
	settings["max_bytes"] = 64 * 1024 * 1024
}

func InternalClaimCirculationSources(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = defaultCirculationTenant
	}
	// News and Pods share the durable source-run contract, but CMS keeps their
	// cadence and intake limits separate. Aggregation may only select a lane;
	// it never supplies a category, source ID list, or provider arguments.
	requestedLane := strings.ToLower(strings.TrimSpace(c.Query("lane")))
	lane := requestedLane
	recoveryLane := strings.ToLower(strings.TrimSpace(c.Query("recovery_lane")))
	if lane == "" {
		lane = recoveryLane
	}
	if lane == "" {
		lane = "news"
	}
	if lane != "news" && lane != "media" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "circulation lane is invalid"})
		return
	}

	force := strings.EqualFold(c.Query("force"), "true")
	preserveCheckpoints := strings.EqualFold(c.Query("preserve_checkpoints"), "true")

	newsPolicy := loadCirculationPolicy(db, tenantID)
	category := models.SourceCategoryNews
	minIntervalMinutes := newsPolicy.SourceMinIntervalMinutes
	defaultLimit := newsPolicy.SourceClaimBatchSize
	policyResponse := interface{}(newsPolicy)
	mediaMaxPerSource := 0
	mediaMaxPerCycle := 0
	// Recovery retains its established, checkpoint-preserving contract. Only
	// the explicit, normal media lane uses media intake policy for automatic
	// source polling.
	isMediaCirculation := requestedLane == "media" && !preserveCheckpoints
	if lane == "media" {
		category = models.SourceCategoryMedia
	}
	if isMediaCirculation {
		mediaPolicy := loadEffectiveMediaCirculationPolicy(db, tenantID)
		if !mediaPolicy.Enabled {
			c.JSON(http.StatusOK, gin.H{"data": []interface{}{}, "policy": mediaPolicy})
			return
		}
		if mediaPolicy.MaxIntakePerCycle < 1 || mediaPolicy.MaxIntakePerSourcePerCycle < 1 {
			c.JSON(http.StatusOK, gin.H{"data": []interface{}{}, "policy": mediaPolicy})
			return
		}
		minIntervalMinutes = mediaPolicy.SourceMinIntervalMinutes
		defaultLimit = mediaPolicy.MaxIntakePerCycle
		mediaMaxPerSource = mediaPolicy.MaxIntakePerSourcePerCycle
		mediaMaxPerCycle = mediaPolicy.MaxIntakePerCycle
		policyResponse = mediaPolicy
	}
	limit, _ := strconv.Atoi(c.DefaultQuery("limit", "0"))
	if limit < 1 {
		limit = defaultLimit
	}
	if limit < 1 || limit > 200 {
		limit = 20
	}
	if isMediaCirculation && limit > mediaMaxPerCycle {
		// The automatic media lane may not expand its bounded per-cycle intake
		// by passing a wider claim limit to this internal endpoint.
		limit = mediaMaxPerCycle
	}
	recoveryRunID := strings.TrimSpace(c.Query("recovery_run_id"))
	recoveryManifestHash := strings.TrimSpace(c.Query("recovery_manifest_hash"))
	recoverySourceIDs := make([]uuid.UUID, 0)
	for _, raw := range strings.Split(c.Query("recovery_source_ids"), ",") {
		if id, err := uuid.Parse(strings.TrimSpace(raw)); err == nil {
			recoverySourceIDs = append(recoverySourceIDs, id)
		}
	}
	recoveryLookbackHours, _ := strconv.Atoi(c.DefaultQuery("recovery_lookback_hours", "72"))
	recoveryMaxItems, _ := strconv.Atoi(c.DefaultQuery("recovery_max_items", "500"))
	if preserveCheckpoints && (recoveryLane != "news" && recoveryLane != "media" || recoveryRunID == "" || recoveryManifestHash == "" || len(recoverySourceIDs) == 0 || recoveryLookbackHours < 1 || recoveryLookbackHours > 72 || recoveryMaxItems < 1 || recoveryMaxItems > 500) {
		c.JSON(http.StatusBadRequest, gin.H{"message": "bounded recovery source claim is invalid"})
		return
	}
	now := time.Now().UTC()

	type sourceClaim struct {
		ID                   string                 `json:"id"`
		Name                 string                 `json:"name"`
		Type                 string                 `json:"type"`
		URL                  string                 `json:"url"`
		FetchIntervalMinutes int                    `json:"fetch_interval_minutes"`
		Settings             map[string]interface{} `json:"settings"`
		SourceRunRequestID   string                 `json:"source_run_request_id"`
	}
	claims := make([]sourceClaim, 0, limit)

	// Atomic claim. The due-filter runs in SQL and the rows are taken with
	// FOR UPDATE SKIP LOCKED inside a transaction, so two concurrent claims (a
	// manual sweep racing the scheduled tick, or >1 worker) can never pull the
	// same source twice — each locks only the rows it takes and the other skips
	// them. A manual `force` run can pull sources early, but still respects the
	// min-interval floor, so repeated clicks cannot hammer a provider or run up
	// fetch bills.
	err := db.WithContext(c.Request.Context()).Transaction(func(tx *gorm.DB) error {
		if err := supply.RequireLegacyAdmission(tx, tenantID, lane); err != nil {
			return err
		}
		q := tx.Clauses(clause.Locking{Strength: "UPDATE", Options: "SKIP LOCKED"}).
			Where("tenant_id = ? AND category = ? AND is_active = ?", tenantID, category, true).
			Where("feed_url IS NOT NULL AND feed_url <> ''").
			Where(`NOT EXISTS (
				SELECT 1 FROM source_run_requests active_request
				WHERE active_request.tenant_id = content_sources.tenant_id
				  AND active_request.content_source_id = content_sources.public_id
				  AND active_request.state IN ?
			)`, models.SourceRunActiveStates)
		if preserveCheckpoints {
			q = q.Where("public_id IN ?", recoverySourceIDs)
		}
		if !preserveCheckpoints {
			if force {
				q = q.Where("last_fetched_at IS NULL OR last_fetched_at < ?",
					now.Add(-time.Duration(minIntervalMinutes)*time.Minute))
			} else {
				q = q.Where("last_fetched_at IS NULL OR last_fetched_at < (?::timestamp - (GREATEST(fetch_interval_minutes, ?)::integer * interval '1 minute'))",
					now, minIntervalMinutes)
			}
		}

		var sources []models.ContentSource
		if err := q.Order("last_fetched_at ASC NULLS FIRST").Limit(limit).Find(&sources).Error; err != nil {
			return err
		}

		requestedBy := "schedule"
		if force {
			requestedBy = "manual"
		}
		if preserveCheckpoints {
			requestedBy = "system"
		}
		requests, err := createLegacySourceRunRequests(tx, sources, requestedBy)
		if err != nil {
			return err
		}

		ids := make([]uuid.UUID, 0, len(sources))
		mediaAllocations := boundedIntakeAllocation(mediaMaxPerCycle, mediaMaxPerSource, len(sources))
		for sourceIndex, source := range sources {
			interval := source.FetchIntervalMinutes
			if interval < minIntervalMinutes {
				interval = minIntervalMinutes
			}
			settings := map[string]interface{}{}
			_ = json.Unmarshal(source.APIConfig, &settings)
			if source.NormalizationMode != nil && *source.NormalizationMode != "" {
				settings["normalization_mode"] = *source.NormalizationMode
			}
			if source.IsVerifiedOfficial {
				settings["is_verified_official"] = true
			}
			if isMediaCirculation && mediaMaxPerSource > 0 {
				// The policy owns the bounded media intake. A source configuration
				// cannot widen it through its provider settings, and the cycle
				// total is divided deterministically among all claimed sources.
				applyMediaProviderBounds(settings, mediaAllocations[sourceIndex])
			}
			claims = append(claims, sourceClaim{
				ID:                   source.PublicID.String(),
				Name:                 source.Name,
				Type:                 string(source.Type),
				URL:                  *source.FeedURL,
				FetchIntervalMinutes: interval,
				Settings:             settings,
				SourceRunRequestID:   requests[sourceIndex].PublicID.String(),
			})
			ids = append(ids, source.PublicID)
		}
		if len(ids) > 0 && !preserveCheckpoints {
			if err := tx.Model(&models.ContentSource{}).
				Where("tenant_id = ? AND public_id IN ?", tenantID, ids).
				UpdateColumn("last_fetched_at", now).Error; err != nil {
				return err
			}
		}
		if preserveCheckpoints {
			if len(claims) > recoveryMaxItems {
				claims = claims[:recoveryMaxItems]
			}
			remaining := recoveryMaxItems
			for index := range claims {
				settings := claims[index].Settings
				remainingSources := len(claims) - index
				perSource := remaining / remainingSources
				if remaining%remainingSources != 0 {
					perSource++
				}
				if perSource < 1 {
					perSource = 1
				}
				if perSource > remaining {
					perSource = remaining
				}
				settings["recovery"] = map[string]interface{}{"run_id": recoveryRunID, "manifest_hash": recoveryManifestHash, "lookback_hours": recoveryLookbackHours, "preserve_checkpoints": true}
				settings["max_results"] = perSource
				claims[index].Settings = settings
				remaining -= perSource
			}
		}
		return nil
	})
	if err != nil {
		if strings.Contains(err.Error(), "legacy source-run admission") || strings.Contains(err.Error(), "source-run admission protocol") {
			c.JSON(http.StatusConflict, gin.H{"message": "Legacy source admission is not active for this lane"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to claim sources"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"data": claims, "policy": policyResponse})
}

type sourceRunReportRequest struct {
	TenantID           string                 `json:"tenant_id"`
	SourceID           string                 `json:"source_id"`
	SourceRunRequestID string                 `json:"source_run_request_id"`
	JobID              string                 `json:"job_id"`
	TriggeredBy        string                 `json:"triggered_by"`
	Fetched            int                    `json:"fetched"`
	Accepted           int                    `json:"accepted"`
	Duplicates         int                    `json:"duplicates"`
	Filtered           int                    `json:"filtered"`
	Failed             int                    `json:"failed"`
	StartedAt          *string                `json:"started_at"`
	FinishedAt         *string                `json:"finished_at"`
	DurationMs         int                    `json:"duration_ms"`
	LegalCandidates    int                    `json:"legal_duration_candidates"`
	MaterializedItems  int                    `json:"materialized_items"`
	VerifiedMedia      int                    `json:"verified_media"`
	ReadyVisibleUnits  int                    `json:"ready_visible_units"`
	PublicReturns      int                    `json:"public_returns"`
	FirstPageReturns   int                    `json:"first_page_returns"`
	Terminal           bool                   `json:"terminal"`
	HasMore            bool                   `json:"has_more"`
	Outcome            string                 `json:"outcome"`
	ProviderCalls      int                    `json:"provider_calls"`
	ObservedBytes      int64                  `json:"observed_bytes"`
	Metadata           map[string]interface{} `json:"metadata"`
}

func sourceRunPreservesCheckpoint(metadata map[string]interface{}) bool {
	recovery, ok := metadata["recovery"].(map[string]interface{})
	if !ok {
		return false
	}
	preserve, ok := recovery["preserve_checkpoints"].(bool)
	return ok && preserve
}

func InternalReportSourceRun(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	var req sourceRunReportRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "Invalid request"})
		return
	}
	sourceID, err := uuid.Parse(req.SourceID)
	if err != nil || strings.TrimSpace(req.JobID) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"message": "source_id and job_id are required"})
		return
	}
	// The producer may carry a tenant hint for correlation, but it cannot choose
	// lifecycle scope. Resolve the source first and use the CMS-owned tenant;
	// accepting an empty/default tenant here would let a stale worker write
	// telemetry and source-run state into the wrong tenant.
	var source models.ContentSource
	if err := db.Where("public_id = ?", sourceID).First(&source).Error; err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"message": "source_id is not a known CMS source"})
		return
	}
	tenantID := source.TenantID
	if hintedTenant := strings.TrimSpace(req.TenantID); hintedTenant != "" && hintedTenant != tenantID {
		c.JSON(http.StatusBadRequest, gin.H{"message": "tenant_id does not match CMS source ownership"})
		return
	}
	// The daily projection is additive and optional during compatibility mode.
	// A missing migration never blocks source circulation; once present, the
	// source-run report contributes bounded yield evidence for diagnostics.
	if db.Migrator().HasTable(&models.MediaSourceYieldDaily{}) {
		writeMediaSourceYieldDaily(db, tenantID, sourceID, req, time.Now().UTC())
	}
	var startedAt, finishedAt *time.Time
	if req.StartedAt != nil {
		if t, err := time.Parse(time.RFC3339, *req.StartedAt); err == nil {
			startedAt = &t
		}
	}
	if req.FinishedAt != nil {
		if t, err := time.Parse(time.RFC3339, *req.FinishedAt); err == nil {
			finishedAt = &t
		}
	}
	rawMeta, _ := json.Marshal(req.Metadata)
	run := models.SourceRunTelemetry{
		TenantID:    tenantID,
		SourceID:    sourceID,
		JobID:       req.JobID,
		TriggeredBy: req.TriggeredBy,
		Fetched:     req.Fetched,
		Accepted:    req.Accepted,
		Duplicates:  req.Duplicates,
		Filtered:    req.Filtered,
		Failed:      req.Failed,
		StartedAt:   startedAt,
		FinishedAt:  finishedAt,
		DurationMs:  req.DurationMs,
		Metadata:    datatypes.JSON(rawMeta),
	}
	if run.TriggeredBy == "" {
		run.TriggeredBy = "schedule"
	}
	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "job_id"}},
		DoUpdates: clause.Assignments(map[string]interface{}{
			"fetched":     gorm.Expr("GREATEST(source_run_telemetry.fetched, ?)", run.Fetched),
			"accepted":    gorm.Expr("GREATEST(source_run_telemetry.accepted, ?)", run.Accepted),
			"duplicates":  gorm.Expr("GREATEST(source_run_telemetry.duplicates, ?)", run.Duplicates),
			"filtered":    gorm.Expr("GREATEST(source_run_telemetry.filtered, ?)", run.Filtered),
			"failed":      gorm.Expr("GREATEST(source_run_telemetry.failed, ?)", run.Failed),
			"finished_at": run.FinishedAt,
			"duration_ms": gorm.Expr("GREATEST(source_run_telemetry.duration_ms, ?)", run.DurationMs),
			"metadata":    run.Metadata,
			"updated_at":  time.Now(),
		}),
	}).Create(&run).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to record run"})
		return
	}
	requestWasTerminal := false
	if requestID := strings.TrimSpace(req.SourceRunRequestID); requestID != "" {
		if err := db.Transaction(func(tx *gorm.DB) error {
			request, err := sourceRunRequestByPublicID(tx.Clauses(clause.Locking{Strength: "UPDATE"}), tenantID, requestID)
			if err != nil || request.ContentSourceID != sourceID {
				return gorm.ErrRecordNotFound
			}
			// A delayed retry may repeat evidence, but it can never reopen or
			// replace the outcome of a terminal request.
			if models.IsSourceRunTerminal(request.State) {
				requestWasTerminal = true
				return nil
			}
			stage, _ := req.Metadata["stage"].(string)
			stage = strings.TrimSpace(stage)
			state := models.SourceRunRunning
			if stage == "normalize" {
				if req.Accepted == 0 && req.Failed > 0 {
					state = models.SourceRunFailed
				} else {
					state = models.SourceRunCompleted
				}
			} else if stage == "fetch" && req.Terminal {
				if req.Failed > 0 && req.Accepted == 0 {
					state = models.SourceRunFailed
				} else if req.Accepted == 0 {
					state = models.SourceRunCompleted
				}
			}
			now := time.Now().UTC()
			updates := map[string]interface{}{"state": state}
			if request.StartedAt == nil {
				updates["started_at"] = now
			}
			if models.IsSourceRunTerminal(state) {
				updates["finished_at"] = now
			}
			if state == models.SourceRunCompleted {
				updates["evidence_state"] = "no_change"
			}
			if state == models.SourceRunFailed {
				updates["failure_class"] = "source_run_failed"
				updates["failure_summary"] = "Provider or normalization completed without a usable item"
			}
			if err := tx.Model(request).Where("state IN ?", models.SourceRunActiveStates).Updates(updates).Error; err != nil {
				return err
			}
			return appendContentProcessingEvent(tx, models.ContentProcessingEvent{
				TenantID: tenantID, ContentSourceID: &sourceID, SourceRunRequestID: &request.ID,
				Stage: lineageStageSourceRun + "." + stage, State: state, Producer: "aggregation", JobID: req.JobID,
				CorrelationID: request.CorrelationID, IdempotencyKey: request.IdempotencyKey, EventClass: "source_run_" + state,
				Payload: lineagePayload(map[string]interface{}{"fetched": req.Fetched, "accepted": req.Accepted, "duplicates": req.Duplicates, "filtered": req.Filtered, "failed": req.Failed, "terminal": req.Terminal, "has_more": req.HasMore, "outcome": req.Outcome, "provider_calls": req.ProviderCalls, "observed_bytes": req.ObservedBytes}), OccurredAt: now,
			})
		}); err != nil {
			if err == gorm.ErrRecordNotFound {
				c.JSON(http.StatusBadRequest, gin.H{"message": "source_run_request_id does not match source"})
				return
			}
			c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to update source-run request"})
			return
		}
	}
	// A late callback may still be useful telemetry, but it must not move the
	// source scheduling/checkpoint projection after a newer terminal outcome.
	if !requestWasTerminal {
		if err := updateCompatibilitySourceCheckpoint(db, source, req, time.Now().UTC()); err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to update source checkpoint"})
			return
		}
	}

	// Failure backoff. The claim optimistically stamped last_fetched_at=now, which
	// would otherwise hold a source out for its full interval. When a run produced
	// nothing usable and only failures (unreachable/broken source, exhausted by the
	// BullMQ retries upstream), pull its next-due forward to the min-interval floor
	// so it gets another chance on the next tick instead of silently going dark for
	// a whole cycle — but never below the floor, so a persistently broken source
	// still can't be hammered. The `last_fetched_at > retryDue` guard only ever
	// moves the source earlier, so repeated reports are idempotent.
	if !sourceRunPreservesCheckpoint(req.Metadata) && req.Fetched == 0 && req.Accepted == 0 && req.Failed > 0 {
		policy := loadCirculationPolicy(db, tenantID)
		var source models.ContentSource
		if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, sourceID).First(&source).Error; err == nil {
			interval := source.FetchIntervalMinutes
			if interval < policy.SourceMinIntervalMinutes {
				interval = policy.SourceMinIntervalMinutes
			}
			if interval > policy.SourceMinIntervalMinutes {
				retryDue := time.Now().UTC().Add(-time.Duration(interval-policy.SourceMinIntervalMinutes) * time.Minute)
				db.Model(&models.ContentSource{}).
					Where("tenant_id = ? AND public_id = ? AND last_fetched_at > ?", tenantID, sourceID, retryDue).
					UpdateColumn("last_fetched_at", retryDue)
			}
		}
	}
	c.JSON(http.StatusOK, gin.H{"ok": true})
}

// updateCompatibilitySourceCheckpoint projects the evidence that the legacy
// report path can prove. It is deliberately schema-gated so old deployments
// remain able to ingest while the additive source-reliability migration is
// pending. A provider-success checkpoint means the provider call completed
// without a provider error; it does not imply that a legal item was found.
func updateCompatibilitySourceCheckpoint(db *gorm.DB, source models.ContentSource, req sourceRunReportRequest, observedAt time.Time) error {
	if db == nil || !db.Migrator().HasColumn(&models.ContentSource{}, "last_provider_success_at") {
		return nil
	}
	updates := map[string]any{}
	if db.Migrator().HasColumn(&models.ContentSource{}, "last_attempted_at") {
		updates["last_attempted_at"] = observedAt
	}
	success := req.Failed == 0 && req.Outcome != "provider_failure" && req.Outcome != "downstream_unavailable"
	if success {
		updates["last_provider_success_at"] = observedAt
		updates["failure_streak"] = 0
		if db.Migrator().HasColumn(&models.ContentSource{}, "intake_circuit_until") {
			updates["intake_circuit_until"] = nil
		}
		if req.Accepted > 0 && db.Migrator().HasColumn(&models.ContentSource{}, "last_new_item_at") {
			updates["last_new_item_at"] = observedAt
		}
		if req.Outcome == "no_change" && db.Migrator().HasColumn(&models.ContentSource{}, "last_no_change_at") {
			updates["last_no_change_at"] = observedAt
		}
	} else if req.Terminal {
		streak := source.FailureStreak + 1
		updates["failure_streak"] = streak
		if db.Migrator().HasColumn(&models.ContentSource{}, "intake_circuit_until") && streak >= 3 {
			updates["intake_circuit_until"] = observedAt.Add(sourceFailureBackoff(streak))
		}
	}
	if req.Terminal && db.Migrator().HasColumn(&models.ContentSource{}, "next_due_at") {
		minimumInterval := loadCirculationPolicy(db, source.TenantID).SourceMinIntervalMinutes
		if source.Category == models.SourceCategoryMedia {
			minimumInterval = loadEffectiveMediaCirculationPolicy(db, source.TenantID).SourceMinIntervalMinutes
		}
		nextDue := observedAt.Add(sourceCompatibilityInterval(source, success, req.Terminal, minimumInterval))
		updates["next_due_at"] = nextDue
	}
	if len(updates) == 0 {
		return nil
	}
	return db.Model(&models.ContentSource{}).
		Where("tenant_id = ? AND public_id = ?", source.TenantID, source.PublicID).
		Updates(updates).Error
}

func sourceCompatibilityInterval(source models.ContentSource, success bool, terminal bool, minimumIntervalMinutes int) time.Duration {
	if !terminal {
		return 0
	}
	interval := source.FetchIntervalMinutes
	if minimumIntervalMinutes < 1 {
		minimumIntervalMinutes = 1
	}
	if interval < minimumIntervalMinutes {
		interval = minimumIntervalMinutes
	}
	if success {
		return time.Duration(interval) * time.Minute
	}
	backoff := sourceFailureBackoff(source.FailureStreak + 1)
	minimum := time.Duration(minimumIntervalMinutes) * time.Minute
	if backoff < minimum {
		return minimum
	}
	return backoff
}

func sourceFailureBackoff(streak int) time.Duration {
	backoff := 5 * time.Minute
	for index := 1; index < streak && backoff < 6*time.Hour; index++ {
		backoff *= 2
	}
	if backoff > 6*time.Hour {
		return 6 * time.Hour
	}
	return backoff
}

func writeMediaSourceYieldDaily(db *gorm.DB, tenantID string, sourceID uuid.UUID, req sourceRunReportRequest, now time.Time) {
	day := now.Format("2006-01-02")
	// GREATEST makes fetch/normalize retries idempotent. The source-run
	// telemetry row remains the detailed per-run audit record. Verified and
	// consumer-boundary counts are supplied only when the reporting stage has
	// actually observed them; they are never inferred from a claim.
	legal := req.LegalCandidates
	if legal < 0 {
		legal = 0
	}
	materialized := req.MaterializedItems
	if materialized < 0 {
		materialized = 0
	}
	verified := req.VerifiedMedia
	if verified < 0 {
		verified = 0
	}
	readyVisible := req.ReadyVisibleUnits
	if readyVisible < 0 {
		readyVisible = 0
	}
	publicReturns := req.PublicReturns
	if publicReturns < 0 {
		publicReturns = 0
	}
	firstPageReturns := req.FirstPageReturns
	if firstPageReturns < 0 {
		firstPageReturns = 0
	}
	fetched := req.Fetched
	if fetched < 0 {
		fetched = 0
	}
	accepted := req.Accepted
	if accepted < 0 {
		accepted = 0
	}
	filtered := req.Filtered
	if filtered < 0 {
		filtered = 0
	}
	db.Exec(`INSERT INTO media_source_yield_daily
		(tenant_id, content_source_id, yield_date, fetched_candidates, legal_duration_candidates, filtered_candidates, materialized_items, verified_media, ready_visible_units, public_returns, first_page_returns, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, now())
		ON CONFLICT (tenant_id, content_source_id, yield_date) DO UPDATE SET
		fetched_candidates=GREATEST(media_source_yield_daily.fetched_candidates, EXCLUDED.fetched_candidates),
		legal_duration_candidates=GREATEST(media_source_yield_daily.legal_duration_candidates, EXCLUDED.legal_duration_candidates),
		filtered_candidates=GREATEST(media_source_yield_daily.filtered_candidates, EXCLUDED.filtered_candidates),
		materialized_items=GREATEST(media_source_yield_daily.materialized_items, EXCLUDED.materialized_items),
		verified_media=GREATEST(media_source_yield_daily.verified_media, EXCLUDED.verified_media),
		ready_visible_units=GREATEST(media_source_yield_daily.ready_visible_units, EXCLUDED.ready_visible_units),
		public_returns=GREATEST(media_source_yield_daily.public_returns, EXCLUDED.public_returns),
		first_page_returns=GREATEST(media_source_yield_daily.first_page_returns, EXCLUDED.first_page_returns),
		updated_at=now()`, tenantID, sourceID, day, fetched, legal, filtered, materialized, verified, readyVisible, publicReturns, firstPageReturns)
}

// ─── Automation heartbeat ──────────────────────────────────────────────────

// StartCirculationAutomation launches the self-running circulation loop. A
// single lightweight ticker fires once a minute. Tenants with Autopilot enabled
// run the full deterministic orchestration pass when due; tenants without
// Autopilot keep the legacy source-recommendation heartbeat unchanged.
func StartCirculationAutomation(db *gorm.DB) {
	go func() {
		ticker := time.NewTicker(1 * time.Minute)
		defer ticker.Stop()
		for range ticker.C {
			runCirculationAutomationDue(db)
		}
	}()
}

func runCirculationAutomationDue(db *gorm.DB) {
	var policies []models.NewsCirculationPolicy
	if err := db.Where("automation_enabled = ? OR autopilot_enabled = ?", true, true).Find(&policies).Error; err != nil {
		return
	}
	now := time.Now()
	for _, raw := range policies {
		policy := sanitizeCirculationPolicy(raw)
		if policy.AutopilotEnabled {
			if raw.AutopilotLastRunAt != nil &&
				now.Sub(*raw.AutopilotLastRunAt) < time.Duration(policy.AutopilotIntervalMinutes)*time.Minute {
				continue
			}
			run, _, err := runCirculationAutopilot(db, policy.TenantID, autopilotRunOptions{
				Trigger:   "scheduled",
				ToolScope: models.NewsAutopilotToolScopeCore,
				CreatedBy: "automation",
			})
			payload := map[string]interface{}{
				"status": run.Status,
				"scope":  run.ToolScope,
			}
			if err != nil {
				payload["error"] = err.Error()
			}
			writeCirculationAuditSystem(db, policy.TenantID, "circulation.autopilot.scheduled", policy.TenantID, payload)
			continue
		}
		due := policy.AutomationIntervalMinutes
		if raw.LastAutomationRunAt != nil &&
			now.Sub(*raw.LastAutomationRunAt) < time.Duration(due)*time.Minute {
			continue
		}
		rows, applied := generateSourceRecommendations(db, policy)
		db.Model(&models.NewsCirculationPolicy{}).
			Where("id = ?", raw.ID).
			UpdateColumn("last_automation_run_at", now)
		writeCirculationAuditSystem(db, policy.TenantID, "circulation.automation.run", policy.TenantID, map[string]interface{}{
			"recommendations": len(rows),
			"auto_applied":    applied,
			"mode":            policy.SourceCadenceMode,
		})
	}
}

func writeCirculationAuditSystem(db *gorm.DB, tenantID, action, resource string, payload map[string]interface{}) {
	entry := models.AuditLog{
		TenantID:       tenantID,
		UserID:         "system",
		UserEmail:      "automation",
		Action:         action,
		TargetService:  "news_circulation",
		TargetResource: resource,
		Status:         "success",
	}
	if payload != nil {
		if raw, err := json.Marshal(payload); err == nil {
			entry.Payload = datatypes.JSON(raw)
		}
	}
	_ = db.Create(&entry).Error
}

// ─── Recommendation helpers ────────────────────────────────────────────────

func generateSourceRecommendations(db *gorm.DB, policy models.NewsCirculationPolicy) ([]models.SourceCirculationRecommendation, int) {
	rows, autoApplied, _ := generateSourceRecommendationsLimited(db, policy, 0)
	return rows, autoApplied
}

func generateSourceRecommendationsLimited(db *gorm.DB, policy models.NewsCirculationPolicy, limit int) ([]models.SourceCirculationRecommendation, int, int) {
	var sources []models.ContentSource
	q := db.Where("tenant_id = ? AND category = ? AND is_active = ?", policy.TenantID, models.SourceCategoryNews, true).
		Order("last_fetched_at ASC NULLS FIRST, updated_at ASC")
	if limit > 0 {
		q = q.Limit(limit)
	}
	q.Find(&sources)
	if len(sources) == 0 {
		return []models.SourceCirculationRecommendation{}, 0, 0
	}

	sourceIDs := make([]uuid.UUID, 0, len(sources))
	for _, source := range sources {
		sourceIDs = append(sourceIDs, source.PublicID)
	}
	statsBySource := sourceRecommendationStatsBySource(db, policy, sourceIDs)

	rows := make([]models.SourceCirculationRecommendation, 0)
	autoApplied := 0
	for _, source := range sources {
		rec, runCount, ok := recommendationForSourceStats(policy, source, statsBySource[source.PublicID])
		if !ok {
			continue
		}
		if err := saveSourceRecommendation(db, &rec); err != nil {
			continue
		}
		// Auto-apply is gated by three guardrails so the automatic loop can never
		// run away: a per-run velocity cap, a confidence floor (enough telemetry
		// behind the change), and the cost asymmetry — speed-ups (the only change
		// that raises fetch volume/bills) stay human-gated unless explicitly opted
		// in, while slow-downs (always cheaper/safer) can apply on their own.
		if autoApplied < policy.MaxAutoAppliesPerRun && shouldAutoApply(policy, rec, runCount) {
			if err := applySourceRecommendation(db, &rec); err == nil {
				autoApplied++
			}
		}
		rows = append(rows, rec)
	}
	return rows, autoApplied, len(sources)
}

type sourceRecommendationStats struct {
	SourceID   uuid.UUID
	RunCount   int64
	Fetched    int
	Accepted   int
	Failed     int
	Duplicates int
	Filtered   int
}

func sourceRecommendationStatsBySource(db *gorm.DB, policy models.NewsCirculationPolicy, sourceIDs []uuid.UUID) map[uuid.UUID]sourceRecommendationStats {
	cutoff := time.Now().AddDate(0, 0, -7)
	var rows []sourceRecommendationStats
	db.Model(&models.SourceRunTelemetry{}).
		Select("source_id, COUNT(*) AS run_count, COALESCE(SUM(fetched), 0) AS fetched, COALESCE(SUM(accepted), 0) AS accepted, COALESCE(SUM(failed), 0) AS failed, COALESCE(SUM(duplicates), 0) AS duplicates, COALESCE(SUM(filtered), 0) AS filtered").
		Where("tenant_id = ? AND source_id IN ? AND finished_at > ?", policy.TenantID, sourceIDs, cutoff).
		Group("source_id").
		Scan(&rows)

	statsBySource := make(map[uuid.UUID]sourceRecommendationStats, len(rows))
	for _, row := range rows {
		statsBySource[row.SourceID] = row
	}
	return statsBySource
}

// shouldAutoApply decides whether a recommendation may apply without a human.
func shouldAutoApply(policy models.NewsCirculationPolicy, rec models.SourceCirculationRecommendation, runCount int) bool {
	if policy.SourceCadenceMode != models.SourceCadenceModeAutoApply {
		return false
	}
	if runCount < policy.MinRunsForAuto {
		return false
	}
	isSpeedup := rec.RecommendedIntervalMinutes < rec.CurrentIntervalMinutes
	if isSpeedup && !policy.AutoApplySpeedups {
		return false
	}
	return true
}

func saveSourceRecommendation(db *gorm.DB, rec *models.SourceCirculationRecommendation) error {
	var existing models.SourceCirculationRecommendation
	if err := db.Where("tenant_id = ? AND source_id = ? AND applied = false", rec.TenantID, rec.SourceID).
		Order("updated_at DESC").
		First(&existing).Error; err == nil {
		rec.ID = existing.ID
		rec.PublicID = existing.PublicID
		rec.CreatedAt = existing.CreatedAt
		if err := db.Save(rec).Error; err != nil {
			return err
		}
	} else {
		if err := db.Create(rec).Error; err != nil {
			return err
		}
	}
	db.Where("tenant_id = ? AND source_id = ? AND applied = false AND public_id <> ?", rec.TenantID, rec.SourceID, rec.PublicID).
		Delete(&models.SourceCirculationRecommendation{})
	return nil
}

func recommendationForSource(db *gorm.DB, policy models.NewsCirculationPolicy, source models.ContentSource) (models.SourceCirculationRecommendation, int, bool) {
	stats := sourceRecommendationStatsBySource(db, policy, []uuid.UUID{source.PublicID})[source.PublicID]
	return recommendationForSourceStats(policy, source, stats)
}

func recommendationForSourceStats(policy models.NewsCirculationPolicy, source models.ContentSource, stats sourceRecommendationStats) (models.SourceCirculationRecommendation, int, bool) {
	if stats.RunCount < 2 {
		return models.SourceCirculationRecommendation{}, 0, false
	}
	fetched := stats.Fetched
	accepted := stats.Accepted
	failed := stats.Failed
	duplicates := stats.Duplicates
	filtered := stats.Filtered
	runCount := int(stats.RunCount)
	if fetched == 0 && accepted == 0 && failed == 0 {
		return models.SourceCirculationRecommendation{}, runCount, false
	}
	yield := 0.0
	if fetched > 0 {
		yield = float64(accepted) / float64(fetched)
	}
	failureRate := 0.0
	if fetched+failed > 0 {
		failureRate = float64(failed) / float64(fetched+failed)
	}
	current := source.FetchIntervalMinutes
	if current <= 0 {
		current = 60
	}
	recommended := current
	reason := ""
	score := yield - failureRate
	switch {
	case failureRate > 0.35:
		recommended = guardedInterval(current, current*2, policy)
		reason = "High failure rate; back this source off until it recovers."
	case yield < 0.05:
		recommended = guardedInterval(current, current*2, policy)
		reason = "Very little new content (mostly duplicates/filtered); slow this source down."
	case yield > 0.45 && failureRate < 0.15:
		recommended = guardedInterval(current, int(math.Ceil(float64(current)/2)), policy)
		reason = "High new-content yield with low failures; pull this source more often."
	default:
		return models.SourceCirculationRecommendation{}, runCount, false
	}
	if recommended == current {
		return models.SourceCirculationRecommendation{}, runCount, false
	}
	metrics, _ := json.Marshal(gin.H{
		"runs":         runCount,
		"fetched":      fetched,
		"accepted":     accepted,
		"duplicates":   duplicates,
		"filtered":     filtered,
		"failed":       failed,
		"yield":        yield,
		"failure_rate": failureRate,
	})
	return models.SourceCirculationRecommendation{
		TenantID:                   policy.TenantID,
		SourceID:                   source.PublicID,
		SourceName:                 source.Name,
		SourceType:                 string(source.Type),
		CurrentIntervalMinutes:     current,
		RecommendedIntervalMinutes: recommended,
		Score:                      score,
		Reason:                     reason,
		Mode:                       policy.SourceCadenceMode,
		Metrics:                    datatypes.JSON(metrics),
	}, runCount, true
}

func guardedInterval(current, target int, policy models.NewsCirculationPolicy) int {
	if target < policy.SourceMinIntervalMinutes {
		target = policy.SourceMinIntervalMinutes
	}
	if target > policy.SourceMaxIntervalMinutes {
		target = policy.SourceMaxIntervalMinutes
	}
	maxDelta := int(math.Ceil(float64(current) * float64(policy.SourceMaxChangePercent) / 100.0))
	if maxDelta < 1 {
		maxDelta = 1
	}
	if target > current+maxDelta {
		target = current + maxDelta
	}
	if target < current-maxDelta {
		target = current - maxDelta
	}
	if target < policy.SourceMinIntervalMinutes {
		target = policy.SourceMinIntervalMinutes
	}
	return target
}

func applySourceRecommendation(db *gorm.DB, rec *models.SourceCirculationRecommendation) error {
	now := time.Now()
	var source models.ContentSource
	if err := db.Where("tenant_id = ? AND public_id = ?", rec.TenantID, rec.SourceID).First(&source).Error; err != nil {
		return err
	}
	policy := loadCirculationPolicy(db, rec.TenantID)
	current := source.FetchIntervalMinutes
	if current <= 0 {
		current = policy.SourceMinIntervalMinutes
	}
	target := guardedInterval(current, rec.RecommendedIntervalMinutes, policy)
	if err := db.Model(&models.ContentSource{}).
		Where("tenant_id = ? AND public_id = ?", rec.TenantID, rec.SourceID).
		Update("fetch_interval_minutes", target).Error; err != nil {
		return err
	}
	rec.CurrentIntervalMinutes = current
	rec.RecommendedIntervalMinutes = target
	rec.Applied = true
	rec.AppliedAt = &now
	return db.Save(rec).Error
}

func triggerCirculationResync(authHeader string) {
	aggregationBaseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("AGGREGATION_BASE_URL")), "/")
	if aggregationBaseURL == "" {
		return
	}
	_, _, _ = proxyAggregationRequest(aggregationBaseURL, "/admin/circulation/resync-schedule", authHeader, map[string]interface{}{})
}
