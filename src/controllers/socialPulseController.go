package controllers

import (
	"content-management-system/src/models"
	"encoding/json"
	"log"
	"math"
	"net/http"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/pgvector/pgvector-go"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

var (
	socialPIIEmailRe  = regexp.MustCompile(`(?i)[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}`)
	socialPIIHandleRe = regexp.MustCompile(`(?:^|[\s(])(?:@[A-Za-z0-9_\p{Arabic}.-]{2,}|u/[A-Za-z0-9_-]{2,})`)
	socialPIIURLRe    = regexp.MustCompile(`(?i)\b(?:https?://|www\.)\S+`)
	socialPIIPhoneRe  = regexp.MustCompile(`(?:\+\d{1,3}[\s-]?)?(?:0?5\d(?:[\s-]?\d){7}|\d{3}[\s-]?\d{3}[\s-]?\d{3,4})`)
	slugCleanRe       = regexp.MustCompile(`[^a-z0-9\p{Arabic}]+`)
)

// normalizeArabicIndicDigits maps Arabic-Indic (٠-٩) and Extended
// Arabic-Indic (۰-۹) digits to ASCII 0-9 for PII phone matching.
func normalizeArabicIndicDigits(text string) string {
	return strings.Map(func(r rune) rune {
		switch {
		case r >= '\u0660' && r <= '\u0669':
			return '0' + (r - '\u0660')
		case r >= '\u06F0' && r <= '\u06F9':
			return '0' + (r - '\u06F0')
		default:
			return r
		}
	}, text)
}

// ContainsRawPII detects raw @handles, u/usernames, emails, URLs, or phone
// numbers (including Arabic-Indic numerals) so CMS never persists PII.
func ContainsRawPII(text string) bool {
	if strings.TrimSpace(text) == "" {
		return false
	}
	normalized := normalizeArabicIndicDigits(text)
	return socialPIIEmailRe.MatchString(text) ||
		socialPIIHandleRe.MatchString(text) ||
		socialPIIURLRe.MatchString(text) ||
		socialPIIPhoneRe.MatchString(normalized)
}

func normalizeTrendingKey(s string) string {
	return strings.ToLower(strings.TrimSpace(s))
}

func buildSocialDemandSlug(labelEN, labelAR string) string {
	base := strings.ToLower(strings.TrimSpace(labelEN))
	if base == "" {
		base = strings.TrimSpace(labelAR)
	}
	slug := strings.Trim(slugCleanRe.ReplaceAllString(base, "-"), "-")
	if len(slug) > 64 {
		slug = slug[:64]
	}
	if slug == "" {
		slug = "demand-" + uuid.New().String()[:8]
	}
	return slug
}

// BlendSearchTrendingItems blends internal topic demand, News story momentum,
// and Social Pulse demand signals while enforcing pin/suppress overrides with TTL.
func BlendSearchTrendingItems(
	internalItems, storyItems, pulseItems []models.SearchTrendingItem,
	overrides []models.SearchTrendingOverride,
	policy models.SocialPulsePolicy,
	now time.Time,
	limit int,
) []models.SearchTrendingItem {
	if limit <= 0 {
		limit = 10
	}
	if limit > 20 {
		limit = 20
	}

	suppressed := make(map[string]bool)
	pinned := make([]models.SearchTrendingItem, 0)
	for _, ov := range overrides {
		if !ov.ExpiresAt.After(now) {
			continue
		}
		key := normalizeTrendingKey(ov.QueryKey)
		if key == "" {
			continue
		}
		if ov.Action == models.TrendingOverrideSuppress {
			suppressed[key] = true
		} else if ov.Action == models.TrendingOverridePin {
			labelAR := ov.QueryKey
			if ov.LabelAR != nil && strings.TrimSpace(*ov.LabelAR) != "" {
				labelAR = strings.TrimSpace(*ov.LabelAR)
			}
			labelEN := ov.QueryKey
			if ov.LabelEN != nil && strings.TrimSpace(*ov.LabelEN) != "" {
				labelEN = strings.TrimSpace(*ov.LabelEN)
			}
			pinned = append(pinned, models.SearchTrendingItem{
				ID:            ov.PublicID.String(),
				Query:         ov.QueryKey,
				LabelAR:       labelAR,
				LabelEN:       labelEN,
				OriginBadge:   "pinned",
				MomentumScore: 1.0,
			})
		}
	}

	type acc struct {
		item  models.SearchTrendingItem
		score float64
	}
	merged := make(map[string]*acc)

	addSource := func(list []models.SearchTrendingItem, weight float64) {
		if weight <= 0 {
			return
		}
		for _, it := range list {
			key := normalizeTrendingKey(it.Query)
			if key == "" || suppressed[key] {
				continue
			}
			contrib := weight * math.Max(0, math.Min(1.0, it.MomentumScore))
			if existing, ok := merged[key]; ok {
				existing.score += contrib
				if existing.item.TopicSlug == nil && it.TopicSlug != nil {
					existing.item.TopicSlug = it.TopicSlug
				}
				if existing.item.StoryID == nil && it.StoryID != nil {
					existing.item.StoryID = it.StoryID
				}
			} else {
				cp := it
				merged[key] = &acc{item: cp, score: contrib}
			}
		}
	}

	addSource(internalItems, policy.WeightInternal)
	addSource(storyItems, policy.WeightNews)
	addSource(pulseItems, policy.WeightPulse)

	ranked := make([]*acc, 0, len(merged))
	for _, entry := range merged {
		entry.item.MomentumScore = math.Round(math.Min(1.0, entry.score)*1000) / 1000
		ranked = append(ranked, entry)
	}
	sort.SliceStable(ranked, func(i, j int) bool {
		if ranked[i].score != ranked[j].score {
			return ranked[i].score > ranked[j].score
		}
		return ranked[i].item.Query < ranked[j].item.Query
	})

	out := make([]models.SearchTrendingItem, 0, limit)
	seen := make(map[string]bool, limit)
	for _, p := range pinned {
		key := normalizeTrendingKey(p.Query)
		if suppressed[key] || seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, p)
		if len(out) >= limit {
			return out
		}
	}
	for _, r := range ranked {
		key := normalizeTrendingKey(r.item.Query)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, r.item)
		if len(out) >= limit {
			break
		}
	}
	return out
}

func loadSocialPulsePolicy(db *gorm.DB, tenantID string) models.SocialPulsePolicy {
	var p models.SocialPulsePolicy
	if db == nil || db.Where("tenant_id = ?", tenantID).First(&p).Error != nil {
		return models.DefaultSocialPulsePolicy(tenantID)
	}
	return p
}

func computeSearchTrendingItems(db *gorm.DB, tenantID, locale string, limit int) []models.SearchTrendingItem {
	now := time.Now().UTC()
	policy := loadSocialPulsePolicy(db, tenantID)

	// 1. Active topics (internal interest graph)
	var topics []models.Topic
	_ = db.Where("tenant_id = ? AND status = 'active'", tenantID).
		Order("member_count DESC, created_at DESC").
		Limit(25).
		Find(&topics).Error
	internalItems := make([]models.SearchTrendingItem, 0, len(topics))
	for idx, t := range topics {
		query := t.LabelAR
		if locale == "en" && strings.TrimSpace(t.LabelEN) != "" {
			query = t.LabelEN
		}
		if strings.TrimSpace(query) == "" {
			query = t.Slug
		}
		slug := t.Slug
		score := math.Max(0.25, 1.0-float64(idx)*0.03)
		internalItems = append(internalItems, models.SearchTrendingItem{
			ID:            t.PublicID.String(),
			Query:         query,
			LabelAR:       t.LabelAR,
			LabelEN:       t.LabelEN,
			OriginBadge:   "topic",
			TopicSlug:     &slug,
			MomentumScore: score,
		})
	}

	// 2. Active recent News stories (last 7 days)
	var stories []models.Story
	since7d := now.Add(-7 * 24 * time.Hour)
	_ = db.Where("tenant_id = ? AND updated_at >= ?", tenantID, since7d).
		Order("article_count DESC, updated_at DESC").
		Limit(20).
		Find(&stories).Error
	storyItems := make([]models.SearchTrendingItem, 0, len(stories))
	for _, s := range stories {
		label := strings.TrimSpace(s.Label)
		if label == "" {
			continue
		}
		sid := s.PublicID.String()
		score := math.Min(1.0, math.Log1p(float64(s.ArticleCount))/math.Log1p(15.0))
		storyItems = append(storyItems, models.SearchTrendingItem{
			ID:            sid,
			Query:         label,
			LabelAR:       label,
			LabelEN:       label,
			OriginBadge:   "story",
			StoryID:       &sid,
			MomentumScore: score,
		})
	}

	// 3. Unexpired Social Pulse demand signals
	var signals []models.SocialDemandSignal
	_ = db.Where("tenant_id = ? AND expires_at > ?", tenantID, now).
		Order("momentum_score DESC, mention_count DESC").
		Limit(20).
		Find(&signals).Error
	pulseItems := make([]models.SearchTrendingItem, 0, len(signals))
	for _, sig := range signals {
		q := sig.LabelAR
		if locale == "en" && strings.TrimSpace(sig.LabelEN) != "" {
			q = sig.LabelEN
		}
		var storyID *string
		if sig.MappedStoryID != nil {
			str := sig.MappedStoryID.String()
			storyID = &str
		}
		pulseItems = append(pulseItems, models.SearchTrendingItem{
			ID:            sig.PublicID.String(),
			Query:         q,
			LabelAR:       sig.LabelAR,
			LabelEN:       sig.LabelEN,
			OriginBadge:   "social_pulse",
			StoryID:       storyID,
			MomentumScore: sig.MomentumScore,
		})
	}

	// 4. Active overrides (pin / suppress)
	var overrides []models.SearchTrendingOverride
	_ = db.Where("tenant_id = ? AND expires_at > ?", tenantID, now).
		Order("created_at ASC").
		Find(&overrides).Error

	return BlendSearchTrendingItems(internalItems, storyItems, pulseItems, overrides, policy, now, limit)
}

// GetSearchTrending handles GET /api/v1/search/trending (public, pure Postgres).
func GetSearchTrending(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	locale := strings.ToLower(strings.TrimSpace(c.Query("locale")))
	if locale != "en" {
		locale = "ar"
	}
	limit := 10
	if raw := strings.TrimSpace(c.Query("limit")); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			limit = n
		}
	}
	if limit > 20 {
		limit = 20
	}

	now := time.Now().UTC()
	var snap models.SearchTrendingSnapshot
	if err := db.Where("tenant_id = ? AND locale = ?", tenantID, locale).First(&snap).Error; err == nil && snap.ExpiresAt.After(now) {
		var items []models.SearchTrendingItem
		if json.Unmarshal(snap.Items, &items) == nil && len(items) > 0 {
			if len(items) > limit {
				items = items[:limit]
			}
			c.JSON(http.StatusOK, gin.H{
				"as_of":  snap.AsOf.UTC().Format(time.RFC3339),
				"locale": locale,
				"items":  items,
			})
			return
		}
	}

	items := computeSearchTrendingItems(db, tenantID, locale, 20)
	if len(items) == 0 && len(snap.Items) > 0 {
		_ = json.Unmarshal(snap.Items, &items)
	}
	rawItems, _ := json.Marshal(items)
	nextSnap := models.SearchTrendingSnapshot{
		TenantID:  tenantID,
		Locale:    locale,
		Items:     datatypes.JSON(rawItems),
		AsOf:      now,
		ExpiresAt: now.Add(15 * time.Minute),
	}
	_ = db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "locale"}},
		DoUpdates: clause.AssignmentColumns([]string{"items", "as_of", "expires_at"}),
	}).Create(&nextSnap).Error

	if len(items) > limit {
		items = items[:limit]
	}
	c.JSON(http.StatusOK, gin.H{
		"as_of":  now.Format(time.RFC3339),
		"locale": locale,
		"items":  items,
	})
}

// InternalGetSocialPulsePolicy handles GET /internal/social-pulse/policy.
func InternalGetSocialPulsePolicy(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	c.JSON(http.StatusOK, loadSocialPulsePolicy(db, tenantID))
}

type ingestSocialPulseSignalInput struct {
	WindowBucket        string    `json:"window_bucket"`
	IntentKind          string    `json:"intent_kind"`
	LabelAR             string    `json:"label_ar"`
	LabelEN             string    `json:"label_en"`
	Embedding           []float32 `json:"embedding"`
	EmbeddingModel      *string   `json:"embedding_model"`
	MentionCount        int       `json:"mention_count"`
	SourcePlatformCount int       `json:"source_platform_count"`
	SourcePlatforms     []string  `json:"source_platforms"`
	MomentumScore       float64   `json:"momentum_score"`
	SanitizedExamples   []string  `json:"sanitized_examples"`
}

// InternalIngestSocialPulseSignals handles POST /internal/social-pulse/signals.
func InternalIngestSocialPulseSignals(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	var req struct {
		TenantID string                         `json:"tenant_id"`
		Signals  []ingestSocialPulseSignalInput `json:"signals"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || len(req.Signals) == 0 || len(req.Signals) > 100 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "send 1..100 social demand signals"})
		return
	}
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}
	policy := loadSocialPulsePolicy(db, tenantID)
	now := time.Now().UTC()
	accepted := 0
	proposalsCreated := 0
	piiRejectedExamples := 0

	for _, in := range req.Signals {
		if !models.IsValidSocialIntent(in.IntentKind) {
			continue
		}
		if ContainsRawPII(in.LabelAR) || ContainsRawPII(in.LabelEN) {
			log.Printf("social_pulse: rejected signal with raw PII in label tenant=%s", tenantID)
			piiRejectedExamples++
			continue
		}
		cleanExamples := make([]string, 0, len(in.SanitizedExamples))
		for _, ex := range in.SanitizedExamples {
			if ContainsRawPII(ex) {
				log.Printf("social_pulse: stripped offending PII example tenant=%s", tenantID)
				piiRejectedExamples++
				continue
			}
			if trimmed := strings.TrimSpace(ex); trimmed != "" {
				cleanExamples = append(cleanExamples, trimmed)
			}
		}

		windowBucket := now.Truncate(time.Hour)
		if t, err := time.Parse(time.RFC3339, in.WindowBucket); err == nil {
			windowBucket = t.UTC()
		}
		var vec *pgvector.Vector
		if len(in.Embedding) == 1024 {
			v := pgvector.NewVector(in.Embedding)
			vec = &v
		}
		rawPlatforms, _ := json.Marshal(in.SourcePlatforms)
		rawExamples, _ := json.Marshal(cleanExamples)
		platformCount := in.SourcePlatformCount
		if platformCount < len(in.SourcePlatforms) {
			platformCount = len(in.SourcePlatforms)
		}
		if platformCount < 1 {
			platformCount = 1
		}

		row := models.SocialDemandSignal{
			TenantID:            tenantID,
			WindowBucket:        windowBucket,
			IntentKind:          in.IntentKind,
			LabelAR:             strings.TrimSpace(in.LabelAR),
			LabelEN:             strings.TrimSpace(in.LabelEN),
			Embedding:           vec,
			EmbeddingModel:      in.EmbeddingModel,
			MentionCount:        in.MentionCount,
			SourcePlatformCount: platformCount,
			SourcePlatforms:     datatypes.JSON(rawPlatforms),
			MomentumScore:       math.Max(0, math.Min(1.0, in.MomentumScore)),
			SanitizedExamples:   datatypes.JSON(rawExamples),
			ExpiresAt:           now.Add(72 * time.Hour),
		}
		if err := db.Create(&row).Error; err != nil {
			continue
		}
		accepted++

		// Unmapped high-momentum asked_for clusters create pending TopicProposals
		// with origin='social_demand' under existing Preferences Autopilot trust gates.
		if in.IntentKind == models.SocialIntentAskedFor &&
			row.MappedTopicID == nil &&
			in.MentionCount >= policy.MinMentionThreshold &&
			platformCount >= policy.MinPlatformCount {
			slug := buildSocialDemandSlug(row.LabelEN, row.LabelAR)
			evRaw, _ := json.Marshal(map[string]interface{}{
				"signal_id":             row.PublicID.String(),
				"mention_count":         row.MentionCount,
				"source_platform_count": row.SourcePlatformCount,
				"momentum_score":        row.MomentumScore,
			})
			prop := models.TopicProposal{
				TenantID:          tenantID,
				SuggestedSlug:     slug,
				SuggestedLabelAR:  row.LabelAR,
				SuggestedLabelEN:  row.LabelEN,
				SuggestedCategory: "general",
				Origin:            models.TopicProposalOriginSocialDemand,
				Evidence:          datatypes.JSON(evRaw),
				Status:            "pending",
			}
			if res := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&prop); res.Error == nil && res.RowsAffected > 0 {
				proposalsCreated++
			}
		}
	}

	// Invalidate trending snapshots so the next read blends fresh social demand.
	_ = db.Where("tenant_id = ?", tenantID).Delete(&models.SearchTrendingSnapshot{}).Error

	c.JSON(http.StatusOK, gin.H{
		"accepted":              accepted,
		"proposals_created":     proposalsCreated,
		"pii_rejected_examples": piiRejectedExamples,
	})
}

// AdminGetSocialPulseStatus handles GET /admin/social-pulse/status.
func AdminGetSocialPulseStatus(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	now := time.Now().UTC()
	policy := loadSocialPulsePolicy(db, principal.TenantID)

	var activeSignals int64
	_ = db.Model(&models.SocialDemandSignal{}).
		Where("tenant_id = ? AND expires_at > ?", principal.TenantID, now).
		Count(&activeSignals).Error

	var pendingDemandProposals int64
	_ = db.Model(&models.TopicProposal{}).
		Where("tenant_id = ? AND origin = ? AND status = 'pending'", principal.TenantID, models.TopicProposalOriginSocialDemand).
		Count(&pendingDemandProposals).Error

	c.JSON(http.StatusOK, gin.H{
		"policy":                   policy,
		"active_signals":           activeSignals,
		"pending_demand_proposals": pendingDemandProposals,
		"preview_ar":               computeSearchTrendingItems(db, principal.TenantID, "ar", 10),
		"preview_en":               computeSearchTrendingItems(db, principal.TenantID, "en", 10),
	})
}

// AdminUpdateSocialPulsePolicy handles PUT /admin/social-pulse/policy.
func AdminUpdateSocialPulsePolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var req struct {
		Enabled              *bool    `json:"enabled"`
		SweepIntervalMinutes *int     `json:"sweep_interval_minutes"`
		MinMentionThreshold  *int     `json:"min_mention_threshold"`
		MinPlatformCount     *int     `json:"min_platform_count"`
		WeightInternal       *float64 `json:"weight_internal"`
		WeightNews           *float64 `json:"weight_news"`
		WeightPulse          *float64 `json:"weight_pulse"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	p := loadSocialPulsePolicy(db, principal.TenantID)
	if req.Enabled != nil {
		p.Enabled = *req.Enabled
	}
	if req.SweepIntervalMinutes != nil && *req.SweepIntervalMinutes >= 30 && *req.SweepIntervalMinutes <= 1440 {
		p.SweepIntervalMinutes = *req.SweepIntervalMinutes
	}
	if req.MinMentionThreshold != nil && *req.MinMentionThreshold >= 1 {
		p.MinMentionThreshold = *req.MinMentionThreshold
	}
	if req.MinPlatformCount != nil && *req.MinPlatformCount >= 1 {
		p.MinPlatformCount = *req.MinPlatformCount
	}
	if req.WeightInternal != nil && *req.WeightInternal >= 0 {
		p.WeightInternal = *req.WeightInternal
	}
	if req.WeightNews != nil && *req.WeightNews >= 0 {
		p.WeightNews = *req.WeightNews
	}
	if req.WeightPulse != nil && *req.WeightPulse >= 0 {
		p.WeightPulse = *req.WeightPulse
	}
	actor := principal.Email
	p.TenantID = principal.TenantID
	p.UpdatedBy = &actor
	p.UpdatedAt = time.Now().UTC()
	p.ID = 0

	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "tenant_id"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"enabled", "sweep_interval_minutes", "min_mention_threshold", "min_platform_count",
			"weight_internal", "weight_news", "weight_pulse", "updated_by", "updated_at",
		}),
	}).Create(&p).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save social pulse policy"})
		return
	}
	_ = db.Where("tenant_id = ?", principal.TenantID).Delete(&models.SearchTrendingSnapshot{}).Error
	c.JSON(http.StatusOK, gin.H{"policy": p})
}

// AdminListSocialPulseSignals handles GET /admin/social-pulse/signals.
func AdminListSocialPulseSignals(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var rows []models.SocialDemandSignal
	_ = db.Where("tenant_id = ? AND expires_at > ?", principal.TenantID, time.Now().UTC()).
		Order("momentum_score DESC, mention_count DESC").
		Limit(50).
		Find(&rows).Error
	c.JSON(http.StatusOK, gin.H{"signals": rows})
}

// AdminListTrendingOverrides handles GET /admin/social-pulse/trending-overrides.
func AdminListTrendingOverrides(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var rows []models.SearchTrendingOverride
	_ = db.Where("tenant_id = ? AND expires_at > ?", principal.TenantID, time.Now().UTC()).
		Order("created_at DESC").
		Find(&rows).Error
	c.JSON(http.StatusOK, gin.H{"overrides": rows})
}

// AdminCreateTrendingOverride handles POST /admin/social-pulse/trending-overrides.
func AdminCreateTrendingOverride(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	var req struct {
		Action   string  `json:"action"`
		QueryKey string  `json:"query_key"`
		LabelAR  *string `json:"label_ar"`
		LabelEN  *string `json:"label_en"`
		Reason   string  `json:"reason"`
		TTLHours int     `json:"ttl_hours"`
	}
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}
	if req.Action != models.TrendingOverridePin && req.Action != models.TrendingOverrideSuppress {
		c.JSON(http.StatusBadRequest, gin.H{"error": "action must be pin or suppress"})
		return
	}
	if strings.TrimSpace(req.QueryKey) == "" || strings.TrimSpace(req.Reason) == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "query_key and reason are required"})
		return
	}
	ttl := req.TTLHours
	if ttl <= 0 {
		ttl = 24
	}
	if ttl > 720 {
		ttl = 720
	}
	db := c.MustGet("db").(*gorm.DB)
	row := models.SearchTrendingOverride{
		TenantID:  principal.TenantID,
		Action:    req.Action,
		QueryKey:  strings.TrimSpace(req.QueryKey),
		LabelAR:   req.LabelAR,
		LabelEN:   req.LabelEN,
		Reason:    strings.TrimSpace(req.Reason),
		ExpiresAt: time.Now().UTC().Add(time.Duration(ttl) * time.Hour),
		ActorID:   principal.Email,
	}
	if err := db.Create(&row).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to create override"})
		return
	}
	_ = db.Where("tenant_id = ?", principal.TenantID).Delete(&models.SearchTrendingSnapshot{}).Error
	c.JSON(http.StatusCreated, gin.H{"override": row})
}

// AdminDeleteTrendingOverride handles DELETE /admin/social-pulse/trending-overrides/:id.
func AdminDeleteTrendingOverride(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid override id"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	_ = db.Where("public_id = ? AND tenant_id = ?", id, principal.TenantID).Delete(&models.SearchTrendingOverride{}).Error
	_ = db.Where("tenant_id = ?", principal.TenantID).Delete(&models.SearchTrendingSnapshot{}).Error
	c.JSON(http.StatusOK, gin.H{"deleted": id.String()})
}
