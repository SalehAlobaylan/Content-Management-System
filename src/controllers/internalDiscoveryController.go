package controllers

import (
	"content-management-system/src/models"
	"content-management-system/src/spaceid"
	"content-management-system/src/utils"
	"encoding/json"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/pgvector/pgvector-go"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// Scoring thresholds (min-confidence floor + novelty dup-threshold/penalty) come
// from the tenant's discovery_config (admin-tunable via the settings page).
// loadDiscoveryConfig falls back to models.DefaultDiscoveryConfig when no row
// exists, so behaviour is unchanged out of the box.

type suggestionCandidate struct {
	Name              string                   `json:"name"`
	Type              string                   `json:"type"`
	FeedURL           string                   `json:"feed_url"`
	SiteURL           *string                  `json:"site_url"`
	ImageURL          *string                  `json:"image_url"`
	Language          *string                  `json:"language"`
	CanonicalKey      string                   `json:"canonical_key"`
	Confidence        float64                  `json:"confidence"`
	Health            map[string]interface{}   `json:"health"`
	SampleItems       []map[string]interface{} `json:"sample_items"`
	DiscoveredVia     string                   `json:"discovered_via"`
	OutlierHitRate    *float64                 `json:"outlier_hit_rate,omitempty"`
	BreakoutRatio     *float64                 `json:"breakout_ratio,omitempty"`
	OutlierSampleSize *int                     `json:"outlier_sample_size,omitempty"`
	BridgeProvenance  map[string]interface{}   `json:"bridge_provenance,omitempty"`
}

type internalSourceSuggestionsRequest struct {
	TenantID   string                `json:"tenant_id"`
	ProfileID  string                `json:"profile_id"` // discovery profile public id (optional)
	Candidates []suggestionCandidate `json:"candidates"`
}

// InternalCreateSourceSuggestions handles POST /internal/source-suggestions —
// Aggregation posts discovered candidates here. Bulk upsert on
// (tenant_id, canonical_key); skips weak candidates and ones that already exist
// as a registered source.
func InternalCreateSourceSuggestions(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)

	var req internalSourceSuggestionsRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
		return
	}

	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = "default"
	}

	cfg := loadDiscoveryConfig(db, tenantID)

	// Resolve the discovery profile (optional).
	var profileID *uint
	if pid, found := resolveProfileInternalID(db, tenantID, req.ProfileID); found {
		profileID = pid
	}

	// Existing registered feed URLs — skip candidates that are already sources.
	var existingFeeds []string
	db.Model(&models.ContentSource{}).
		Where("tenant_id = ? AND feed_url IS NOT NULL AND feed_url != ''", tenantID).
		Pluck("feed_url", &existingFeeds)
	feedSet := make(map[string]struct{}, len(existingFeeds))
	for _, f := range existingFeeds {
		feedSet[f] = struct{}{}
	}

	seenCanonical := make(map[string]struct{}, len(req.Candidates))
	rows := make([]models.SourceSuggestion, 0, len(req.Candidates))
	skipped := 0
	for _, cand := range req.Candidates {
		canonical := strings.TrimSpace(cand.CanonicalKey)
		feedURL := strings.TrimSpace(cand.FeedURL)
		if canonical == "" || feedURL == "" || cand.Confidence < cfg.MinConfidence {
			skipped++
			continue
		}
		if _, dup := seenCanonical[canonical]; dup {
			skipped++
			continue
		}
		if _, exists := feedSet[feedURL]; exists {
			skipped++
			continue
		}

		sourceType := strings.ToUpper(strings.TrimSpace(cand.Type))
		if sourceType == "" {
			sourceType = string(models.SourceTypeRSS)
		}
		discoveredVia := strings.TrimSpace(cand.DiscoveredVia)
		// Plan 02 quarantine: short-form TikTok/Instagram accounts are blocked from
		// generic/bridge discovery flows, and only accepted when explicitly audited
		// by the dedicated Short-Form Creator Radar ("short-form-radar").
		if (sourceType == "TIKTOK" || sourceType == "INSTAGRAM") && discoveredVia != "short-form-radar" {
			skipped++
			continue
		}

		seenCanonical[canonical] = struct{}{}
		row := models.SourceSuggestion{
			TenantID:          tenantID,
			ProfileID:         profileID,
			Name:              strings.TrimSpace(cand.Name),
			Type:              models.SourceType(sourceType),
			FeedURL:           feedURL,
			SiteURL:           cand.SiteURL,
			ImageURL:          cand.ImageURL,
			Language:          cand.Language,
			CanonicalKey:      canonical,
			Confidence:        cand.Confidence,
			OutlierHitRate:    cand.OutlierHitRate,
			BreakoutRatio:     cand.BreakoutRatio,
			OutlierSampleSize: cand.OutlierSampleSize,
			DiscoveredVia:     discoveredVia,
			Category:          models.DefaultCategoryForType(models.SourceType(sourceType)),
			Status:            models.SuggestionStatusPending,
		}
		if cand.BridgeProvenance != nil {
			if raw, err := json.Marshal(cand.BridgeProvenance); err == nil {
				row.BridgeProvenance = datatypes.JSON(raw)
			}
		}
		if cand.Health != nil {
			if raw, err := json.Marshal(cand.Health); err == nil {
				row.Health = datatypes.JSON(raw)
			}
		}
		if cand.SampleItems != nil {
			if raw, err := json.Marshal(cand.SampleItems); err == nil {
				row.SampleItems = datatypes.JSON(raw)
			}
		}
		if row.Name == "" {
			row.Name = canonical
		}
		rows = append(rows, row)
	}

	// Best-effort semantic relevance + novelty scoring (no-op if Enrichment is
	// down or there's no profile — rows still insert with a null score).
	scoreSuggestionRows(db, tenantID, profileID, rows, cfg.DupThreshold, cfg.DupPenalty)

	upserted := 0
	if len(rows) > 0 {
		if profileID == nil {
			// PostgreSQL unique indexes treat NULL != NULL, so ON CONFLICT on
			// (tenant_id, profile_id, canonical_key) does not match profileless
			// suggestions (e.g. Short-Form Creator Radar). Deduplicate explicitly
			// so repeat sweeps refresh PENDING rows without duplicating or
			// reopening APPROVED/REJECTED creators.
			keys := make([]string, 0, len(rows))
			for _, r := range rows {
				keys = append(keys, r.CanonicalKey)
			}
			var existing []models.SourceSuggestion
			if err := db.Where("tenant_id = ? AND profile_id IS NULL AND canonical_key IN ?", tenantID, keys).
				Find(&existing).Error; err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to check existing suggestions"})
				return
			}
			existingByKey := make(map[string]models.SourceSuggestion, len(existing))
			for _, ex := range existing {
				existingByKey[ex.CanonicalKey] = ex
			}

			toInsert := make([]models.SourceSuggestion, 0, len(rows))
			for _, r := range rows {
				if ex, found := existingByKey[r.CanonicalKey]; found {
					if ex.Status != models.SuggestionStatusPending {
						skipped++
						continue
					}
					updates := map[string]interface{}{
						"name":                r.Name,
						"type":                r.Type,
						"feed_url":            r.FeedURL,
						"site_url":            r.SiteURL,
						"image_url":           r.ImageURL,
						"language":            r.Language,
						"confidence":          r.Confidence,
						"relevance_score":     r.RelevanceScore,
						"health":              r.Health,
						"sample_items":        r.SampleItems,
						"discovered_via":      r.DiscoveredVia,
						"category":            r.Category,
						"outlier_hit_rate":    r.OutlierHitRate,
						"breakout_ratio":      r.BreakoutRatio,
						"outlier_sample_size": r.OutlierSampleSize,
						"bridge_provenance":   r.BridgeProvenance,
					}
					if err := db.Model(&models.SourceSuggestion{}).Where("id = ?", ex.ID).Updates(updates).Error; err != nil {
						c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to update suggestion"})
						return
					}
					upserted++
				} else {
					toInsert = append(toInsert, r)
				}
			}
			if len(toInsert) > 0 {
				if err := db.Create(&toInsert).Error; err != nil {
					c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to insert suggestions"})
					return
				}
				upserted += len(toInsert)
			}
		} else {
			// Upsert on (tenant_id, profile_id, canonical_key). Refresh candidate
			// data but do NOT touch status — so REJECTED/APPROVED rows stay out
			// of the pending queue.
			if err := db.Clauses(clause.OnConflict{
				Columns: []clause.Column{{Name: "tenant_id"}, {Name: "profile_id"}, {Name: "canonical_key"}},
				DoUpdates: clause.AssignmentColumns([]string{
					"name", "type", "feed_url", "site_url", "image_url", "language",
					"confidence", "relevance_score", "health", "sample_items", "discovered_via", "category",
					"outlier_hit_rate", "breakout_ratio", "outlier_sample_size", "bridge_provenance", "updated_at",
				}),
			}).Create(&rows).Error; err != nil {
				c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to upsert suggestions"})
				return
			}
			upserted = len(rows)
		}
	}

	c.JSON(http.StatusOK, gin.H{"upserted": upserted, "skipped": skipped})
}

// InternalGetDiscoveryConfig handles GET /internal/discovery/config — the
// Aggregation sweeper reads interval/automation/provider/recency/max from here.
func InternalGetDiscoveryConfig(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	c.JSON(http.StatusOK, loadDiscoveryConfig(db, tenantID))
}

// InternalListEnabledProfiles handles GET /internal/discovery/profiles?enabled=true
// — the sweep's fan-out list.
func InternalListEnabledProfiles(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	var profiles []models.DiscoveryProfile
	if err := db.Where("tenant_id = ? AND enabled = ?", tenantID, true).Find(&profiles).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to list profiles"})
		return
	}
	data := make([]discoveryProfileResponse, 0, len(profiles))
	for _, p := range profiles {
		data = append(data, mapDiscoveryProfileResponse(p))
	}
	c.JSON(http.StatusOK, gin.H{"data": data, "tenant_id": tenantID})
}

// scoreSuggestionRows fills relevance_score on each row: cosine(profile, sample)
// adjusted by a novelty penalty for near-duplicate (mirror) content. Best-effort
// — leaves scores null on any failure so the loop never breaks.
func scoreSuggestionRows(db *gorm.DB, tenantID string, profileID *uint, rows []models.SourceSuggestion, dupThreshold, dupPenalty float64) {
	if profileID == nil || len(rows) == 0 {
		return
	}
	var profile models.DiscoveryProfile
	if err := db.Where("id = ?", *profileID).First(&profile).Error; err != nil {
		return
	}
	profileVec, ok := ensureProfileEmbedding(db, &profile)
	if !ok {
		return
	}
	for i := range rows {
		titles := suggestionSampleTitleList(rows[i].SampleItems)
		if len(titles) == 0 {
			continue
		}
		vecs, sampleSpaceID, err := embedBatchViaEnrichmentWithSpace(titles, withWorkloadContext(db, spendContext(profile.TenantID, "discovery", profile.PublicID.String()), "automation"))
		if err != nil || len(vecs) == 0 || profile.EmbeddingSpaceID == nil || sampleSpaceID != *profile.EmbeddingSpaceID {
			continue
		}
		// Mean of the per-item cosines vs the profile. Averaging over ALL recent
		// items (not the top few) rewards FOCUSED feeds: a sports-only feed
		// averages high for a sports profile but low for economy, while a broad
		// general feed stays middling everywhere. Top-K would wrongly let any
		// feed cherry-pick its few least-off-topic items.
		var sum float64
		n := 0
		for _, v := range vecs {
			if len(v) == len(profileVec) {
				sum += clamp01(dotProduct(profileVec, v))
				n++
			}
		}
		if n == 0 {
			continue
		}
		relevance := calibrateCosineRelevance(sum / float64(n))
		score := relevance * noveltyFactor(db, tenantID, meanVector(vecs), dupThreshold, dupPenalty, sampleSpaceID)
		s := score
		rows[i].RelevanceScore = &s
	}
}

// calibrateCosineRelevance stretches raw dense-embedding cosine similarity
// (which naturally clusters in ~0.15..0.55 for short interest profiles vs.
// episode titles) onto a legible 0.05..0.98 relevance scale while strictly
// preserving monotonic ranking order.
func calibrateCosineRelevance(raw float64) float64 {
	const floor = 0.14
	const ceiling = 0.56
	if raw <= floor {
		return clamp01(0.05 + (raw/floor)*0.10)
	}
	if raw >= ceiling {
		return clamp01(0.92 + ((raw-ceiling)/(1.0-ceiling))*0.06)
	}
	norm := (raw - floor) / (ceiling - floor)
	return clamp01(0.15 + norm*0.77)
}

// meanVector returns the element-wise mean of equal-length vectors.
func meanVector(vecs [][]float32) []float32 {
	if len(vecs) == 0 {
		return nil
	}
	dim := len(vecs[0])
	out := make([]float32, dim)
	n := 0
	for _, v := range vecs {
		if len(v) != dim {
			continue
		}
		for d := 0; d < dim; d++ {
			out[d] += v[d]
		}
		n++
	}
	if n == 0 {
		return nil
	}
	for d := 0; d < dim; d++ {
		out[d] /= float32(n)
	}
	return out
}

// ensureProfileEmbedding returns the profile's cached embedding, computing and
// persisting it on first use. Returns (vec, true) on success.
func ensureProfileEmbedding(db *gorm.DB, profile *models.DiscoveryProfile) ([]float32, bool) {
	es := currentExpectedSpace(EmbeddingSpaceText)
	if !es.Fresh(descriptorCacheTTL) {
		return nil, false
	}
	expectedProducer := es.ProducerFor(spaceid.RecipeDiscoveryProfile)
	if profile.Embedding != nil && profile.EmbeddingSpaceID != nil && *profile.EmbeddingSpaceID == es.SpaceID &&
		profile.EmbeddingProducerID != nil && *profile.EmbeddingProducerID == expectedProducer {
		if s := profile.Embedding.Slice(); len(s) > 0 {
			return s, true
		}
	}
	text := strings.TrimSpace(profile.Name + ". " + profile.Description + ". " + strings.Join([]string(profile.Keywords), ", "))
	if text == "" {
		return nil, false
	}
	vec, observedSpace, err := embedQueryViaEnrichmentWithSpace(text, withWorkloadContext(db, spendContext(profile.TenantID, "discovery", profile.PublicID.String()), "automation"))
	if err != nil || len(vec) != 1024 || observedSpace != es.SpaceID {
		return nil, false
	}
	model, producer, ok := textStampForObservedSpace(spaceid.RecipeDiscoveryProfile, observedSpace)
	if !ok {
		return nil, false
	}
	pv := pgvector.NewVector(vec)
	upd := map[string]interface{}{
		"embedding": &pv, "embedding_model": model,
		"embedding_space_id": observedSpace, "embedding_producer_id": producer,
	}
	if err := db.Model(&models.DiscoveryProfile{}).Where("tenant_id = ? AND id = ?", profile.TenantID, profile.ID).Updates(upd).Error; err != nil {
		return nil, false
	}
	profile.Embedding = &pv
	profile.EmbeddingModel, profile.EmbeddingSpaceID, profile.EmbeddingProducerID = &model, &observedSpace, &producer
	return vec, true
}

// noveltyFactor returns dupPenalty when the candidate sample is near-identical
// to existing ingested content (a mirror/aggregator), else 1.0.
func noveltyFactor(db *gorm.DB, tenantID string, vec []float32, dupThreshold, dupPenalty float64, observedSpace string) float64 {
	spaceID := currentTextSpaceIDForSimilarity()
	if spaceID == "" || observedSpace != spaceID {
		return 1.0
	}
	lit := utils.PgvectorToLiteral(vec)
	var row struct{ Sim float64 }
	err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND embedding IS NOT NULL AND embedding_space_id = ?", tenantID, spaceID).
		Select("1 - (embedding <=> '" + lit + "') AS sim").
		Order("embedding <=> '" + lit + "'").
		Limit(1).Scan(&row).Error
	if err != nil {
		return 1.0
	}
	if row.Sim >= dupThreshold {
		return dupPenalty
	}
	return 1.0
}

func suggestionSampleTitleList(raw datatypes.JSON) []string {
	if len(raw) == 0 {
		return nil
	}
	var items []struct {
		Title string `json:"title"`
	}
	if err := json.Unmarshal(raw, &items); err != nil {
		return nil
	}
	out := make([]string, 0, len(items))
	for _, it := range items {
		if t := strings.TrimSpace(it.Title); t != "" {
			out = append(out, t)
		}
	}
	return out
}

func dotProduct(a, b []float32) float64 {
	if len(a) != len(b) {
		return 0
	}
	var s float64
	for i := range a {
		s += float64(a[i]) * float64(b[i])
	}
	return s
}

func clamp01(v float64) float64 {
	if v < 0 {
		return 0
	}
	if v > 1 {
		return 1
	}
	return v
}
