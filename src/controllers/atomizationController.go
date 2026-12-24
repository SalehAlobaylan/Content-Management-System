package controllers

import (
	"content-management-system/src/contentstage"
	"content-management-system/src/feedstate"
	"content-management-system/src/lifecycle"
	"content-management-system/src/models"
	"content-management-system/src/podsflow"
	"content-management-system/src/utils"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"sort"
	"strconv"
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
	chapterStatusDraft             = "draft"
	chapterStatusReview            = "needs_review"
	chapterStatusPublished         = "published"
	chapterStatusRejected          = "rejected"
	feedVisibilityVisible          = "visible"
	feedVisibilityHidden           = "hidden"
	feedVisibilityReview           = "review"
	feedVisibilityEmbeddingPending = "embedding_pending"
	atomizationOverrideInherit     = "inherit"
	atomizationOverrideDisabled    = "disabled"
	atomizationOverrideEnabled     = "enabled"
)

var errAtomizationParentChanged = errors.New("atomization parent changed; refresh the operation")
var errAtomizationSourceChanged = errors.New("atomization source policy changed; refresh and retry")

const (
	mediaPublicationPathAtomized           = "atomized"
	mediaPublicationPathDirectTranscript   = "direct_transcript"
	mediaPublicationPathDirectNoTranscript = "direct_no_transcript"
	mediaPublicationPathBlockedTranscript  = "blocked_transcript"
	mediaPublicationPathInvalid            = "invalid"
)

type mediaAtomizationSchemaInfo struct {
	Ready   bool     `json:"ready"`
	Missing []string `json:"missing"`
	Message string   `json:"message"`
}

var mediaAtomizationSchemaCache = struct {
	sync.Mutex
	info      mediaAtomizationSchemaInfo
	checkedAt time.Time
}{}

const mediaAtomizationSchemaCacheTTL = 5 * time.Minute

type atomizationPolicy struct {
	ChapteringEnabled           bool    `json:"chaptering_enabled"`
	AutoPublishHighConfidence   bool    `json:"auto_publish_high_confidence"`
	ParentFeedVisible           bool    `json:"parent_feed_visible"`
	PreserveVideo               bool    `json:"preserve_video"`
	RemoveSponsorSegments       bool    `json:"remove_sponsor_segments"`
	MinChapterMinutes           int     `json:"min_chapter_minutes"`
	MinFeedUnitSeconds          int     `json:"min_feed_unit_seconds"`
	SoftMaxChapterMinutes       int     `json:"soft_max_chapter_minutes"`
	HardMaxChapterMinutes       int     `json:"hard_max_chapter_minutes"`
	AtomizationMinParentSeconds int     `json:"atomization_min_parent_seconds"`
	MaxChaptersPerParent        int     `json:"max_chapters_per_parent"`
	ChapteringMode              string  `json:"chaptering_mode"`
	HighConfidenceThreshold     float64 `json:"high_confidence_threshold"`
	PreferredPlaybackRendition      string  `json:"preferred_playback_rendition"`
	FallbackPlaybackRendition       string  `json:"fallback_playback_rendition"`
	AudioOnlyAllowed                bool    `json:"audio_only_allowed"`
	KeepParentMediaAfterAtomization bool    `json:"keep_parent_media_after_atomization"`
}

const (
	atomizationMinParentDurationSec = podsHardMaxDurationSec
)

func defaultAtomizationPolicy() atomizationPolicy {
	return atomizationPolicy{
		ChapteringEnabled:           true,
		AutoPublishHighConfidence:   true,
		ParentFeedVisible:           false,
		PreserveVideo:               true,
		RemoveSponsorSegments:       true,
		MinChapterMinutes:           5,
		MinFeedUnitSeconds:          podsMinDurationSec,
		SoftMaxChapterMinutes:       30,
		HardMaxChapterMinutes:       40,
		AtomizationMinParentSeconds: atomizationMinParentDurationSec,
		MaxChaptersPerParent:        5,
		ChapteringMode:              "contextual",
		HighConfidenceThreshold:     0.82,
		PreferredPlaybackRendition:      "hls",
		FallbackPlaybackRendition:       "mp4",
		AudioOnlyAllowed:                true,
		KeepParentMediaAfterAtomization: false,
	}
}

func policyFromModel(model models.MediaAtomizationPolicy) atomizationPolicy {
	return atomizationPolicy{
		ChapteringEnabled:           model.ChapteringEnabled,
		AutoPublishHighConfidence:   model.AutoPublishHighConfidence,
		ParentFeedVisible:           model.ParentFeedVisible,
		PreserveVideo:               model.PreserveVideo,
		RemoveSponsorSegments:       model.RemoveSponsorSegments,
		MinChapterMinutes:           model.MinChapterMinutes,
		MinFeedUnitSeconds:          model.MinFeedUnitSeconds,
		SoftMaxChapterMinutes:       model.SoftMaxChapterMinutes,
		HardMaxChapterMinutes:       model.HardMaxChapterMinutes,
		AtomizationMinParentSeconds: model.AtomizationMinParentSeconds,
		MaxChaptersPerParent:        model.MaxChaptersPerParent,
		ChapteringMode:              model.ChapteringMode,
		HighConfidenceThreshold:     model.HighConfidenceThreshold,
		PreferredPlaybackRendition:      model.PreferredPlaybackRendition,
		FallbackPlaybackRendition:       model.FallbackPlaybackRendition,
		AudioOnlyAllowed:                model.AudioOnlyAllowed,
		KeepParentMediaAfterAtomization: model.KeepParentMediaAfterAtomization,
	}
}

func getOrCreateMediaAtomizationPolicy(db *gorm.DB, tenantID string) models.MediaAtomizationPolicy {
	var policy models.MediaAtomizationPolicy
	if err := db.Where("tenant_id = ?", tenantID).First(&policy).Error; err == nil {
		return policy
	}
	policy = models.DefaultMediaAtomizationPolicy(tenantID)
	_ = db.Create(&policy).Error
	return policy
}

func mergeAtomizationPolicy(base atomizationPolicy, raw datatypes.JSON) atomizationPolicy {
	p := base
	cfg, _ := parseSourceAPIConfig(raw)
	if len(cfg) == 0 {
		return p
	}
	return applyAtomizationPolicyConfig(p, cfg)
}

func applyAtomizationPolicyConfig(p atomizationPolicy, cfg map[string]interface{}) atomizationPolicy {
	p.ChapteringEnabled = boolConfig(cfg, "chaptering_enabled", p.ChapteringEnabled)
	p.AutoPublishHighConfidence = boolConfig(cfg, "auto_publish_high_confidence", p.AutoPublishHighConfidence)
	p.ParentFeedVisible = boolConfig(cfg, "parent_feed_visible", p.ParentFeedVisible)
	p.PreserveVideo = boolConfig(cfg, "preserve_video", p.PreserveVideo)
	p.RemoveSponsorSegments = boolConfig(cfg, "remove_sponsor_segments", p.RemoveSponsorSegments)
	p.AudioOnlyAllowed = boolConfig(cfg, "audio_only_allowed", p.AudioOnlyAllowed)
	p.KeepParentMediaAfterAtomization = boolConfig(cfg, "keep_parent_media_after_atomization", p.KeepParentMediaAfterAtomization)
	p.MinChapterMinutes = intConfig(cfg, "min_chapter_minutes", p.MinChapterMinutes)
	p.MinFeedUnitSeconds = intConfig(cfg, "min_feed_unit_seconds", p.MinFeedUnitSeconds)
	p.SoftMaxChapterMinutes = intConfig(cfg, "soft_max_chapter_minutes", p.SoftMaxChapterMinutes)
	p.HardMaxChapterMinutes = intConfig(cfg, "hard_max_chapter_minutes", p.HardMaxChapterMinutes)
	p.AtomizationMinParentSeconds = intConfig(cfg, "atomization_min_parent_seconds", p.AtomizationMinParentSeconds)
	p.MaxChaptersPerParent = intConfig(cfg, "max_chapters_per_parent", p.MaxChaptersPerParent)
	p.HighConfidenceThreshold = floatConfig(cfg, "high_confidence_threshold", p.HighConfidenceThreshold)
	p.ChapteringMode = stringConfig(cfg, "chaptering_mode", p.ChapteringMode)
	p.PreferredPlaybackRendition = stringConfig(cfg, "preferred_playback_rendition", p.PreferredPlaybackRendition)
	p.FallbackPlaybackRendition = stringConfig(cfg, "fallback_playback_rendition", p.FallbackPlaybackRendition)
	return p
}

func atomizationPolicyToMap(p atomizationPolicy) map[string]interface{} {
	return map[string]interface{}{
		"chaptering_enabled":             p.ChapteringEnabled,
		"auto_publish_high_confidence":   p.AutoPublishHighConfidence,
		"parent_feed_visible":            p.ParentFeedVisible,
		"preserve_video":                 p.PreserveVideo,
		"remove_sponsor_segments":        p.RemoveSponsorSegments,
		"min_chapter_minutes":            p.MinChapterMinutes,
		"min_feed_unit_seconds":          p.MinFeedUnitSeconds,
		"soft_max_chapter_minutes":       p.SoftMaxChapterMinutes,
		"hard_max_chapter_minutes":       p.HardMaxChapterMinutes,
		"atomization_min_parent_seconds": p.AtomizationMinParentSeconds,
		"max_chapters_per_parent":        p.MaxChaptersPerParent,
		"chaptering_mode":                p.ChapteringMode,
		"high_confidence_threshold":      p.HighConfidenceThreshold,
		"preferred_playback_rendition":        p.PreferredPlaybackRendition,
		"fallback_playback_rendition":         p.FallbackPlaybackRendition,
		"audio_only_allowed":                  p.AudioOnlyAllowed,
		"keep_parent_media_after_atomization": p.KeepParentMediaAfterAtomization,
	}
}

func validateAtomizationPolicy(p atomizationPolicy) atomizationPolicy {
	if p.MinFeedUnitSeconds < podsMinDurationSec {
		p.MinFeedUnitSeconds = podsMinDurationSec
	}
	if p.AtomizationMinParentSeconds < atomizationMinParentDurationSec {
		p.AtomizationMinParentSeconds = atomizationMinParentDurationSec
	}
	if p.HardMaxChapterMinutes <= 0 || p.HardMaxChapterMinutes*60 > podsHardMaxDurationSec {
		p.HardMaxChapterMinutes = podsHardMaxDurationSec / 60
	}
	if p.SoftMaxChapterMinutes <= 0 || p.SoftMaxChapterMinutes > p.HardMaxChapterMinutes {
		p.SoftMaxChapterMinutes = 30
	}
	if p.MinChapterMinutes <= 0 {
		p.MinChapterMinutes = 5
	}
	if p.MaxChaptersPerParent <= 0 {
		p.MaxChaptersPerParent = 5
	}
	if p.HighConfidenceThreshold <= 0 || p.HighConfidenceThreshold > 1 {
		p.HighConfidenceThreshold = 0.82
	}
	if strings.TrimSpace(p.ChapteringMode) == "" {
		p.ChapteringMode = "contextual"
	}
	if strings.TrimSpace(p.PreferredPlaybackRendition) == "" {
		p.PreferredPlaybackRendition = "hls"
	}
	if strings.TrimSpace(p.FallbackPlaybackRendition) == "" {
		p.FallbackPlaybackRendition = "mp4"
	}
	return p
}

func boolConfig(cfg map[string]interface{}, key string, fallback bool) bool {
	if v, ok := cfg[key].(bool); ok {
		return v
	}
	return fallback
}

func intConfig(cfg map[string]interface{}, key string, fallback int) int {
	switch v := cfg[key].(type) {
	case float64:
		if v > 0 {
			return int(v)
		}
	case int:
		if v > 0 {
			return v
		}
	}
	return fallback
}

func floatConfig(cfg map[string]interface{}, key string, fallback float64) float64 {
	if v, ok := cfg[key].(float64); ok && v > 0 {
		return v
	}
	return fallback
}

func stringConfig(cfg map[string]interface{}, key, fallback string) string {
	if v, ok := cfg[key].(string); ok && strings.TrimSpace(v) != "" {
		return strings.TrimSpace(v)
	}
	return fallback
}

// durationBucketSQLExpr is the SQL mirror of durationBucketLabel (and of the
// stage-3 backfill migration): nearest of 5/10/15/20/30/40 minutes, suffixed "m".
// Used by bulk updates that flip rows into feed units so the bucket-at-write
// invariant holds without loading each row.
const durationBucketSQLExpr = `CASE WHEN content_items.duration_sec IS NULL THEN content_items.duration_bucket ELSE (
	SELECT v.bucket::text || 'm'
	FROM (VALUES (5), (10), (15), (20), (30), (40)) AS v(bucket)
	ORDER BY ABS(ROUND(content_items.duration_sec::numeric / 60.0) - v.bucket), v.bucket
	LIMIT 1
) END`

func durationBucketLabel(ms int) string {
	minutes := int(math.Round(float64(ms) / 60000.0))
	buckets := []int{5, 10, 15, 20, 30, 40}
	best := buckets[0]
	bestDelta := math.Abs(float64(minutes - best))
	for _, b := range buckets[1:] {
		if d := math.Abs(float64(minutes - b)); d < bestDelta {
			best = b
			bestDelta = d
		}
	}
	return strconv.Itoa(best) + "m"
}

func minFeedUnitMs(policy atomizationPolicy) int {
	seconds := policy.MinFeedUnitSeconds
	if seconds <= 0 {
		seconds = podsMinDurationSec
	}
	return seconds * 1000
}

func sourceForItem(db *gorm.DB, item *models.ContentItem) *models.ContentSource {
	if item.SourceFeedURL == nil || strings.TrimSpace(*item.SourceFeedURL) == "" {
		return nil
	}
	var source models.ContentSource
	if err := db.Where("tenant_id = ? AND feed_url = ?", item.TenantID, *item.SourceFeedURL).First(&source).Error; err != nil {
		return nil
	}
	return &source
}

type effectiveAtomizationPolicy struct {
	Policy         atomizationPolicy
	PolicySource   string
	DisabledReason *string
}

func atomizationPolicyForItem(db *gorm.DB, item *models.ContentItem) atomizationPolicy {
	return effectiveAtomizationPolicyForItem(db, item).Policy
}

func effectiveAtomizationPolicyForItem(db *gorm.DB, item *models.ContentItem) effectiveAtomizationPolicy {
	base := validateAtomizationPolicy(policyFromModel(getOrCreateMediaAtomizationPolicy(db, item.TenantID)))
	return resolveEffectiveMediaPolicy(item, sourceForItem(db, item), base, "tenant")
}

func readOnlyEffectiveMediaPolicy(db *gorm.DB, item *models.ContentItem) (effectiveAtomizationPolicy, error) {
	policy := models.DefaultMediaAtomizationPolicy(item.TenantID)
	origin := "code_default"
	err := db.Where("tenant_id=?", item.TenantID).First(&policy).Error
	if err == nil {
		origin = "tenant"
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return effectiveAtomizationPolicy{}, err
	}
	var source *models.ContentSource
	if item.SourceFeedURL != nil && strings.TrimSpace(*item.SourceFeedURL) != "" {
		var row models.ContentSource
		err := db.Where("tenant_id=? AND feed_url=?", item.TenantID, *item.SourceFeedURL).First(&row).Error
		if err == nil {
			source = &row
		} else if !errors.Is(err, gorm.ErrRecordNotFound) {
			return effectiveAtomizationPolicy{}, err
		}
	}
	return resolveEffectiveMediaPolicy(item, source, validateAtomizationPolicy(policyFromModel(policy)), origin), nil
}

func resolveEffectiveMediaPolicy(item *models.ContentItem, source *models.ContentSource, base atomizationPolicy, sourceName string) effectiveAtomizationPolicy {
	if source != nil {
		cfg, _ := parseSourceAPIConfig(source.APIConfig)
		hasOverride := false
		for key := range atomizationPolicyToMap(base) {
			if _, ok := cfg[key]; ok {
				hasOverride = true
				break
			}
		}
		if hasOverride {
			base = validateAtomizationPolicy(applyAtomizationPolicyConfig(base, cfg))
			sourceName = "source"
		}
	}
	override := atomizationOverrideInherit
	if item.AtomizationOverride != nil && strings.TrimSpace(*item.AtomizationOverride) != "" {
		override = strings.TrimSpace(*item.AtomizationOverride)
	}
	if override == atomizationOverrideDisabled {
		reason := "Episode atomization is disabled by admin override."
		if item.AtomizationOverrideReason != nil && strings.TrimSpace(*item.AtomizationOverrideReason) != "" {
			reason = strings.TrimSpace(*item.AtomizationOverrideReason)
		}
		base.ChapteringEnabled = false
		return effectiveAtomizationPolicy{Policy: base, PolicySource: "episode", DisabledReason: &reason}
	}
	if override == atomizationOverrideEnabled {
		base.ChapteringEnabled = true
		return effectiveAtomizationPolicy{Policy: base, PolicySource: "episode"}
	}
	if !base.ChapteringEnabled {
		reason := "Atomization is disabled by " + sourceName + " policy."
		return effectiveAtomizationPolicy{Policy: base, PolicySource: sourceName, DisabledReason: &reason}
	}
	return effectiveAtomizationPolicy{Policy: base, PolicySource: sourceName}
}

type atomizationInputResponse struct {
	Item             map[string]interface{} `json:"item"`
	Policy           atomizationPolicy      `json:"policy"`
	EffectivePolicy  atomizationPolicy      `json:"effective_policy"`
	PolicySource     string                 `json:"policy_source"`
	DisabledReason   *string                `json:"atomization_disabled_reason,omitempty"`
	ManualRequested  bool                   `json:"manual_requested"`
	Transcript       *studioTranscriptDTO   `json:"transcript,omitempty"`
	Segments         []segmentData          `json:"segments"`
	SponsorSegments  []sponsorSegment       `json:"sponsor_segments,omitempty"`
	ExistingChapters []studioChapterDTO     `json:"existing_chapters"`
	ProviderChapters json.RawMessage        `json:"provider_chapters"`
	BucketDemand     map[string]float64     `json:"bucket_demand,omitempty"`
}

// computeDurationBucketDeficits returns a normalized 0..1 deficit score per
// standard duration bucket ("5","10","15","20","30","40") based on the tenant's
// currently visible feed inventory. Starved shelves (e.g. 30m/40m with 0 items)
// score 1.0 while the most populated shelf scores 0.0, allowing the chapter
// grouping optimizer to naturally steer long episodes toward under-served durations.
func computeDurationBucketDeficits(db *gorm.DB, tenantID string) map[string]float64 {
	if db == nil {
		return nil
	}
	buckets := []string{"5", "10", "15", "20", "30", "40"}
	type bucketCountRow struct {
		Bucket string `gorm:"column:bucket"`
		Count  int64  `gorm:"column:count"`
	}
	var rows []bucketCountRow
	if err := db.Model(&models.ContentItem{}).
		Select("duration_bucket AS bucket, COUNT(*) AS count").
		Where("tenant_id = ? AND is_feed_unit = TRUE AND feed_visibility = 'visible' AND status = ? AND type IN ? AND duration_bucket IS NOT NULL",
			tenantID, models.ContentStatusReady, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Group("duration_bucket").
		Scan(&rows).Error; err != nil {
		return nil
	}
	counts := make(map[string]int64, len(buckets))
	var maxCount int64
	for _, r := range rows {
		b := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(r.Bucket), "m"))
		counts[b] += r.Count
		if counts[b] > maxCount {
			maxCount = counts[b]
		}
	}
	if maxCount == 0 {
		return nil
	}
	deficits := make(map[string]float64, len(buckets))
	for _, b := range buckets {
		ratio := float64(counts[b]) / float64(maxCount)
		deficit := 1.0 - ratio
		if deficit < 0 {
			deficit = 0
		}
		if deficit > 1 {
			deficit = 1
		}
		deficits[b] = math.Round(deficit*1000) / 1000
	}
	return deficits
}

func InternalListAtomizationCandidates(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": schema.Message, "schema_status": schema})
		return
	}
	tenantID := strings.TrimSpace(c.DefaultQuery("tenant_id", "default"))
	limit := boundedLimit(c.Query("limit"), 25, 100)

	type candidateRow struct {
		ID                  string  `json:"id"`
		TenantID            string  `json:"tenant_id"`
		Type                string  `json:"type"`
		Title               *string `json:"title"`
		Excerpt             *string `json:"excerpt"`
		BodyText            *string `json:"body_text"`
		SourceName          *string `json:"source_name"`
		DurationSec         *int    `json:"duration_sec"`
		ChapteringStatus    *string `json:"chaptering_status"`
		TranscriptID        *string `json:"transcript_id"`
		ExistingChildCount  int64   `json:"existing_child_count"`
		MediaURL            *string `json:"media_url"`
		ThumbnailURL        *string `json:"thumbnail_url"`
		AtomizationOverride *string `json:"atomization_override"`
	}
	rows := []candidateRow{}
	if err := db.Raw(`
		SELECT p.public_id::text AS id, p.tenant_id, p.type, p.title, p.excerpt, p.body_text, p.source_name,
			p.duration_sec, p.chaptering_status, p.transcript_id::text AS transcript_id,
			COUNT(c.id) AS existing_child_count, p.media_url, p.thumbnail_url, p.atomization_override
		FROM content_items p
		JOIN transcripts t
			ON t.public_id = p.transcript_id
		LEFT JOIN content_sources s
			ON s.tenant_id = p.tenant_id
			AND s.feed_url = p.source_feed_url
		LEFT JOIN content_items c
			ON c.parent_content_item_id = p.public_id
			AND c.tenant_id = p.tenant_id
			AND c.status <> 'ARCHIVED'
			WHERE p.tenant_id = ?
				AND p.type IN ('VIDEO','PODCAST')
				AND p.parent_content_item_id IS NULL
				AND p.media_url IS NOT NULL AND p.media_url <> ''
				AND p.transcript_id IS NOT NULL
				AND (
					(jsonb_typeof(t.segments) = 'array' AND jsonb_array_length(t.segments) > 0)
					OR (jsonb_typeof(t.word_timestamps) = 'array' AND jsonb_array_length(t.word_timestamps) > 0)
				)
				AND p.duration_sec IS NOT NULL
				AND p.duration_sec > ?
				AND COALESCE(p.atomization_override, 'inherit') <> 'disabled'
				AND (
					COALESCE(s.api_config->>'chaptering_enabled', 'true') <> 'false'
					OR COALESCE(p.atomization_override, 'inherit') = 'enabled'
				)
				AND p.status = 'READY'
				AND COALESCE(p.storage_state, 'hot') NOT IN ('missing', 'recoverable_deleted', 'unrecoverable')
				AND NOT EXISTS (
					SELECT 1 FROM transcription_jobs tj
					WHERE tj.content_item_id = p.public_id
						AND tj.status IN ('queued','running')
						AND tj.canceled = false
				)
				AND (
					COALESCE(p.chaptering_status, 'unstarted') NOT IN (
						'planning','cutting','renditions','children','embedding','embedding_pending',
						'completed','needs_review','published','archived'
					)
					OR (
						COALESCE(p.chaptering_status, 'unstarted') IN (
							'planning','cutting','renditions','children','embedding','embedding_pending'
						)
						AND p.updated_at < NOW() - INTERVAL '2 hours'
					)
				)
			GROUP BY p.public_id, p.tenant_id, p.type, p.title, p.excerpt, p.body_text, p.source_name, p.duration_sec, p.chaptering_status, p.transcript_id, p.media_url, p.thumbnail_url, p.atomization_override, p.updated_at
			HAVING COUNT(c.id) = 0
			ORDER BY
				CASE WHEN p.duration_sec IS NOT NULL AND p.duration_sec > ? THEN 0 ELSE 1 END,
				p.updated_at ASC
			LIMIT ?`, tenantID, atomizationMinParentDurationSec, atomizationMinParentDurationSec, limit).Scan(&rows).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to list atomization candidates: " + err.Error()})
		return
	}
	rows = filterAtomizationCandidateRows(db, rows)

	transcriptRows := []candidateRow{}
	if err := db.Raw(`
		SELECT p.public_id::text AS id, p.tenant_id, p.type, p.title, p.excerpt, p.body_text, p.source_name,
			p.duration_sec, p.chaptering_status, p.transcript_id::text AS transcript_id,
			COUNT(c.id) AS existing_child_count, p.media_url, p.thumbnail_url, p.atomization_override
		FROM content_items p
		LEFT JOIN content_sources s
			ON s.tenant_id = p.tenant_id
			AND s.feed_url = p.source_feed_url
		LEFT JOIN content_items c
			ON c.parent_content_item_id = p.public_id
			AND c.tenant_id = p.tenant_id
			AND c.status <> 'ARCHIVED'
		WHERE p.tenant_id = ?
			AND p.type IN ('VIDEO','PODCAST')
			AND p.parent_content_item_id IS NULL
			AND p.media_url IS NOT NULL AND p.media_url <> ''
			AND (
				p.transcript_id IS NULL
				OR NOT EXISTS (
					SELECT 1
					FROM transcripts t
					WHERE t.public_id = p.transcript_id
						AND (
							(jsonb_typeof(t.segments) = 'array' AND jsonb_array_length(t.segments) > 0)
							OR (jsonb_typeof(t.word_timestamps) = 'array' AND jsonb_array_length(t.word_timestamps) > 0)
						)
				)
			)
			AND p.duration_sec IS NOT NULL
			AND p.duration_sec > ?
			AND COALESCE(p.atomization_override, 'inherit') <> 'disabled'
			AND (
				COALESCE(s.api_config->>'chaptering_enabled', 'true') <> 'false'
				OR COALESCE(p.atomization_override, 'inherit') = 'enabled'
			)
			AND p.status = 'READY'
			AND COALESCE(p.storage_state, 'hot') NOT IN ('missing', 'recoverable_deleted', 'unrecoverable')
			AND NOT EXISTS (
				SELECT 1 FROM transcription_jobs tj
				WHERE tj.content_item_id = p.public_id
					AND tj.status IN ('queued','running')
					AND tj.canceled = false
			)
			AND COALESCE(p.chaptering_status, 'unstarted') NOT IN (
				'cutting','renditions','children','embedding','embedding_pending',
				'completed','needs_review','published','archived'
			)
		GROUP BY p.public_id, p.tenant_id, p.type, p.title, p.excerpt, p.body_text, p.source_name, p.duration_sec, p.chaptering_status, p.transcript_id, p.media_url, p.thumbnail_url, p.atomization_override, p.updated_at
		HAVING COUNT(c.id) = 0
		ORDER BY p.updated_at ASC
		LIMIT ?`, tenantID, atomizationMinParentDurationSec, limit).Scan(&transcriptRows).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to list atomization transcript candidates: " + err.Error()})
		return
	}
	transcriptRows = filterAtomizationCandidateRows(db, transcriptRows)

	c.JSON(http.StatusOK, gin.H{"items": rows, "transcript_candidates": transcriptRows})
}

func filterAtomizationCandidateRows[T interface{}](db *gorm.DB, rows []T) []T {
	filtered := make([]T, 0, len(rows))
	for _, row := range rows {
		raw, _ := json.Marshal(row)
		var probe struct {
			ID string `json:"id"`
		}
		if json.Unmarshal(raw, &probe) != nil || strings.TrimSpace(probe.ID) == "" {
			continue
		}
		id, err := uuid.Parse(probe.ID)
		if err != nil {
			continue
		}
		var item models.ContentItem
		if err := db.Where("public_id = ?", id).First(&item).Error; err != nil {
			continue
		}
		effective := effectiveAtomizationPolicyForItem(db, &item)
		if effective.Policy.ChapteringEnabled {
			filtered = append(filtered, row)
		}
	}
	return filtered
}

func InternalGetAtomizationInput(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid id"})
		return
	}
	var item models.ContentItem
	if err := db.Where("public_id = ?", id).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Content not found"})
		return
	}
	if item.Type != models.ContentTypeVideo && item.Type != models.ContentTypePodcast {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Atomization only applies to VIDEO/PODCAST items"})
		return
	}
	if item.DurationSec == nil || *item.DurationSec <= atomizationMinParentDurationSec {
		c.JSON(http.StatusConflict, gin.H{"error": "Atomization only applies to media longer than 40 minutes"})
		return
	}
	effective := effectiveAtomizationPolicyForItem(db, &item)
	policy := effective.Policy
	// Atomization is a generation-recovery workflow. It may only cut from an
	// immutable source manifest, never a mutable playback URL or storage scan.
	var sourceManifest models.MediaArtifactManifest
	if err := db.Where("tenant_id=? AND content_item_id=? AND artifact_role='source' AND state IN ?", item.TenantID, item.PublicID, []string{"verified", "active"}).Order("created_at DESC").First(&sourceManifest).Error; err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": "Atomization requires a verified source manifest"})
		return
	}
	var transcript *models.Transcript
	if item.TranscriptID != nil {
		var t models.Transcript
		if err := db.Where("public_id = ?", *item.TranscriptID).First(&t).Error; err == nil {
			transcript = &t
		}
	}
	segments := []segmentData{}
	var transcriptDTO *studioTranscriptDTO
	existing := []studioChapterDTO{}
	providerChapters := json.RawMessage("[]")
	if transcript != nil {
		if len(transcript.Chapters) > 0 {
			providerChapters = json.RawMessage(transcript.Chapters)
		}
		segments = extractSegments(transcript)
		dto := mapStudioTranscript(transcript)
		transcriptDTO = &dto
		existing = chaptersToDTO(loadOrSeedChapters(db, item.TenantID, transcript), durationMs(&item))
	}
	var meta struct {
		SponsorSegments []sponsorSegment `json:"sponsor_segments"`
	}
	if len(item.Metadata) > 0 {
		_ = json.Unmarshal(item.Metadata, &meta)
	}
	c.JSON(http.StatusOK, atomizationInputResponse{
		Item: map[string]interface{}{
			"id": item.PublicID.String(), "tenant_id": item.TenantID, "type": item.Type,
			"title": item.Title, "source": item.Source, "source_name": item.SourceName,
			"source_feed_url": item.SourceFeedURL, "media_url": item.MediaURL,
			"thumbnail_url": item.ThumbnailURL, "duration_sec": item.DurationSec,
			"original_url": item.OriginalURL, "published_at": item.PublishedAt,
			"has_video": item.HasVideo, "playback_url": item.PlaybackURL,
			"fallback_playback_url": item.FallbackPlaybackURL,
			"storage_tier":          item.StorageTier, "media_version": item.MediaVersion,
			"source_manifest_id": sourceManifest.PublicID.String(), "source_manifest_url": sourceManifest.PublicURL,
			"source_manifest_key": sourceManifest.ObjectKey, "source_manifest_content_type": sourceManifest.ContentType,
			"source_manifest_storage_tier": sourceManifest.StorageTier,
			"media_suitability":            item.MediaSuitability, "media_suitability_confidence": item.MediaSuitabilityConfidence,
		},
		Policy: policy, EffectivePolicy: policy, PolicySource: effective.PolicySource,
		DisabledReason:  effective.DisabledReason,
		ManualRequested: item.ManualAtomizationRequestedAt != nil,
		Transcript:      transcriptDTO, Segments: segments,
		SponsorSegments: meta.SponsorSegments, ExistingChapters: existing,
		ProviderChapters: providerChapters,
		BucketDemand:     computeDurationBucketDeficits(db, item.TenantID),
	})
}

type atomizationChapterRequest struct {
	Title                 string   `json:"title"`
	Summary               *string  `json:"summary"`
	StartMs               int      `json:"start_ms"`
	EndMs                 int      `json:"end_ms"`
	Confidence            *float64 `json:"confidence"`
	ContextLabel          *string  `json:"context_label"`
	BoundaryReason        *string  `json:"boundary_reason"`
	MergedShortProvenance bool     `json:"merged_short_provenance"`
	StandaloneScore       *float64 `json:"standalone_score"`
	ContainsSponsorIntro  bool     `json:"contains_sponsor_intro"`
	NeedsReviewReason     *string  `json:"needs_review_reason"`
	// Stage 6 (S4/S5): Aggregation emits the review-reason code(s) it used. When
	// absent (older Aggregation, manual paths) CMS derives them from the fields.
	NeedsReviewCode     *string                  `json:"needs_review_code"`
	NeedsReviewCodes    []string                 `json:"needs_review_codes"`
	HookScore           *float64                 `json:"hook_score"`
	HookType            *string                  `json:"hook_type"`
	HookPayoffSec       *int                     `json:"hook_payoff_sec"`
	CommentAnchorCount  int                      `json:"comment_anchor_count"`
	CommentAnchors      []map[string]interface{} `json:"comment_anchors"`
	HookAuditVersion    *string                  `json:"hook_audit_version"`
	MediaURL            *string                  `json:"media_url"`
	ThumbnailURL        *string                  `json:"thumbnail_url"`
	FileSizeBytes       int64                    `json:"file_size_bytes"`
	PlaybackURL         *string                  `json:"playback_url"`
	PlaybackType        *string                  `json:"playback_type"`
	FallbackPlaybackURL *string                  `json:"fallback_playback_url"`
	HasVideo            *bool                    `json:"has_video"`
	MediaRenditions     []map[string]interface{} `json:"media_renditions"`
	TranscriptSegments  []segmentData            `json:"transcript_segments"`
	TranscriptText      string                   `json:"transcript_text"`
}

type saveAtomizationPlanRequest struct {
	Chapters []atomizationChapterRequest `json:"chapters"`
}

func checkAtomizationLifecycle(tx *gorm.DB, parent models.ContentItem) error {
	return checkAtomizationItemsLifecycle(tx, parent)
}

func atomizationLifecycleResource(item models.ContentItem) lifecycle.Resource {
	sourceID := "-"
	if item.ContentSourceID != nil {
		sourceID = item.ContentSourceID.String()
	}
	return lifecycle.Resource{Type: lifecycle.ResourceItem, Key: "pods/" + sourceID + "/" + item.PublicID.String()}
}

func checkAtomizationItemsLifecycle(tx *gorm.DB, items ...models.ContentItem) error {
	if len(items) == 0 {
		return errors.New("atomization lifecycle check requires at least one content item")
	}
	tenant := strings.TrimSpace(items[0].TenantID)
	resources := make([]lifecycle.Resource, 0, len(items))
	seen := make(map[lifecycle.Resource]bool, len(items))
	for _, item := range items {
		if item.TenantID != tenant || item.PublicID == uuid.Nil {
			return errors.New("atomization lifecycle items must belong to one tenant and have public IDs")
		}
		resource := atomizationLifecycleResource(item)
		if !seen[resource] {
			seen[resource] = true
			resources = append(resources, resource)
		}
	}
	if err := lifecycle.CheckResources(tx, tenant, resources, lifecycle.PhaseSourceDispatch); err != nil {
		return err
	}
	if err := lifecycle.CheckResources(tx, tenant, resources, lifecycle.PhaseContentWrite); err != nil {
		return err
	}
	// CheckResources takes the complete, sorted lock set; the scope checks below
	// add restart-stable source-intake pauses to the same transaction.
	seenScopes := make(map[string]bool, len(items))
	for _, item := range items {
		sourceID := ""
		if item.ContentSourceID != nil {
			sourceID = item.ContentSourceID.String()
		}
		scope := lifecycle.Scope{TenantID: tenant, Lane: "pods", SourceID: sourceID, ItemID: item.PublicID.String()}
		key := sourceID + "/" + item.PublicID.String()
		if seenScopes[key] {
			continue
		}
		seenScopes[key] = true
		if err := lifecycle.Check(tx, scope, lifecycle.PhaseSourceDispatch); err != nil {
			return err
		}
	}
	return nil
}

func checkAtomizationFamilyLifecycle(tx *gorm.DB, parent models.ContentItem) error {
	items := []models.ContentItem{parent}
	var children []models.ContentItem
	if err := tx.Select("tenant_id", "public_id", "content_source_id").Where("tenant_id = ? AND parent_content_item_id = ?", parent.TenantID, parent.PublicID).Order("public_id ASC").Find(&children).Error; err != nil {
		return fmt.Errorf("read atomization child lifecycle scope: %w", err)
	}
	items = append(items, children...)
	return checkAtomizationItemsLifecycle(tx, items...)
}

func InternalSaveAtomizationPlan(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	item, transcript, ok := loadAtomizationParent(c, db)
	if !ok {
		return
	}
	var req saveAtomizationPlanRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request"})
		return
	}
	policy := atomizationPolicyForItem(db, item)
	rows := chaptersFromAtomizationRequest(item.TenantID, transcript.PublicID, req.Chapters, policy)
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := checkAtomizationFamilyLifecycle(tx, *item); err != nil {
			return err
		}
		var current models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id=? AND public_id=?", item.TenantID, item.PublicID).First(&current).Error; err != nil {
			return err
		}
		if !current.UpdatedAt.Equal(item.UpdatedAt) {
			return errors.New("atomization parent changed; refresh the review plan")
		}
		if err := tx.Where("transcript_id = ? AND tenant_id = ? AND source = ?", transcript.PublicID, item.TenantID, models.ChapterSourceDerived).
			Delete(&models.Chapter{}).Error; err != nil {
			return err
		}
		if len(rows) > 0 {
			if err := tx.Create(&rows).Error; err != nil {
				return err
			}
		}
		status := "planned"
		current.ChapteringStatus = &status
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		*item = current
		return nil
	}); err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		if strings.Contains(err.Error(), "refresh the review plan") {
			c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "ATOMIZATION_PLAN_STALE"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to save atomization plan"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"chapters": chaptersToDTO(rows, durationMs(item))})
}

// deriveStudioReviewCodes normalizes a chapter's review flags into the stage-6
// code taxonomy (S4/S5). It matches the exact free-text constants Aggregation
// emits (substring, so joined multi-reason strings resolve to every code), plus
// structural signals (sponsor flag, merged-short boundary, low confidence). The
// same rules run in the migration backfill so live and historical rows agree.
func deriveStudioReviewCodes(reason *string, mergedShortProvenance bool, confidence *float64, containsSponsor bool, highConfThreshold float64) (*string, []string) {
	codes := make([]string, 0, 3)
	add := func(code string) { codes = append(codes, code) }

	if containsSponsor {
		add(models.StudioReviewCodeSponsorIntro)
	}
	r := ""
	if reason != nil {
		r = *reason
	}
	if strings.Contains(r, "planner returned no usable chapters") {
		add(models.StudioReviewCodePlannerFallback)
	}
	if confidence != nil && *confidence < highConfThreshold {
		add(models.StudioReviewCodeLowConfidence)
	}
	if mergedShortProvenance {
		add(models.StudioReviewCodeMergedShort)
	}
	if strings.Contains(r, "cannot merge without exceeding hard max") {
		add(models.StudioReviewCodeShortUnmergeable)
	}
	if strings.Contains(r, "below the 4:30 minimum feed duration") {
		add(models.StudioReviewCodeBelowMin)
	}
	if strings.Contains(r, "exceeds hard maximum duration") {
		add(models.StudioReviewCodeAboveHardMax)
	}
	if len(codes) == 0 {
		return nil, nil
	}
	primary := models.StudioReviewPrimaryCode(codes)
	return &primary, codes
}

// applyStudioReviewCodes accepts emitted taxonomy only as evidence, then unions
// it with CMS-derivable facts. Structural merge authority is fail-closed: an
// emitted merged_short without deterministic provenance is discarded.
func applyStudioReviewCodes(ch *models.Chapter, emittedPrimary *string, emittedCodes []string, highConfThreshold float64) {
	_, derived := deriveStudioReviewCodes(ch.NeedsReviewReason, ch.MergedShortProvenance, ch.Confidence, ch.ContainsSponsorIntro, highConfThreshold)
	known := map[string]bool{
		models.StudioReviewCodeSponsorIntro: true, models.StudioReviewCodePlannerFallback: true,
		models.StudioReviewCodeLowConfidence: true, models.StudioReviewCodeMergedShort: true,
		models.StudioReviewCodeBelowMin: true, models.StudioReviewCodeAboveHardMax: true,
		models.StudioReviewCodeShortUnmergeable: true,
	}
	seen := map[string]bool{}
	codes := make([]string, 0, len(derived)+len(emittedCodes))
	add := func(code string) {
		if !known[code] || (code == models.StudioReviewCodeMergedShort && !ch.MergedShortProvenance) || seen[code] {
			return
		}
		seen[code] = true
		codes = append(codes, code)
	}
	for _, code := range derived {
		add(code)
	}
	for _, code := range emittedCodes {
		add(strings.TrimSpace(code))
	}
	if len(codes) == 0 {
		ch.NeedsReviewCode, ch.NeedsReviewCodes = nil, nil
		return
	}
	primary := models.StudioReviewPrimaryCode(codes)
	ch.NeedsReviewCode, ch.NeedsReviewCodes = &primary, codes
}

func chaptersFromAtomizationRequest(tenantID string, transcriptID uuid.UUID, chapters []atomizationChapterRequest, policy atomizationPolicy) []models.Chapter {
	rows := make([]models.Chapter, 0, len(chapters))
	for _, ch := range chapters {
		title := strings.TrimSpace(ch.Title)
		if title == "" || ch.EndMs <= ch.StartMs {
			continue
		}
		conf := 0.0
		if ch.Confidence != nil {
			conf = *ch.Confidence
		}
		needsReviewReason := ch.NeedsReviewReason
		if needsReviewReason == nil && ch.EndMs-ch.StartMs < minFeedUnitMs(policy) {
			reason := "Chapter is below the 4:30 minimum feed duration."
			needsReviewReason = &reason
		}
		if needsReviewReason == nil && ch.EndMs-ch.StartMs > policy.HardMaxChapterMinutes*60_000 {
			reason := "Chapter exceeds hard maximum duration."
			needsReviewReason = &reason
		}
		status := chapterStatusReview
		if policy.AutoPublishHighConfidence && conf >= policy.HighConfidenceThreshold && needsReviewReason == nil {
			status = chapterStatusPublished
		}
		bucket := durationBucketLabel(ch.EndMs - ch.StartMs)
		end := ch.EndMs
		var anchorsJSON datatypes.JSON
		if len(ch.CommentAnchors) > 0 {
			if raw, err := json.Marshal(ch.CommentAnchors); err == nil {
				anchorsJSON = raw
			}
		}
		var hookType *string
		if ch.HookType != nil && models.IsValidChapterHookType(strings.TrimSpace(*ch.HookType)) {
			ht := strings.TrimSpace(*ch.HookType)
			hookType = &ht
		}
		anchorCount := ch.CommentAnchorCount
		if anchorCount < len(ch.CommentAnchors) {
			anchorCount = len(ch.CommentAnchors)
		}
		row := models.Chapter{
			TranscriptID: transcriptID, TenantID: tenantID, Title: title, Summary: ch.Summary,
			StartMs: ch.StartMs, EndMs: &end, Source: models.ChapterSourceDerived,
			Status: status, Confidence: ch.Confidence, ContextLabel: ch.ContextLabel,
			BoundaryReason: ch.BoundaryReason, StandaloneScore: ch.StandaloneScore,
			MergedShortProvenance: ch.MergedShortProvenance,
			ContainsSponsorIntro:  ch.ContainsSponsorIntro, NeedsReviewReason: needsReviewReason,
			DurationBucket:     &bucket,
			HookScore:          ch.HookScore,
			HookType:           hookType,
			HookPayoffSec:      ch.HookPayoffSec,
			CommentAnchorCount: anchorCount,
			CommentAnchors:     anchorsJSON,
			HookAuditVersion:   ch.HookAuditVersion,
		}
		applyStudioReviewCodes(&row, ch.NeedsReviewCode, ch.NeedsReviewCodes, policy.HighConfidenceThreshold)
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool { return rows[i].StartMs < rows[j].StartMs })
	return rows
}

type createAtomizedChildrenRequest struct {
	Chapters     []atomizationChapterRequest     `json:"chapters"`
	ContentStage *contentStageCorrelationRequest `json:"content_stage,omitempty"`
}

type reportAtomizationRunRequest struct {
	RunID        *string `json:"run_id"`
	Status       string  `json:"status"`
	Phase        string  `json:"phase"`
	ChildCount   *int    `json:"child_count"`
	ReviewCount  *int    `json:"review_count"`
	ErrorMessage *string `json:"error_message"`
	Trigger      *string `json:"trigger"`
	RequestedBy  *string `json:"requested_by"`
}

func InternalCreateAtomizedChildren(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	parent, transcript, ok := loadAtomizationParent(c, db)
	if !ok {
		return
	}
	var req createAtomizedChildrenRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request"})
		return
	}
	if req.ContentStage != nil {
		c.JSON(http.StatusConflict, gin.H{"code": "generation_finalization_required", "error": "Durable atomization must finalize its immutable generation"})
		return
	}
	if err := requireNormalStageCorrelation(db, *parent, models.ContentStagePodsAtomization, req.ContentStage, false); err != nil {
		c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
		return
	}
	policy := atomizationPolicyForItem(db, parent)
	children := []map[string]interface{}{}
	expectedParentUpdatedAt := parent.UpdatedAt
	err := db.Transaction(func(tx *gorm.DB) error {
		if err := checkAtomizationFamilyLifecycle(tx, *parent); err != nil {
			return err
		}
		var currentParent models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND public_id = ?", parent.TenantID, parent.PublicID).First(&currentParent).Error; err != nil {
			return err
		}
		if !currentParent.UpdatedAt.Equal(expectedParentUpdatedAt) {
			return errAtomizationParentChanged
		}
		*parent = currentParent
		var stageRequest models.ContentStageRequest
		var stageAttempt models.ContentStageAttempt
		if req.ContentStage != nil {
			var err error
			stageRequest, stageAttempt, err = contentstage.AuthorizeWriteback(tx, parent.PublicID, req.ContentStage.correlation(), models.ContentStagePodsAtomization)
			if err != nil {
				return err
			}
		}
		if !policy.ParentFeedVisible {
			parent.IsFeedUnit = false
			parent.FeedVisibility = feedVisibilityHidden
		}
		status := "processing"
		parent.ChapteringStatus = &status
		if err := tx.Save(parent).Error; err != nil {
			return err
		}
		if err := tx.Model(&models.ContentItem{}).
			Where("tenant_id = ? AND parent_content_item_id = ?", parent.TenantID, parent.PublicID).
			Updates(map[string]interface{}{
				"status":            models.ContentStatusArchived,
				"feed_visibility":   feedVisibilityHidden,
				"is_feed_unit":      false,
				"chaptering_status": "archived",
			}).Error; err != nil {
			return err
		}
		for i, ch := range req.Chapters {
			child, err := upsertAtomizedChild(tx, parent, transcript, ch, i, policy, "")
			if err != nil {
				return err
			}
			deliveryMode, err := contentstage.DeliveryMode(tx, child.TenantID, child.Type)
			if err != nil {
				return err
			}
			children = append(children, map[string]interface{}{"id": child.PublicID.String(), "status": child.Status, "feed_visibility": child.FeedVisibility, "delivery_mode": deliveryMode})
		}
		final := "completed"
		if hasReviewChapters(req.Chapters, policy) {
			final = "needs_review"
		}
		parent.ChapteringStatus = &final
		if err := tx.Save(parent).Error; err != nil {
			return err
		}
		if req.ContentStage != nil {
			childIDs := make([]string, 0, len(children))
			for _, child := range children {
				if id, ok := child["id"].(string); ok {
					childIDs = append(childIDs, id)
				}
			}
			return contentstage.RecordPersistence(tx, stageRequest, stageAttempt, req.ContentStage.correlation(), models.ContentStageOwnerAggregationPods, strings.Join(childIDs, ","), map[string]any{"child_ids": childIDs, "child_count": len(childIDs)})
		}
		return nil
	})
	if err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		if errors.Is(err, errAtomizationParentChanged) {
			c.JSON(http.StatusConflict, gin.H{"error": err.Error(), "code": "ATOMIZATION_PARENT_STALE"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to create atomized children: " + err.Error()})
		return
	}
	c.JSON(http.StatusOK, gin.H{"children": children})
}

func InternalReportAtomizationRun(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	parentID, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid parent id"})
		return
	}
	var parent models.ContentItem
	if err := db.Where("public_id = ?", parentID).First(&parent).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Parent content not found"})
		return
	}
	var req reportAtomizationRunRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid request"})
		return
	}
	status := strings.TrimSpace(req.Status)
	phase := strings.TrimSpace(req.Phase)
	if status == "" || phase == "" {
		c.JSON(http.StatusBadRequest, gin.H{"error": "status and phase are required"})
		return
	}
	now := time.Now().UTC()
	run := models.MediaAtomizationRun{}
	err = db.Transaction(func(tx *gorm.DB) error {
		if err := checkAtomizationFamilyLifecycle(tx, parent); err != nil {
			return err
		}
		// Serialize by parent before touching run rows (including FK locks).
		// Taking run/FK locks first and upgrading the parent afterward can
		// deadlock with concurrent reports or child persistence.
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND public_id = ?", parent.TenantID, parent.PublicID).First(&parent).Error; err != nil {
			return err
		}
		if req.RunID != nil {
			if id, parseErr := uuid.Parse(*req.RunID); parseErr == nil {
				_ = tx.Where("public_id = ? AND parent_content_item_id = ?", id, parent.PublicID).First(&run).Error
			}
		}
		if run.ID == 0 {
			if err := supersedeActiveAtomizationRuns(tx, parent.TenantID, parent.PublicID, nil, now); err != nil {
				return err
			}
			run = models.MediaAtomizationRun{
				TenantID: parent.TenantID, ParentContentItemID: parent.PublicID,
				Status: status, Phase: phase, StartedAt: &now,
			}
		} else {
			run.Status = status
			run.Phase = phase
			if run.StartedAt == nil {
				run.StartedAt = &now
			}
		}
		if req.ChildCount != nil {
			run.ChildCount = *req.ChildCount
		}
		if req.ReviewCount != nil {
			run.ReviewCount = *req.ReviewCount
		}
		run.ErrorMessage = req.ErrorMessage
		if req.Trigger != nil {
			trigger := strings.TrimSpace(*req.Trigger)
			run.Trigger = &trigger
		}
		if req.RequestedBy != nil {
			if requestedBy, parseErr := uuid.Parse(*req.RequestedBy); parseErr == nil {
				run.RequestedBy = &requestedBy
			}
		}
		if status == "completed" || status == "needs_review" || status == "failed" {
			run.CompletedAt = &now
		}
		if err := tx.Save(&run).Error; err != nil {
			return err
		}
		if status == "completed" || status == "needs_review" || status == "failed" {
			if err := supersedeActiveAtomizationRuns(tx, parent.TenantID, parent.PublicID, &run.ID, now); err != nil {
				return err
			}
		}
		parentStatus := parentChapteringStatusFromRun(status, phase)
		// Worker run reports are diagnostic history, not durable readiness.
		// In particular, "completed" means cutting finished, not published.
		var durable int64
		if err := tx.Model(&models.ContentStageRequest{}).Where("tenant_id=? AND content_item_id=? AND processing_generation=? AND stage=?", parent.TenantID, parent.PublicID, parent.ProcessingGeneration, models.ContentStagePodsAtomization).Count(&durable).Error; err != nil {
			return err
		}
		if durable > 0 {
			return nil
		}
		return tx.Model(&models.ContentItem{}).Where("tenant_id = ? AND public_id = ?", parent.TenantID, parent.PublicID).Update("chaptering_status", parentStatus).Error
	})
	if err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "Failed to save atomization run"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"run_id": run.PublicID.String(), "status": run.Status, "phase": run.Phase})
}

func supersedeActiveAtomizationRuns(tx *gorm.DB, tenantID string, parentID uuid.UUID, exceptID *uint, completedAt time.Time) error {
	query := tx.Model(&models.MediaAtomizationRun{}).
		Where("tenant_id = ? AND parent_content_item_id = ? AND status IN ?", tenantID, parentID, []string{"queued", "running"})
	if exceptID != nil {
		query = query.Where("id <> ?", *exceptID)
	}
	return query.Updates(map[string]interface{}{
		"status":        "superseded",
		"completed_at":  completedAt,
		"error_message": nil,
	}).Error
}

func parentChapteringStatusFromRun(status, phase string) string {
	if status == "running" {
		return phase
	}
	return status
}

func hasReviewChapters(chapters []atomizationChapterRequest, policy atomizationPolicy) bool {
	for _, ch := range chapters {
		conf := 0.0
		if ch.Confidence != nil {
			conf = *ch.Confidence
		}
		if conf < policy.HighConfidenceThreshold ||
			ch.NeedsReviewReason != nil ||
			ch.EndMs-ch.StartMs < minFeedUnitMs(policy) ||
			ch.EndMs-ch.StartMs > policy.HardMaxChapterMinutes*60_000 {
			return true
		}
	}
	return false
}

func shouldPublishLinkedChapter(item models.ContentItem) bool {
	return item.ParentContentItemID != nil &&
		(item.FeedVisibility == feedVisibilityVisible ||
			(item.ChapteringStatus != nil && *item.ChapteringStatus == chapterStatusPublished))
}

func loadAtomizationParent(c *gin.Context, db *gorm.DB) (*models.ContentItem, *models.Transcript, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Invalid id"})
		return nil, nil, false
	}
	var item models.ContentItem
	if err := db.Where("public_id = ?", id).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, gin.H{"error": "Content not found"})
		return nil, nil, false
	}
	if item.TranscriptID == nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Parent has no active transcript"})
		return nil, nil, false
	}
	var transcript models.Transcript
	if err := db.Where("public_id = ?", *item.TranscriptID).First(&transcript).Error; err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "Parent transcript not found"})
		return nil, nil, false
	}
	return &item, &transcript, true
}

func resolveAtomizedChapterFileSizeBytes(ch atomizationChapterRequest) int64 {
	if ch.FileSizeBytes > 0 {
		return ch.FileSizeBytes
	}
	var total int64
	for _, rendition := range ch.MediaRenditions {
		switch v := rendition["size_bytes"].(type) {
		case float64:
			if v > 0 {
				total += int64(v)
			}
		case int64:
			if v > 0 {
				total += v
			}
		case int:
			if v > 0 {
				total += int64(v)
			}
		}
	}
	return total
}

func upsertAtomizedChild(tx *gorm.DB, parent *models.ContentItem, parentTranscript *models.Transcript, ch atomizationChapterRequest, idx int, policy atomizationPolicy, generationKey string) (*models.ContentItem, error) {
	if strings.TrimSpace(ch.Title) == "" || ch.EndMs <= ch.StartMs {
		return nil, errors.New("invalid chapter")
	}
	conf := 0.0
	if ch.Confidence != nil {
		conf = *ch.Confidence
	}
	published := policy.AutoPublishHighConfidence &&
		conf >= policy.HighConfidenceThreshold &&
		ch.NeedsReviewReason == nil &&
		ch.EndMs-ch.StartMs >= minFeedUnitMs(policy) &&
		ch.EndMs-ch.StartMs <= policy.HardMaxChapterMinutes*60_000
	status := models.ContentStatusPending
	visibility := feedVisibilityReview
	chapteringStatus := chapterStatusReview
	if published {
		status = models.ContentStatusProcessing
		visibility = feedVisibilityEmbeddingPending
		chapteringStatus = feedVisibilityEmbeddingPending
	}
	durationSec := int(math.Round(float64(ch.EndMs-ch.StartMs) / 1000.0))
	bucket := durationBucketLabel(ch.EndMs - ch.StartMs)
	idempotencyPrefix := "atomized:" + parent.PublicID.String()
	if strings.TrimSpace(generationKey) != "" {
		idempotencyPrefix += ":generation:" + strings.TrimSpace(generationKey)
	}
	idempotency := normalizeIdempotencyKey(idempotencyPrefix + ":" + strconv.Itoa(idx))
	renditionsJSON, _ := json.Marshal(ch.MediaRenditions)
	body := ch.TranscriptText
	if body == "" && len(ch.TranscriptSegments) > 0 {
		parts := make([]string, 0, len(ch.TranscriptSegments))
		for _, seg := range ch.TranscriptSegments {
			if t := strings.TrimSpace(seg.Text); t != "" {
				parts = append(parts, t)
			}
		}
		body = strings.Join(parts, " ")
	}
	title := strings.TrimSpace(ch.Title)
	fileSizeBytes := resolveAtomizedChapterFileSizeBytes(ch)
	item := models.ContentItem{}
	err := tx.Where("tenant_id=? AND idempotency_key = ?", parent.TenantID, idempotency).First(&item).Error
	if err != nil && !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, err
	}
	if errors.Is(err, gorm.ErrRecordNotFound) {
		item = models.ContentItem{
			TenantID: parent.TenantID, Type: parent.Type, Source: parent.Source, Status: status,
			IdempotencyKey: &idempotency, Title: &title, BodyText: &body, Excerpt: ch.Summary,
			Author: parent.Author, SourceName: parent.SourceName, SourceFeedURL: parent.SourceFeedURL,
			OriginalURL: parent.OriginalURL, MediaURL: ch.MediaURL, ThumbnailURL: ch.ThumbnailURL,
			FileSizeBytes: fileSizeBytes,
			DurationSec: &durationSec, TopicTags: parent.TopicTags, ContentSourceID: parent.ContentSourceID,
			Metadata:    longFormJSON(map[string]any{"atomization_generation_id": generationKey, "root_content_item_id": parent.PublicID.String()}),
			PublishedAt: parent.PublishedAt, ParentContentItemID: &parent.PublicID,
			IsFeedUnit: true, FeedVisibility: visibility, ChapterIndex: &idx,
			ChapterStartMs: &ch.StartMs, ChapterEndMs: &ch.EndMs, ChapterConfidence: ch.Confidence,
			ChapteringStatus: &chapteringStatus,
			DurationBucket:   &bucket, PlaybackURL: ch.PlaybackURL, PlaybackType: ch.PlaybackType,
			FallbackPlaybackURL: ch.FallbackPlaybackURL, HasVideo: ch.HasVideo,
			MediaRenditions: datatypes.JSON(renditionsJSON),
		}
		if err := tx.Create(&item).Error; err != nil {
			return nil, err
		}
	} else {
		item.Status = status
		item.FeedVisibility = visibility
		item.IsFeedUnit = true
		item.Title = &title
		item.BodyText = &body
		item.Excerpt = ch.Summary
		item.MediaURL = ch.MediaURL
		item.ThumbnailURL = ch.ThumbnailURL
		if fileSizeBytes > 0 {
			item.FileSizeBytes = fileSizeBytes
		}
		item.DurationSec = &durationSec
		item.ChapterIndex = &idx
		item.ChapterStartMs = &ch.StartMs
		item.ChapterEndMs = &ch.EndMs
		item.ChapterConfidence = ch.Confidence
		item.ChapteringStatus = &chapteringStatus
		item.DurationBucket = &bucket
		item.PlaybackURL = ch.PlaybackURL
		item.PlaybackType = ch.PlaybackType
		item.FallbackPlaybackURL = ch.FallbackPlaybackURL
		item.HasVideo = ch.HasVideo
		item.MediaRenditions = datatypes.JSON(renditionsJSON)
		item.ContentSourceID = parent.ContentSourceID
		item.Metadata = longFormJSON(map[string]any{"atomization_generation_id": generationKey, "root_content_item_id": parent.PublicID.String()})
		if err := tx.Save(&item).Error; err != nil {
			return nil, err
		}
	}
	if body != "" {
		segJSON, _ := json.Marshal(ch.TranscriptSegments)
		if item.TranscriptID != nil {
			var existingTranscript models.Transcript
			if err := tx.Where("public_id = ? AND content_item_id=?", *item.TranscriptID, item.PublicID).First(&existingTranscript).Error; err != nil {
				return nil, err
			}
			existingTranscript.FullText = body
			existingTranscript.Segments = datatypes.JSON(segJSON)
			if err := tx.Save(&existingTranscript).Error; err != nil {
				return nil, err
			}
		} else {
			transcript := models.Transcript{
				ContentItemID: item.PublicID, FullText: body, Segments: datatypes.JSON(segJSON),
				Language: parentTranscript.Language, Source: parentTranscript.Source, Provider: parentTranscript.Provider,
			}
			if err := tx.Create(&transcript).Error; err != nil {
				return nil, err
			}
			item.TranscriptID = &transcript.PublicID
			if err := tx.Save(&item).Error; err != nil {
				return nil, err
			}
		}
	}
	if published {
		if _, err := contentstage.EnsureManifest(tx, &item); err != nil {
			return nil, err
		}
		if err := contentstage.AdoptPresentStages(tx, item, "atomization_child_transaction"); err != nil {
			return nil, err
		}
	}
	chapterStatus := chapterStatusReview
	if published {
		chapterStatus = feedVisibilityEmbeddingPending
	}
	chapterUpdates := map[string]interface{}{"child_content_item_id": item.PublicID, "status": chapterStatus}
	// Ensure review codes are set even if this child was created without a prior
	// plan-save (S4/S5): prefer Aggregation-emitted, else derive.
	var codeSource models.Chapter
	codeSource.NeedsReviewReason = ch.NeedsReviewReason
	codeSource.BoundaryReason = ch.BoundaryReason
	codeSource.Confidence = ch.Confidence
	codeSource.ContainsSponsorIntro = ch.ContainsSponsorIntro
	applyStudioReviewCodes(&codeSource, ch.NeedsReviewCode, ch.NeedsReviewCodes, policy.HighConfidenceThreshold)
	chapterUpdates["needs_review_code"] = codeSource.NeedsReviewCode
	chapterUpdates["needs_review_codes"] = codeSource.NeedsReviewCodes
	if err := tx.Model(&models.Chapter{}).
		Where("transcript_id = ? AND tenant_id = ? AND start_ms = ?", parentTranscript.PublicID, parent.TenantID, ch.StartMs).
		Updates(chapterUpdates).Error; err != nil {
		return nil, err
	}
	return &item, nil
}

func AdminListAtomizationReview(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var items []models.ContentItem
	if err := db.Where("tenant_id = ? AND type IN ? AND chaptering_status = ?", principal.TenantID, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}, "needs_review").
		Order("updated_at DESC").Limit(100).Find(&items).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Atomization review items fetched", Data: gin.H{"items": items}})
}

func AdminRepairMediaAtomizationLeaks(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	repairMediaAtomizationLeaksForTenant(c, principal.TenantID, true)
}

func InternalRepairMediaAtomizationLeaks(c *gin.Context) {
	tenantID := strings.TrimSpace(c.DefaultQuery("tenant_id", "default"))
	repairMediaAtomizationLeaksForTenant(c, tenantID, false)
}

func repairMediaAtomizationLeaksForTenant(c *gin.Context, tenantID string, enveloped bool) {
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		c.JSON(http.StatusConflict, utils.HTTPError{
			Code:    http.StatusConflict,
			Message: schema.Message,
		})
		return
	}

	result, err := repairMediaAtomizationDurationLeaks(db, tenantID)
	if err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	data := gin.H{
		"updated_count":                         result.UpdatedCount,
		"remaining_count":                       result.RemainingCount,
		"hidden_duration_violation_count":       result.HiddenDurationViolationCount,
		"archived_short_parent_child_count":     result.ArchivedShortParentChildCount,
		"restored_parent_count":                 result.RestoredParentCount,
		"restored_fuzzy_chapter_count":          result.RestoredFuzzyChapterCount,
		"remaining_visible_under_floor_count":   result.RemainingVisibleUnderFloorCount,
		"remaining_visible_over_hard_max_count": result.RemainingVisibleOverHardMaxCount,
		"schema_status":                         schema,
	}
	if !enveloped {
		c.JSON(http.StatusOK, data)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization feed leaks repaired", Data: data})
}

type atomizationPolicyPatchRequest struct {
	ExpectedUpdatedAt           *time.Time `json:"expected_updated_at"`
	ChapteringEnabled           *bool      `json:"chaptering_enabled"`
	AutoPublishHighConfidence   *bool      `json:"auto_publish_high_confidence"`
	ParentFeedVisible           *bool      `json:"parent_feed_visible"`
	PreserveVideo               *bool      `json:"preserve_video"`
	RemoveSponsorSegments       *bool      `json:"remove_sponsor_segments"`
	MinChapterMinutes           *int       `json:"min_chapter_minutes"`
	MinFeedUnitSeconds          *int       `json:"min_feed_unit_seconds"`
	SoftMaxChapterMinutes       *int       `json:"soft_max_chapter_minutes"`
	HardMaxChapterMinutes       *int       `json:"hard_max_chapter_minutes"`
	AtomizationMinParentSeconds *int       `json:"atomization_min_parent_seconds"`
	MaxChaptersPerParent        *int       `json:"max_chapters_per_parent"`
	ChapteringMode              *string    `json:"chaptering_mode"`
	HighConfidenceThreshold     *float64   `json:"high_confidence_threshold"`
	PreferredPlaybackRendition      *string    `json:"preferred_playback_rendition"`
	FallbackPlaybackRendition       *string    `json:"fallback_playback_rendition"`
	AudioOnlyAllowed                *bool      `json:"audio_only_allowed"`
	KeepParentMediaAfterAtomization *bool      `json:"keep_parent_media_after_atomization"`
}

func applyAtomizationPolicyPatch(policy atomizationPolicy, req atomizationPolicyPatchRequest) atomizationPolicy {
	if req.ChapteringEnabled != nil {
		policy.ChapteringEnabled = *req.ChapteringEnabled
	}
	if req.AutoPublishHighConfidence != nil {
		policy.AutoPublishHighConfidence = *req.AutoPublishHighConfidence
	}
	if req.ParentFeedVisible != nil {
		policy.ParentFeedVisible = *req.ParentFeedVisible
	}
	if req.PreserveVideo != nil {
		policy.PreserveVideo = *req.PreserveVideo
	}
	if req.RemoveSponsorSegments != nil {
		policy.RemoveSponsorSegments = *req.RemoveSponsorSegments
	}
	if req.MinChapterMinutes != nil {
		policy.MinChapterMinutes = *req.MinChapterMinutes
	}
	if req.MinFeedUnitSeconds != nil {
		policy.MinFeedUnitSeconds = *req.MinFeedUnitSeconds
	}
	if req.SoftMaxChapterMinutes != nil {
		policy.SoftMaxChapterMinutes = *req.SoftMaxChapterMinutes
	}
	if req.HardMaxChapterMinutes != nil {
		policy.HardMaxChapterMinutes = *req.HardMaxChapterMinutes
	}
	if req.AtomizationMinParentSeconds != nil {
		policy.AtomizationMinParentSeconds = *req.AtomizationMinParentSeconds
	}
	if req.MaxChaptersPerParent != nil {
		policy.MaxChaptersPerParent = *req.MaxChaptersPerParent
	}
	if req.ChapteringMode != nil {
		policy.ChapteringMode = strings.TrimSpace(*req.ChapteringMode)
	}
	if req.HighConfidenceThreshold != nil {
		policy.HighConfidenceThreshold = *req.HighConfidenceThreshold
	}
	if req.PreferredPlaybackRendition != nil {
		policy.PreferredPlaybackRendition = strings.TrimSpace(*req.PreferredPlaybackRendition)
	}
	if req.FallbackPlaybackRendition != nil {
		policy.FallbackPlaybackRendition = strings.TrimSpace(*req.FallbackPlaybackRendition)
	}
	if req.AudioOnlyAllowed != nil {
		policy.AudioOnlyAllowed = *req.AudioOnlyAllowed
	}
	if req.KeepParentMediaAfterAtomization != nil {
		policy.KeepParentMediaAfterAtomization = *req.KeepParentMediaAfterAtomization
	}
	return validateAtomizationPolicy(policy)
}

var errAtomizationPolicyChanged = errors.New("tenant policy changed; review the latest settings")

func readAtomizationPolicyRow(db *gorm.DB, tenant string, lock bool) (models.MediaAtomizationPolicy, error) {
	var row models.MediaAtomizationPolicy
	query := db
	if lock {
		query = query.Clauses(clause.Locking{Strength: "UPDATE"})
	}
	err := query.Where("tenant_id = ?", tenant).First(&row).Error
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return row, err
	}
	defaults := models.DefaultMediaAtomizationPolicy(tenant)
	if err := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&defaults).Error; err != nil {
		return row, err
	}
	err = query.Where("tenant_id = ?", tenant).First(&row).Error
	return row, err
}

func AdminGetMediaAtomizationPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	row, err := readAtomizationPolicyRow(db, principal.TenantID, false)
	if err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	policy := validateAtomizationPolicy(policyFromModel(row))
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization policy fetched", Data: gin.H{"policy": policy, "updated_at": row.UpdatedAt}})
}

func AdminUpdateMediaAtomizationPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	var req atomizationPolicyPatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid request"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var updated atomizationPolicy
	var updatedAt time.Time
	if err := db.Transaction(func(tx *gorm.DB) error {
		scope := lifecycle.Scope{TenantID: principal.TenantID, Lane: "pods"}
		if err := lifecycle.Check(tx, scope, lifecycle.PhaseSourceDispatch); err != nil {
			return err
		}
		if err := lifecycle.Check(tx, scope, lifecycle.PhaseContentWrite); err != nil {
			return err
		}
		model, err := readAtomizationPolicyRow(tx, principal.TenantID, true)
		if err != nil {
			return err
		}
		if req.ExpectedUpdatedAt != nil && !model.UpdatedAt.Equal(*req.ExpectedUpdatedAt) {
			return errAtomizationPolicyChanged
		}
		updated = applyAtomizationPolicyPatch(policyFromModel(model), req)
		model.ChapteringEnabled = updated.ChapteringEnabled
		model.AutoPublishHighConfidence = updated.AutoPublishHighConfidence
		model.ParentFeedVisible = updated.ParentFeedVisible
		model.PreserveVideo = updated.PreserveVideo
		model.RemoveSponsorSegments = updated.RemoveSponsorSegments
		model.MinChapterMinutes = updated.MinChapterMinutes
		model.MinFeedUnitSeconds = updated.MinFeedUnitSeconds
		model.SoftMaxChapterMinutes = updated.SoftMaxChapterMinutes
		model.HardMaxChapterMinutes = updated.HardMaxChapterMinutes
		model.AtomizationMinParentSeconds = updated.AtomizationMinParentSeconds
		model.MaxChaptersPerParent = updated.MaxChaptersPerParent
		model.ChapteringMode = updated.ChapteringMode
		model.HighConfidenceThreshold = updated.HighConfidenceThreshold
		model.PreferredPlaybackRendition = updated.PreferredPlaybackRendition
		model.FallbackPlaybackRendition = updated.FallbackPlaybackRendition
		model.AudioOnlyAllowed = updated.AudioOnlyAllowed
		model.KeepParentMediaAfterAtomization = updated.KeepParentMediaAfterAtomization
		if err := tx.Save(&model).Error; err != nil {
			return err
		}
		updatedAt = model.UpdatedAt
		return nil
	}); err != nil {
		if errors.Is(err, errAtomizationPolicyChanged) {
			c.JSON(http.StatusConflict, gin.H{"message": err.Error()})
			return
		}
		if writeLifecycleConflict(c, err) {
			return
		}
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization policy updated", Data: gin.H{"policy": updated, "updated_at": updatedAt}})
}

func AdminRunAtomizationSweepNow(c *gin.Context) {
	proxyAggregationSimple(c, "/admin/atomization/sweep-now")
}

func AdminListMediaAtomizationSources(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	base := validateAtomizationPolicy(policyFromModel(getOrCreateMediaAtomizationPolicy(db, principal.TenantID)))
	var sources []models.ContentSource
	q := db.Where("tenant_id = ? AND category = ?", principal.TenantID, models.SourceCategoryMedia)
	if search := strings.TrimSpace(c.Query("q")); search != "" {
		q = q.Where("(name ILIKE ? OR feed_url ILIKE ?)", "%"+search+"%", "%"+search+"%")
	}
	if err := q.Order("updated_at DESC").Limit(boundedLimit(c.Query("limit"), 80, 200)).Find(&sources).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	rows := make([]gin.H, 0, len(sources))
	for _, source := range sources {
		cfg, _ := parseSourceAPIConfig(source.APIConfig)
		effective := validateAtomizationPolicy(applyAtomizationPolicyConfig(base, cfg))
		rows = append(rows, gin.H{
			"id": source.PublicID.String(), "name": source.Name, "type": source.Type,
			"feed_url": source.FeedURL, "is_active": source.IsActive,
			"policy": effective, "overrides": cfg, "chaptering_enabled": effective.ChapteringEnabled,
			"updated_at": source.UpdatedAt,
		})
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization sources fetched", Data: gin.H{"items": rows}})
}

func AdminUpdateMediaAtomizationSourcePolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid source id"})
		return
	}
	var req atomizationPolicyPatchRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid request"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	var source models.ContentSource
	if err := db.Where("tenant_id = ? AND public_id = ?", principal.TenantID, id).First(&source).Error; err != nil {
		c.JSON(http.StatusNotFound, utils.HTTPError{Code: http.StatusNotFound, Message: "Source not found"})
		return
	}
	expectedUpdatedAt := source.UpdatedAt
	var cfg map[string]interface{}
	if err := db.Transaction(func(tx *gorm.DB) error {
		scope := lifecycle.Scope{TenantID: source.TenantID, Lane: lifecycleLaneForSourceCategory(source.Category), SourceID: source.PublicID.String()}
		if err := lifecycle.Check(tx, scope, lifecycle.PhaseSourceDispatch); err != nil {
			return err
		}
		if err := lifecycle.Check(tx, scope, lifecycle.PhaseContentWrite); err != nil {
			return err
		}
		var current models.ContentSource
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND public_id = ?", principal.TenantID, id).First(&current).Error; err != nil {
			return err
		}
		if !current.UpdatedAt.Equal(expectedUpdatedAt) {
			return errAtomizationSourceChanged
		}
		cfg, _ = parseSourceAPIConfig(current.APIConfig)
		applyAtomizationPatchToConfig(cfg, req)
		raw, _ := json.Marshal(cfg)
		current.APIConfig = datatypes.JSON(raw)
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		source = current
		return nil
	}); err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		if errors.Is(err, errAtomizationSourceChanged) {
			c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: err.Error()})
			return
		}
		mediaAtomizationQueryError(c, err)
		return
	}
	base := policyFromModel(getOrCreateMediaAtomizationPolicy(db, principal.TenantID))
	effective := validateAtomizationPolicy(applyAtomizationPolicyConfig(base, cfg))
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Source atomization policy updated", Data: gin.H{"source_id": source.PublicID.String(), "policy": effective}})
}

func applyAtomizationPatchToConfig(cfg map[string]interface{}, req atomizationPolicyPatchRequest) {
	if req.ChapteringEnabled != nil {
		cfg["chaptering_enabled"] = *req.ChapteringEnabled
	}
	if req.AutoPublishHighConfidence != nil {
		cfg["auto_publish_high_confidence"] = *req.AutoPublishHighConfidence
	}
	if req.ParentFeedVisible != nil {
		cfg["parent_feed_visible"] = *req.ParentFeedVisible
	}
	if req.PreserveVideo != nil {
		cfg["preserve_video"] = *req.PreserveVideo
	}
	if req.RemoveSponsorSegments != nil {
		cfg["remove_sponsor_segments"] = *req.RemoveSponsorSegments
	}
	if req.MinChapterMinutes != nil {
		cfg["min_chapter_minutes"] = *req.MinChapterMinutes
	}
	if req.MinFeedUnitSeconds != nil {
		cfg["min_feed_unit_seconds"] = *req.MinFeedUnitSeconds
	}
	if req.SoftMaxChapterMinutes != nil {
		cfg["soft_max_chapter_minutes"] = *req.SoftMaxChapterMinutes
	}
	if req.HardMaxChapterMinutes != nil {
		cfg["hard_max_chapter_minutes"] = *req.HardMaxChapterMinutes
	}
	if req.AtomizationMinParentSeconds != nil {
		cfg["atomization_min_parent_seconds"] = *req.AtomizationMinParentSeconds
	}
	if req.MaxChaptersPerParent != nil {
		cfg["max_chapters_per_parent"] = *req.MaxChaptersPerParent
	}
	if req.ChapteringMode != nil {
		cfg["chaptering_mode"] = strings.TrimSpace(*req.ChapteringMode)
	}
	if req.HighConfidenceThreshold != nil {
		cfg["high_confidence_threshold"] = *req.HighConfidenceThreshold
	}
	if req.PreferredPlaybackRendition != nil {
		cfg["preferred_playback_rendition"] = strings.TrimSpace(*req.PreferredPlaybackRendition)
	}
	if req.FallbackPlaybackRendition != nil {
		cfg["fallback_playback_rendition"] = strings.TrimSpace(*req.FallbackPlaybackRendition)
	}
	if req.AudioOnlyAllowed != nil {
		cfg["audio_only_allowed"] = *req.AudioOnlyAllowed
	}
	if req.KeepParentMediaAfterAtomization != nil {
		cfg["keep_parent_media_after_atomization"] = *req.KeepParentMediaAfterAtomization
	}
}

type atomizationOverrideRequest struct {
	Override string  `json:"override"`
	Reason   *string `json:"reason"`
}

func AdminUpdateMediaAtomizationParentOverride(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	parent, ok := loadAdminAtomizationParent(c, principal.TenantID)
	if !ok {
		return
	}
	var req atomizationOverrideRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid request"})
		return
	}
	override := strings.TrimSpace(req.Override)
	if override == "" {
		override = atomizationOverrideInherit
	}
	if override != atomizationOverrideInherit && override != atomizationOverrideDisabled && override != atomizationOverrideEnabled {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "override must be inherit, disabled, or enabled"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	now := time.Now().UTC()
	expectedUpdatedAt := parent.UpdatedAt
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := checkAtomizationFamilyLifecycle(tx, *parent); err != nil {
			return err
		}
		var current models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND public_id = ?", principal.TenantID, parent.PublicID).First(&current).Error; err != nil {
			return err
		}
		if !current.UpdatedAt.Equal(expectedUpdatedAt) {
			return errAtomizationParentChanged
		}
		current.AtomizationOverride = &override
		current.AtomizationOverrideReason = req.Reason
		if principal.UserID != "" {
			if id, err := uuid.Parse(principal.UserID); err == nil {
				current.AtomizationOverrideBy = &id
			}
		}
		current.AtomizationOverrideAt = &now
		if override == atomizationOverrideInherit {
			current.AtomizationOverrideReason = nil
			current.AtomizationOverrideBy = nil
			current.AtomizationOverrideAt = nil
		}
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		*parent = current
		return nil
	}); err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		if errors.Is(err, errAtomizationParentChanged) {
			c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: err.Error()})
			return
		}
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Parent atomization override updated", Data: gin.H{"item": parent}})
}

func AdminAtomizeMediaParent(c *gin.Context) { adminQueueMediaParentAtomization(c, false) }

func AdminReatomizeMediaParent(c *gin.Context) { adminQueueMediaParentAtomization(c, true) }

func countMediaPublicationPath(db *gorm.DB, tenantID, path string) (int64, error) {
	var count int64
	query := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast})
	switch path {
	case mediaPublicationPathAtomized:
		query = query.Where("parent_content_item_id IS NOT NULL").
			Where(validVisibleFeedUnitPredicate()).
			Where("EXISTS (SELECT 1 FROM content_items p WHERE p.public_id = content_items.parent_content_item_id AND p.tenant_id = content_items.tenant_id AND p.duration_sec > ?)", atomizationMinParentDurationSec)
	case mediaPublicationPathDirectTranscript:
		query = query.Where("parent_content_item_id IS NULL").Where("transcript_id IS NOT NULL").Where(validVisibleFeedUnitPredicate())
	case mediaPublicationPathDirectNoTranscript:
		query = query.Where("parent_content_item_id IS NULL").Where("transcript_id IS NULL").Where(validVisibleFeedUnitPredicate())
	case mediaPublicationPathBlockedTranscript:
		query = query.Where("parent_content_item_id IS NULL").
			Where("EXISTS (SELECT 1 FROM content_stage_requests ms WHERE ms.tenant_id=content_items.tenant_id AND ms.content_item_id=content_items.public_id AND ms.processing_generation=content_items.processing_generation AND ms.stage='pods_media_artifacts' AND ms.state='verified')").
			Where("transcript_id IS NULL").
			Where("duration_sec > ?", podsHardMaxDurationSec).
			Where("NOT (is_feed_unit = TRUE AND feed_visibility = ?)", feedVisibilityVisible).
			Where("status <> ?", models.ContentStatusArchived)
	case "hidden_long_parent":
		query = query.Where("parent_content_item_id IS NULL").
			Where("duration_sec > ?", podsHardMaxDurationSec).
			Where("(feed_visibility = ? OR is_feed_unit = FALSE)", feedVisibilityHidden).
			Where("status <> ?", models.ContentStatusArchived)
	case mediaPublicationPathInvalid:
		query = query.Where(invalidVisibleFeedUnitPredicate())
	default:
		return 0, nil
	}
	if err := query.Count(&count).Error; err != nil {
		return 0, err
	}
	return count, nil
}

func validVisibleFeedUnitPredicate() string {
	return "is_feed_unit = TRUE AND feed_visibility = 'visible' AND status = 'READY' AND duration_sec BETWEEN 270 AND 2400 AND COALESCE(playback_url, media_url) IS NOT NULL AND COALESCE(playback_url, media_url) <> '' AND thumbnail_url IS NOT NULL AND thumbnail_url <> ''"
}

func invalidVisibleFeedUnitPredicate() string {
	return "is_feed_unit = TRUE AND feed_visibility = 'visible' AND status = 'READY' AND (duration_sec IS NULL OR duration_sec < 270 OR duration_sec > 2400 OR COALESCE(playback_url, media_url) IS NULL OR COALESCE(playback_url, media_url) = '' OR thumbnail_url IS NULL OR thumbnail_url = '' OR EXISTS (SELECT 1 FROM content_items p WHERE p.public_id = content_items.parent_content_item_id AND p.tenant_id = content_items.tenant_id AND COALESCE(p.duration_sec, 0) <= 2400))"
}

func loadAdminAtomizationParent(c *gin.Context, tenantID string) (*models.ContentItem, bool) {
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid parent id"})
		return nil, false
	}
	db := c.MustGet("db").(*gorm.DB)
	var parent models.ContentItem
	if err := db.Where("tenant_id = ? AND public_id = ? AND type IN ?", tenantID, id, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).First(&parent).Error; err != nil {
		c.JSON(http.StatusNotFound, utils.HTTPError{Code: http.StatusNotFound, Message: "Parent media not found"})
		return nil, false
	}
	return &parent, true
}

func adminQueueMediaParentAtomization(c *gin.Context, reatomize bool) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	parent, ok := loadAdminAtomizationParent(c, principal.TenantID)
	if !ok {
		return
	}
	if parent.DurationSec == nil || *parent.DurationSec <= atomizationMinParentDurationSec {
		c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: "Manual atomization only applies to media longer than 40 minutes"})
		return
	}
	if parent.MediaURL == nil || strings.TrimSpace(*parent.MediaURL) == "" {
		c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: "Parent has no media artifact to atomize"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	effective := effectiveAtomizationPolicyForItem(db, parent)
	if !effective.Policy.ChapteringEnabled {
		msg := "Atomization is disabled for this parent"
		if effective.DisabledReason != nil {
			msg = *effective.DisabledReason
		}
		c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: msg})
		return
	}
	now := time.Now().UTC()
	trigger := "manual"
	if request, handled, err := contentstage.RequestManualAtomization(db, principal.TenantID, parent.PublicID, principal.UserID, reatomize); err != nil {
		c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: err.Error()})
		return
	} else if handled {
		c.JSON(http.StatusAccepted, utils.ResponseMessage{Code: http.StatusAccepted, Message: "Durable atomization request accepted", Data: gin.H{"request_id": request.PublicID, "state": request.State}})
		return
	}
	if reatomize {
		trigger = "reatomize"
	}
	parent.ManualAtomizationRequestedAt = &now
	status := "queued"
	parent.ChapteringStatus = &status
	expectedUpdatedAt := parent.UpdatedAt
	if err := db.Transaction(func(tx *gorm.DB) error {
		if err := checkAtomizationFamilyLifecycle(tx, *parent); err != nil {
			return err
		}
		var current models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id = ? AND public_id = ?", parent.TenantID, parent.PublicID).First(&current).Error; err != nil {
			return err
		}
		if !current.UpdatedAt.Equal(expectedUpdatedAt) {
			return errAtomizationParentChanged
		}
		current.ManualAtomizationRequestedAt = &now
		current.ChapteringStatus = &status
		if err := tx.Save(&current).Error; err != nil {
			return err
		}
		*parent = current
		run := models.MediaAtomizationRun{TenantID: current.TenantID, ParentContentItemID: current.PublicID, Status: "queued", Phase: "planning", StartedAt: &now, Trigger: &trigger}
		if principal.UserID != "" {
			if id, err := uuid.Parse(principal.UserID); err == nil {
				run.RequestedBy = &id
			}
		}
		return tx.Create(&run).Error
	}); err != nil {
		if writeLifecycleConflict(c, err) {
			return
		}
		if errors.Is(err, errAtomizationParentChanged) {
			c.JSON(http.StatusConflict, utils.HTTPError{Code: http.StatusConflict, Message: err.Error()})
			return
		}
		mediaAtomizationQueryError(c, err)
		return
	}
	aggregationBaseURL := strings.TrimRight(strings.TrimSpace(os.Getenv("AGGREGATION_BASE_URL")), "/")
	if aggregationBaseURL == "" {
		c.JSON(http.StatusServiceUnavailable, utils.HTTPError{Code: http.StatusServiceUnavailable, Message: "Aggregation service URL is not configured"})
		return
	}
	payload := gin.H{
		"contentItemId": parent.PublicID.String(), "reason": trigger, "hasTranscript": parent.TranscriptID != nil,
		"contentType": parent.Type, "mediaUrl": parent.MediaURL, "thumbnailUrl": parent.ThumbnailURL,
		"title": parent.Title, "excerpt": parent.Excerpt, "bodyText": parent.BodyText,
	}
	body, statusCode, err := proxyAggregationRequest(aggregationBaseURL, "/admin/atomization/parents/"+parent.PublicID.String()+"/atomize", c.GetHeader("Authorization"), payload)
	if err != nil {
		c.JSON(http.StatusBadGateway, utils.HTTPError{Code: http.StatusBadGateway, Message: "Aggregation request failed: " + err.Error()})
		return
	}
	c.Data(statusCode, "application/json", body)
}

func AdminGetMediaAtomizationOverview(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		adminGetMediaAtomizationOverviewCompat(c, db, principal.TenantID, schema)
		return
	}
	type nameCount struct {
		Name  string `json:"name"`
		Count int64  `json:"count"`
	}
	type childStateCount struct {
		FeedVisibility string `json:"feed_visibility"`
		Status         string `json:"status"`
		Count          int64  `json:"count"`
	}
	type durationBucketCount struct {
		Bucket           string `json:"bucket"`
		Published        int64  `json:"published"`
		NeedsReview      int64  `json:"needs_review"`
		EmbeddingPending int64  `json:"embedding_pending"`
	}
	type sourcePerformance struct {
		SourceName       string  `json:"source_name"`
		SourceFeedURL    *string `json:"source_feed_url,omitempty"`
		ParentsProcessed int64   `json:"parents_processed"`
		ChildrenProduced int64   `json:"children_produced"`
		PublishedCount   int64   `json:"published_count"`
		ReviewCount      int64   `json:"review_count"`
		FailedCount      int64   `json:"failed_count"`
	}
	parentStatus := []nameCount{}
	childState := []childStateCount{}
	durationBuckets := []durationBucketCount{}
	sourcePerformanceRows := []sourcePerformance{}

	if err := db.Raw(`
		SELECT COALESCE(chaptering_status, 'unstarted') AS name, COUNT(*) AS count
		FROM content_items
		WHERE tenant_id = ? AND type IN ('VIDEO','PODCAST') AND parent_content_item_id IS NULL
		GROUP BY COALESCE(chaptering_status, 'unstarted')
		ORDER BY name`, principal.TenantID).Scan(&parentStatus).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	if err := db.Raw(`
		SELECT feed_visibility, status, COUNT(*) AS count
		FROM content_items
		WHERE tenant_id = ? AND parent_content_item_id IS NOT NULL
		GROUP BY feed_visibility, status
		ORDER BY feed_visibility, status`, principal.TenantID).Scan(&childState).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	var autoPublished, reviewNeeded, failedOrStuck, parentCount, childCount, durationViolationCount int64
	var disabledEpisodeCount, disabledSourceCount, manualRequestedCount int64
	var visibleUnderFloorCount, visibleOverHardMaxCount, shortParentActiveChildCount, shortChapterReviewCount int64
	publicationSummary := map[string]int64{}
	for _, path := range []string{
		mediaPublicationPathAtomized,
		mediaPublicationPathDirectTranscript,
		mediaPublicationPathDirectNoTranscript,
		mediaPublicationPathBlockedTranscript,
		"hidden_long_parent",
		mediaPublicationPathInvalid,
	} {
		count, err := countMediaPublicationPath(db, principal.TenantID, path)
		if err != nil {
			mediaAtomizationQueryError(c, err)
			return
		}
		publicationSummary[path] = count
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND parent_content_item_id IS NOT NULL AND feed_visibility = ? AND status = ?", principal.TenantID, feedVisibilityVisible, models.ContentStatusReady).
		Count(&autoPublished).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND parent_content_item_id IS NOT NULL AND feed_visibility = ?", principal.TenantID, feedVisibilityReview).
		Count(&reviewNeeded).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ? AND parent_content_item_id IS NULL AND (chaptering_status = ? OR status = ? OR (chaptering_status IN ? AND updated_at < ?))",
			principal.TenantID,
			[]models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast},
			"failed",
			models.ContentStatusFailed,
			[]string{"planning", "cutting", "renditions", "children", "embedding", "embedding_pending", "waiting_transcript"},
			time.Now().Add(-2*time.Hour),
		).Count(&failedOrStuck).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ? AND parent_content_item_id IS NULL", principal.TenantID, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Count(&parentCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND parent_content_item_id IS NOT NULL", principal.TenantID).
		Count(&childCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ? AND parent_content_item_id IS NULL AND atomization_override = ?", principal.TenantID, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}, atomizationOverrideDisabled).
		Count(&disabledEpisodeCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentSource{}).
		Where("tenant_id = ? AND category = ? AND api_config->>'chaptering_enabled' = 'false'", principal.TenantID, models.SourceCategoryMedia).
		Count(&disabledSourceCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ? AND parent_content_item_id IS NULL AND manual_atomization_requested_at IS NOT NULL", principal.TenantID, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Count(&manualRequestedCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := visibleFeedDurationViolationQuery(db, principal.TenantID).Count(&durationViolationCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", principal.TenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("is_feed_unit = TRUE AND feed_visibility = ? AND status = ?", feedVisibilityVisible, models.ContentStatusReady).
		Where("(duration_sec IS NULL OR duration_sec < ?)", podsMinDurationSec).
		Count(&visibleUnderFloorCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", principal.TenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("is_feed_unit = TRUE AND feed_visibility = ? AND status = ?", feedVisibilityVisible, models.ContentStatusReady).
		Where("duration_sec > ?", podsHardMaxDurationSec).
		Count(&visibleOverHardMaxCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Raw(`
			SELECT COUNT(c.id)
			FROM content_items c
			JOIN content_items p ON p.public_id = c.parent_content_item_id AND p.tenant_id = c.tenant_id
			WHERE c.tenant_id = ?
				AND c.parent_content_item_id IS NOT NULL
				AND c.status <> 'ARCHIVED'
				AND c.feed_visibility <> 'hidden'
				AND COALESCE(p.duration_sec, 0) <= ?`, principal.TenantID, atomizationMinParentDurationSec).Scan(&shortParentActiveChildCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if err := db.Raw(`
			SELECT COUNT(ch.id)
			FROM chapters ch
			LEFT JOIN content_items c ON c.public_id = ch.child_content_item_id AND c.tenant_id = ch.tenant_id
			WHERE ch.tenant_id = ?
				AND COALESCE(ch.end_ms - ch.start_ms, COALESCE(c.duration_sec, 0) * 1000, 0) < ?
				AND (ch.status = 'needs_review' OR c.feed_visibility = 'review')`, principal.TenantID, podsMinDurationSec*1000).Scan(&shortChapterReviewCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	avgChaptersPerParent := 0.0
	var avgChapterRow struct {
		Average *float64 `gorm:"column:average"`
	}
	if err := db.Raw(`
		SELECT AVG(child_count)::float AS average
		FROM (
			SELECT COUNT(c.id) AS child_count
			FROM content_items p
			JOIN content_items c
				ON c.parent_content_item_id = p.public_id
				AND c.tenant_id = p.tenant_id
				AND c.status <> 'ARCHIVED'
			WHERE p.tenant_id = ?
				AND p.type IN ('VIDEO','PODCAST')
				AND p.parent_content_item_id IS NULL
				AND COALESCE(p.duration_sec, 0) > ?
			GROUP BY p.public_id
		) atomized_parent_counts`, principal.TenantID, atomizationMinParentDurationSec).Scan(&avgChapterRow).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if avgChapterRow.Average != nil {
		avgChaptersPerParent = *avgChapterRow.Average
	}
	var avgRow struct {
		AvgProcessingSeconds *float64 `gorm:"column:avg_processing_seconds"`
	}
	if err := db.Raw(`
		SELECT AVG(EXTRACT(EPOCH FROM (completed_at - started_at))) AS avg_processing_seconds
		FROM media_atomization_runs
		WHERE tenant_id = ? AND started_at IS NOT NULL AND completed_at IS NOT NULL`, principal.TenantID).Scan(&avgRow).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	if err := db.Raw(`
		SELECT COALESCE(duration_bucket, 'unknown') AS bucket,
			SUM(CASE WHEN feed_visibility = 'visible' AND status = 'READY' THEN 1 ELSE 0 END) AS published,
			SUM(CASE WHEN feed_visibility = 'review' THEN 1 ELSE 0 END) AS needs_review,
			SUM(CASE WHEN feed_visibility = 'embedding_pending' THEN 1 ELSE 0 END) AS embedding_pending
		FROM content_items
		WHERE tenant_id = ? AND parent_content_item_id IS NOT NULL
		GROUP BY COALESCE(duration_bucket, 'unknown')
		ORDER BY bucket`, principal.TenantID).Scan(&durationBuckets).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	if err := db.Raw(`
		SELECT COALESCE(p.source_name, 'Unknown source') AS source_name,
			p.source_feed_url AS source_feed_url,
			COUNT(DISTINCT p.public_id) AS parents_processed,
			COUNT(c.id) AS children_produced,
			SUM(CASE WHEN c.feed_visibility = 'visible' AND c.status = 'READY' THEN 1 ELSE 0 END) AS published_count,
			SUM(CASE WHEN c.feed_visibility = 'review' THEN 1 ELSE 0 END) AS review_count,
			COUNT(DISTINCT CASE WHEN p.status = 'FAILED' OR p.chaptering_status = 'failed' THEN p.public_id END) AS failed_count
		FROM content_items p
		LEFT JOIN content_items c ON c.parent_content_item_id = p.public_id AND c.tenant_id = p.tenant_id
		WHERE p.tenant_id = ? AND p.type IN ('VIDEO','PODCAST') AND p.parent_content_item_id IS NULL
		GROUP BY COALESCE(p.source_name, 'Unknown source'), p.source_feed_url
		ORDER BY children_produced DESC, parents_processed DESC
		LIMIT 12`, principal.TenantID).Scan(&sourcePerformanceRows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	workflowRows, err := loadMediaPipelineRows(db, principal.TenantID, pipelineQueryFilters(c))
	if err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	workflowCounts := map[string]int{}
	for _, column := range projectMediaPipelineRows(workflowRows) {
		workflowCounts[column.Key] = column.Count
	}
	historicalFailedOrStuck := failedOrStuck
	failedOrStuck = int64(workflowCounts["failed"])
	publicationSummary[mediaPublicationPathBlockedTranscript] = int64(workflowCounts["transcript"])
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization overview fetched", Data: gin.H{
		"workflow_counts":                 workflowCounts,
		"historical_flagged_parent_count": historicalFailedOrStuck,
		"parent_status_counts":            parentStatus,
		"child_state_counts":              childState,
		"auto_published_count":            autoPublished,
		"review_needed_count":             reviewNeeded,
		"failed_stuck_count":              failedOrStuck,
		"duration_violation_count":        durationViolationCount,
		"disabled_episode_count":          disabledEpisodeCount,
		"disabled_source_count":           disabledSourceCount,
		"manual_requested_count":          manualRequestedCount,
		"publication_summary": gin.H{
			"atomized_published_count":         publicationSummary[mediaPublicationPathAtomized],
			"direct_with_transcript_count":     publicationSummary[mediaPublicationPathDirectTranscript],
			"direct_without_transcript_count":  publicationSummary[mediaPublicationPathDirectNoTranscript],
			"blocked_waiting_transcript_count": publicationSummary[mediaPublicationPathBlockedTranscript],
			"hidden_long_parent_count":         publicationSummary["hidden_long_parent"],
			"invalid_visible_count":            publicationSummary[mediaPublicationPathInvalid],
		},
		"visible_under_floor_count":       visibleUnderFloorCount,
		"visible_over_hard_max_count":     visibleOverHardMaxCount,
		"short_parent_active_child_count": shortParentActiveChildCount,
		"short_chapter_review_count":      shortChapterReviewCount,
		"invariants": gin.H{
			"visible_under_floor_feed_units":   visibleUnderFloorCount,
			"visible_over_hard_max_feed_units": visibleOverHardMaxCount,
			"parents_under_40m_with_children":  shortParentActiveChildCount,
			"short_chapters_awaiting_review":   shortChapterReviewCount,
		},
		"policy": gin.H{
			"min_feed_unit_seconds":          podsMinDurationSec,
			"atomization_min_parent_seconds": atomizationMinParentDurationSec,
			"hard_max_feed_unit_seconds":     podsHardMaxDurationSec,
		},
		"average_chapters_per_parent": avgChaptersPerParent,
		"average_processing_seconds":  avgRow.AvgProcessingSeconds,
		"duration_distribution":       durationBuckets,
		"source_performance":          sourcePerformanceRows,
		"schema_status":               schema,
		"updated_at":                  time.Now().UTC().Format(time.RFC3339),
	}})
}

func AdminListMediaAtomizationParents(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		adminListMediaAtomizationParentsCompat(c, db, principal.TenantID, schema)
		return
	}
	type parentRow struct {
		ID                           string     `json:"id"`
		Title                        *string    `json:"title"`
		Status                       string     `json:"status"`
		ChapteringStatus             *string    `json:"chaptering_status"`
		SourceName                   *string    `json:"source_name"`
		SourceFeedURL                *string    `json:"source_feed_url"`
		DurationSec                  *int       `json:"duration_sec"`
		TranscriptID                 *string    `json:"transcript_id"`
		ChildCount                   int64      `json:"child_count"`
		ChildDurationSec             int64      `json:"child_duration_sec"`
		CoveragePercent              *float64   `json:"coverage_percent"`
		PublishedCount               int64      `json:"published_count"`
		ReviewCount                  int64      `json:"review_count"`
		EmbeddingPendingCount        int64      `json:"embedding_pending_count"`
		LatestError                  *string    `json:"latest_error"`
		AtomizationOverride          *string    `json:"atomization_override"`
		AtomizationOverrideReason    *string    `json:"atomization_override_reason"`
		ManualAtomizationRequestedAt *time.Time `json:"manual_atomization_requested_at"`
		UpdatedAt                    time.Time  `json:"updated_at"`
	}
	where := []string{"p.tenant_id = ?", "p.type IN ('VIDEO','PODCAST')", "p.parent_content_item_id IS NULL", "p.status <> 'ARCHIVED'"}
	args := []interface{}{principal.TenantID}
	if status := strings.TrimSpace(c.Query("status")); status != "" {
		where = append(where, "COALESCE(p.chaptering_status, 'unstarted') = ?")
		args = append(args, status)
	}
	if source := strings.TrimSpace(c.Query("source")); source != "" {
		where = append(where, "(p.source_name ILIKE ? OR p.source_feed_url ILIKE ?)")
		args = append(args, "%"+source+"%", "%"+source+"%")
	}
	if q := strings.TrimSpace(c.Query("q")); q != "" {
		where = append(where, "(p.title ILIKE ? OR p.source_name ILIKE ?)")
		args = append(args, "%"+q+"%", "%"+q+"%")
	}
	if bucket := strings.TrimSpace(c.Query("bucket")); bucket != "" {
		where = append(where, "EXISTS (SELECT 1 FROM content_items bc WHERE bc.parent_content_item_id = p.public_id AND bc.duration_bucket = ?)")
		args = append(args, bucket)
	}
	if review := strings.TrimSpace(c.Query("review")); review == "true" || review == "needed" {
		where = append(where, "EXISTS (SELECT 1 FROM content_items rc WHERE rc.parent_content_item_id = p.public_id AND rc.feed_visibility = 'review')")
	}
	limit := boundedLimit(c.Query("limit"), 50, 200)
	args = append(args, limit)
	rows := []parentRow{}
	if err := db.Raw(`
		SELECT p.public_id::text AS id, p.title, p.status, p.chaptering_status, p.source_name, p.source_feed_url,
			p.duration_sec, p.transcript_id::text AS transcript_id,
			COUNT(c.id) AS child_count,
			COALESCE(SUM(COALESCE(c.duration_sec, 0)), 0) AS child_duration_sec,
			CASE
				WHEN COALESCE(p.duration_sec, 0) > 0
				THEN ROUND((COALESCE(SUM(COALESCE(c.duration_sec, 0)), 0)::numeric / p.duration_sec::numeric) * 100, 1)::float
				ELSE NULL
			END AS coverage_percent,
			SUM(CASE WHEN c.feed_visibility = 'visible' AND c.status = 'READY' THEN 1 ELSE 0 END) AS published_count,
			SUM(CASE WHEN c.feed_visibility = 'review' THEN 1 ELSE 0 END) AS review_count,
			SUM(CASE WHEN c.feed_visibility = 'embedding_pending' THEN 1 ELSE 0 END) AS embedding_pending_count,
			CASE
				WHEN (SELECT r.status FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1) = 'failed'
				THEN (SELECT r.error_message FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1)
				ELSE NULL
			END AS latest_error,
			p.atomization_override,
			p.atomization_override_reason,
			p.manual_atomization_requested_at,
			p.updated_at
		FROM content_items p
		LEFT JOIN content_items c ON c.parent_content_item_id = p.public_id AND c.tenant_id = p.tenant_id AND c.status <> 'ARCHIVED' AND c.feed_visibility <> 'hidden'
			AND c.metadata->>'atomization_generation_id' = (SELECT g.public_id::text FROM atomization_generations g WHERE g.tenant_id=p.tenant_id AND g.parent_content_item_id=p.public_id AND g.processing_generation=p.processing_generation AND g.state<>'superseded' ORDER BY g.generation_number DESC LIMIT 1)
		WHERE `+strings.Join(where, " AND ")+`
		GROUP BY p.public_id, p.tenant_id, p.title, p.status, p.chaptering_status, p.source_name, p.source_feed_url, p.duration_sec, p.transcript_id, p.atomization_override, p.atomization_override_reason, p.manual_atomization_requested_at, p.updated_at
		ORDER BY p.updated_at DESC
		LIMIT ?`, args...).Scan(&rows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization parents fetched", Data: gin.H{"items": rows}})
}

type mediaAtomizationContextFeedUnit struct {
	ID                  string     `json:"id"`
	Title               *string    `json:"title"`
	Status              string     `json:"status"`
	FeedVisibility      string     `json:"feed_visibility"`
	DurationSec         *int       `json:"duration_sec"`
	DurationBucket      *string    `json:"duration_bucket"`
	ChapterIndex        *int       `json:"chapter_index"`
	ChapterStartMs      *int       `json:"chapter_start_ms"`
	ChapterEndMs        *int       `json:"chapter_end_ms"`
	PlaybackURL         *string    `json:"playback_url"`
	PlaybackType        *string    `json:"playback_type"`
	FallbackPlaybackURL *string    `json:"fallback_playback_url"`
	HasVideo            *bool      `json:"has_video"`
	UpdatedAt           *time.Time `json:"updated_at"`
}

func AdminGetMediaAtomizationParentContext(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization context unavailable until schema migration is applied", Data: gin.H{
			"schema_status": schema,
		}})
		return
	}

	parent, selectedChapter, selectedChild, found, err := resolveMediaAtomizationContextParent(db, principal.TenantID, c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: err.Error()})
		return
	}
	if !found {
		c.JSON(http.StatusNotFound, utils.HTTPError{Code: http.StatusNotFound, Message: "Media atomization parent context not found"})
		return
	}

	effective := effectiveAtomizationPolicyForItem(db, parent)
	var transcript *models.Transcript
	if parent.TranscriptID != nil {
		var t models.Transcript
		if err := db.Where("public_id = ?", *parent.TranscriptID).First(&t).Error; err == nil {
			transcript = &t
		}
	}

	chapterDTOs := []studioChapterDTO{}
	var selectedChapterDTO *studioChapterDTO
	if transcript != nil {
		chapterDTOs = chaptersToDTO(loadOrSeedChapters(db, parent.TenantID, transcript), durationMs(parent))
		selectedID := ""
		if selectedChapter != nil {
			selectedID = selectedChapter.PublicID.String()
		}
		if selectedID == "" && selectedChild != nil {
			selectedID = selectedChild.PublicID.String()
		}
		for i := range chapterDTOs {
			childID := ""
			if chapterDTOs[i].ChildContentItemID != nil {
				childID = *chapterDTOs[i].ChildContentItemID
			}
			if chapterDTOs[i].ID == selectedID || childID == selectedID {
				selectedChapterDTO = &chapterDTOs[i]
				break
			}
		}
	}

	children := []mediaAtomizationContextFeedUnit{}
	if err := db.Table("content_items").
		Select(`
			public_id::text AS id, title, status, feed_visibility, duration_sec,
			duration_bucket, chapter_index, chapter_start_ms, chapter_end_ms,
			playback_url, playback_type, fallback_playback_url, has_video, updated_at
		`).
		Where("tenant_id = ? AND parent_content_item_id = ? AND status <> ?", parent.TenantID, parent.PublicID, models.ContentStatusArchived).
		Order("COALESCE(chapter_index, 999999) ASC, chapter_start_ms ASC, updated_at DESC").
		Find(&children).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	runs := []models.MediaAtomizationRun{}
	if err := db.Where("tenant_id = ? AND parent_content_item_id = ?", parent.TenantID, parent.PublicID).
		Order("updated_at DESC").Limit(8).Find(&runs).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization parent context fetched", Data: gin.H{
		"parent":                      mapMediaAtomizationContextParent(parent),
		"effective_policy":            effective.Policy,
		"policy_source":               effective.PolicySource,
		"atomization_disabled_reason": effective.DisabledReason,
		"manual_requested":            parent.ManualAtomizationRequestedAt != nil,
		"transcript":                  transcriptContextDTO(transcript),
		"chapters":                    chapterDTOs,
		"children":                    children,
		"recent_runs":                 runs,
		"selected_chapter":            selectedChapterDTO,
		"selected_child":              mapMediaAtomizationSelectedChild(selectedChild),
		"schema_status":               schema,
	}})
}

func resolveMediaAtomizationContextParent(db *gorm.DB, tenantID, rawID string) (*models.ContentItem, *models.Chapter, *models.ContentItem, bool, error) {
	id, err := uuid.Parse(strings.TrimSpace(rawID))
	if err != nil {
		return nil, nil, nil, false, errors.New("Invalid media atomization context id")
	}

	var item models.ContentItem
	if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, id).First(&item).Error; err == nil {
		if item.Type != models.ContentTypeVideo && item.Type != models.ContentTypePodcast {
			return nil, nil, nil, false, errors.New("Media Studio only applies to VIDEO/PODCAST items")
		}
		if item.ParentContentItemID != nil {
			var parent models.ContentItem
			if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, *item.ParentContentItemID).First(&parent).Error; err != nil {
				return nil, nil, nil, false, nil
			}
			var chapter models.Chapter
			var selectedChapter *models.Chapter
			if err := db.Where("tenant_id = ? AND child_content_item_id = ?", tenantID, item.PublicID).First(&chapter).Error; err == nil {
				selectedChapter = &chapter
			}
			return &parent, selectedChapter, &item, true, nil
		}
		return &item, nil, nil, true, nil
	} else if !errors.Is(err, gorm.ErrRecordNotFound) {
		return nil, nil, nil, false, err
	}

	var chapter models.Chapter
	if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, id).First(&chapter).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, nil, false, nil
		}
		return nil, nil, nil, false, err
	}
	var parent models.ContentItem
	if err := db.Where("tenant_id = ? AND transcript_id = ? AND parent_content_item_id IS NULL", tenantID, chapter.TranscriptID).First(&parent).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return nil, nil, nil, false, nil
		}
		return nil, nil, nil, false, err
	}
	var child *models.ContentItem
	if chapter.ChildContentItemID != nil {
		var childItem models.ContentItem
		if err := db.Where("tenant_id = ? AND public_id = ?", tenantID, *chapter.ChildContentItemID).First(&childItem).Error; err == nil {
			child = &childItem
		}
	}
	return &parent, &chapter, child, true, nil
}

func mapMediaAtomizationContextParent(item *models.ContentItem) gin.H {
	return gin.H{
		"id":                              item.PublicID.String(),
		"tenant_id":                       item.TenantID,
		"type":                            item.Type,
		"title":                           item.Title,
		"status":                          item.Status,
		"source":                          item.Source,
		"source_name":                     item.SourceName,
		"source_feed_url":                 item.SourceFeedURL,
		"media_url":                       item.MediaURL,
		"thumbnail_url":                   item.ThumbnailURL,
		"duration_sec":                    item.DurationSec,
		"transcript_id":                   uuidPtrString(item.TranscriptID),
		"chaptering_status":               item.ChapteringStatus,
		"atomization_override":            item.AtomizationOverride,
		"atomization_override_reason":     item.AtomizationOverrideReason,
		"manual_atomization_requested_at": item.ManualAtomizationRequestedAt,
		"playback_url":                    item.PlaybackURL,
		"playback_type":                   item.PlaybackType,
		"fallback_playback_url":           item.FallbackPlaybackURL,
		"has_video":                       item.HasVideo,
		"updated_at":                      item.UpdatedAt,
	}
}

func mapMediaAtomizationSelectedChild(item *models.ContentItem) interface{} {
	if item == nil {
		return nil
	}
	return gin.H{
		"id":                    item.PublicID.String(),
		"title":                 item.Title,
		"status":                item.Status,
		"feed_visibility":       item.FeedVisibility,
		"duration_sec":          item.DurationSec,
		"duration_bucket":       item.DurationBucket,
		"chapter_index":         item.ChapterIndex,
		"chapter_start_ms":      item.ChapterStartMs,
		"chapter_end_ms":        item.ChapterEndMs,
		"playback_url":          item.PlaybackURL,
		"playback_type":         item.PlaybackType,
		"fallback_playback_url": item.FallbackPlaybackURL,
		"has_video":             item.HasVideo,
		"updated_at":            item.UpdatedAt,
	}
}

func transcriptContextDTO(transcript *models.Transcript) interface{} {
	if transcript == nil {
		return nil
	}
	dto := mapStudioTranscript(transcript)
	return dto
}

func uuidPtrString(id *uuid.UUID) *string {
	if id == nil {
		return nil
	}
	value := id.String()
	return &value
}

func AdminListMediaAtomizationFeedUnits(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		if c.Query("view") == "list" {
			c.JSON(503, utils.HTTPError{Code: 503, Message: "Published media requires the canonical CMS migrations"})
			return
		}
		c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media publication ledger unavailable until schema migration is applied", Data: gin.H{"items": []interface{}{}, "schema_status": schema}})
		return
	}
	type feedUnitRow struct {
		PublicationAt       *time.Time `json:"publication_at"`
		ChapterStartMs      *int       `json:"chapter_start_ms"`
		ChapterEndMs        *int       `json:"chapter_end_ms"`
		ID                  string     `json:"id"`
		Title               *string    `json:"title"`
		SourceName          *string    `json:"source_name"`
		DurationSec         *int       `json:"duration_sec"`
		TranscriptID        *string    `json:"transcript_id"`
		TranscriptState     string     `json:"transcript_state"`
		PublicationPath     string     `json:"publication_path"`
		FeedVisibility      string     `json:"feed_visibility"`
		Status              string     `json:"status"`
		ParentID            *string    `json:"parent_id"`
		ParentTitle         *string    `json:"parent_title"`
		ChildCount          int64      `json:"child_count"`
		LatestError         *string    `json:"latest_error"`
		PlaybackURL         *string    `json:"playback_url"`
		PlaybackType        *string    `json:"playback_type"`
		FallbackPlaybackURL *string    `json:"fallback_playback_url"`
		HasVideo            *bool      `json:"has_video"`
		UpdatedAt           time.Time  `json:"updated_at"`
	}

	where := []string{"publication_path <> 'other'"}
	args := []interface{}{principal.TenantID}
	if path := strings.TrimSpace(c.Query("path")); path != "" && path != "all" {
		where = append(where, "publication_path = ?")
		args = append(args, path)
	}
	if source := strings.TrimSpace(c.Query("source")); source != "" {
		where = append(where, "(source_name ILIKE ? OR parent_title ILIKE ?)")
		args = append(args, "%"+source+"%", "%"+source+"%")
	}
	if q := strings.TrimSpace(c.Query("q")); q != "" {
		where = append(where, "(title ILIKE ? OR parent_title ILIKE ? OR source_name ILIKE ?)")
		args = append(args, "%"+q+"%", "%"+q+"%", "%"+q+"%")
	}
	limit := boundedLimit(c.Query("limit"), 80, 200)
	rawArgs := []interface{}{
		podsMinDurationSec, podsHardMaxDurationSec, atomizationMinParentDurationSec,
		podsMinDurationSec, podsHardMaxDurationSec,
		podsMinDurationSec, podsHardMaxDurationSec,
		podsMinDurationSec, podsHardMaxDurationSec,
		podsHardMaxDurationSec,
	}
	rawArgs = append(rawArgs, args...)

	rows := []feedUnitRow{}
	query := `
		SELECT *
		FROM (
			SELECT
				i.public_id::text AS id,
				i.chapter_start_ms, i.chapter_end_ms,
				(SELECT g.activation_at FROM atomization_generations g JOIN atomization_chapter_units u ON u.generation_id=g.public_id AND u.tenant_id=g.tenant_id WHERE g.tenant_id=i.tenant_id AND u.candidate_content_item_id=i.public_id AND g.state='active' LIMIT 1) AS publication_at,
				i.title,
				COALESCE(i.source_name, p.source_name) AS source_name,
				i.duration_sec,
				i.transcript_id::text AS transcript_id,
				CASE WHEN i.transcript_id IS NULL THEN 'missing' ELSE 'ready' END AS transcript_state,
				CASE
					WHEN i.is_feed_unit = TRUE
						AND i.feed_visibility = 'visible'
						AND i.status = 'READY'
						AND (
							i.duration_sec IS NULL OR i.duration_sec < ? OR i.duration_sec > ?
							OR COALESCE(i.playback_url, i.media_url) IS NULL OR COALESCE(i.playback_url, i.media_url) = ''
							OR i.thumbnail_url IS NULL OR i.thumbnail_url = ''
							OR (p.public_id IS NOT NULL AND COALESCE(p.duration_sec, 0) <= ?)
						)
						THEN 'invalid'
					WHEN i.parent_content_item_id IS NOT NULL
						AND i.is_feed_unit = TRUE
						AND i.feed_visibility = 'visible'
						AND i.status = 'READY'
						AND i.duration_sec BETWEEN ? AND ?
						AND COALESCE(i.playback_url, i.media_url) IS NOT NULL AND COALESCE(i.playback_url, i.media_url) <> ''
						AND i.thumbnail_url IS NOT NULL AND i.thumbnail_url <> ''
						THEN 'atomized'
					WHEN i.parent_content_item_id IS NULL
						AND i.transcript_id IS NOT NULL
						AND i.is_feed_unit = TRUE
						AND i.feed_visibility = 'visible'
						AND i.status = 'READY'
						AND i.duration_sec BETWEEN ? AND ?
						AND COALESCE(i.playback_url, i.media_url) IS NOT NULL AND COALESCE(i.playback_url, i.media_url) <> ''
						AND i.thumbnail_url IS NOT NULL AND i.thumbnail_url <> ''
						THEN 'direct_transcript'
					WHEN i.parent_content_item_id IS NULL
						AND i.transcript_id IS NULL
						AND i.is_feed_unit = TRUE
						AND i.feed_visibility = 'visible'
						AND i.status = 'READY'
						AND i.duration_sec BETWEEN ? AND ?
						AND COALESCE(i.playback_url, i.media_url) IS NOT NULL AND COALESCE(i.playback_url, i.media_url) <> ''
						AND i.thumbnail_url IS NOT NULL AND i.thumbnail_url <> ''
						THEN 'direct_no_transcript'
					WHEN i.parent_content_item_id IS NULL
						AND i.transcript_id IS NULL
						AND i.duration_sec > ?
						AND NOT (i.is_feed_unit = TRUE AND i.feed_visibility = 'visible')
						AND i.status <> 'ARCHIVED'
						AND EXISTS (SELECT 1 FROM content_stage_requests ms WHERE ms.tenant_id=i.tenant_id AND ms.content_item_id=i.public_id AND ms.processing_generation=i.processing_generation AND ms.stage='pods_media_artifacts' AND ms.state='verified')
						THEN 'blocked_transcript'
					ELSE 'other'
				END AS publication_path,
				i.feed_visibility,
				i.status,
				i.parent_content_item_id::text AS parent_id,
				p.title AS parent_title,
				(SELECT COUNT(child.id) FROM content_items child WHERE child.tenant_id = i.tenant_id AND child.parent_content_item_id = i.public_id AND child.status <> 'ARCHIVED') AS child_count,
				CASE
					WHEN (
						SELECT r.status
						FROM media_atomization_runs r
						WHERE r.parent_content_item_id = COALESCE(i.parent_content_item_id, i.public_id)
						ORDER BY r.updated_at DESC
						LIMIT 1
					) = 'failed'
					THEN (
						SELECT r.error_message
						FROM media_atomization_runs r
						WHERE r.parent_content_item_id = COALESCE(i.parent_content_item_id, i.public_id)
						ORDER BY r.updated_at DESC
						LIMIT 1
					)
					ELSE NULL
				END AS latest_error,
				COALESCE(i.playback_url, i.media_url) AS playback_url,
				i.playback_type,
				i.fallback_playback_url,
				i.has_video,
				i.updated_at
			FROM content_items i
			LEFT JOIN content_items p ON p.public_id = i.parent_content_item_id AND p.tenant_id = i.tenant_id
			WHERE i.tenant_id = ? AND i.type IN ('VIDEO','PODCAST')
		) publication_rows
		WHERE ` + strings.Join(where, " AND ")
	if c.Query("view") == "list" {
		limit = boundedLimit(c.Query("limit"), 25, 100)
		var page struct {
			Items       datatypes.JSON
			Total       int64
			ParentCount int64
		}
		rawArgs = append(rawArgs, c.Query("cursor"), limit+1)
		if err := db.Raw(`WITH inventory AS (`+query+`), published AS (SELECT * FROM inventory WHERE publication_path IN ('atomized','direct_transcript','direct_no_transcript')), page AS (SELECT * FROM published WHERE id>? ORDER BY id LIMIT ?) SELECT (SELECT COALESCE(jsonb_agg(to_jsonb(page)),'[]'::jsonb) FROM page) AS items,(SELECT COUNT(*) FROM published) AS total,(SELECT COUNT(DISTINCT COALESCE(parent_id,id)) FROM published) AS parent_count`, rawArgs...).Scan(&page).Error; err != nil {
			mediaAtomizationQueryError(c, err)
			return
		}
		if err := decodeMediaProjectionJSON(page.Items, &rows); err != nil {
			mediaAtomizationQueryError(c, err)
			return
		}
		next := ""
		if len(rows) > limit {
			rows = rows[:limit]
			next = rows[len(rows)-1].ID
		}
		c.JSON(200, utils.ResponseMessage{Code: 200, Data: gin.H{"items": rows, "total": page.Total, "parent_count": page.ParentCount, "next_cursor": next, "updated_at": time.Now().UTC()}})
		return
	}
	rawArgs = append(rawArgs, limit)
	if err := db.Raw(query+` ORDER BY updated_at DESC LIMIT ?`, rawArgs...).Scan(&rows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media publication ledger fetched", Data: gin.H{"items": rows, "schema_status": schema}})
}

func AdminListMediaAtomizationChapters(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization chapters unavailable until schema migration is applied", Data: gin.H{"items": []interface{}{}, "schema_status": schema}})
		return
	}
	type chapterRow struct {
		ID                    string                     `json:"id"`
		Title                 string                     `json:"title"`
		Summary               *string                    `json:"summary"`
		ParentID              string                     `json:"parent_id"`
		ParentTitle           *string                    `json:"parent_title"`
		ChildID               *string                    `json:"child_id"`
		SourceName            *string                    `json:"source_name"`
		Status                string                     `json:"status"`
		FeedVisibility        *string                    `json:"feed_visibility"`
		Confidence            *float64                   `json:"confidence"`
		StartMs               int                        `json:"start_ms"`
		EndMs                 *int                       `json:"end_ms"`
		DurationMs            int                        `json:"duration_ms"`
		DurationBucket        *string                    `json:"duration_bucket"`
		NeedsReviewReason     *string                    `json:"needs_review_reason"`
		PlaybackURL           *string                    `json:"playback_url"`
		PlaybackType          *string                    `json:"playback_type"`
		FallbackPlaybackURL   *string                    `json:"fallback_playback_url"`
		HasVideo              *bool                      `json:"has_video"`
		UpdatedAt             time.Time                  `json:"updated_at"`
		LatestAutopilotAction *studioLatestActionSummary `json:"latest_autopilot_action,omitempty" gorm:"-"`
	}
	where := []string{"ch.tenant_id = ?", "p.type IN ('VIDEO','PODCAST')"}
	args := []interface{}{principal.TenantID}
	if parentID := strings.TrimSpace(c.Query("parent_id")); parentID != "" {
		where = append(where, "p.public_id::text=?")
		args = append(args, parentID)
	}
	switch strings.TrimSpace(c.Query("review")) {
	case "true", "needed":
		where = append(where, "(ch.status = 'needs_review' OR c.feed_visibility = 'review')")
		// Planner markers can need editorial attention before any media child
		// exists. They are not executable chapter approvals: this queue must
		// match the approval endpoint's child requirement and current lineage.
		where = append(where, "c.public_id IS NOT NULL", "c.parent_content_item_id = p.public_id", "c.status <> 'ARCHIVED'", "p.status <> 'ARCHIVED'")
		where = append(where, `(COALESCE(c.metadata->>'atomization_generation_id','') = '' OR EXISTS (
			SELECT 1 FROM atomization_generations g WHERE g.tenant_id=p.tenant_id
			AND g.parent_content_item_id=p.public_id AND g.processing_generation=p.processing_generation
			AND g.public_id::text=c.metadata->>'atomization_generation_id' AND g.state<>'superseded'))`)
	case "published":
		where = append(where, "(ch.status = 'published' OR c.feed_visibility = 'visible')")
	case "rejected":
		where = append(where, "(ch.status = 'rejected' OR c.status = 'ARCHIVED')")
	case "embedding_pending":
		where = append(where, "(ch.status = 'embedding_pending' OR c.feed_visibility = 'embedding_pending')")
	}
	if bucket := strings.TrimSpace(c.Query("bucket")); bucket != "" {
		where = append(where, "COALESCE(ch.duration_bucket, c.duration_bucket) = ?")
		args = append(args, bucket)
	}
	if q := strings.TrimSpace(c.Query("q")); q != "" {
		where = append(where, "(ch.title ILIKE ? OR p.title ILIKE ? OR p.source_name ILIKE ?)")
		args = append(args, "%"+q+"%", "%"+q+"%", "%"+q+"%")
	}
	limit := boundedLimit(c.Query("limit"), 50, 200)
	args = append(args, limit)
	rows := []chapterRow{}
	if err := db.Raw(`
		SELECT ch.public_id::text AS id, ch.title, ch.summary,
			p.public_id::text AS parent_id, p.title AS parent_title,
			ch.child_content_item_id::text AS child_id, p.source_name,
			ch.status, c.feed_visibility, ch.confidence,
			ch.start_ms, ch.end_ms,
			COALESCE(ch.end_ms - ch.start_ms, COALESCE(c.duration_sec, 0) * 1000, 0) AS duration_ms,
			COALESCE(ch.duration_bucket, c.duration_bucket) AS duration_bucket,
			ch.needs_review_reason,
			c.playback_url, c.playback_type, c.fallback_playback_url, c.has_video,
			ch.updated_at
		FROM chapters ch
		JOIN transcripts t ON t.public_id = ch.transcript_id
		JOIN content_items p ON p.transcript_id = t.public_id AND p.tenant_id = ch.tenant_id
		LEFT JOIN content_items c ON c.public_id = ch.child_content_item_id AND c.tenant_id = ch.tenant_id
		WHERE `+strings.Join(where, " AND ")+`
		ORDER BY ch.updated_at DESC
		LIMIT ?`, args...).Scan(&rows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	if len(rows) > 0 {
		chapterIDs := make([]uuid.UUID, 0, len(rows))
		for _, r := range rows {
			if id, err := uuid.Parse(r.ID); err == nil {
				chapterIDs = append(chapterIDs, id)
			}
		}
		latestByChapter := loadLatestStudioActionsByChapterIDs(db, principal.TenantID, chapterIDs)
		for i := range rows {
			if id, err := uuid.Parse(rows[i].ID); err == nil {
				if summary, ok := latestByChapter[id]; ok {
					s := summary
					rows[i].LatestAutopilotAction = &s
				}
			}
		}
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization chapters fetched", Data: gin.H{"items": rows}})
}

func AdminListMediaAtomizationRuns(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization runs unavailable until schema migration is applied", Data: gin.H{"items": []interface{}{}, "schema_status": schema}})
		return
	}
	query := db.Model(&models.MediaAtomizationRun{}).Where("tenant_id = ?", principal.TenantID)
	if status := strings.TrimSpace(c.Query("status")); status != "" {
		query = query.Where("status = ?", status)
	}
	if phase := strings.TrimSpace(c.Query("phase")); phase != "" {
		query = query.Where("phase = ?", phase)
	}
	if parent := strings.TrimSpace(c.Query("parent_id")); parent != "" {
		if id, err := uuid.Parse(parent); err == nil {
			query = query.Where("parent_content_item_id = ?", id)
		}
	}
	limit := boundedLimit(c.Query("limit"), 30, 100)
	var runs []models.MediaAtomizationRun
	if err := query.Order("updated_at DESC").Limit(limit).Find(&runs).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization runs fetched", Data: gin.H{"items": runs}})
}

type mediaAtomizationPipelineItem struct {
	ProcessingGeneration         int64                `json:"processing_generation"`
	Lane                         string               `json:"lane"`
	CurrentPhase                 string               `json:"current_phase"`
	Disposition                  string               `json:"disposition"`
	ParkedReason                 string               `json:"parked_reason,omitempty"`
	FeedVisibility               string               `json:"feed_visibility"`
	IsFeedUnit                   bool                 `json:"is_feed_unit"`
	ID                           string               `json:"id"`
	Title                        *string              `json:"title"`
	Status                       string               `json:"status"`
	ChapteringStatus             *string              `json:"chaptering_status"`
	SourceName                   *string              `json:"source_name"`
	DurationSec                  *int                 `json:"duration_sec"`
	TranscriptID                 *string              `json:"transcript_id"`
	TranscriptState              string               `json:"transcript_state"`
	ChildCount                   int64                `json:"child_count"`
	ChildDurationSec             int64                `json:"child_duration_sec"`
	CoveragePercent              *float64             `json:"coverage_percent"`
	PublishedCount               int64                `json:"published_count"`
	ReviewCount                  int64                `json:"review_count"`
	EmbeddingPendingCount        int64                `json:"embedding_pending_count"`
	LatestError                  *string              `json:"latest_error"`
	RunStatus                    *string              `json:"run_status"`
	RunPhase                     *string              `json:"run_phase"`
	MediaStageState              *string              `json:"media_stage_state"`
	MediaStagePhase              *string              `json:"media_stage_phase"`
	TranscriptStageState         *string              `json:"transcript_stage_state"`
	AtomizationStageState        *string              `json:"atomization_stage_state"`
	ActiveAttemptID              *string              `json:"active_attempt_id"`
	GenerationID                 *string              `json:"generation_id"`
	CurrentFailure               *string              `json:"current_failure"`
	CurrentFailureSummary        *string              `json:"current_failure_summary"`
	DeferredFailureClass         *string              `json:"deferred_failure_class,omitempty"`
	DeferredFailureSummary       *string              `json:"deferred_failure_summary,omitempty"`
	DeferredNotBeforeAt          *time.Time           `json:"deferred_not_before_at,omitempty"`
	ActiveStageAttemptCount      int64                `json:"active_stage_attempt_count,omitempty"`
	HistoricalFailureCount       int64                `json:"historical_failure_count"`
	ExpectedChapterCount         int64                `json:"expected_chapter_count"`
	VerifiedChapterCount         int64                `json:"verified_chapter_count"`
	FailedOrStuck                bool                 `json:"failed_or_stuck"`
	AtomizationOverride          *string              `json:"atomization_override"`
	AtomizationOverrideReason    *string              `json:"atomization_override_reason"`
	ManualAtomizationRequestedAt *time.Time           `json:"manual_atomization_requested_at"`
	UpdatedAt                    time.Time            `json:"updated_at"`
	AgeSeconds                   int64                `json:"age_seconds"`
	LastProgressAt               *time.Time           `json:"last_progress_at,omitempty"`
	PrimaryAction                string               `json:"primary_action"`
	ActionHref                   string               `json:"action_href"`
	AllowedActions               []string             `json:"allowed_actions" gorm:"-"`
	Actions                      []mediaJourneyAction `json:"actions" gorm:"-"`
	BlockedReason                string               `json:"blocked_reason,omitempty"`
	BlockingReason               string               `json:"blocking_reason,omitempty"`
	Retryable                    bool                 `json:"retryable"`
	UnresolvedEffects            int64                `json:"unresolved_effects"`
}

type mediaAtomizationPipelineColumn struct {
	Key            string                         `json:"key"`
	Label          string                         `json:"label"`
	Count          int                            `json:"count"`
	Items          []mediaAtomizationPipelineItem `json:"items"`
	DisplayedCount int                            `json:"displayed_count"`
	NextCursor     string                         `json:"next_cursor,omitempty"`
}

func AdminGetMediaAtomizationPipeline(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	schema := getMediaAtomizationSchemaInfo(db)
	if !schema.Ready {
		if c.Query("view") == "list" {
			c.JSON(503, utils.HTTPError{Code: 503, Message: "Episode workflow requires the canonical CMS migrations"})
			return
		}
		c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization pipeline unavailable until schema migration is applied", Data: gin.H{
			"columns":       defaultPipelineColumns(),
			"schema_status": schema,
			"updated_at":    time.Now().UTC().Format(time.RFC3339),
		}})
		return
	}

	if c.Query("view") == "list" {
		adminMediaPipelineList(c, db, principal.TenantID)
		return
	}
	rows, err := loadMediaPipelineRows(db, principal.TenantID, pipelineQueryFilters(c))
	if err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	pageLimit := boundedLimit(c.Query("limit"), 240, 500)
	now := time.Now().UTC()
	columns := projectMediaPipelineRows(rows)
	// Count the complete projection before slicing any lane. Cursor is the
	// last displayed stable root ID, not an offset into a truncated query.
	for i := range columns {
		items := columns[i].Items
		if cursor := strings.TrimSpace(c.Query("cursor")); cursor != "" && c.Query("lane") == columns[i].Key {
			for j := range items {
				if items[j].ID == cursor {
					items = items[j+1:]
					break
				}
			}
		}
		if len(items) > pageLimit {
			columns[i].NextCursor = items[pageLimit-1].ID
			items = items[:pageLimit]
		}
		columns[i].Items = items
		columns[i].DisplayedCount = len(items)
	}

	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization pipeline fetched", Data: gin.H{
		"columns":       columns,
		"schema_status": schema,
		"updated_at":    now.Format(time.RFC3339),
	}})
}

func pipelineQueryFilters(c *gin.Context) map[string]string {
	filters := map[string]string{}
	for _, key := range []string{"status", "source", "q", "bucket", "review"} {
		filters[key] = c.Query(key)
	}
	return filters
}

func mediaPipelineQuery(tenant string, filters map[string]string) (string, []interface{}) {
	where := []string{
		"p.tenant_id = ?",
		"p.type IN ('VIDEO','PODCAST')",
		"p.parent_content_item_id IS NULL",
		"p.status <> 'ARCHIVED'",
		"COALESCE(p.chaptering_status, '') NOT IN ('cancelled', 'reset_cancelled', 'archived')",
		`NOT (
			COALESCE((SELECT sr.state FROM content_stage_requests sr
				WHERE sr.tenant_id = p.tenant_id AND sr.content_item_id = p.public_id
					AND sr.processing_generation = p.processing_generation AND sr.stage = 'pods_media_artifacts'
				ORDER BY sr.updated_at DESC LIMIT 1), '') IN ('cancelled', 'superseded')
			AND NOT (p.is_feed_unit = TRUE AND p.feed_visibility = 'visible' AND p.status = 'READY')
		)`,
	}
	args := []interface{}{tenant}
	if id := filters["id"]; id != "" {
		where = append(where, "p.public_id = ?")
		args = append(args, id)
	}
	if status := strings.TrimSpace(filters["status"]); status != "" {
		where = append(where, "COALESCE(p.chaptering_status, 'unstarted') = ?")
		args = append(args, status)
	}
	if source := strings.TrimSpace(filters["source"]); source != "" {
		where = append(where, "(p.source_name ILIKE ? OR p.source_feed_url ILIKE ?)")
		args = append(args, "%"+source+"%", "%"+source+"%")
	}
	if q := strings.TrimSpace(filters["q"]); q != "" {
		where = append(where, "(p.title ILIKE ? OR p.source_name ILIKE ?)")
		args = append(args, "%"+q+"%", "%"+q+"%")
	}
	if bucket := strings.TrimSpace(filters["bucket"]); bucket != "" {
		where = append(where, "EXISTS (SELECT 1 FROM content_items bc WHERE bc.parent_content_item_id = p.public_id AND bc.duration_bucket = ?)")
		args = append(args, bucket)
	}
	if review := strings.TrimSpace(filters["review"]); review == "true" || review == "needed" {
		where = append(where, "EXISTS (SELECT 1 FROM content_items rc WHERE rc.parent_content_item_id = p.public_id AND rc.feed_visibility = 'review')")
	}

	return `
		SELECT p.public_id::text AS id, p.processing_generation, p.title, p.status, p.chaptering_status, p.source_name, p.feed_visibility, p.is_feed_unit,
			((SELECT COUNT(*) FROM media_artifact_manifests m WHERE m.tenant_id=p.tenant_id AND m.parent_content_item_id=p.public_id AND m.deleted_at IS NULL AND m.state IN ('uploading','uploaded','uncertain')) + (SELECT COUNT(*) FROM atomization_chapter_units u JOIN atomization_generations g ON g.tenant_id=u.tenant_id AND g.public_id=u.generation_id WHERE g.tenant_id=p.tenant_id AND g.parent_content_item_id=p.public_id AND (u.state IN ('claimed','running','verifying','uncertain') OR (u.state='failed' AND u.failure_class<>'verified_absent')))) AS unresolved_effects,
			p.duration_sec, p.transcript_id::text AS transcript_id,
			COALESCE((SELECT g.expected_units FROM atomization_generations g WHERE g.tenant_id=p.tenant_id AND g.parent_content_item_id=p.public_id AND g.processing_generation=p.processing_generation AND g.state<>'superseded' ORDER BY g.generation_number DESC LIMIT 1),0) AS expected_chapter_count,
			(SELECT g.public_id::text FROM atomization_generations g WHERE g.tenant_id=p.tenant_id AND g.parent_content_item_id=p.public_id AND g.processing_generation=p.processing_generation AND g.state<>'superseded' ORDER BY g.generation_number DESC LIMIT 1) AS generation_id,
			(SELECT COUNT(*) FROM atomization_chapter_units u JOIN atomization_generations g ON g.tenant_id=u.tenant_id AND g.public_id=u.generation_id WHERE g.tenant_id=p.tenant_id AND g.parent_content_item_id=p.public_id AND g.processing_generation=p.processing_generation AND g.state<>'superseded' AND u.state='verified' AND g.generation_number=(SELECT MAX(g2.generation_number) FROM atomization_generations g2 WHERE g2.tenant_id=p.tenant_id AND g2.parent_content_item_id=p.public_id AND g2.processing_generation=p.processing_generation AND g2.state<>'superseded')) AS verified_chapter_count,
			(SELECT sr.state FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.stage='pods_atomization' LIMIT 1) AS atomization_stage_state,
			(SELECT sr.failure_class FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state IN ('failed','uncertain','reconciling') ORDER BY sr.updated_at DESC LIMIT 1) AS current_failure,
			(SELECT COALESCE(NULLIF((SELECT a.failure_summary FROM content_stage_attempts a WHERE a.tenant_id=sr.tenant_id AND a.request_id=sr.public_id ORDER BY a.attempt_number DESC LIMIT 1),''), NULLIF(sr.terminal_proof->>'summary',''), sr.failure_class) FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state IN ('failed','uncertain','reconciling') ORDER BY sr.updated_at DESC LIMIT 1) AS current_failure_summary,
			(SELECT NULLIF(sr.failure_class,'') FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state='deferred' ORDER BY sr.updated_at DESC LIMIT 1) AS deferred_failure_class,
			(SELECT COALESCE(NULLIF((SELECT a.failure_summary FROM content_stage_attempts a WHERE a.tenant_id=sr.tenant_id AND a.request_id=sr.public_id ORDER BY a.attempt_number DESC LIMIT 1),''), NULLIF(sr.failure_class,'')) FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state='deferred' ORDER BY sr.updated_at DESC LIMIT 1) AS deferred_failure_summary,
			(SELECT sr.not_before_at FROM content_stage_requests sr WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state='deferred' ORDER BY sr.updated_at DESC LIMIT 1) AS deferred_not_before_at,
			COALESCE((SELECT COUNT(*) FROM content_stage_attempts a JOIN content_stage_requests sr ON sr.tenant_id=a.tenant_id AND sr.public_id=a.request_id WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id AND sr.processing_generation=p.processing_generation AND sr.blocking_scope<>'optional' AND sr.state IN ('queued','deferred','claimed','running','verifying')),0) AS active_stage_attempt_count,
			(SELECT COUNT(*) FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id=p.public_id AND r.status='failed') AS historical_failure_count,
			CASE WHEN p.transcript_id IS NULL THEN 'missing' ELSE 'ready' END AS transcript_state,
			COUNT(c.id) AS child_count,
			COALESCE(SUM(COALESCE(c.duration_sec, 0)), 0) AS child_duration_sec,
			CASE
				WHEN COALESCE(p.duration_sec, 0) > 0
				THEN ROUND((COALESCE(SUM(COALESCE(c.duration_sec, 0)), 0)::numeric / p.duration_sec::numeric) * 100, 1)::float
				ELSE NULL
			END AS coverage_percent,
			SUM(CASE WHEN c.feed_visibility = 'visible' AND c.status = 'READY' THEN 1 ELSE 0 END) AS published_count,
			SUM(CASE WHEN c.feed_visibility = 'review' THEN 1 ELSE 0 END) AS review_count,
			SUM(CASE WHEN c.feed_visibility = 'embedding_pending' THEN 1 ELSE 0 END) AS embedding_pending_count,
			CASE
				WHEN (SELECT r.status FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1) = 'failed'
				THEN (SELECT r.error_message FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1)
				ELSE NULL
			END AS latest_error,
			(SELECT r.status FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1) AS run_status,
			(SELECT r.phase FROM media_atomization_runs r WHERE r.tenant_id=p.tenant_id AND r.parent_content_item_id = p.public_id ORDER BY r.updated_at DESC LIMIT 1) AS run_phase,
			(SELECT sr.state FROM content_stage_requests sr
				WHERE sr.tenant_id = p.tenant_id AND sr.content_item_id = p.public_id
					AND sr.processing_generation = p.processing_generation AND sr.stage = 'pods_media_artifacts'
				ORDER BY sr.updated_at DESC LIMIT 1) AS media_stage_state,
			(SELECT ev.payload->>'phase' FROM content_stage_events ev
				JOIN content_stage_requests sr ON sr.tenant_id=ev.tenant_id AND sr.public_id=ev.request_id
				WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id
					AND sr.processing_generation=p.processing_generation AND sr.stage='pods_media_artifacts'
					AND ev.event_type LIKE 'checkpoint:%'
				ORDER BY ev.sequence DESC LIMIT 1) AS media_stage_phase,
			(SELECT sr.state FROM content_stage_requests sr
				WHERE sr.tenant_id = p.tenant_id AND sr.content_item_id = p.public_id
					AND sr.processing_generation = p.processing_generation AND sr.stage = 'pods_transcript'
				ORDER BY sr.updated_at DESC LIMIT 1) AS transcript_stage_state,
			(SELECT a.public_id::text FROM content_stage_attempts a
				JOIN content_stage_requests sr ON sr.tenant_id=a.tenant_id AND sr.public_id=a.request_id
				WHERE sr.tenant_id=p.tenant_id AND sr.content_item_id=p.public_id
					AND sr.processing_generation=p.processing_generation
					AND sr.state IN ('claimed','running','verifying','uncertain','reconciling')
				ORDER BY a.created_at DESC LIMIT 1) AS active_attempt_id,
			(
				p.chaptering_status = 'failed'
				OR p.status = 'FAILED'
			) AS failed_or_stuck,
			p.atomization_override,
			p.atomization_override_reason,
			p.manual_atomization_requested_at,
			p.updated_at
		FROM content_items p
		LEFT JOIN content_items c ON c.parent_content_item_id = p.public_id AND c.tenant_id = p.tenant_id AND c.status <> 'ARCHIVED'
		AND (EXISTS (SELECT 1 FROM atomization_chapter_units cu JOIN atomization_generations cg ON cg.tenant_id=cu.tenant_id AND cg.public_id=cu.generation_id WHERE cu.tenant_id=p.tenant_id AND cu.candidate_content_item_id=c.public_id AND cg.parent_content_item_id=p.public_id AND cg.processing_generation=p.processing_generation AND cg.state<>'superseded' AND cg.generation_number=(SELECT MAX(ng.generation_number) FROM atomization_generations ng WHERE ng.tenant_id=p.tenant_id AND ng.parent_content_item_id=p.public_id AND ng.processing_generation=p.processing_generation AND ng.state<>'superseded')) OR NOT EXISTS (SELECT 1 FROM atomization_generations ag WHERE ag.tenant_id=p.tenant_id AND ag.parent_content_item_id=p.public_id))
		WHERE ` + strings.Join(where, " AND ") + `
		GROUP BY p.public_id, p.tenant_id, p.processing_generation, p.title, p.status, p.chaptering_status, p.source_name, p.duration_sec, p.transcript_id, p.atomization_override, p.atomization_override_reason, p.manual_atomization_requested_at, p.updated_at, p.feed_visibility, p.is_feed_unit
		ORDER BY p.updated_at DESC, p.public_id DESC`, args
}

func loadMediaPipelineRows(db *gorm.DB, tenant string, filters map[string]string) ([]mediaAtomizationPipelineItem, error) {
	query, args := mediaPipelineQuery(tenant, filters)
	rows := []mediaAtomizationPipelineItem{}
	if err := db.Raw(query, args...).Scan(&rows).Error; err != nil {
		return nil, err
	}

	return rows, nil
}

func projectMediaPipelineRows(rows []mediaAtomizationPipelineItem) []mediaAtomizationPipelineColumn {
	now := time.Now().UTC()
	columns := defaultPipelineColumns()
	index := map[string]int{}
	for i := range columns {
		index[columns[i].Key] = i
		columns[i].Items = []mediaAtomizationPipelineItem{}
	}
	for i := range rows {
		if rows[i].AtomizationStageState != nil {
			rows[i].FailedOrStuck = rows[i].CurrentFailure != nil
			rows[i].LatestError = rows[i].CurrentFailureSummary
			if rows[i].LatestError == nil {
				rows[i].LatestError = rows[i].CurrentFailure
			}
			rows[i].RunStatus = rows[i].AtomizationStageState
		}
		rows[i].AgeSeconds = int64(now.Sub(rows[i].UpdatedAt).Seconds())
		rows[i].ActionHref = "/platform/media/atomization?tab=studio&item=" + rows[i].ID
		rows[i].PrimaryAction = pipelineActionForItem(rows[i])
		key := pipelineStageForItem(rows[i])
		rows[i].Lane = key
		rows[i].CurrentPhase = pipelineCurrentPhase(rows[i], key)
		rows[i].Disposition, rows[i].ParkedReason = pipelineDisposition(rows[i], key)
		rows[i].BlockingReason = pipelineBlockingReason(rows[i])
		rows[i].AllowedActions = []string{"inspect"}
		switch key {
		case "awaiting_download":
			rows[i].AllowedActions = append(rows[i].AllowedActions, "download")
		case "media":
			if rows[i].MediaStageState != nil && (*rows[i].MediaStageState == models.ContentStageQueued || *rows[i].MediaStageState == models.ContentStageDeferred) {
				rows[i].AllowedActions = append(rows[i].AllowedActions, "hold_download")
			}
		case "transcript":
			if rows[i].TranscriptStageState != nil && *rows[i].TranscriptStageState == models.ContentStageAwaitingApproval {
				rows[i].AllowedActions = append(rows[i].AllowedActions, "approve_transcript")
			}
		case "review":
			rows[i].AllowedActions = append(rows[i].AllowedActions, "review")
		case "failed":
			if rows[i].UnresolvedEffects == 0 {
				rows[i].AllowedActions = append(rows[i].AllowedActions, "archive")
			}
			if rows[i].UnresolvedEffects == 0 && rows[i].AtomizationStageState != nil && *rows[i].AtomizationStageState == models.ContentStageFailed && rows[i].CurrentFailure != nil && (*rows[i].CurrentFailure == "verified_absent_budget_exhausted" || *rows[i].CurrentFailure == "finalization_recovery_exhausted" || *rows[i].CurrentFailure == "contextual_plan_invalid") {
				rows[i].AllowedActions = append(rows[i].AllowedActions, "retry_atomization")
				rows[i].Retryable = true
			} else {
				rows[i].BlockedReason = "Reconcile the current failed or uncertain stage before retrying"
			}
		}
		col := index[key]
		columns[col].Count++
		columns[col].Items = append(columns[col].Items, rows[i])
	}
	return columns
}

func pipelineCurrentPhase(item mediaAtomizationPipelineItem, lane string) string {
	if item.MediaStagePhase != nil && (item.MediaStageState != nil && (*item.MediaStageState == models.ContentStageRunning || *item.MediaStageState == models.ContentStageVerifying)) {
		return strings.TrimSpace(*item.MediaStagePhase)
	}
	if item.RunPhase != nil && strings.TrimSpace(*item.RunPhase) != "" && (lane == "planning" || lane == "embedding" || lane == "review") {
		return strings.TrimSpace(*item.RunPhase)
	}
	for _, state := range []*string{item.AtomizationStageState, item.TranscriptStageState, item.MediaStageState} {
		if state != nil && strings.TrimSpace(*state) != "" {
			return strings.TrimSpace(*state)
		}
	}
	return lane
}

func pipelineBlockingReason(item mediaAtomizationPipelineItem) string {
	if item.CurrentFailure != nil && strings.TrimSpace(*item.CurrentFailure) != "" {
		return strings.TrimSpace(*item.CurrentFailure)
	}
	if (item.DeferredFailureClass != nil && strings.TrimSpace(*item.DeferredFailureClass) != "") || item.DeferredNotBeforeAt != nil {
		prefix := "Deferred"
		if item.DeferredNotBeforeAt != nil {
			if wait := time.Until(*item.DeferredNotBeforeAt).Round(time.Second); wait > 0 {
				prefix = fmt.Sprintf("Deferred (retry in %s)", wait)
			} else {
				prefix = "Deferred (retry due)"
			}
		}
		detail := ""
		if item.DeferredFailureSummary != nil && strings.TrimSpace(*item.DeferredFailureSummary) != "" {
			detail = strings.TrimSpace(*item.DeferredFailureSummary)
		} else if item.DeferredFailureClass != nil {
			detail = strings.TrimSpace(*item.DeferredFailureClass)
		}
		if item.ActiveStageAttemptCount > 0 {
			prefix = fmt.Sprintf("%s · attempt %d", prefix, item.ActiveStageAttemptCount)
		}
		if detail != "" {
			return prefix + " — " + detail
		}
		return prefix
	}
	if pipelineStageIsActive(item) {
		if item.ActiveAttemptID != nil && strings.TrimSpace(*item.ActiveAttemptID) != "" {
			if item.ActiveStageAttemptCount > 0 {
				return fmt.Sprintf("Running (attempt %d)", item.ActiveStageAttemptCount)
			}
			return "Running"
		}
		if item.ActiveStageAttemptCount > 0 {
			return fmt.Sprintf("Queued — waiting for phase slot (attempt %d)", item.ActiveStageAttemptCount)
		}
		return "Queued — waiting for phase slot"
	}
	if item.UnresolvedEffects > 0 {
		return "effect outcome requires reconciliation"
	}
	if item.MediaStageState != nil && *item.MediaStageState == models.ContentStageAwaitingApproval {
		return "Download admission is required; transcript processing waits for media"
	}
	if item.TranscriptStageState != nil && *item.TranscriptStageState == models.ContentStageAwaitingApproval {
		return "Generated transcription requires permission"
	}
	if item.TranscriptStageState != nil && *item.TranscriptStageState == models.ContentStageBlocked {
		return "Transcript processing is waiting for its predecessor"
	}
	if item.ReviewCount > 0 {
		return "editorial review is required"
	}
	return ""
}

func pipelineDisposition(item mediaAtomizationPipelineItem, lane string) (string, string) {
	if item.CurrentFailure != nil && strings.TrimSpace(*item.CurrentFailure) != "" && !pipelineStageIsActive(item) {
		return "parked_failed", "current durable stage failed"
	}
	if pipelineStageIsUncertain(item) {
		return "reconciling", "effect outcome requires reconciliation"
	}
	if pipelineStageIsActive(item) {
		return "active", "stage is currently executing"
	}
	if item.UnresolvedEffects > 0 {
		return "reconciling", "effects are still active or have an unknown outcome"
	}
	if item.TranscriptStageState != nil && (*item.TranscriptStageState == models.ContentStageAwaitingApproval || *item.TranscriptStageState == models.ContentStageBlocked) {
		return "parked_transcript", "transcript approval or media admission is required"
	}
	if lane == "review" || item.ReviewCount > 0 {
		return "parked_review", "editorial review is required"
	}
	if lane == "disabled" {
		return "cancelled", "atomization is disabled by policy"
	}
	if lane == "published" {
		return "published", "all required publication checks passed"
	}
	return "active", ""
}

func pipelineStageIsActive(item mediaAtomizationPipelineItem) bool {
	for _, state := range []*string{item.MediaStageState, item.TranscriptStageState, item.AtomizationStageState} {
		if state == nil {
			continue
		}
		switch strings.TrimSpace(*state) {
		case models.ContentStageQueued, models.ContentStageDeferred, models.ContentStageClaimed, models.ContentStageRunning, models.ContentStageVerifying:
			return true
		}
	}
	return false
}

func pipelineStageIsUncertain(item mediaAtomizationPipelineItem) bool {
	for _, state := range []*string{item.MediaStageState, item.TranscriptStageState, item.AtomizationStageState} {
		if state == nil {
			continue
		}
		switch strings.TrimSpace(*state) {
		case models.ContentStageUncertain, models.ContentStageReconciling:
			return true
		}
	}
	return false
}

func defaultPipelineColumns() []mediaAtomizationPipelineColumn {
	return []mediaAtomizationPipelineColumn{
		{Key: "ready", Label: "Ready"},
		{Key: "awaiting_download", Label: "Awaiting download"},
		{Key: "media", Label: "Preparing media"},
		{Key: "transcript", Label: "Awaiting transcript"},
		{Key: "planning", Label: "Planning + cutting"},
		{Key: "embedding", Label: "Embedding pending"},
		{Key: "review", Label: "Review"},
		{Key: "published", Label: "Published"},
		{Key: "disabled", Label: "Disabled"},
		{Key: "failed", Label: "Failed or reconciling"},
	}
}

func pipelineStageForItem(item mediaAtomizationPipelineItem) string {
	mediaStageState := ""
	if item.MediaStageState != nil {
		mediaStageState = strings.TrimSpace(*item.MediaStageState)
	}
	switch mediaStageState {
	case models.ContentStageAwaitingApproval, models.ContentStageBlocked:
		return "awaiting_download"
	case models.ContentStageQueued, models.ContentStageDeferred, models.ContentStageClaimed, models.ContentStageRunning, models.ContentStageVerifying:
		return "media"
	case models.ContentStageUncertain, models.ContentStageReconciling, models.ContentStageFailed:
		return "failed"
	case models.ContentStageCancelled, models.ContentStageSuperseded:
		return "disabled"
	}
	if item.DurationSec != nil && *item.DurationSec >= 270 && *item.DurationSec <= 2400 && item.Status == string(models.ContentStatusReady) && item.IsFeedUnit && item.FeedVisibility == "visible" {
		return "published"
	}
	if item.TranscriptID == nil {
		if item.CurrentFailure != nil && strings.TrimSpace(*item.CurrentFailure) != "" {
			return "failed"
		}
		transcriptStageState := ""
		if item.TranscriptStageState != nil {
			transcriptStageState = strings.TrimSpace(*item.TranscriptStageState)
		}
		switch transcriptStageState {
		case models.ContentStageAwaitingApproval, models.ContentStageBlocked, models.ContentStageQueued, models.ContentStageDeferred, models.ContentStageClaimed, models.ContentStageRunning, models.ContentStageVerifying:
			return "transcript"
		case models.ContentStageUncertain, models.ContentStageReconciling, models.ContentStageFailed:
			return "failed"
		}
	}
	if item.FailedOrStuck {
		return "failed"
	}
	if item.AtomizationStageState != nil {
		switch *item.AtomizationStageState {
		case "failed", "uncertain", "reconciling":
			return "failed"
		case "queued", "claimed", "running", "deferred", "verifying":
			return "planning"
		case "verified":
			if item.ReviewCount > 0 {
				return "review"
			}
			if item.EmbeddingPendingCount > 0 {
				return "embedding"
			}
			if item.ChildCount > 0 && item.PublishedCount == item.ChildCount {
				return "published"
			}
			return "embedding"
		}
	}
	if item.AtomizationOverride != nil && *item.AtomizationOverride == atomizationOverrideDisabled {
		return "disabled"
	}
	status := "unstarted"
	if item.ChapteringStatus != nil && *item.ChapteringStatus != "" {
		status = *item.ChapteringStatus
	}
	switch status {
	case "failed":
		return "failed"
	case "needs_review":
		return "review"
	case "completed", "published":
		return "published"
	case "embedding", "embedding_pending":
		return "embedding"
	case "cutting", "renditions", "children":
		return "planning"
	case "planning":
		return "planning"
	case "waiting_transcript", "transcript_ready":
		return "transcript"
	case "waiting_media":
		return "media"
	case "queued", "media_ready", "unstarted":
		return "ready"
	default:
		if item.TranscriptID == nil {
			return "transcript"
		}
		return "ready"
	}
}

func pipelineActionForItem(item mediaAtomizationPipelineItem) string {
	switch pipelineStageForItem(item) {
	case "disabled":
		return "Disabled"
	case "review":
		return "Review"
	case "failed":
		return "Inspect"
	case "published":
		return "Open"
	default:
		return "Open"
	}
}

func getMediaAtomizationSchemaInfo(db *gorm.DB) mediaAtomizationSchemaInfo {
	mediaAtomizationSchemaCache.Lock()
	defer mediaAtomizationSchemaCache.Unlock()
	if !mediaAtomizationSchemaCache.checkedAt.IsZero() && time.Since(mediaAtomizationSchemaCache.checkedAt) < mediaAtomizationSchemaCacheTTL {
		return mediaAtomizationSchemaCache.info
	}

	expectedColumns := map[string][]string{
		"content_items": {
			"processing_generation",
			"parent_content_item_id",
			"is_feed_unit",
			"feed_visibility",
			"chapter_index",
			"chapter_start_ms",
			"chapter_end_ms",
			"chapter_confidence",
			"chaptering_status",
			"duration_bucket",
			"playback_url",
			"playback_type",
			"fallback_playback_url",
			"has_video",
			"media_renditions",
			"atomization_override",
			"atomization_override_reason",
			"atomization_override_by",
			"atomization_override_at",
			"manual_atomization_requested_at",
		},
		"chapters": {
			"end_ms",
			"status",
			"confidence",
			"context_label",
			"boundary_reason",
			"merged_short_provenance",
			"standalone_score",
			"contains_sponsor_intro",
			"needs_review_reason",
			"duration_bucket",
			"child_content_item_id",
		},
	}
	expectedTables := []string{
		"media_atomization_runs", "media_atomization_policies", "atomization_generations",
		"atomization_chapter_units", "media_artifact_manifests", "content_stage_requests",
		"content_stage_attempts", "pods_episode_execution_slot", "pods_episode_dispositions",
	}

	type columnRow struct {
		TableName  string `gorm:"column:table_name"`
		ColumnName string `gorm:"column:column_name"`
	}
	columnRows := []columnRow{}
	if err := db.Raw(`
		SELECT table_name, column_name
		FROM information_schema.columns
		WHERE table_schema = CURRENT_SCHEMA()
			AND table_name IN ('content_items', 'chapters')
	`).Scan(&columnRows).Error; err != nil {
		info := mediaAtomizationSchemaInfo{
			Ready:   false,
			Missing: []string{"schema_probe"},
			Message: "Media atomization schema could not be verified: " + err.Error(),
		}
		mediaAtomizationSchemaCache.info = info
		mediaAtomizationSchemaCache.checkedAt = time.Now().UTC()
		return info
	}

	type tableRow struct {
		TableName string `gorm:"column:table_name"`
	}
	tableRows := []tableRow{}
	if err := db.Raw(`
		SELECT table_name
		FROM information_schema.tables
		WHERE table_schema = CURRENT_SCHEMA()
			AND table_name IN ('media_atomization_runs', 'media_atomization_policies', 'atomization_generations', 'atomization_chapter_units', 'media_artifact_manifests', 'content_stage_requests', 'content_stage_attempts', 'pods_episode_execution_slot', 'pods_episode_dispositions')
			AND table_type = 'BASE TABLE'
	`).Scan(&tableRows).Error; err != nil {
		info := mediaAtomizationSchemaInfo{
			Ready:   false,
			Missing: []string{"schema_probe"},
			Message: "Media atomization schema could not be verified: " + err.Error(),
		}
		mediaAtomizationSchemaCache.info = info
		mediaAtomizationSchemaCache.checkedAt = time.Now().UTC()
		return info
	}

	foundColumns := map[string]map[string]bool{}
	for _, row := range columnRows {
		if foundColumns[row.TableName] == nil {
			foundColumns[row.TableName] = map[string]bool{}
		}
		foundColumns[row.TableName][row.ColumnName] = true
	}
	foundTables := map[string]bool{}
	for _, row := range tableRows {
		foundTables[row.TableName] = true
	}

	missing := []string{}
	for table, columns := range expectedColumns {
		for _, column := range columns {
			if !foundColumns[table][column] {
				missing = append(missing, table+"."+column)
			}
		}
	}
	for _, table := range expectedTables {
		if !foundTables[table] {
			missing = append(missing, table)
		}
	}

	info := mediaAtomizationSchemaInfo{
		Ready:   len(missing) == 0,
		Missing: missing,
		Message: "Media atomization schema is ready.",
	}
	if !info.Ready {
		info.Message = "Media atomization schema is incomplete. Apply CMS migrations 20260627000000_media_atomization.sql, 20260627010000_media_atomization_operations.sql, 20260627020000_media_atomization_manual_controls.sql, and 20260627030000_media_atomization_unique_index_repair.sql, then restart CMS."
	}
	mediaAtomizationSchemaCache.info = info
	mediaAtomizationSchemaCache.checkedAt = time.Now().UTC()
	return info
}

func adminGetMediaAtomizationOverviewCompat(c *gin.Context, db *gorm.DB, tenantID string, schema mediaAtomizationSchemaInfo) {
	type nameCount struct {
		Name  string `json:"name"`
		Count int64  `json:"count"`
	}
	type sourcePerformance struct {
		SourceName       string  `json:"source_name"`
		SourceFeedURL    *string `json:"source_feed_url,omitempty"`
		ParentsProcessed int64   `json:"parents_processed"`
		ChildrenProduced int64   `json:"children_produced"`
		PublishedCount   int64   `json:"published_count"`
		ReviewCount      int64   `json:"review_count"`
		FailedCount      int64   `json:"failed_count"`
	}

	parentStatus := []nameCount{}
	sourcePerformanceRows := []sourcePerformance{}
	var parentCount, durationViolationCount int64

	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ?", tenantID, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Count(&parentCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}
	parentStatus = append(parentStatus, nameCount{Name: "schema_missing", Count: parentCount})

	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ? AND type IN ? AND status = ? AND (duration_sec < ? OR duration_sec > ?) AND media_url IS NOT NULL AND media_url != '' AND thumbnail_url IS NOT NULL AND thumbnail_url != ''",
			tenantID,
			[]models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast},
			models.ContentStatusReady,
			podsMinDurationSec,
			podsHardMaxDurationSec,
		).Count(&durationViolationCount).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	if err := db.Raw(`
		SELECT COALESCE(source_name, 'Unknown source') AS source_name,
			source_feed_url AS source_feed_url,
			COUNT(*) AS parents_processed,
			0 AS children_produced,
			0 AS published_count,
			0 AS review_count,
			SUM(CASE WHEN status = 'FAILED' THEN 1 ELSE 0 END) AS failed_count
		FROM content_items
		WHERE tenant_id = ? AND type IN ('VIDEO','PODCAST')
		GROUP BY COALESCE(source_name, 'Unknown source'), source_feed_url
		ORDER BY parents_processed DESC
		LIMIT 12`, tenantID).Scan(&sourcePerformanceRows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization overview fetched with degraded schema compatibility", Data: gin.H{
		"parent_status_counts":            parentStatus,
		"child_state_counts":              []interface{}{},
		"auto_published_count":            0,
		"review_needed_count":             0,
		"failed_stuck_count":              0,
		"duration_violation_count":        durationViolationCount,
		"visible_under_floor_count":       0,
		"visible_over_hard_max_count":     durationViolationCount,
		"short_parent_active_child_count": 0,
		"short_chapter_review_count":      0,
		"invariants": gin.H{
			"visible_under_floor_feed_units":   0,
			"visible_over_hard_max_feed_units": durationViolationCount,
			"parents_under_40m_with_children":  0,
			"short_chapters_awaiting_review":   0,
		},
		"policy": gin.H{
			"min_feed_unit_seconds":          podsMinDurationSec,
			"atomization_min_parent_seconds": atomizationMinParentDurationSec,
			"hard_max_feed_unit_seconds":     podsHardMaxDurationSec,
		},
		"average_chapters_per_parent": 0,
		"average_processing_seconds":  nil,
		"duration_distribution":       []interface{}{},
		"source_performance":          sourcePerformanceRows,
		"schema_status":               schema,
		"updated_at":                  time.Now().UTC().Format(time.RFC3339),
	}})
}

func adminListMediaAtomizationParentsCompat(c *gin.Context, db *gorm.DB, tenantID string, schema mediaAtomizationSchemaInfo) {
	type parentRow struct {
		ID                    string    `json:"id"`
		Title                 *string   `json:"title"`
		Status                string    `json:"status"`
		ChapteringStatus      *string   `json:"chaptering_status"`
		SourceName            *string   `json:"source_name"`
		SourceFeedURL         *string   `json:"source_feed_url"`
		DurationSec           *int      `json:"duration_sec"`
		TranscriptID          *string   `json:"transcript_id"`
		ChildCount            int64     `json:"child_count"`
		PublishedCount        int64     `json:"published_count"`
		ReviewCount           int64     `json:"review_count"`
		EmbeddingPendingCount int64     `json:"embedding_pending_count"`
		LatestError           *string   `json:"latest_error"`
		UpdatedAt             time.Time `json:"updated_at"`
	}
	where := []string{"tenant_id = ?", "type IN ('VIDEO','PODCAST')"}
	args := []interface{}{tenantID}
	if source := strings.TrimSpace(c.Query("source")); source != "" {
		where = append(where, "(source_name ILIKE ? OR source_feed_url ILIKE ?)")
		args = append(args, "%"+source+"%", "%"+source+"%")
	}
	if q := strings.TrimSpace(c.Query("q")); q != "" {
		where = append(where, "(title ILIKE ? OR source_name ILIKE ?)")
		args = append(args, "%"+q+"%", "%"+q+"%")
	}
	limit := boundedLimit(c.Query("limit"), 50, 200)
	args = append(args, limit)
	rows := []parentRow{}
	if err := db.Raw(`
		SELECT public_id::text AS id, title, status, NULL AS chaptering_status, source_name, source_feed_url,
			duration_sec, transcript_id::text AS transcript_id,
			0 AS child_count,
			0 AS published_count,
			0 AS review_count,
			0 AS embedding_pending_count,
			NULL AS latest_error,
			updated_at
		FROM content_items
		WHERE `+strings.Join(where, " AND ")+`
		ORDER BY updated_at DESC
		LIMIT ?`, args...).Scan(&rows).Error; err != nil {
		mediaAtomizationQueryError(c, err)
		return
	}

	schemaMessage := schema.Message
	longMessage := "Over the 40-minute feed ceiling. Suppressed from Pods by the compatibility hard cap until atomized."
	for i := range rows {
		msg := schemaMessage
		if rows[i].DurationSec != nil && *rows[i].DurationSec > podsHardMaxDurationSec {
			msg = longMessage + " " + schemaMessage
		}
		rows[i].LatestError = &msg
	}

	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Media atomization parents fetched with degraded schema compatibility", Data: gin.H{"items": rows, "schema_status": schema}})
}

func visibleLongParentLeakQuery(db *gorm.DB, tenantID string) *gorm.DB {
	return db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("parent_content_item_id IS NULL").
		Where("is_feed_unit = TRUE").
		Where("feed_visibility = ?", feedVisibilityVisible).
		Where("status = ?", models.ContentStatusReady).
		Where("duration_sec > ?", podsHardMaxDurationSec)
}

func visibleFeedDurationViolationQuery(db *gorm.DB, tenantID string) *gorm.DB {
	return db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("is_feed_unit = TRUE").
		Where("feed_visibility = ?", feedVisibilityVisible).
		Where("status = ?", models.ContentStatusReady).
		Where("(duration_sec IS NULL OR duration_sec < ? OR duration_sec > ?)", podsMinDurationSec, podsHardMaxDurationSec)
}

func validParentFeedUnitQuery(db *gorm.DB, tenantID string) *gorm.DB {
	return db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("parent_content_item_id IS NULL").
		Where("duration_sec BETWEEN ? AND ?", podsMinDurationSec, atomizationMinParentDurationSec).
		Where("status = ?", models.ContentStatusReady)
}

type mediaAtomizationRepairResult struct {
	UpdatedCount                     int64
	RemainingCount                   int64
	HiddenDurationViolationCount     int64
	ArchivedShortParentChildCount    int64
	RestoredParentCount              int64
	RestoredFuzzyChapterCount        int64
	RemainingVisibleUnderFloorCount  int64
	RemainingVisibleOverHardMaxCount int64
}

func repairMediaAtomizationDurationLeaks(db *gorm.DB, tenantID string) (mediaAtomizationRepairResult, error) {
	out := mediaAtomizationRepairResult{}
	now := time.Now().UTC()

	shortParentChildren := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("parent_content_item_id IS NOT NULL").
		Where("status <> ?", models.ContentStatusArchived).
		Where("EXISTS (SELECT 1 FROM content_items p WHERE p.public_id = content_items.parent_content_item_id AND p.tenant_id = content_items.tenant_id AND COALESCE(p.duration_sec, 0) <= ?)", atomizationMinParentDurationSec)
	if result := shortParentChildren.Updates(map[string]interface{}{
		"status":            models.ContentStatusArchived,
		"is_feed_unit":      false,
		"feed_visibility":   feedVisibilityHidden,
		"chaptering_status": "archived",
		"updated_at":        now,
	}); result.Error != nil {
		return out, result.Error
	} else {
		out.ArchivedShortParentChildCount = result.RowsAffected
		out.UpdatedCount += result.RowsAffected
	}

	shortParentChapters := db.Model(&models.Chapter{}).
		Where("tenant_id = ?", tenantID).
		Where("child_content_item_id IS NOT NULL").
		Where("EXISTS (SELECT 1 FROM content_items c JOIN content_items p ON p.public_id = c.parent_content_item_id AND p.tenant_id = c.tenant_id WHERE c.public_id = chapters.child_content_item_id AND c.tenant_id = chapters.tenant_id AND COALESCE(p.duration_sec, 0) <= ?)", atomizationMinParentDurationSec)
	if err := shortParentChapters.Updates(map[string]interface{}{
		"status":     chapterStatusRejected,
		"updated_at": now,
	}).Error; err != nil {
		return out, err
	}

	violations := visibleFeedDurationViolationQuery(db, tenantID)
	if result := violations.Updates(map[string]interface{}{
		"is_feed_unit":    false,
		"feed_visibility": feedVisibilityHidden,
		"chaptering_status": gorm.Expr(
			"CASE WHEN duration_sec > ? AND transcript_id IS NULL THEN ? WHEN duration_sec > ? THEN ? WHEN duration_sec IS NULL THEN ? ELSE ? END",
			podsHardMaxDurationSec,
			"waiting_transcript",
			podsHardMaxDurationSec,
			"transcript_ready",
			"duration_missing",
			"duration_invalid",
		),
		"updated_at": now,
	}); result.Error != nil {
		return out, result.Error
	} else {
		out.HiddenDurationViolationCount = result.RowsAffected
		out.UpdatedCount += result.RowsAffected
	}

	validParents := validParentFeedUnitQuery(db, tenantID)
	if result := validParents.Updates(map[string]interface{}{
		"is_feed_unit":    true,
		"feed_visibility": feedVisibilityVisible,
		"duration_bucket": gorm.Expr(durationBucketSQLExpr),
		"updated_at":      now,
	}); result.Error != nil {
		return out, result.Error
	} else {
		out.RestoredParentCount = result.RowsAffected
		out.UpdatedCount += result.RowsAffected
	}

	fuzzyChapters := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("parent_content_item_id IS NOT NULL").
		Where("duration_sec BETWEEN ? AND ?", podsMinDurationSec, (5*60)-1).
		Where("status = ?", models.ContentStatusReady).
		Where("(chaptering_status = ? OR chaptering_status IS NULL)", chapterStatusPublished).
		Where("EXISTS (SELECT 1 FROM content_items p WHERE p.public_id = content_items.parent_content_item_id AND p.tenant_id = content_items.tenant_id AND p.duration_sec > ?)", atomizationMinParentDurationSec)
	if result := fuzzyChapters.Updates(map[string]interface{}{
		"is_feed_unit":    true,
		"feed_visibility": feedVisibilityVisible,
		"duration_bucket": gorm.Expr(durationBucketSQLExpr),
		"updated_at":      now,
	}); result.Error != nil {
		return out, result.Error
	} else {
		out.RestoredFuzzyChapterCount = result.RowsAffected
		out.UpdatedCount += result.RowsAffected
	}

	if err := visibleFeedDurationViolationQuery(db, tenantID).Count(&out.RemainingCount).Error; err != nil {
		return out, err
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("is_feed_unit = TRUE AND feed_visibility = ? AND status = ?", feedVisibilityVisible, models.ContentStatusReady).
		Where("(duration_sec IS NULL OR duration_sec < ?)", podsMinDurationSec).
		Count(&out.RemainingVisibleUnderFloorCount).Error; err != nil {
		return out, err
	}
	if err := db.Model(&models.ContentItem{}).
		Where("tenant_id = ?", tenantID).
		Where("type IN ?", []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}).
		Where("is_feed_unit = TRUE AND feed_visibility = ? AND status = ?", feedVisibilityVisible, models.ContentStatusReady).
		Where("duration_sec > ?", podsHardMaxDurationSec).
		Count(&out.RemainingVisibleOverHardMaxCount).Error; err != nil {
		return out, err
	}
	return out, nil
}

func mediaAtomizationQueryError(c *gin.Context, err error) {
	c.JSON(http.StatusInternalServerError, utils.HTTPError{
		Code:    http.StatusInternalServerError,
		Message: "Media Studio could not read this section. This does not necessarily indicate missing migrations. Details: " + err.Error(),
	})
}

func boundedLimit(raw string, fallback, max int) int {
	limit, err := strconv.Atoi(raw)
	if err != nil || limit <= 0 {
		return fallback
	}
	if limit > max {
		return max
	}
	return limit
}

func AdminApproveAtomizedChapter(c *gin.Context) {
	updateAtomizedChapterReview(c, true)
}

func AdminRejectAtomizedChapter(c *gin.Context) {
	updateAtomizedChapterReview(c, false)
}

func updateAtomizedChapterReview(c *gin.Context, approve bool) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	chapterID, err := uuid.Parse(c.Param("chapter_id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid chapter id"})
		return
	}
	var req struct {
		ProposalActionID *string `json:"proposal_action_id"`
	}
	if c.Request.ContentLength > 0 {
		if err := c.ShouldBindJSON(&req); err != nil {
			c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid request"})
			return
		}
	}
	options := chapterReviewApplyOptions{ProposalActor: principal.Email, ResolveProposal: true}
	if req.ProposalActionID != nil && strings.TrimSpace(*req.ProposalActionID) != "" {
		proposalID, err := uuid.Parse(strings.TrimSpace(*req.ProposalActionID))
		if err != nil {
			c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid proposal action id"})
			return
		}
		options.ProposalActionID = &proposalID
	}
	// Human path retains editorial authority; proposal outcome bookkeeping shares
	// its transaction without imposing any Safe Auto requirements.
	res, reviewErr := applyAtomizedChapterReviewWithOptions(db, principal.TenantID, chapterID, approve,
		chapterReviewActor{UserID: principal.UserID, Email: principal.Email}, options)
	if reviewErr != nil {
		c.JSON(reviewErr.httpStatus, utils.HTTPError{Code: reviewErr.httpStatus, Message: reviewErr.message})
		return
	}
	action := "rejected"
	decisionLabel := "reject"
	if approve {
		action = "approved"
		decisionLabel = "publish"
	}
	RecordDecisionHumanResolution(db, principal.TenantID, models.DecisionTaskStudioChapterClearance, chapterID.String(), decisionLabel, principal.Email, false)
	c.JSON(http.StatusOK, utils.ResponseMessage{Code: http.StatusOK, Message: "Chapter " + action, Data: gin.H{"chapter": res.Chapter, "child": res.Child}})
}

// chapterReviewActor identifies who is applying a review decision. The Studio
// Autopilot passes models.StudioAuditPrincipal so its clears are attributable
// in the audit stream (H9); humans pass their principal.
type chapterReviewActor struct {
	UserID string
	Email  string
}

type chapterReviewOutcome struct {
	Chapter models.Chapter
	Child   models.ContentItem
}

// chapterReviewApplyOptions contains requirements unique to an automated
// clearance. Human decisions deliberately use the zero value so editorial
// authority is unchanged.
type chapterReviewApplyOptions struct {
	RequireNeedsReview        bool
	RequireParentAutoPublish  bool
	ExpectedChildID           *uuid.UUID
	ExpectedReviewCodes       []string
	RequireMergeProvenance    bool
	RequireNoSponsor          bool
	RequireNoBlockingOverride bool
	ProposalActionID          *uuid.UUID
	ProposalActor             string
	ResolveProposal           bool
}

// chapterReviewError carries an HTTP status for the human endpoint and a stable
// machine code for the autopilot runner to map onto its skip taxonomy.
type chapterReviewError struct {
	httpStatus int
	code       string // not_found | no_child | invalid_duration | stale | multi_code | override | editorial_reason | save_failed
	message    string
}

// Machine codes for chapterReviewError.code.
const (
	chapterReviewErrNotFound         = "not_found"
	chapterReviewErrNoChild          = "no_child"
	chapterReviewErrInvalidDuration  = "invalid_duration"
	chapterReviewErrStale            = "stale"
	chapterReviewErrMultiCode        = "multi_code"
	chapterReviewErrOverride         = "override"
	chapterReviewErrEditorialReason  = "editorial_reason"
	chapterReviewErrParentContext    = "parent_context"
	chapterReviewErrUpstreamDisabled = "upstream_disabled"
	chapterReviewErrProposalNotFound = "proposal_not_found"
	chapterReviewErrSaveFailed       = "save_failed"
)

// applyAtomizedChapterReview is the single choke point both the human endpoint
// and the Studio Autopilot use to publish/reject an atomized chapter (§8). When
// requireNeedsReview is true (autopilot), the chapter status change is a guarded
// conditional update — if the row is no longer `needs_review` the call returns a
// `stale` error and nothing is written (S6 concurrency correctness).
func applyAtomizedChapterReview(db *gorm.DB, tenantID string, chapterID uuid.UUID, approve bool, actor chapterReviewActor, requireNeedsReview bool) (*chapterReviewOutcome, *chapterReviewError) {
	return applyAtomizedChapterReviewWithOptions(db, tenantID, chapterID, approve, actor, chapterReviewApplyOptions{
		RequireNeedsReview: requireNeedsReview,
	})
}

func applyAtomizedChapterReviewWithOptions(db *gorm.DB, tenantID string, chapterID uuid.UUID, approve bool, actor chapterReviewActor, opts chapterReviewApplyOptions) (*chapterReviewOutcome, *chapterReviewError) {
	var chapter models.Chapter
	if err := db.Where("public_id = ? AND tenant_id = ?", chapterID, tenantID).First(&chapter).Error; err != nil {
		return nil, &chapterReviewError{http.StatusNotFound, chapterReviewErrNotFound, "Chapter not found"}
	}
	if chapter.ChildContentItemID == nil {
		return nil, &chapterReviewError{http.StatusBadRequest, chapterReviewErrNoChild, "Chapter has no atomized child item yet"}
	}
	var child models.ContentItem
	if err := db.Where("public_id = ? AND tenant_id = ?", *chapter.ChildContentItemID, tenantID).First(&child).Error; err != nil {
		return nil, &chapterReviewError{http.StatusNotFound, chapterReviewErrNotFound, "Child item not found"}
	}
	// Re-read duration from the row and re-enforce the feed invariants before any
	// publish (§5): the endpoint hard-check is the last line of defense and must
	// never be bypassed, autopilot or human.
	if approve {
		if child.DurationSec == nil || *child.DurationSec < podsMinDurationSec {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrInvalidDuration, "Cannot publish a chapter shorter than 4:30"}
		}
		if *child.DurationSec > podsHardMaxDurationSec {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrInvalidDuration, "Cannot publish a chapter longer than 40 minutes"}
		}
	}

	newChapterStatus := chapterStatusRejected
	if approve {
		newChapterStatus = feedVisibilityEmbeddingPending
	}
	if err := db.Transaction(func(tx *gorm.DB) error {
		lifecycleItems := []models.ContentItem{child}
		if child.ParentContentItemID != nil {
			var root models.ContentItem
			if err := tx.Where("tenant_id=? AND public_id=?", tenantID, *child.ParentContentItemID).First(&root).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errChapterReviewStale
				}
				return err
			}
			lifecycleItems = append(lifecycleItems, root)
		}
		if err := checkAtomizationItemsLifecycle(tx, lifecycleItems...); err != nil {
			return err
		}
		// Re-read and lock both rows in the same transaction as the mutation. The
		// preliminary reads above provide useful 404s; these are the authoritative
		// values for any automation decision.
		// Activation also owns the parent lock. Take it before chapter/child
		// locks so publication cannot restore a concurrently rejected snapshot.
		if child.ParentContentItemID != nil {
			var root models.ContentItem
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).Where("tenant_id=? AND public_id=?", tenantID, *child.ParentContentItemID).First(&root).Error; err != nil {
				return err
			}
		}
		var lockedChapter models.Chapter
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("public_id = ? AND tenant_id = ?", chapterID, tenantID).First(&lockedChapter).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errChapterReviewStale
			}
			return err
		}
		if lockedChapter.ChildContentItemID == nil {
			return errChapterReviewStale
		}
		var lockedChild models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("public_id = ? AND tenant_id = ?", *lockedChapter.ChildContentItemID, tenantID).First(&lockedChild).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				return errChapterReviewStale
			}
			return err
		}
		if lockedChild.PublicID != child.PublicID || (lockedChild.ParentContentItemID == nil) != (child.ParentContentItemID == nil) || (child.ParentContentItemID != nil && *lockedChild.ParentContentItemID != *child.ParentContentItemID) {
			return errChapterReviewStale
		}
		chapter, child = lockedChapter, lockedChild
		if opts.ExpectedChildID != nil && child.PublicID != *opts.ExpectedChildID {
			return errChapterReviewStale
		}
		if child.Status == models.ContentStatusArchived {
			return errChapterReviewStale
		}
		if approve && (child.DurationSec == nil || *child.DurationSec < podsMinDurationSec || *child.DurationSec > podsHardMaxDurationSec) {
			return errChapterReviewInvalidDuration
		}
		if !approve && len(opts.ExpectedReviewCodes) > 0 && (child.DurationSec == nil || *child.DurationSec >= podsMinDurationSec) {
			return errChapterReviewInvalidDuration
		}
		if len(opts.ExpectedReviewCodes) > 0 && !sameStudioReviewCodeSet(chapter.NeedsReviewCodes, opts.ExpectedReviewCodes) {
			if len(chapter.NeedsReviewCodes) > 1 {
				return errChapterReviewMultiCode
			}
			return errChapterReviewEditorialReason
		}
		if opts.RequireMergeProvenance && !chapter.MergedShortProvenance {
			return errChapterReviewEditorialReason
		}
		if opts.RequireNoSponsor && chapter.ContainsSponsorIntro {
			return errChapterReviewEditorialReason
		}
		if opts.RequireNoBlockingOverride && hasStudioBlockingOverride(tx, tenantID, &child) {
			return errChapterReviewOverride
		}
		if opts.RequireParentAutoPublish && approve {
			if child.ParentContentItemID == nil {
				return errChapterReviewParentContext
			}
			var parent models.ContentItem
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("public_id = ? AND tenant_id = ?", *child.ParentContentItemID, tenantID).First(&parent).Error; err != nil {
				if errors.Is(err, gorm.ErrRecordNotFound) {
					return errChapterReviewParentContext
				}
				return err
			}
			if !atomizationPolicyForItem(tx, &parent).AutoPublishHighConfidence {
				return errChapterReviewUpstreamDisabled
			}
		}
		if opts.RequireNeedsReview {
			// Guarded conditional update (S6): only act if still in review.
			res := tx.Model(&models.Chapter{}).
				Where("public_id = ? AND tenant_id = ? AND status = ?", chapterID, tenantID, chapterStatusReview).
				Update("status", newChapterStatus)
			if res.Error != nil {
				return res.Error
			}
			if res.RowsAffected == 0 {
				return errChapterReviewStale
			}
			chapter.Status = newChapterStatus
		} else {
			chapter.Status = newChapterStatus
			if err := tx.Save(&chapter).Error; err != nil {
				return err
			}
		}
		if err := resolveStudioProposalOutcome(tx, tenantID, chapter.PublicID, approve, opts); err != nil {
			return err
		}
		if approve {
			child.Status = models.ContentStatusProcessing
			child.FeedVisibility = feedVisibilityEmbeddingPending
			status := feedVisibilityEmbeddingPending
			child.ChapteringStatus = &status
		} else {
			child.FeedVisibility = feedVisibilityHidden
			child.Status = models.ContentStatusArchived
			status := chapterStatusRejected
			child.ChapteringStatus = &status
		}
		if err := tx.Save(&child).Error; err != nil {
			return err
		}
		if approve {
			if _, err := contentstage.EnsureManifest(tx, &child); err != nil {
				return err
			}
			if err := contentstage.AdoptPresentStages(tx, child, "editorial_approval"); err != nil {
				return err
			}
			if child.ParentContentItemID != nil {
				var root models.ContentItem
				if err := tx.Where("tenant_id=? AND public_id=?", tenantID, child.ParentContentItemID).First(&root).Error; err != nil {
					return err
				}
				return podsflow.Resume(tx, root)
			}
		}
		return feedstate.SyncMediaMembership(tx, child)
	}); err != nil {
		if lifecycle.IsConflict(err) || lifecycle.IsIntakePaused(err) {
			return nil, &chapterReviewError{http.StatusConflict, "operation_conflict", "Chapter review conflicts with an active content lifecycle operation"}
		}
		if errors.Is(err, errChapterReviewStale) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrStale, "Chapter is no longer awaiting review"}
		}
		if errors.Is(err, errChapterReviewInvalidDuration) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrInvalidDuration, "Chapter duration changed outside feed bounds"}
		}
		if errors.Is(err, errChapterReviewMultiCode) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrMultiCode, "Chapter review codes changed to a multi-code case"}
		}
		if errors.Is(err, errChapterReviewOverride) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrOverride, "An editorial override now blocks automatic clearance"}
		}
		if errors.Is(err, errChapterReviewEditorialReason) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrEditorialReason, "Chapter review facts no longer match the mechanical clearance"}
		}
		if errors.Is(err, errChapterReviewParentContext) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrParentContext, "Chapter parent context is unavailable for automatic publication"}
		}
		if errors.Is(err, errChapterReviewUpstreamDisabled) {
			return nil, &chapterReviewError{http.StatusConflict, chapterReviewErrUpstreamDisabled, "Automatic publication is disabled by the parent atomization policy"}
		}
		if errors.Is(err, errChapterReviewProposalNotFound) {
			return nil, &chapterReviewError{http.StatusBadRequest, chapterReviewErrProposalNotFound, "Proposal action is not available for this chapter"}
		}
		return nil, &chapterReviewError{http.StatusInternalServerError, chapterReviewErrSaveFailed, "Failed to update chapter review state"}
	}

	action := "rejected"
	if approve {
		action = "approved"
	}
	writeAtomizedChapterReviewAudit(db, tenantID, actor, action, chapter, child)
	return &chapterReviewOutcome{Chapter: chapter, Child: child}, nil
}

var errChapterReviewStale = errors.New("chapter no longer awaiting review")
var errChapterReviewInvalidDuration = errors.New("chapter duration outside feed bounds")
var errChapterReviewMultiCode = errors.New("chapter has multiple review codes")
var errChapterReviewOverride = errors.New("chapter has a blocking override")
var errChapterReviewEditorialReason = errors.New("chapter review facts are editorial")
var errChapterReviewParentContext = errors.New("chapter parent context is unavailable")
var errChapterReviewUpstreamDisabled = errors.New("chapter parent policy disables automatic publication")
var errChapterReviewProposalNotFound = errors.New("studio proposal not found")

func sameStudioReviewCodeSet(actual []string, expected []string) bool {
	if len(actual) != len(expected) {
		return false
	}
	seen := make(map[string]int, len(expected))
	for _, code := range expected {
		seen[code]++
	}
	for _, code := range actual {
		if seen[code] == 0 {
			return false
		}
		seen[code]--
	}
	return true
}

func hasStudioBlockingOverride(db *gorm.DB, tenantID string, child *models.ContentItem) bool {
	if child == nil || child.ID == 0 {
		return false
	}
	subjects := []uuid.UUID{child.PublicID}
	if child.ParentContentItemID != nil {
		subjects = append(subjects, *child.ParentContentItemID)
	}
	var count int64
	_ = db.Model(&models.MediaCirculationOverride{}).
		Where("tenant_id = ? AND subject_id IN ? AND override_type IN ? AND (expires_at IS NULL OR expires_at > ?)",
			tenantID, subjects,
			[]string{models.MediaCirculationOverrideEditorialHold, models.MediaCirculationOverrideNoAtomize},
			time.Now().UTC()).
		Count(&count).Error
	return count > 0
}

// resolveStudioProposalOutcome records the human's decision in the same
// transaction as the existing chapter mutation. A supplied action id is
// tenant/chapter scoped; without one the latest unresolved proposal is used.
func resolveStudioProposalOutcome(tx *gorm.DB, tenantID string, chapterID uuid.UUID, approve bool, opts chapterReviewApplyOptions) error {
	if !opts.ResolveProposal {
		return nil
	}
	query := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
		Where("tenant_id = ? AND chapter_id = ? AND proposal IS NOT NULL AND proposal <> 'null'::jsonb", tenantID, chapterID)
	if opts.ProposalActionID != nil {
		query = query.Where("public_id = ?", *opts.ProposalActionID)
	} else {
		query = query.Where("COALESCE(human_outcome, '') = ''")
	}
	var action models.MediaStudioAction
	err := query.Order("created_at DESC, id DESC").First(&action).Error
	if errors.Is(err, gorm.ErrRecordNotFound) {
		if opts.ProposalActionID != nil {
			return errChapterReviewProposalNotFound
		}
		return nil
	}
	if err != nil {
		return err
	}
	if action.HumanOutcome != "" {
		return nil // replay-safe: preserve the original human outcome/actor/time
	}
	var proposal studioProposal
	if err := json.Unmarshal(action.Proposal, &proposal); err != nil || (proposal.Proposal != "publish" && proposal.Proposal != "reject") {
		return errChapterReviewProposalNotFound
	}
	want := "reject"
	if approve {
		want = "publish"
	}
	outcome := "overridden"
	if proposal.Proposal == want {
		outcome = "accepted"
	}
	now := time.Now().UTC()
	return tx.Model(&action).Updates(map[string]interface{}{
		"human_outcome": outcome, "human_outcome_by": opts.ProposalActor, "human_outcome_at": now,
	}).Error
}

func writeAtomizedChapterReviewAudit(db *gorm.DB, tenantID string, actor chapterReviewActor, action string, chapter models.Chapter, child models.ContentItem) {
	payload := map[string]interface{}{
		"chapter_id": chapter.PublicID.String(),
		"child_id":   child.PublicID.String(),
	}
	raw, _ := json.Marshal(payload)
	entry := models.AuditLog{
		TenantID:       tenantID,
		UserID:         actor.UserID,
		UserEmail:      actor.Email,
		Action:         "media_studio.atomized_chapter_" + action,
		TargetService:  "cms",
		TargetResource: child.PublicID.String(),
		Status:         "success",
		Payload:        datatypes.JSON(raw),
	}
	_ = db.Create(&entry).Error
}
