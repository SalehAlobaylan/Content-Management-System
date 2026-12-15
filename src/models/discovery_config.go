package models

import (
	"time"
)

// DiscoveryConfig stores tunable Feeds-Finding parameters — single row per
// tenant (mirrors RankingConfig). Surfaces the discovery knobs in the admin UI
// instead of hardcoded consts / env vars (Config Discipline).
type DiscoveryConfig struct {
	ID       uint   `gorm:"primaryKey" json:"-"`
	TenantID string `gorm:"type:varchar(64);not null;uniqueIndex:idx_discovery_config_tenant" json:"tenant_id"`

	// Scheduling
	AutomationEnabled  bool `gorm:"default:false" json:"automation_enabled"`
	SweepIntervalHours int  `gorm:"type:integer;default:24" json:"sweep_interval_hours"`

	// Scoring / filtering knobs (replace the hardcoded consts)
	MinConfidence float64 `gorm:"type:double precision;default:0.15" json:"min_confidence"`
	MinRelevance  float64 `gorm:"type:double precision;default:0.10" json:"min_relevance"`
	DupThreshold  float64 `gorm:"type:double precision;default:0.92" json:"dup_threshold"`
	DupPenalty    float64 `gorm:"type:double precision;default:0.50" json:"dup_penalty"`

	// Discovery capacity / behaviour
	RecencyWindowDays       int    `gorm:"type:integer;default:30" json:"recency_window_days"`
	MaxCandidatesPerProfile int    `gorm:"type:integer;default:15" json:"max_candidates_per_profile"`
	SearchProvider          string `gorm:"type:varchar(16);default:auto" json:"search_provider"`

	// Source Intelligence Graph (Slice 4) — self-maintaining candidate graph that
	// auto-promotes high-scoring on-topic sources into the review queue.
	IntelligenceEnabled      bool `gorm:"default:false" json:"intelligence_enabled"`
	TelegramDiscoveryEnabled bool `gorm:"default:false" json:"telegram_discovery_enabled"`
	TwitterDiscoveryEnabled  bool `gorm:"default:false" json:"twitter_discovery_enabled"`
	// X "who to follow" / قد يعجبك relatedness discovery (guest-accessible REST).
	TwitterRecommendEnabled bool `gorm:"default:false" json:"twitter_recommend_enabled"`
	// Media (Pods) discovery contributors — YouTube via InnerTube, podcasts via
	// RSS/iTunes. The *_related flags gate the scraped owner-curated relation
	// shelves (YT featured / Apple "Listeners Also Subscribed"), enabled only
	// after a live probe confirms the endpoint shape.
	YouTubeDiscoveryEnabled bool `gorm:"column:youtube_discovery_enabled;default:false" json:"youtube_discovery_enabled"`
	PodcastDiscoveryEnabled bool `gorm:"default:false" json:"podcast_discovery_enabled"`
	YouTubeRelatedEnabled   bool `gorm:"column:youtube_related_enabled;default:false" json:"youtube_related_enabled"`
	AppleRelatedEnabled     bool `gorm:"default:false" json:"apple_related_enabled"`
	// Plan 02 multi-platform discovery contributors (all default off).
	RedditDiscoveryEnabled  bool `gorm:"default:false" json:"reddit_discovery_enabled"`
	SpotifyDiscoveryEnabled bool `gorm:"default:false" json:"spotify_discovery_enabled"`
	ShortFormBridgeEnabled  bool `gorm:"default:false" json:"short_form_bridge_enabled"`
	// Storage guard: how many of the most-recent episodes/videos to pull when a
	// media source is approved. Caps `max_results` on the new source so a podcast
	// with a deep back-catalog doesn't flood ingestion/S3 on first fetch; ongoing
	// fetches still pick up new items. 0 = no cap (pull everything — discouraged).
	MediaInitialMaxEpisodes      int     `gorm:"type:integer;default:5" json:"media_initial_max_episodes"`
	MediaInitialBackfillStrategy string  `gorm:"type:varchar(24);default:'newest_only'" json:"media_initial_backfill_strategy"`
	MediaInitialNewestCount      int     `gorm:"type:integer;default:2" json:"media_initial_newest_count"`
	MediaInitialOutlierCount     int     `gorm:"type:integer;default:3" json:"media_initial_outlier_count"`
	OutlierMinSampleSize         int     `gorm:"type:integer;default:5" json:"outlier_min_sample_size"`
	OutlierMinMultiplier         float64 `gorm:"type:double precision;default:2.0" json:"outlier_min_multiplier"`
	GraphBuildIntervalHours      int     `gorm:"type:integer;default:24" json:"graph_build_interval_hours"`
	PromotionThreshold           float64 `gorm:"type:double precision;default:0.30" json:"promotion_threshold"`
	// Composite-score signal weights (sum ≈ 1.0).
	WeightCitation   float64 `gorm:"type:double precision;default:0.20" json:"weight_citation"`
	WeightCocitation float64 `gorm:"type:double precision;default:0.20" json:"weight_cocitation"`
	WeightAuthority  float64 `gorm:"type:double precision;default:0.20" json:"weight_authority"`
	WeightRelevance  float64 `gorm:"type:double precision;default:0.25" json:"weight_relevance"`
	WeightHealth     float64 `gorm:"type:double precision;default:0.10" json:"weight_health"`
	WeightNovelty    float64 `gorm:"type:double precision;default:0.05" json:"weight_novelty"`
	WeightOutlier    float64 `gorm:"type:double precision;default:0.0" json:"weight_outlier"`

	CreatedAt time.Time `gorm:"autoCreateTime" json:"created_at"`
	UpdatedAt time.Time `gorm:"autoUpdateTime" json:"updated_at"`
}

// TableName returns the table name for DiscoveryConfig.
func (DiscoveryConfig) TableName() string {
	return "discovery_configs"
}

// DefaultDiscoveryConfig returns the default tuning for a tenant.
func DefaultDiscoveryConfig(tenantID string) DiscoveryConfig {
	return DiscoveryConfig{
		TenantID:                 tenantID,
		AutomationEnabled:        false,
		SweepIntervalHours:       24,
		MinConfidence:            0.15,
		MinRelevance:             0.10,
		DupThreshold:             0.92,
		DupPenalty:               0.50,
		RecencyWindowDays:        30,
		MaxCandidatesPerProfile:  15,
		SearchProvider:           "auto",
		IntelligenceEnabled:      false,
		TelegramDiscoveryEnabled: false,
		TwitterDiscoveryEnabled:  false,
		TwitterRecommendEnabled:  false,
		YouTubeDiscoveryEnabled:  false,
		PodcastDiscoveryEnabled:  false,
		YouTubeRelatedEnabled:        false,
		AppleRelatedEnabled:          false,
		RedditDiscoveryEnabled:       false,
		SpotifyDiscoveryEnabled:      false,
		ShortFormBridgeEnabled:       false,
		MediaInitialMaxEpisodes:      5,
		MediaInitialBackfillStrategy: "newest_only",
		MediaInitialNewestCount:      2,
		MediaInitialOutlierCount:     3,
		OutlierMinSampleSize:         5,
		OutlierMinMultiplier:         2.0,
		GraphBuildIntervalHours:      24,
		PromotionThreshold:           0.30,
		WeightCitation:               0.20,
		WeightCocitation:             0.20,
		WeightAuthority:              0.20,
		WeightRelevance:              0.25,
		WeightHealth:                 0.10,
		WeightNovelty:                0.05,
		WeightOutlier:                0.0,
	}
}
