package models

import (
	"time"

	"gorm.io/datatypes"
)

// SupportedExternalCapabilities is the closed registry of capabilities governed
// by the External Provider Mesh (Plan 01). No arbitrary dynamic capability keys
// may be persisted or routed in production.
var SupportedExternalCapabilities = []string{
	"youtube.channel_videos",
	"youtube.video",
	"youtube.transcript",
	"youtube.comments",
	"spotify.podcast_search",
	"spotify.podcast_episodes",
	"x.user_tweets",
	"x.search",
	"reddit.subreddit_posts",
	"reddit.post_comments",
	"reddit.search",
	"telegram.channel_posts",
	"news.web_search",
	"web.extract",
	"tiktok.search",
	"tiktok.profile_videos",
	"tiktok.transcript",
	"tiktok.comments",
	"instagram.profile_posts",
	"instagram.reels",
	"instagram.reel_transcript",
	"instagram.audio_reels",
}

func IsValidExternalCapability(capability string) bool {
	for _, c := range SupportedExternalCapabilities {
		if c == capability {
			return true
		}
	}
	return false
}

// ExternalProviderPolicy stores tenant-scoped capability tier routing and cost
// guardrails in PostgreSQL (Config Discipline — never env var sprawl).
type ExternalProviderPolicy struct {
	ID                   uint           `gorm:"primaryKey" json:"-"`
	TenantID             string         `gorm:"type:varchar(64);not null;uniqueIndex:idx_ext_provider_policy_tenant_cap,priority:1" json:"tenant_id"`
	Capability           string         `gorm:"type:varchar(64);not null;uniqueIndex:idx_ext_provider_policy_tenant_cap,priority:2" json:"capability"`
	Tier0Enabled         bool           `gorm:"not null;default:true" json:"tier0_enabled"`
	Tier1FreeEnabled     bool           `gorm:"not null;default:false" json:"tier1_free_enabled"`
	Tier2PaidEnabled     bool           `gorm:"not null;default:false" json:"tier2_paid_enabled"`
	Tier3OfficialEnabled bool           `gorm:"not null;default:true" json:"tier3_official_enabled"`
	PinnedAdapters       datatypes.JSON `gorm:"type:jsonb;not null;default:'[]'" json:"pinned_adapters"`
	MaxCostPerCallUSD    string         `gorm:"type:numeric(30,12);not null;default:'0.005000000000'" json:"max_cost_per_call_usd"`
	DailyFreeSoftCap     int            `gorm:"not null;default:180" json:"daily_free_soft_cap"`
	RawCacheTTLSec       int            `gorm:"not null;default:1800" json:"raw_cache_ttl_sec"`
	BreakerFailThreshold int            `gorm:"not null;default:5" json:"breaker_fail_threshold"`
	BreakerCooldownSec   int            `gorm:"not null;default:300" json:"breaker_cooldown_sec"`
	Version              int64          `gorm:"not null;default:1" json:"version"`
	UpdatedBy            string         `gorm:"type:varchar(128)" json:"updated_by,omitempty"`
	CreatedAt            time.Time      `json:"created_at"`
	UpdatedAt            time.Time      `json:"updated_at"`
}

func (ExternalProviderPolicy) TableName() string { return "external_provider_policies" }

// DefaultExternalProviderPolicy returns the fail-safe default policy for a
// capability: Tier 0 (free native) and Tier 3 (configured official API) remain
// enabled; Tier 1 (Monid free burst) and Tier 2 (Monid paid overflow) default off.
func DefaultExternalProviderPolicy(tenantID, capability string) ExternalProviderPolicy {
	if tenantID == "" {
		tenantID = "default"
	}
	return ExternalProviderPolicy{
		TenantID:             tenantID,
		Capability:           capability,
		Tier0Enabled:         true,
		Tier1FreeEnabled:     false,
		Tier2PaidEnabled:     false,
		Tier3OfficialEnabled: true,
		PinnedAdapters:       datatypes.JSON("[]"),
		MaxCostPerCallUSD:    "0.005000000000",
		DailyFreeSoftCap:     180,
		RawCacheTTLSec:       1800,
		BreakerFailThreshold: 5,
		BreakerCooldownSec:   300,
		Version:              1,
	}
}

// ExternalAdapterHealthRollup captures hourly per-adapter reliability, latency,
// schema-drift, and settled cost telemetry reported by Aggregation.
type ExternalAdapterHealthRollup struct {
	ID                 uint      `gorm:"primaryKey" json:"id"`
	TenantID           string    `gorm:"type:varchar(64);not null" json:"tenant_id"`
	WindowStart        time.Time `gorm:"not null" json:"window_start"`
	Capability         string    `gorm:"type:varchar(64);not null" json:"capability"`
	AdapterID          string    `gorm:"type:varchar(160);not null" json:"adapter_id"`
	Tier               int16     `gorm:"not null" json:"tier"`
	CallsTotal         int64     `gorm:"not null;default:0" json:"calls_total"`
	CallsOK            int64     `gorm:"not null;default:0" json:"calls_ok"`
	CallsEmpty         int64     `gorm:"not null;default:0" json:"calls_empty"`
	CallsRateLimited   int64     `gorm:"not null;default:0" json:"calls_rate_limited"`
	CallsSchemaDrift   int64     `gorm:"not null;default:0" json:"calls_schema_drift"`
	CallsProviderErr   int64     `gorm:"not null;default:0" json:"calls_provider_err"`
	CallsBudgetBlocked int64     `gorm:"not null;default:0" json:"calls_budget_blocked"`
	CallsCached        int64     `gorm:"not null;default:0" json:"calls_cached"`
	P50LatencyMs       *int      `json:"p50_latency_ms,omitempty"`
	P95LatencyMs       *int      `json:"p95_latency_ms,omitempty"`
	SettledCostUSD     string    `gorm:"type:numeric(30,12);not null;default:'0'" json:"settled_cost_usd"`
	ReadyItemsYielded  int64     `gorm:"not null;default:0" json:"ready_items_yielded"`
	UpdatedAt          time.Time `json:"updated_at"`
}

func (ExternalAdapterHealthRollup) TableName() string { return "external_adapter_health_rollups" }
