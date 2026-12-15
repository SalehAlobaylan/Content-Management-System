package models

import (
	"time"

	"github.com/google/uuid"
	"github.com/pgvector/pgvector-go"
	"gorm.io/datatypes"
)

// Social demand intent kinds (Plan 05 §2.1).
const (
	SocialIntentAskedFor        = "asked_for"
	SocialIntentComplainedAbout = "complained_about"
	SocialIntentLoved           = "loved"
	SocialIntentBreakingChatter = "breaking_chatter"
)

// Search trending override actions.
const (
	TrendingOverridePin      = "pin"
	TrendingOverrideSuppress = "suppress"
)

// TopicProposal origins.
const (
	TopicProposalOriginCorpusTags   = "corpus_tags"
	TopicProposalOriginSocialDemand = "social_demand"
	TopicProposalOriginSearchMiss   = "search_miss"
)

func IsValidSocialIntent(kind string) bool {
	switch kind {
	case SocialIntentAskedFor,
		SocialIntentComplainedAbout,
		SocialIntentLoved,
		SocialIntentBreakingChatter:
		return true
	default:
		return false
	}
}

// SocialDemandSignal stores one PII-free aggregate audience demand cluster.
type SocialDemandSignal struct {
	ID                  int64            `gorm:"primaryKey;autoIncrement" json:"-"`
	PublicID            uuid.UUID        `gorm:"type:uuid;default:gen_random_uuid();uniqueIndex" json:"id"`
	TenantID            string           `gorm:"type:varchar(64);not null" json:"tenant_id"`
	WindowBucket        time.Time        `gorm:"not null" json:"window_bucket"`
	IntentKind          string           `gorm:"type:varchar(32);not null" json:"intent_kind"`
	LabelAR             string           `gorm:"type:text;not null" json:"label_ar"`
	LabelEN             string           `gorm:"type:text;not null" json:"label_en"`
	Embedding           *pgvector.Vector `gorm:"type:vector(1024)" json:"-"`
	EmbeddingModel      *string          `gorm:"type:varchar(80)" json:"embedding_model,omitempty"`
	MentionCount        int              `gorm:"not null;default:0" json:"mention_count"`
	SourcePlatformCount int              `gorm:"type:smallint;not null;default:1" json:"source_platform_count"`
	SourcePlatforms     datatypes.JSON   `gorm:"type:jsonb;not null;default:'[]'" json:"source_platforms"`
	MomentumScore       float64          `gorm:"type:double precision;not null;default:0" json:"momentum_score"`
	MappedTopicID       *uuid.UUID       `gorm:"type:uuid" json:"mapped_topic_id,omitempty"`
	MappedStoryID       *uuid.UUID       `gorm:"type:uuid" json:"mapped_story_id,omitempty"`
	SanitizedExamples   datatypes.JSON   `gorm:"type:jsonb;not null;default:'[]'" json:"sanitized_examples"`
	ExpiresAt           time.Time        `gorm:"not null" json:"expires_at"`
	CreatedAt           time.Time        `gorm:"autoCreateTime" json:"created_at"`
}

func (SocialDemandSignal) TableName() string { return "social_demand_signals" }

// SearchTrendingItem is the canonical wire shape for GET /api/v1/search/trending.
type SearchTrendingItem struct {
	ID            string  `json:"id"`
	Query         string  `json:"query"`
	LabelAR       string  `json:"label_ar"`
	LabelEN       string  `json:"label_en"`
	OriginBadge   string  `json:"origin_badge"` // story | topic | social_pulse | pinned
	TopicSlug     *string `json:"topic_slug"`
	StoryID       *string `json:"story_id"`
	MomentumScore float64 `json:"momentum_score"`
}

type SearchTrendingSnapshot struct {
	ID        int64          `gorm:"primaryKey;autoIncrement" json:"-"`
	TenantID  string         `gorm:"type:varchar(64);not null;uniqueIndex:idx_search_trending_tenant_locale,priority:1" json:"tenant_id"`
	Locale    string         `gorm:"type:varchar(8);not null;default:'ar';uniqueIndex:idx_search_trending_tenant_locale,priority:2" json:"locale"`
	Items     datatypes.JSON `gorm:"type:jsonb;not null;default:'[]'" json:"items"`
	AsOf      time.Time      `gorm:"not null" json:"as_of"`
	ExpiresAt time.Time      `gorm:"not null" json:"expires_at"`
}

func (SearchTrendingSnapshot) TableName() string { return "search_trending_snapshots" }

type SearchTrendingOverride struct {
	ID        int64     `gorm:"primaryKey;autoIncrement" json:"-"`
	PublicID  uuid.UUID `gorm:"type:uuid;default:gen_random_uuid();uniqueIndex" json:"id"`
	TenantID  string    `gorm:"type:varchar(64);not null" json:"tenant_id"`
	Action    string    `gorm:"type:varchar(16);not null" json:"action"` // pin | suppress
	QueryKey  string    `gorm:"type:text;not null" json:"query_key"`
	LabelAR   *string   `gorm:"type:text" json:"label_ar,omitempty"`
	LabelEN   *string   `gorm:"type:text" json:"label_en,omitempty"`
	Reason    string    `gorm:"type:text;not null" json:"reason"`
	ExpiresAt time.Time `gorm:"not null" json:"expires_at"`
	ActorID   string    `gorm:"type:varchar(128);not null" json:"actor_id"`
	CreatedAt time.Time `gorm:"autoCreateTime" json:"created_at"`
}

func (SearchTrendingOverride) TableName() string { return "search_trending_overrides" }

type SocialPulsePolicy struct {
	ID                   int64     `gorm:"primaryKey;autoIncrement" json:"-"`
	TenantID             string    `gorm:"type:varchar(64);not null;uniqueIndex" json:"tenant_id"`
	Enabled              bool      `gorm:"not null;default:false" json:"enabled"`
	SweepIntervalMinutes int       `gorm:"not null;default:300" json:"sweep_interval_minutes"`
	MinMentionThreshold  int       `gorm:"not null;default:10" json:"min_mention_threshold"`
	MinPlatformCount     int       `gorm:"not null;default:2" json:"min_platform_count"`
	WeightInternal       float64   `gorm:"type:double precision;not null;default:0.40" json:"weight_internal"`
	WeightNews           float64   `gorm:"type:double precision;not null;default:0.35" json:"weight_news"`
	WeightPulse          float64   `gorm:"type:double precision;not null;default:0.25" json:"weight_pulse"`
	UpdatedBy            *string   `gorm:"type:varchar(128)" json:"updated_by,omitempty"`
	UpdatedAt            time.Time `gorm:"autoUpdateTime" json:"updated_at"`
}

func (SocialPulsePolicy) TableName() string { return "social_pulse_policies" }

func DefaultSocialPulsePolicy(tenantID string) SocialPulsePolicy {
	return SocialPulsePolicy{
		TenantID:             tenantID,
		Enabled:              false,
		SweepIntervalMinutes: 300,
		MinMentionThreshold:  10,
		MinPlatformCount:     2,
		WeightInternal:       0.40,
		WeightNews:           0.35,
		WeightPulse:          0.25,
	}
}
