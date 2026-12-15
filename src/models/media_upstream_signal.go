package models

import (
	"time"

	"github.com/google/uuid"
)

// Pre-screen lifecycle states for YouTube / external media items.
const (
	PrescreenStatusNotRun              = "not_run"
	PrescreenStatusPassed              = "passed"
	PrescreenStatusSkippedUnsuitable   = "skipped_unsuitable"
	PrescreenStatusUnavailableBypassed = "unavailable_bypassed"
	PrescreenStatusManualOverride      = "manual_override"
)

// MediaUpstreamSignal stores normalized external channel/item outlier telemetry
// and pre-download transcript screening state (1:1 with content_items.public_id).
// Consumed strictly as a decaying cold-start exploration prior in intelligence.
type MediaUpstreamSignal struct {
	ContentItemID      uuid.UUID `gorm:"primaryKey;type:uuid" json:"content_item_id"`
	TenantID           string    `gorm:"type:varchar(64);not null;index:idx_media_upstream_signals_tenant" json:"tenant_id"`
	ComparableFormat   string    `gorm:"type:varchar(32);not null;default:'unknown'" json:"comparable_format"`
	SampleSize         int       `gorm:"type:integer;not null;default:0" json:"sample_size"`
	ChannelMedianViews *int64    `gorm:"type:bigint" json:"channel_median_views,omitempty"`
	ItemViews          *int64    `gorm:"type:bigint" json:"item_views,omitempty"`
	ChannelSubscribers *int64    `gorm:"type:bigint" json:"channel_subscribers,omitempty"`
	OutlierMultiplier  *float64  `gorm:"type:double precision" json:"outlier_multiplier,omitempty"`
	BreakoutRatio      *float64  `gorm:"type:double precision" json:"breakout_ratio,omitempty"`
	PrescreenStatus    string    `gorm:"type:varchar(32);not null;default:'not_run'" json:"prescreen_status"`
	PrescreenReason    *string   `gorm:"type:text" json:"prescreen_reason,omitempty"`
	ObservedAt         time.Time `gorm:"autoCreateTime" json:"observed_at"`
	UpdatedAt          time.Time `gorm:"autoUpdateTime" json:"updated_at"`
}

func (MediaUpstreamSignal) TableName() string {
	return "media_upstream_signals"
}
