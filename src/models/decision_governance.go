package models

import (
	"time"

	"gorm.io/datatypes"
)

// Decision engine operating modes (Plan 04 mode ladder).
const (
	DecisionModeDisabled = "disabled"
	DecisionModeShadow   = "shadow"
	DecisionModeActive   = "active"
)

// Decision backend selectors (swappable behind DecisionBackend).
const (
	DecisionBackendMonidJev      = "monid_jev"
	DecisionBackendStructuredLLM = "structured_llm"
)

// Server-enforced calibration promotion & degradation thresholds.
const (
	DecisionMinCalibrationSamples = 100
	DecisionMaxActiveBrier        = 0.18
	DecisionDegradedBrierAlert    = 0.25
	DecisionDegradedMinSamples    = 20
)

// Closed code-registered Wahb decision task keys (Plan 04 §2.2).
const (
	DecisionTaskMediaSuitability       = "media_suitability_v1"
	DecisionTaskAccountClass           = "account_class_v1"
	DecisionTaskStudioChapterClearance = "studio_chapter_clearance_v1"
	DecisionTaskTopicProposalQuality   = "topic_proposal_quality_v1"
	DecisionTaskCommentModeration      = "comment_moderation_v1"
	DecisionTaskRedundancyPair         = "redundancy_pair_v1"
	DecisionTaskCommentIntent          = "comment_intent_v1"
	DecisionTaskShortFormIntakeRoute   = "short_form_intake_route_v1"
)

// DecisionRegisteredTasks is the canonical closed list of allowed Wahb decision tasks.
var DecisionRegisteredTasks = []string{
	DecisionTaskMediaSuitability,
	DecisionTaskAccountClass,
	DecisionTaskStudioChapterClearance,
	DecisionTaskTopicProposalQuality,
	DecisionTaskCommentModeration,
	DecisionTaskRedundancyPair,
	DecisionTaskCommentIntent,
	DecisionTaskShortFormIntakeRoute,
}

func IsRegisteredDecisionTask(taskKey string) bool {
	for _, k := range DecisionRegisteredTasks {
		if k == taskKey {
			return true
		}
	}
	return false
}

func IsValidDecisionMode(mode string) bool {
	switch mode {
	case DecisionModeDisabled, DecisionModeShadow, DecisionModeActive:
		return true
	default:
		return false
	}
}

func IsValidDecisionBackend(backend string) bool {
	switch backend {
	case DecisionBackendMonidJev, DecisionBackendStructuredLLM:
		return true
	default:
		return false
	}
}

// DecisionTaskPolicy governs per-tenant mode, backend preference, and System-Two
// cascade thresholds for one closed Wahb decision task.
type DecisionTaskPolicy struct {
	ID                int64      `gorm:"primaryKey;autoIncrement" json:"id"`
	TenantID          string     `gorm:"type:varchar(64);not null;uniqueIndex:idx_decision_task_policy_tenant_key" json:"tenant_id"`
	TaskKey           string     `gorm:"type:varchar(64);not null;uniqueIndex:idx_decision_task_policy_tenant_key" json:"task_key"`
	Mode              string     `gorm:"type:varchar(16);not null;default:'disabled'" json:"mode"`
	BackendPreference string     `gorm:"type:varchar(32);not null;default:'monid_jev'" json:"backend_preference"`
	S2CascadeLowP     float64    `gorm:"column:s2_cascade_low_p;type:double precision;not null;default:0.35" json:"s2_cascade_low_p"`
	S2CascadeHighP    float64    `gorm:"column:s2_cascade_high_p;type:double precision;not null;default:0.75" json:"s2_cascade_high_p"`
	DailyCapUSD       *float64   `gorm:"column:daily_cap_usd;type:numeric(30,12)" json:"daily_cap_usd,omitempty"`
	Version           int64      `gorm:"not null;default:1" json:"version"`
	UpdatedBy         *string    `gorm:"type:varchar(128)" json:"updated_by,omitempty"`
	CreatedAt         time.Time  `gorm:"autoCreateTime" json:"created_at"`
	UpdatedAt         time.Time  `gorm:"autoUpdateTime" json:"updated_at"`
}

func (DecisionTaskPolicy) TableName() string {
	return "decision_task_policies"
}

// DefaultDecisionTaskPolicy returns fail-safe defaults (mode = disabled).
func DefaultDecisionTaskPolicy(tenantID, taskKey string) DecisionTaskPolicy {
	return DecisionTaskPolicy{
		TenantID:          tenantID,
		TaskKey:           taskKey,
		Mode:              DecisionModeDisabled,
		BackendPreference: DecisionBackendMonidJev,
		S2CascadeLowP:     0.35,
		S2CascadeHighP:    0.75,
		Version:           1,
	}
}

// DecisionCalibrationObservation stores one frozen System-One prediction joined
// later with an independent human resolution. Autopilot-applied resolutions MUST
// stamp ExcludedSelfGraded = true and are excluded from calibration metrics.
type DecisionCalibrationObservation struct {
	ID                 int64          `gorm:"primaryKey;autoIncrement" json:"id"`
	TenantID           string         `gorm:"type:varchar(64);not null" json:"tenant_id"`
	TaskKey            string         `gorm:"type:varchar(64);not null" json:"task_key"`
	TaskVersion        string         `gorm:"type:varchar(24);not null" json:"task_version"`
	SubjectID          string         `gorm:"type:varchar(128);not null" json:"subject_id"`
	BackendProvider    string         `gorm:"type:varchar(64);not null" json:"backend_provider"`
	BackendModel       string         `gorm:"type:varchar(128);not null" json:"backend_model"`
	PredictedLabel     string         `gorm:"type:varchar(64);not null" json:"predicted_label"`
	PredictedProb      float64        `gorm:"type:double precision;not null" json:"predicted_prob"`
	FullOutcome        datatypes.JSON `gorm:"type:jsonb;not null" json:"full_outcome"`
	HumanLabel         *string        `gorm:"type:varchar(64)" json:"human_label,omitempty"`
	HumanActorID       *string        `gorm:"type:varchar(128)" json:"human_actor_id,omitempty"`
	ExcludedSelfGraded bool           `gorm:"not null;default:false" json:"excluded_self_graded"`
	ObservedAt         time.Time      `gorm:"autoCreateTime" json:"observed_at"`
	ResolvedAt         *time.Time     `json:"resolved_at,omitempty"`
}

func (DecisionCalibrationObservation) TableName() string {
	return "decision_calibration_observations"
}
