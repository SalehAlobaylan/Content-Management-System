package models

import (
	"time"

	"github.com/google/uuid"
	"gorm.io/datatypes"
)

// ShortFormIntakePolicy governs tenant-level short-form (TikTok/Instagram)
// ingestion, re-hosting, and routing thresholds.
type ShortFormIntakePolicy struct {
	TenantID                     string    `gorm:"primaryKey;type:varchar(64)" json:"tenant_id"`
	Enabled                      bool      `gorm:"not null;default:false" json:"enabled"`
	MinTranscriptWordsNews       int       `gorm:"not null;default:35" json:"min_transcript_words_news"`
	MinSpeechWPMPods             int       `gorm:"not null;default:70" json:"min_speech_wpm_pods"`
	MaxDailyPostsPerSource       int       `gorm:"not null;default:25" json:"max_daily_posts_per_source"`
	RehostCoverImages            bool      `gorm:"not null;default:true" json:"rehost_cover_images"`
	EnableDispatchCompanionAudio bool      `gorm:"not null;default:true" json:"enable_dispatch_companion_audio"`
	MaxCompanionAudioSec         int       `gorm:"not null;default:180" json:"max_companion_audio_sec"`
	EnableCarouselOCR            bool      `gorm:"column:enable_carousel_ocr;not null;default:true" json:"enable_carousel_ocr"`
	MinCarouselOCRConfidence     float64   `gorm:"column:min_carousel_ocr_confidence;not null;default:0.55" json:"min_carousel_ocr_confidence"`
	MinCarouselWordCount         int       `gorm:"column:min_carousel_word_count;not null;default:25" json:"min_carousel_word_count"`
	MaxCarouselSlides            int       `gorm:"column:max_carousel_slides;not null;default:12" json:"max_carousel_slides"`
	EnableSeriesStitching        bool      `gorm:"column:enable_series_stitching;not null;default:false" json:"enable_series_stitching"`
	EnableMultiVoiceBriefings    bool      `gorm:"column:enable_multi_voice_briefings;not null;default:false" json:"enable_multi_voice_briefings"`
	SeriesBufferWindowHours      int       `gorm:"column:series_buffer_window_hours;not null;default:48" json:"series_buffer_window_hours"`
	MinSeriesCohesion            float64   `gorm:"column:min_series_cohesion;type:double precision;not null;default:0.75" json:"min_series_cohesion"`
	UpdatedBy                    *string   `gorm:"type:varchar(128)" json:"updated_by,omitempty"`
	UpdatedAt                    time.Time `gorm:"autoUpdateTime" json:"updated_at"`
}

func (ShortFormIntakePolicy) TableName() string {
	return "short_form_intake_policies"
}

func DefaultShortFormIntakePolicy(tenantID string) ShortFormIntakePolicy {
	if tenantID == "" {
		tenantID = "default"
	}
	return ShortFormIntakePolicy{
		TenantID:                     tenantID,
		Enabled:                      false,
		MinTranscriptWordsNews:       35,
		MinSpeechWPMPods:             70,
		MaxDailyPostsPerSource:       25,
		RehostCoverImages:            true,
		EnableDispatchCompanionAudio: true,
		MaxCompanionAudioSec:         180,
		EnableCarouselOCR:            true,
		MinCarouselOCRConfidence:     0.55,
		MinCarouselWordCount:         25,
		MaxCarouselSlides:            12,
		EnableSeriesStitching:        false,
		EnableMultiVoiceBriefings:    false,
		SeriesBufferWindowHours:      48,
		MinSeriesCohesion:            0.75,
	}
}

// ShortFormIntakeDecision records every intake router verdict (including
// zero-download noise drops) for auditability and cost verification.
type ShortFormIntakeDecision struct {
	ID              uuid.UUID  `gorm:"type:uuid;primaryKey;default:gen_random_uuid()" json:"id"`
	TenantID        string     `gorm:"type:varchar(64);not null" json:"tenant_id"`
	SourceID        uuid.UUID  `gorm:"type:uuid;not null" json:"source_id"`
	Platform        string     `gorm:"type:varchar(16);not null" json:"platform"`
	ExternalID      string     `gorm:"type:varchar(160);not null" json:"external_id"`
	RouteClass      string     `gorm:"type:varchar(32);not null" json:"route_class"`
	Confidence      *float64   `gorm:"type:double precision" json:"confidence,omitempty"`
	DecidedBy       string     `gorm:"type:varchar(32);not null" json:"decided_by"`
	DownloadedMedia bool       `gorm:"not null;default:false" json:"downloaded_media"`
	ContentItemID   *uuid.UUID `gorm:"type:uuid" json:"content_item_id,omitempty"`
	CreatedAt       time.Time  `gorm:"autoCreateTime" json:"created_at"`
}

func (ShortFormIntakeDecision) TableName() string {
	return "short_form_intake_decisions"
}

// StoryPerspectivesPolicy governs tenant-level creator perspectives (format = REACTION)
// attachment, anti-astroturf caps, and standalone-story suppression.
type StoryPerspectivesPolicy struct {
	TenantID              string    `gorm:"primaryKey;type:varchar(64)" json:"tenant_id"`
	Enabled               bool      `gorm:"not null;default:false" json:"enabled"`
	MaxReactionsPerStory  int       `gorm:"not null;default:5" json:"max_reactions_per_story"`
	MaxPerCreatorPerStory int       `gorm:"not null;default:1" json:"max_per_creator_per_story"`
	MinCosineAttach       float64   `gorm:"not null;default:0.72" json:"min_cosine_attach"`
	AllowStandaloneStory  bool      `gorm:"not null;default:false" json:"allow_standalone_story"`
	UpdatedBy             *string   `gorm:"type:varchar(128)" json:"updated_by,omitempty"`
	UpdatedAt             time.Time `gorm:"autoUpdateTime" json:"updated_at"`
}

func (StoryPerspectivesPolicy) TableName() string {
	return "story_perspectives_policies"
}

func DefaultStoryPerspectivesPolicy(tenantID string) StoryPerspectivesPolicy {
	if tenantID == "" {
		tenantID = "default"
	}
	return StoryPerspectivesPolicy{
		TenantID:              tenantID,
		Enabled:               false,
		MaxReactionsPerStory:  5,
		MaxPerCreatorPerStory: 1,
		MinCosineAttach:       0.72,
		AllowStandaloneStory:  false,
	}
}

// ShortFormClipAnchor stores a high-precision viral TikTok/Instagram clip timestamp
// anchor mapped onto a parent full-length YouTube/RSS episode.
type ShortFormClipAnchor struct {
	ID                     uuid.UUID  `gorm:"type:uuid;primaryKey;default:gen_random_uuid()" json:"id"`
	TenantID               string     `gorm:"type:varchar(64);not null" json:"tenant_id"`
	ParentContentItemID    uuid.UUID  `gorm:"type:uuid;not null" json:"parent_content_item_id"`
	ClipPlatform           string     `gorm:"type:varchar(16);not null" json:"clip_platform"`
	ClipExternalID         string     `gorm:"type:varchar(160);not null" json:"clip_external_id"`
	ClipURL                string     `gorm:"type:text;not null" json:"clip_url"`
	ClipCreatorHandle      *string    `gorm:"type:varchar(160)" json:"clip_creator_handle,omitempty"`
	ClipViews              int64      `gorm:"not null;default:0" json:"clip_views"`
	ClipLikes              int64      `gorm:"not null;default:0" json:"clip_likes"`
	MatchedStartMs         int        `gorm:"not null" json:"matched_start_ms"`
	MatchedEndMs           int        `gorm:"not null" json:"matched_end_ms"`
	MatchConfidence        float64    `gorm:"type:double precision;not null" json:"match_confidence"`
	ConsumedByGenerationID *uuid.UUID `gorm:"type:uuid" json:"consumed_by_generation_id,omitempty"`
	CreatedAt              time.Time  `gorm:"autoCreateTime" json:"created_at"`
}

func (ShortFormClipAnchor) TableName() string {
	return "short_form_clip_anchors"
}

const (
	SeriesSynthesisModeRaw                = "raw"
	SeriesSynthesisModeStitchedSeries     = "stitched_series"
	SeriesSynthesisModeMultiVoiceBriefing = "multi_voice_briefing"
	SeriesSynthesisModeCreatorDigest      = "creator_digest"

	SeriesBufferStateCollecting          = "collecting"
	SeriesBufferStateReadyToStitch       = "ready_to_stitch"
	SeriesBufferStateStitching           = "stitching"
	SeriesBufferStatePublished           = "published"
	SeriesBufferStateExpiredInsufficient = "expired_insufficient"
	SeriesBufferStateFailed              = "failed"
)

// ShortFormSeriesBuffer tracks a time-bounded collection of short-form spoken parts
// destined for stitching into a cohesive V2 Pods unit.
type ShortFormSeriesBuffer struct {
	ID                  uuid.UUID             `gorm:"type:uuid;primaryKey;default:gen_random_uuid()" json:"id"`
	TenantID            string                `gorm:"type:varchar(64);not null" json:"tenant_id"`
	Mode                string                `gorm:"type:varchar(32);not null" json:"mode"`
	Platform            string                `gorm:"type:varchar(16);not null" json:"platform"`
	CreatorHandle       *string               `gorm:"type:varchar(160)" json:"creator_handle,omitempty"`
	StoryID             *uuid.UUID            `gorm:"type:uuid" json:"story_id,omitempty"`
	SeriesKey           string                `gorm:"type:varchar(255);not null" json:"series_key"`
	DeclaredTotalParts  *int                  `gorm:"type:integer" json:"declared_total_parts,omitempty"`
	State               string                `gorm:"type:varchar(32);not null;default:'collecting'" json:"state"`
	TotalDurationSec    int                   `gorm:"not null;default:0" json:"total_duration_sec"`
	MinPairwiseCohesion *float64              `gorm:"type:double precision" json:"min_pairwise_cohesion,omitempty"`
	ClosesAt            time.Time             `gorm:"not null" json:"closes_at"`
	PublishedContentID  *uuid.UUID            `gorm:"type:uuid" json:"published_content_id,omitempty"`
	CreatedAt           time.Time             `gorm:"autoCreateTime" json:"created_at"`
	UpdatedAt           time.Time             `gorm:"autoUpdateTime" json:"updated_at"`
	Parts               []ShortFormSeriesPart `gorm:"foreignKey:BufferID;references:ID" json:"parts,omitempty"`
}

func (ShortFormSeriesBuffer) TableName() string {
	return "short_form_series_buffers"
}

// ShortFormSeriesPart stores an individual spoken short-form part buffered for stitching.
type ShortFormSeriesPart struct {
	ID                 uuid.UUID      `gorm:"type:uuid;primaryKey;default:gen_random_uuid()" json:"id"`
	BufferID           uuid.UUID      `gorm:"type:uuid;not null" json:"buffer_id"`
	PartOrdinal        int            `gorm:"not null" json:"part_ordinal"`
	Platform           string         `gorm:"type:varchar(16);not null" json:"platform"`
	ExternalID         string         `gorm:"type:varchar(160);not null" json:"external_id"`
	CreatorHandle      string         `gorm:"type:varchar(160);not null" json:"creator_handle"`
	CreatorDisplayName *string        `gorm:"type:varchar(200)" json:"creator_display_name,omitempty"`
	OriginalURL        string         `gorm:"type:text;not null" json:"original_url"`
	S3AudioKey         string         `gorm:"column:s3_audio_key;type:text;not null" json:"s3_audio_key"`
	DurationMs         int            `gorm:"not null" json:"duration_ms"`
	TranscriptSegments datatypes.JSON `gorm:"type:jsonb;not null;default:'[]'" json:"transcript_segments"`
	PublishedAt        time.Time      `gorm:"not null" json:"published_at"`
	CreatedAt          time.Time      `gorm:"autoCreateTime" json:"created_at"`
}

func (ShortFormSeriesPart) TableName() string {
	return "short_form_series_parts"
}
