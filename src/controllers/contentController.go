package controllers

import (
	"content-management-system/src/feedcontract"
	"content-management-system/src/models"
	"content-management-system/src/utils"
	"net/http"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

// ContentItemResponse is the API response for a single content item
type ContentItemResponse struct {
	ID                        uuid.UUID      `json:"id"`
	Type                      string         `json:"type"`
	Format                    string         `json:"format,omitempty"`
	Source                    string         `json:"source"`
	Title                     string         `json:"title,omitempty"`
	BodyText                  string         `json:"body_text,omitempty"`
	Excerpt                   string         `json:"excerpt,omitempty"`
	MediaURL                  string         `json:"media_url,omitempty"`
	ThumbnailURL              string         `json:"thumbnail_url,omitempty"`
	OriginalURL               string         `json:"original_url,omitempty"`
	DurationSec               int            `json:"duration_sec,omitempty"`
	Author                    string         `json:"author,omitempty"`
	SourceName                string         `json:"source_name,omitempty"`
	TopicTags                 []string       `json:"topic_tags,omitempty"`
	SourceProvenance          datatypes.JSON `json:"source_provenance,omitempty"`
	SlideGallery              datatypes.JSON `json:"slide_gallery,omitempty"`
	CompanionAudioURL         *string        `json:"companion_audio_url,omitempty"`
	CompanionAudioDurationSec *int           `json:"companion_audio_duration_sec,omitempty"`
	IsVerifiedOfficialSource  bool           `json:"is_verified_official_source,omitempty"`
	SynthesisMode             string         `json:"synthesis_mode,omitempty"`
	StitchedPartManifest      datatypes.JSON `json:"stitched_part_manifest,omitempty"`
	LikeCount                 int            `json:"like_count"`
	CommentCount              int            `json:"comment_count"`
	ShareCount                int            `json:"share_count"`
	ViewCount                 int            `json:"view_count"`
	PublishedAt               string         `json:"published_at,omitempty"`
	CreatedAt                 string         `json:"created_at"`
	IsLiked                   bool           `json:"is_liked"`
	IsBookmarked              bool           `json:"is_bookmarked"`
	IsArchived                bool           `json:"is_archived"`
	TranscriptID              *string        `json:"transcript_id,omitempty"`
}

// publicContentQuery is the baseline visibility scope for UUID-addressable
// public content. Surface-specific feed rules may be stricter, but public
// detail and interaction endpoints must never reveal or mutate workflow-only
// items merely because their UUID was guessed.
func publicContentQuery(db *gorm.DB) *gorm.DB {
	return feedcontract.ApplyPublicItemGenerationMembership(db, publicContentBaseQuery(db))
}

func publicContentBaseQuery(db *gorm.DB) *gorm.DB {
	// UUID-addressable public content must satisfy the same publication
	// baseline as its public feed surface. In particular, a READY workflow
	// state alone must not expose a hidden atomization parent/child or an item
	// whose storage is unavailable.
	storageUnavailable := []string{
		models.StorageStateRecoverableDeleted,
		models.StorageStateMissing,
		models.StorageStateRecoveryPending,
		models.StorageStateUnrecoverable,
	}
	query := db.
		Where("content_items.status = ?", models.ContentStatusReady).
		Where("content_items.feed_visibility = ?", feedVisibilityVisible).
		Where("(content_items.storage_state IS NULL OR content_items.storage_state NOT IN ?)", storageUnavailable).
		Where(`content_items.type <> 'NEWS' OR (
			COALESCE(content_items.news_retention_state, 'full') = 'full' OR
			content_items.news_feed_role IN ('lead', 'representative')
		)`).
		Where(`content_items.type NOT IN ? OR (
			content_items.is_feed_unit = TRUE AND
			content_items.duration_sec BETWEEN ? AND ? AND
			COALESCE(content_items.playback_url, content_items.media_url) IS NOT NULL AND
			COALESCE(content_items.playback_url, content_items.media_url) <> ''
		)`, []models.ContentType{models.ContentTypeVideo, models.ContentTypePodcast}, podsMinDurationSec, podsHardMaxDurationSec)
	return query
}

// GetContentItem returns a single content item by ID
// GET /api/v1/content/:id
func GetContentItem(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)

	contentIDStr := c.Param("id")
	contentID, err := uuid.Parse(contentIDStr)
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{
			Code:    http.StatusBadRequest,
			Message: "Invalid content ID",
		})
		return
	}

	var item models.ContentItem
	if err := publicContentQuery(db).Where("public_id = ?", contentID).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, utils.HTTPError{
			Code:    http.StatusNotFound,
			Message: "Content not found",
		})
		return
	}

	// Interaction status: authenticated callers scoped to their verified user
	// id, anonymous callers to their own session_id. A client-supplied ?user_id
	// is never trusted, and an authed caller cannot pass ?session_id to read
	// another user's like/bookmark state.
	userIDStr, sessionID := readIdentity(c)
	isLiked, isBookmarked := false, false

	if sessionID != "" || userIDStr != "" {
		isLiked, isBookmarked = getSingleInteractionStatus(db, item.PublicID, sessionID, userIDStr)
	}

	// Map to response
	response := mapToContentItemResponse(item, isLiked, isBookmarked)

	c.JSON(http.StatusOK, utils.ResponseMessage{
		Code:    http.StatusOK,
		Message: "Content fetched successfully",
		Data:    response,
	})
}

func getSingleInteractionStatus(db *gorm.DB, contentID uuid.UUID, sessionID, userIDStr string) (bool, bool) {
	isLiked, isBookmarked := false, false

	var interactions []models.UserInteraction
	query := db.Model(&models.UserInteraction{}).
		Where("content_item_id = ?", contentID).
		Where("type IN ?", []models.InteractionType{models.InteractionTypeLike, models.InteractionTypeBookmark})

	if sessionID != "" {
		query = query.Where("session_id = ?", sessionID)
	}
	if userIDStr != "" {
		if userID, err := uuid.Parse(userIDStr); err == nil {
			query = query.Or("user_id = ?", userID)
		}
	}

	query.Find(&interactions)

	for _, interaction := range interactions {
		if interaction.Type == models.InteractionTypeLike {
			isLiked = true
		}
		if interaction.Type == models.InteractionTypeBookmark {
			isBookmarked = true
		}
	}

	return isLiked, isBookmarked
}

func mapToContentItemResponse(item models.ContentItem, isLiked, isBookmarked bool) ContentItemResponse {
	response := ContentItemResponse{
		ID:                        item.PublicID,
		Type:                      string(item.Type),
		Source:                    string(item.Source),
		SourceProvenance:          item.SourceProvenance,
		SlideGallery:              item.SlideGallery,
		CompanionAudioURL:         item.CompanionAudioURL,
		CompanionAudioDurationSec: item.CompanionAudioDurationSec,
		IsVerifiedOfficialSource:  item.IsVerifiedOfficialSource,
		SynthesisMode:             item.SynthesisMode,
		StitchedPartManifest:      item.StitchedPartManifest,
		LikeCount:                 item.LikeCount,
		CommentCount:              item.CommentCount,
		ShareCount:                item.ShareCount,
		ViewCount:                 item.ViewCount,
		CreatedAt:                 item.CreatedAt.Format("2006-01-02T15:04:05Z"),
		IsLiked:                   isLiked,
		IsBookmarked:              isBookmarked,
		IsArchived:                item.Status == models.ContentStatusArchived || item.StorageState == models.StorageStateRecoverableDeleted,
	}

	if item.Format != nil {
		response.Format = *item.Format
	}
	if item.Title != nil {
		response.Title = *item.Title
	}
	if item.BodyText != nil {
		response.BodyText = *item.BodyText
	}
	if item.Excerpt != nil {
		response.Excerpt = *item.Excerpt
	}
	if item.MediaURL != nil {
		response.MediaURL = *item.MediaURL
	}
	if item.ThumbnailURL != nil {
		response.ThumbnailURL = *item.ThumbnailURL
	}
	if item.OriginalURL != nil {
		response.OriginalURL = *item.OriginalURL
	}
	if item.DurationSec != nil {
		response.DurationSec = *item.DurationSec
	}
	if item.Author != nil {
		response.Author = *item.Author
	}
	if item.SourceName != nil {
		response.SourceName = *item.SourceName
	}
	if item.TopicTags != nil {
		response.TopicTags = item.TopicTags
	}
	if item.PublishedAt != nil {
		response.PublishedAt = item.PublishedAt.Format("2006-01-02T15:04:05Z")
	}
	if item.TranscriptID != nil {
		tid := item.TranscriptID.String()
		response.TranscriptID = &tid
	}

	return response
}

// -----------------------------------------------------------------------------
// Public restore-request — archived items may be flagged for a human-owned
// recovery workflow. It deliberately does not resurrect the item or enqueue a
// generic Pipeline retry: the durable exact-stage protocol is the only repair
// admission authority.
// -----------------------------------------------------------------------------

const restoreRequestCooldown = 24 * time.Hour

var (
	restoreRequestMu       sync.Mutex
	restoreRequestLastSeen = map[uuid.UUID]time.Time{}
)

type requestRestoreResponse struct {
	Status     string `json:"status"`
	Message    string `json:"message"`
	RetryAfter int    `json:"retry_after_seconds,omitempty"`
}

// RequestRestore handles POST /api/v1/content/:id/request-restore
// Records a bounded review request for an archived item. Rate-limited per item.
func RequestRestore(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	id, err := uuid.Parse(c.Param("id"))
	if err != nil {
		c.JSON(http.StatusBadRequest, utils.HTTPError{Code: http.StatusBadRequest, Message: "Invalid content ID"})
		return
	}

	var item models.ContentItem
	if err := db.Where("public_id = ?", id).First(&item).Error; err != nil {
		c.JSON(http.StatusNotFound, utils.HTTPError{Code: http.StatusNotFound, Message: "Content not found"})
		return
	}

	if item.StorageState == models.StorageStateRecoveryPending {
		c.JSON(http.StatusOK, requestRestoreResponse{Status: "pending", Message: "Restore is already pending"})
		return
	}
	if item.StorageState != models.StorageStateRecoverableDeleted &&
		item.StorageState != models.StorageStateMissing &&
		item.StorageRecoveryStatus != models.StorageRecoveryFailed {
		c.JSON(http.StatusOK, requestRestoreResponse{Status: "available", Message: "Content is already available"})
		return
	}

	restoreRequestMu.Lock()
	last, seen := restoreRequestLastSeen[item.PublicID]
	now := time.Now().UTC()
	if seen && now.Sub(last) < restoreRequestCooldown {
		retryAfter := int((restoreRequestCooldown - now.Sub(last)).Seconds())
		restoreRequestMu.Unlock()
		c.JSON(http.StatusTooManyRequests, requestRestoreResponse{
			Status:     "throttled",
			Message:    "Restore already requested recently",
			RetryAfter: retryAfter,
		})
		return
	}
	restoreRequestLastSeen[item.PublicID] = now
	restoreRequestMu.Unlock()

	_, _ = createStorageArtifactEvent(db, storageArtifactEventInput{
		TenantID:              item.TenantID,
		ContentItemID:         item.PublicID,
		ParentContentItemID:   item.ParentContentItemID,
		EventType:             models.StorageArtifactEventRestoreRequested,
		Status:                models.StorageArtifactEventStatusSuccess,
		Reason:                "Public restore requested; exact recovery requires operator review",
		Trigger:               "user",
		Source:                "platform",
		RecoveryPayload:       storageRecoveryPayloadForItem(item),
		StorageState:          item.StorageState,
		StorageStateReason:    derefStr(item.StorageStateReason),
		StorageRecoveryStatus: item.StorageRecoveryStatus,
	})

	c.JSON(http.StatusAccepted, requestRestoreResponse{
		Status:  "manual_review",
		Message: "Restore was recorded for operator review. Content remains unavailable until an approved recovery is verified.",
	})
}
