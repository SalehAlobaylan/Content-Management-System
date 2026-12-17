package controllers

import (
	"content-management-system/src/feedstate"
	"content-management-system/src/lifecycle"
	"content-management-system/src/models"
	"content-management-system/src/spaceid"
	"content-management-system/src/utils"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync/atomic"
	"time"

	"github.com/google/uuid"
	"github.com/pgvector/pgvector-go"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// storyMatchThresholdDefault is the fallback minimum cosine similarity for a
// content item to join an existing story (topic) when the tenant's
// RankingConfig.StoryMatchThreshold is unset/zero. Tuned for the Qwen3
// embedding space, where related articles sit around ~0.65–0.75 cosine (vs
// BGE-M3's higher distribution) — 0.70 clusters genuinely-related coverage into
// event stories without over-merging. Admin-tunable via the ranking config.
const storyMatchThresholdDefault = 0.70

// storyActivityWindowDays bounds a story in time: an item only joins a story
// whose most recent member published within this many days of the item's own
// publish time (either direction — backfilled old items must not join current
// stories either). Without it, stories absorb semantically-similar items
// forever and decay into evergreen topics instead of events.
const storyActivityWindowDays = 7

const (
	sharedAudioCosineBoost = 0.06
	sharedAudioCosineFloor = 0.66
	sharedAudioMinCreators = 3
	sharedAudioWindowHours = 48
)

type reactionStoryCandidate struct {
	StoryID   uuid.UUID
	RawCosine float64
}

const classificationBackfillFilter = "type = ? AND status = ? AND embedding IS NOT NULL AND story_id IS NULL AND COALESCE(feed_visibility, 'visible') <> 'hidden'"

func shouldEvaluateReactionAttachment(policy models.StoryPerspectivesPolicy) bool {
	return policy.Enabled
}

func effectiveReactionAttachmentCosine(rawCosine float64, sharedAudioBoostEligible bool) float64 {
	if sharedAudioBoostEligible && rawCosine >= sharedAudioCosineFloor {
		boosted := rawCosine + sharedAudioCosineBoost
		if boosted > 1.0 {
			return 1.0
		}
		return boosted
	}
	return rawCosine
}

func shouldAttachReactionToStory(rawCosine, minCosineAttach float64, sharedAudioBoostEligible bool) bool {
	return effectiveReactionAttachmentCosine(rawCosine, sharedAudioBoostEligible) >= minCosineAttach
}

func selectBestReactionCandidate(candidates []reactionStoryCandidate, minCosineAttach float64, hasSharedAudio func(uuid.UUID) bool) (uuid.UUID, bool) {
	var bestID uuid.UUID
	bestScore := -1.0
	for _, candidate := range candidates {
		if candidate.StoryID == uuid.Nil {
			continue
		}
		boostEligible := hasSharedAudio != nil && hasSharedAudio(candidate.StoryID)
		effective := effectiveReactionAttachmentCosine(candidate.RawCosine, boostEligible)
		if effective >= minCosineAttach && effective > bestScore {
			bestScore = effective
			bestID = candidate.StoryID
		}
	}
	if bestID == uuid.Nil {
		return uuid.Nil, false
	}
	return bestID, true
}

func hasSharedAudioStoryLink(db *gorm.DB, tenantID, sharedAudioID string, targetStoryID uuid.UUID, itemT time.Time) bool {
	sharedAudioID = strings.TrimSpace(sharedAudioID)
	if db == nil || sharedAudioID == "" || targetStoryID == uuid.Nil {
		return false
	}
	windowStart := itemT.Add(-sharedAudioWindowHours * time.Hour)
	windowEnd := itemT.Add(sharedAudioWindowHours * time.Hour)
	var siblings []models.ContentItem
	if err := db.Model(&models.ContentItem{}).
		Select("story_id, author, source_name, source_provenance").
		Where("tenant_id = ? AND shared_audio_id = ? AND UPPER(COALESCE(format, '')) = ?", tenantID, sharedAudioID, string(models.ContentFormatReaction)).
		Where("COALESCE(published_at, created_at) BETWEEN ? AND ?", windowStart, windowEnd).
		Find(&siblings).Error; err != nil {
		return false
	}
	creators := make(map[string]struct{}, len(siblings))
	linkedToTarget := false
	for _, sib := range siblings {
		if handle := normalizedCreatorHandle(sib); handle != "" {
			creators[handle] = struct{}{}
		}
		if sib.StoryID != nil && *sib.StoryID == targetStoryID {
			linkedToTarget = true
		}
	}
	return linkedToTarget && len(creators) >= sharedAudioMinCreators
}

// classifyContentTopic assigns a first-class topic to one content item from its
// dense embedding: nearest existing topic by cosine, else a new LLM-labeled
// topic. Fire-and-forget safe (gorm.DB is goroutine-safe). Best-effort — leaves
// the item unclassified on any failure so a later backfill can retry.
func classifyContentTopic(db *gorm.DB, contentID uuid.UUID) {
	var item models.ContentItem
	if err := db.Where("public_id = ?", contentID).First(&item).Error; err != nil {
		return
	}
	if item.Embedding == nil {
		return
	}
	instance, err := feedstate.CampaignInstanceForItem(db, item.TenantID, item.PublicID)
	if err != nil {
		return
	}
	if instance != nil && (instance.State == "staged" || instance.CampaignID != nil) {
		return
	}
	// Unknown-space vectors are debt, never classification inputs. During a
	// target-space campaign, hold new classification until active story
	// centroids have crossed to the same space; otherwise the partial catalog
	// would create duplicate migration-window stories.
	if item.EmbeddingSpaceID == nil || strings.TrimSpace(*item.EmbeddingSpaceID) == "" || holdStoryClassification(db, item.TenantID, *item.EmbeddingSpaceID) {
		return
	}
	emb := item.Embedding.Slice()
	if len(emb) == 0 {
		return
	}
	lit := utils.PgvectorToLiteral(emb)

	// Nearest ACTIVE topic in this tenant by cosine distance. The activity
	// window keeps stories event-bounded: only stories whose latest member
	// published within ±storyActivityWindowDays of this item are candidates.
	// NULL last_member_at (legacy rows) stays eligible.
	itemT := itemTime(item)
	windowStart := itemT.AddDate(0, 0, -storyActivityWindowDays)
	windowEnd := itemT.AddDate(0, 0, storyActivityWindowDays)
	type nearestRow struct {
		PublicID uuid.UUID
		Distance float64
	}
	var nearest nearestRow

	isReaction := item.Format != nil && strings.EqualFold(strings.TrimSpace(*item.Format), string(models.ContentFormatReaction))
	if isReaction {
		perspectivesPolicy := loadStoryPerspectivesPolicy(db, item.TenantID)
		if !shouldEvaluateReactionAttachment(perspectivesPolicy) {
			_ = db.Model(&models.ContentItem{}).Where("tenant_id = ? AND public_id = ?", item.TenantID, item.PublicID).UpdateColumn("feed_visibility", "hidden").Error
			return
		}
		threshold := perspectivesPolicy.MinCosineAttach
		if threshold <= 0 {
			threshold = 0.72
		}
		var candidateRows []nearestRow
		_ = feedstate.ActiveNewsStoryQuery(db, item.TenantID).
			Select("public_id, (embedding <=> '"+lit+"') AS distance").
			Where("tenant_id = ? AND embedding IS NOT NULL AND embedding_space_id = ?", item.TenantID, *item.EmbeddingSpaceID).
			Where("last_member_at IS NULL OR last_member_at BETWEEN ? AND ?", windowStart, windowEnd).
			Order("embedding <=> '" + lit + "'").
			Limit(5).
			Scan(&candidateRows).Error
		candidates := make([]reactionStoryCandidate, 0, len(candidateRows))
		for _, row := range candidateRows {
			candidates = append(candidates, reactionStoryCandidate{
				StoryID:   row.PublicID,
				RawCosine: 1.0 - row.Distance,
			})
		}
		sharedAudioID := derefStr(item.SharedAudioID)
		if bestStoryID, ok := selectBestReactionCandidate(candidates, threshold, func(storyID uuid.UUID) bool {
			return hasSharedAudioStoryLink(db, item.TenantID, sharedAudioID, storyID, itemT)
		}); ok {
			assignTopicToItem(db, &item, bestStoryID, emb)
			_ = db.Model(&models.ContentItem{}).Where("tenant_id = ? AND public_id = ?", item.TenantID, item.PublicID).UpdateColumn("feed_visibility", "visible").Error
			return
		}
		if !perspectivesPolicy.AllowStandaloneStory {
			_ = db.Model(&models.ContentItem{}).Where("tenant_id = ? AND public_id = ?", item.TenantID, item.PublicID).UpdateColumn("feed_visibility", "hidden").Error
			return
		}
		if len(candidateRows) > 0 {
			nearest = candidateRows[0]
		}
	} else {
		_ = feedstate.ActiveNewsStoryQuery(db, item.TenantID).
			Select("public_id, (embedding <=> '"+lit+"') AS distance").
			Where("tenant_id = ? AND embedding IS NOT NULL AND embedding_space_id = ?", item.TenantID, *item.EmbeddingSpaceID).
			Where("last_member_at IS NULL OR last_member_at BETWEEN ? AND ?", windowStart, windowEnd).
			Order("embedding <=> '" + lit + "'").
			Limit(1).
			Scan(&nearest).Error
	}

	// Event-level threshold, admin-tunable per tenant via RankingConfig.
	threshold := loadTenantConfig(db, item.TenantID).StoryMatchThreshold
	if threshold <= 0 {
		threshold = storyMatchThresholdDefault
	}

	if nearest.PublicID != uuid.Nil && (1.0-nearest.Distance) >= threshold {
		assignTopicToItem(db, &item, nearest.PublicID, emb)
		return
	}

	// No close topic — ask the LLM for a meaningful label and create one.
	// Classification must NOT depend on LLM availability: on any labeling
	// failure fall back to a placeholder label derived from the item itself
	// (Labeled=false, renamed later by /admin/stories/label-batch). Returning
	// without a topic would silently exclude the item from the News feed.
	labeled := true
	label, err := generateTopicLabelViaEnrichment(topicSeedTexts(&item), guardedSpendContext(db, spendContext(item.TenantID, "ingest_story_label", item.PublicID.String()), .01))
	if isAISpendCapped(err) {
		// Classification can continue with its placeholder; the optional paid
		// labeling attempt remains visibly deferred on the owner item.
		skip := aiSpendJSON(map[string]any{"reason": "budget_capped", "system_run_id": item.PublicID.String(), "occurred_at": time.Now().UTC()})
		_ = db.Model(&models.ContentItem{}).Where("id=? AND tenant_id=?", item.ID, item.TenantID).Update("metadata", gorm.Expr("jsonb_set(COALESCE(metadata,'{}'::jsonb),'{ai_spend_label_skip}',?::jsonb,true)", string(skip))).Error
	}
	label = strings.TrimSpace(label)
	if err != nil || label == "" {
		labeled = false
		label = placeholderStoryLabel(&item)
	}

	var topic models.Story
	findErr := db.Where("tenant_id = ? AND label = ?", item.TenantID, label).First(&topic).Error
	if errors.Is(findErr, gorm.ErrRecordNotFound) {
		vec := pgvector.NewVector(emb)
		topic = models.Story{
			TenantID:     item.TenantID,
			Label:        label,
			Embedding:    &vec,
			ArticleCount: 0,
			Labeled:      labeled, // false = placeholder awaiting label-batch
			LastMemberAt: &itemT,
		}
		topic.EmbeddingModel = item.EmbeddingModel
		topic.EmbeddingSpaceID = item.EmbeddingSpaceID
		if producer := spaceid.ProducerID(*item.EmbeddingSpaceID, spaceid.RecipeStoryCentroid); producer != "" {
			topic.EmbeddingProducerID = &producer
		}
		if createErr := db.Create(&topic).Error; createErr != nil {
			// Lost a create race on the unique (tenant,label) — fetch the winner.
			if refetch := db.Where("tenant_id = ? AND label = ?", item.TenantID, label).
				First(&topic).Error; refetch != nil {
				return
			}
		}
	} else if findErr != nil {
		return
	}
	if topic.EmbeddingSpaceID == nil || *topic.EmbeddingSpaceID != *item.EmbeddingSpaceID {
		return
	}

	assignTopicToItem(db, &item, topic.PublicID, emb)
}

// ClassifyContentStage exposes the deterministic CMS-owned classification
// effect to the durable normal-stage worker. Keeping the wrapper here avoids
// moving story clustering or LLM-label fallback ownership out of CMS.
func ClassifyContentStage(db *gorm.DB, contentID uuid.UUID) {
	classifyContentTopic(db, contentID)
}

func holdStoryClassification(db *gorm.DB, tenantID, itemSpaceID string) bool {
	var c models.EmbeddingCampaign
	if err := db.Where("space = ? AND state IN ?", EmbeddingSpaceText,
		[]string{models.EmbeddingCampaignRunning, models.EmbeddingCampaignVerifying}).First(&c).Error; err != nil || c.TargetSpaceID != itemSpaceID {
		return false
	}
	activeFloor := time.Now().AddDate(0, 0, -storyActivityWindowDays)
	var pending int64
	db.Model(&models.Story{}).
		Where("tenant_id = ? AND embedding IS NOT NULL", tenantID).
		Where("last_member_at IS NULL OR last_member_at > ?", activeFloor).
		Where("embedding_space_id IS NULL OR embedding_space_id <> ?", itemSpaceID).
		Count(&pending)
	return pending > 0
}

// assignTopicToItem points an article at a topic and folds its embedding into
// the topic's centroid (running mean), maintaining article_count. Runs in a
// transaction with a row lock so concurrent classifications don't clobber the
// centroid. Decrements the previous topic's count when an item is moved.
func assignTopicToItem(db *gorm.DB, item *models.ContentItem, topicID uuid.UUID, emb []float32) {
	alreadyMember := false
	isReaction := item.Format != nil && strings.EqualFold(strings.TrimSpace(*item.Format), string(models.ContentFormatReaction))
	if err := db.Transaction(func(tx *gorm.DB) error {
		instance, err := feedstate.CampaignInstanceForItem(tx, item.TenantID, item.PublicID)
		if err != nil {
			return err
		}
		if instance != nil && instance.State == "staged" {
			return errors.New("staged News requires view-scoped classification")
		}
		sourceID := ""
		if item.ContentSourceID != nil {
			sourceID = item.ContentSourceID.String()
		}
		if err := lifecycle.Check(tx, lifecycle.Scope{
			TenantID: item.TenantID, Lane: models.ContentStageLaneNews,
			SourceID: sourceID, ItemID: item.PublicID.String(),
		}, lifecycle.PhaseFeedMembership); err != nil {
			return err
		}
		var current models.ContentItem
		if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND public_id = ?", item.TenantID, item.PublicID).
			First(&current).Error; err != nil {
			return err
		}
		if current.Type != models.ContentTypeNews || !current.UpdatedAt.Equal(item.UpdatedAt) ||
			current.ProcessingGeneration != item.ProcessingGeneration ||
			(current.ContentSourceID == nil) != (item.ContentSourceID == nil) ||
			(current.ContentSourceID != nil && *current.ContentSourceID != *item.ContentSourceID) ||
			(current.EmbeddingSpaceID == nil) != (item.EmbeddingSpaceID == nil) ||
			(current.EmbeddingSpaceID != nil && *current.EmbeddingSpaceID != *item.EmbeddingSpaceID) {
			return fmt.Errorf("news item changed before story membership update")
		}
		if current.EmbeddingSpaceID == nil {
			return fmt.Errorf("news item has no embedding space for story membership update")
		}
		isReaction = current.Format != nil && strings.EqualFold(strings.TrimSpace(*current.Format), string(models.ContentFormatReaction))
		alreadyMember = current.StoryID != nil && *current.StoryID == topicID
		if !isReaction && current.StoryID != nil && *current.StoryID != topicID {
			tx.Model(&models.Story{}).
				Where("tenant_id = ? AND public_id = ?", current.TenantID, *current.StoryID).
				UpdateColumn("article_count", gorm.Expr("GREATEST(article_count - 1, 0)"))
		}

		// Creator REACTION items attach as a secondary perspective layer without
		// shifting the journalistic story centroid, inflating article_count, or
		// extending last_member_at.
		if !alreadyMember && !isReaction {
			var topic models.Story
			if err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
				Where("tenant_id = ? AND public_id = ?", current.TenantID, topicID).First(&topic).Error; err != nil {
				return err
			}
			var centroid []float32
			if topic.Embedding != nil {
				centroid = topic.Embedding.Slice()
			}
			newCentroid := runningMean(centroid, topic.ArticleCount, emb)
			vec := pgvector.NewVector(newCentroid)
			updates := map[string]interface{}{
				"embedding":             &vec,
				"embedding_model":       current.EmbeddingModel,
				"embedding_space_id":    current.EmbeddingSpaceID,
				"embedding_producer_id": spaceid.ProducerID(*current.EmbeddingSpaceID, spaceid.RecipeStoryCentroid),
				"article_count":         topic.ArticleCount + 1,
			}
			// Advance the story's activity time when this member is newer —
			// keeps the activity window tracking real event time.
			if t := itemTime(current); topic.LastMemberAt == nil || t.After(*topic.LastMemberAt) {
				updates["last_member_at"] = t
			}
			if err := tx.Model(&models.Story{}).
				Where("tenant_id = ? AND public_id = ?", current.TenantID, topicID).
				Updates(updates).Error; err != nil {
				return err
			}
		}

		if err := tx.Model(&models.ContentItem{}).
			Where("tenant_id = ? AND public_id = ?", current.TenantID, current.PublicID).
			UpdateColumn("story_id", topicID).Error; err != nil {
			return err
		}
		membershipItem := current
		membershipItem.StoryID = &topicID
		return feedstate.AttachReadyNewsStory(tx, membershipItem)
	}); err != nil {
		return
	}

	item.StoryID = &topicID

	if !alreadyMember {
		// Invalidate the read-through cache so the feed reflects the new member
		// or attached perspective.
		markNewsSnapshotDirty(db, item.TenantID)
		if !isReaction {
			go refreshStoryRelated(db, item.TenantID, topicID)
			// Source-grounded story digest (debounced/gated/best-effort; Slice 8).
			go refreshStorySummary(db, item.TenantID, topicID)
		}
	}
}

// runningMean folds embedding e into a centroid of n existing members.
// For the first member (or a dimension mismatch) the centroid IS the embedding.
func runningMean(centroid []float32, n int, e []float32) []float32 {
	if n <= 0 || len(centroid) != len(e) {
		out := make([]float32, len(e))
		copy(out, e)
		return out
	}
	out := make([]float32, len(e))
	fn := float32(n)
	for i := range e {
		out[i] = (centroid[i]*fn + e[i]) / (fn + 1)
	}
	return out
}

// placeholderStoryLabel builds an LLM-free fallback label for a brand-new
// story: the item's title (or body snippet), suffixed with a short id so the
// (tenant, label) unique index can't accidentally merge two distinct events
// that share a generic headline ("عاجل:"). label-batch renames these later.
func placeholderStoryLabel(item *models.ContentItem) string {
	base := ""
	if item.Title != nil {
		base = strings.TrimSpace(*item.Title)
	}
	if base == "" && item.BodyText != nil {
		runes := []rune(strings.TrimSpace(*item.BodyText))
		if len(runes) > 80 {
			runes = runes[:80]
		}
		base = string(runes)
	}
	if base == "" {
		base = "Story"
	} else if runes := []rune(base); len(runes) > 120 {
		base = string(runes[:120])
	}
	return base + " · " + item.PublicID.String()[:8]
}

// classificationBackfillRunning guards against concurrent backfill passes —
// two passes classifying the same unclassified rows would race topic creation.
var classificationBackfillRunning atomic.Bool

// StartClassificationBackfill classifies every embedded-but-unclassified READY
// NEWS item in the background, then rebuilds the precompute News snapshot so
// the feed reflects the healed taxonomy. Called on CMS startup and from the
// admin snapshot-refresh endpoint; no-ops if a pass is already running.
//
// This is the self-healing half of the classification contract: the embedding
// write-back fires classification per item, and this sweep catches everything
// that slipped through (LLM outages before the placeholder fallback existed,
// crashed goroutines, bulk re-embeds, taxonomy wipes).
func StartClassificationBackfill(db *gorm.DB) {
	if !classificationBackfillRunning.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer classificationBackfillRunning.Store(false)
		if attached, err := feedstate.ReconcileNewsMembership(db, "default"); err != nil {
			log.Printf("[classification-backfill] news generation reconciliation failed: %v", err)
		} else if attached > 0 {
			log.Printf("[classification-backfill] attached %d existing stories to serving generations", attached)
			markNewsSnapshotDirty(db, "default")
		}

		const batchSize = 50
		total := 0
		prevRemaining := int64(-1)
		for {
			var remaining int64
			db.Model(&models.ContentItem{}).
				Where(classificationBackfillFilter,
					models.ContentTypeNews, models.ContentStatusReady).
				Count(&remaining)
			if remaining == 0 {
				break
			}
			// Stall guard: if a full pass made no progress (persistent DB
			// errors), stop rather than spin forever; the next startup or
			// snapshot refresh retries.
			if remaining == prevRemaining {
				log.Printf("[classification-backfill] stalled with %d unclassified items — giving up this pass", remaining)
				break
			}
			prevRemaining = remaining

			var ids []uuid.UUID
			// Chronological by PUBLISH time — the story activity window assumes
			// stories form in event order (an item only joins stories active
			// near its own publish time), so backfill must replay history.
			db.Model(&models.ContentItem{}).
				Where(classificationBackfillFilter,
					models.ContentTypeNews, models.ContentStatusReady).
				Order("COALESCE(published_at, created_at) ASC").
				Limit(batchSize).
				Pluck("public_id", &ids)
			for _, id := range ids {
				classifyContentTopic(db, id)
			}
			total += len(ids)
			time.Sleep(500 * time.Millisecond)
		}

		if total > 0 {
			log.Printf("[classification-backfill] classified %d items", total)
			// Refresh the precompute snapshot so the healed stories are served.
			config := loadTenantConfig(db, "default")
			if config.NewsFeedMode != "on_demand" {
				for _, window := range []string{models.NewsWindowToday, models.NewsWindowWeek, models.NewsWindowMonth} {
					if n, err := buildNewsSnapshot(db, "default", window); err != nil {
						log.Printf("[classification-backfill] snapshot rebuild failed (%s): %v", window, err)
					} else {
						log.Printf("[classification-backfill] snapshot rebuilt (%s, %d slides)", window, n)
					}
				}
			}
		}
	}()
}

// topicSeedTexts builds the snippet list used to name a brand-new topic.
func topicSeedTexts(item *models.ContentItem) []string {
	parts := make([]string, 0, 2)
	if item.Title != nil && strings.TrimSpace(*item.Title) != "" {
		parts = append(parts, *item.Title)
	}
	if item.Excerpt != nil && strings.TrimSpace(*item.Excerpt) != "" {
		parts = append(parts, *item.Excerpt)
	} else if item.BodyText != nil && strings.TrimSpace(*item.BodyText) != "" {
		body := *item.BodyText
		runes := []rune(body)
		if len(runes) > 500 {
			body = string(runes[:500])
		}
		parts = append(parts, body)
	}
	return parts
}

// relatedBackfillRunning guards the one-time related_ids sweep per boot.
var relatedBackfillRunning atomic.Bool

// StartRelatedBackfill precomputes topics.related_ids for stories that predate
// the write-time related feature (or whose refresh never landed). Without it,
// every feed read falls back to a per-slide centroid fetch + kNN — the
// centroid alone is ~12-17KB of wire text per slide against a WAN DB.
// Sequential and bounded (refreshStoryRelated self-limits via
// storyRelatedWorkers); a no-op when nothing is missing.
func StartRelatedBackfill(db *gorm.DB) {
	if !relatedBackfillRunning.CompareAndSwap(false, true) {
		return
	}
	go func() {
		defer relatedBackfillRunning.Store(false)
		type row struct {
			PublicID uuid.UUID
			TenantID string
		}
		var rows []row
		db.Model(&models.Story{}).
			Select("public_id, tenant_id").
			Where("related_ids IS NULL AND embedding IS NOT NULL AND article_count > 0").
			Scan(&rows)
		if len(rows) == 0 {
			return
		}
		log.Printf("[related-backfill] computing related stories for %d topics", len(rows))
		for _, r := range rows {
			refreshStoryRelated(db, r.TenantID, r.PublicID)
		}
		log.Printf("[related-backfill] done (%d topics)", len(rows))
	}()
}
