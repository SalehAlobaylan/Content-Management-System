package controllers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"sync"
	"time"

	"content-management-system/src/feedcontract"
	"content-management-system/src/feedstate"
	"content-management-system/src/models"
	"content-management-system/src/utils"

	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// ─── Phase 13: story-based News feed ───────────────────────────────────────
//
// A "story" is the existing first-class topic (a cluster of same-event posts
// from different sources/formats). Each News slide is one featured story plus
// up to 3 related stories. Stories are ranked by momentum — the max ranking
// score across their members (reusing the existing ranking engine) — and the
// featured headline + image come from the highest-engagement member.

const (
	storyMemberPoolLimit   = 1000 // members scored per request
	storyRelatedLimit      = 3    // related stories per slide
	storyRelatedPoolLimit  = 8    // candidate pool per slide (over-fetched, then filtered + deduped)
	storyRelatedWindowDays = 30   // related stories must have a member published within this window
	// storyRelatedMinSimilarity floors related-story candidates. Calibrated on
	// the Qwen3 space: same-event ≈ ≥0.70, genuinely-related coverage ≈
	// 0.55–0.70, below 0.55 is just "other news". Better 0 honest related
	// cards than 3 fabricated ones.
	storyRelatedMinSimilarity = 0.55
	storyMaxMembers           = 8  // members rendered under a featured story
	newsSnapshotSlideCount    = 60 // slides precomputed into the cache (≈6 pages before deep scroll goes live)
)

// storyFeedColumns omits the heavy content_items columns a feed read never
// renders: the embedding vectors serialize to ~12-17KB of text PER ROW on the
// wire, and metadata jsonb can be arbitrarily large. SELECT * over a remote
// DB (Neon, ~0.3-1s RTT) turned the live path into a multi-minute request —
// the 1000-member pool alone moved ~15MB. The ranking engine only checks
// Embedding != nil (+0.15 quality completeness), which classified members all
// satisfy, so omitting it shifts every item uniformly: no ranking change.
// body_text is capped in SQL: the feed renders at most ~400 chars of it
// (expandable preview), while raw Telegram/article bodies run multi-KB —
// across a 1000-row pool that's megabytes of wire transfer for nothing.
const storyFeedColumns = "id, public_id, tenant_id, type, format, source, status, " +
	"title, LEFT(body_text, 600) AS body_text, excerpt, author, source_name, " +
	"thumbnail_url, original_url, duration_sec, source_provenance, slide_gallery, companion_audio_url, companion_audio_duration_sec, is_verified_official_source, shared_audio_id, feed_visibility, " +
	"topic_tags, story_id, transcript_id, source_feed_url, content_source_id, " +
	"like_count, comment_count, share_count, view_count, news_retention_state, news_feed_role, " +
	"news_representative_ordinal, published_at, created_at"

// topicMetaColumns omits the topic centroid (vector(1024) ≈ 12KB wire text per
// row) — feed reads need labels/counts/related_ids only; the kNN fallback
// fetches the one centroid it needs on demand.
const topicMetaColumns = "id, public_id, tenant_id, label, article_count, " +
	"labeled, last_member_at, related_ids, summary, bullets, summary_built_at, category, " +
	"news_retention_state, retained_lead_content_id, original_member_count, retained_member_count, " +
	"original_source_count, retained_source_count, created_at, updated_at"

// storyScoreColumns is the SCORING projection: the 1000-row candidate pool
// only feeds ScoreItems + story aggregation, so it carries no display text at
// all (title/excerpt/body dominated the pool's wire size — display fields are
// hydrated afterwards for just the page's stories). thumbnail_url/source_name
// stay: the ranking engine reads them as quality/diversity signals.
const storyScoreColumns = "public_id, tenant_id, type, format, source, status, story_id, feed_visibility, " +
	"topic_tags, transcript_id, duration_sec, source_name, thumbnail_url, " +
	"like_count, comment_count, share_count, view_count, news_retention_state, news_feed_role, " +
	"published_at, created_at"

// News compact anchors are public only when they are the frozen lead or one
// of the bounded representatives. protected_only rows stay addressable for
// their owner but must never leak through scoring, hydration, or related cards.
const newsRetentionFeedPredicate = "(COALESCE(news_retention_state, 'full') = 'full' OR news_feed_role IN ('lead', 'representative'))"

// StoryMember is one post (NEWS item) inside a story.
type StoryMember struct {
	ID     uuid.UUID `json:"id"`
	Type   string    `json:"type"`
	Format string    `json:"format,omitempty"`
	// Source (RSS/TELEGRAM/...) lets the UI distinguish a Telegram channel post
	// (which ingests as format=ARTICLE) from an RSS article for honest badging.
	Source                    string         `json:"source,omitempty"`
	Title                     string         `json:"title,omitempty"`
	Excerpt                   string         `json:"excerpt,omitempty"`
	BodyText                  string         `json:"body_text,omitempty"`
	Author                    string         `json:"author,omitempty"`
	SourceName                string         `json:"source_name,omitempty"`
	ThumbnailURL              string         `json:"thumbnail_url,omitempty"`
	SourceImageURL            string         `json:"source_image_url,omitempty"`
	SourceProvenance          datatypes.JSON `json:"source_provenance,omitempty"`
	SlideGallery              datatypes.JSON `json:"slide_gallery,omitempty"`
	CompanionAudioURL         string         `json:"companion_audio_url,omitempty"`
	CompanionAudioDurationSec *int           `json:"companion_audio_duration_sec,omitempty"`
	IsVerifiedOfficialSource  bool           `json:"is_verified_official_source,omitempty"`
	PublishedAt               time.Time      `json:"published_at"`
	LikeCount                 int            `json:"like_count"`
	CommentCount              int            `json:"comment_count"`
	ShareCount                int            `json:"share_count"`
	ViewCount                 int            `json:"view_count"`
}

// StorySummary renders a story for a slide: headline + image from the
// highest-engagement member, plus the LLM label and member count. LeadID is
// that member's content id — clients open / like / bookmark against it (NOT the
// StoryID, which is a topic id with no content row).
type StorySummary struct {
	StoryID      uuid.UUID `json:"story_id"`
	LeadID       uuid.UUID `json:"lead_id"`
	Label        string    `json:"label"`
	LastMemberAt time.Time `json:"last_member_at"`
	Lifecycle    string    `json:"lifecycle"`
	IsCarryover  bool      `json:"is_carryover,omitempty"`
	Reason       string    `json:"reason,omitempty"`
	// Summary + Bullets are the source-grounded AI digest of the WHOLE story
	// (Slice 8). Populated on the FEATURED story only; empty when not yet
	// digested — the slide then falls back to the lead member's excerpt.
	Summary string   `json:"summary,omitempty"`
	Bullets []string `json:"bullets,omitempty"`
	// Category is the story's news-taxonomy slug (politics/economy/...), shown as
	// the topic chip. Present on featured + related; empty/general → no chip.
	Category       string   `json:"category,omitempty"`
	TopicTags      []string `json:"topic_tags,omitempty"`
	Title          string   `json:"title,omitempty"`
	Excerpt        string   `json:"excerpt,omitempty"`
	ThumbnailURL   string   `json:"thumbnail_url,omitempty"`
	SourceName     string   `json:"source_name,omitempty"`
	SourceImageURL string   `json:"source_image_url,omitempty"`
	// Format + Source of the LEAD member, so a related-story card badges by its
	// lead post's real type (article/tweet/comment/dispatch) and detects Telegram leads.
	Format                    string         `json:"format,omitempty"`
	Source                    string         `json:"source,omitempty"`
	SourceProvenance          datatypes.JSON `json:"source_provenance,omitempty"`
	SlideGallery              datatypes.JSON `json:"slide_gallery,omitempty"`
	CompanionAudioURL         string         `json:"companion_audio_url,omitempty"`
	CompanionAudioDurationSec *int           `json:"companion_audio_duration_sec,omitempty"`
	IsVerifiedOfficialSource  bool           `json:"is_verified_official_source,omitempty"`
	PublishedAt               time.Time      `json:"published_at"`
	MemberCount               int            `json:"member_count"`
	// SourceCount is the number of DISTINCT sources among the story's hydrated
	// members — the Radar-style "covered by N sources" signal. Computed for
	// the featured story only (related cards show member_count); 0 = not
	// computed.
	SourceCount       int `json:"source_count,omitempty"`
	PerspectivesCount int `json:"perspectives_count,omitempty"`
	LikeCount         int `json:"like_count"`
	CommentCount      int `json:"comment_count"`
	ShareCount        int `json:"share_count"`
	ViewCount         int `json:"view_count"`
	// Interaction state is hydrated at serve time, after a cached slide has
	// been selected. It must never become part of the shared story snapshot.
	IsLiked      bool `json:"is_liked"`
	IsBookmarked bool `json:"is_bookmarked"`
}

// StoryPerspective represents a creator reaction attached beneath an active News story.
type StoryPerspective struct {
	ID                 uuid.UUID `json:"id"`
	Platform           string    `json:"platform"`
	CreatorHandle      string    `json:"creator_handle,omitempty"`
	CreatorDisplayName string    `json:"creator_display_name,omitempty"`
	StanceSummary      string    `json:"stance_summary"`
	SharedAudioID      string    `json:"shared_audio_id,omitempty"`
	OriginalURL        string    `json:"original_url,omitempty"`
	PublishedAt        time.Time `json:"published_at"`
}

// StoryFeatured is the featured story of a slide: its summary plus its members.
type StoryFeatured struct {
	StorySummary
	Members      []StoryMember      `json:"members"`
	Perspectives []StoryPerspective `json:"perspectives,omitempty"`
}

// StorySlide = 1 featured story + up to 3 related stories.
type StorySlide struct {
	SlideID  uuid.UUID      `json:"slide_id"`
	Featured StoryFeatured  `json:"featured"`
	Related  []StorySummary `json:"related"`
}

// StoryNewsResponse is the Phase-13 News feed response (story-slides).
type StoryNewsResponse struct {
	Cursor *string               `json:"cursor"`
	Slides []StorySlide          `json:"slides"`
	Meta   *feedAvailabilityMeta `json:"meta,omitempty"`
}

func derefStr(s *string) string {
	if s == nil {
		return ""
	}
	return *s
}

func itemTime(it models.ContentItem) time.Time {
	if it.PublishedAt != nil {
		return *it.PublishedAt
	}
	return it.CreatedAt
}

// engagementScore is a weighted sum used to pick a story's "top" member (the
// one that supplies the slide headline + image).
func engagementScore(it models.ContentItem) int {
	return it.LikeCount*3 + it.ShareCount*5 + it.CommentCount*2 + it.ViewCount/100
}

// storyAgg accumulates a story's scored members during assembly.
type storyAgg struct {
	storyID           uuid.UUID
	score             float64
	newest            time.Time
	newestID          uuid.UUID // id of the newest member — what the client reports as "seen"
	lifecycle         string
	carryover         bool
	reason            string
	members           []models.ContentItem
	preferenceBoosted bool
}

// assembleStoryNewsFeed builds the News feed as story-slides. Self-contained in
// CMS: stories + centroids live in the topics table, so no Enrichment round-trip
// is needed (the reranker re-orders related stories only in on_demand mode —
// wired in Slice 5). seenIDs (optional) drops slides the session already viewed;
// the client tracks views against the slide's lead member id.
func assembleStoryNewsFeed(
	db *gorm.DB,
	tenantID string,
	config models.RankingConfig,
	circ circulationContext,
	lastTimestamp time.Time,
	lastID uuid.UUID,
	slideLimit int,
	seenIDs []uuid.UUID,
	userIDStr string,
	recordTelemetry bool,
) ([]StorySlide, *string, error) {
	config = applyLatestPlusPolicy(config, circ.Policy)
	now := circ.Window.Now
	// 1. Pull a recent pool of classified NEWS members and score them with the
	//    existing ranking engine (freshness/engagement/velocity/trending).

	windowStart := circ.Window.QueryStart
	var members []models.ContentItem
	membersQuery := db.Model(&models.ContentItem{}).Select(storyScoreColumns).
		Where("tenant_id = ? AND type = ? AND status = ? AND story_id IS NOT NULL",
			tenantID, models.ContentTypeNews, models.ContentStatusReady).
		Where("COALESCE(feed_visibility, 'visible') = 'visible'").
		Where(newsRetentionFeedPredicate).
		Where("COALESCE(published_at, created_at) > ?", windowStart).
		Order("COALESCE(published_at, created_at) DESC").
		Limit(storyMemberPoolLimit)
	membersQuery = applyActiveGenerationMembership(db, membersQuery, tenantID, "news", "story", "content_items.story_id")
	membersQuery = applyActiveGenerationMembership(db, membersQuery, tenantID, "news", "news_item", "content_items.public_id")
	if err := membersQuery.Find(&members).Error; err != nil {
		return nil, nil, err
	}

	if len(members) == 0 {
		return []StorySlide{}, nil, nil
	}
	// Only the scored stories need metadata. Loading the whole corpus forces
	// PostgreSQL to hydrate thousands of unrelated projections on every read.
	storyIDs := make([]uuid.UUID, 0, len(members))
	for _, member := range members {
		if member.StoryID != nil {
			storyIDs = append(storyIDs, *member.StoryID)
		}
	}
	activeStories := feedstate.ActiveNewsStoryQuery(db, tenantID)
	topicByID := make(map[uuid.UUID]models.Story)
	var topics []models.Story
	var topicErr error
	var flagMap map[uuid.UUID]models.ContentFlag
	var velocityData VelocityData
	contentIDs := extractPublicIDs(members)
	var scoringReads sync.WaitGroup
	scoringReads.Add(3)
	go func() {
		defer scoringReads.Done()
		topicErr = activeStories.Session(&gorm.Session{}).Select(topicMetaColumns).Where("public_id IN ?", storyIDs).Find(&topics).Error
	}()
	go func() { defer scoringReads.Done(); flagMap = LoadContentFlags(db, tenantID, contentIDs) }()
	go func() {
		defer scoringReads.Done()
		velocityData = LoadVelocityData(db, contentIDs, config.VelocityWindowHours, now)
	}()
	scoringReads.Wait()
	if topicErr != nil {
		return nil, nil, topicErr
	}
	for _, topic := range topics {
		topicByID[topic.PublicID] = topic
	}
	scored := ScoreItems(members, config, flagMap, velocityData, now)

	// 2. Aggregate scored members into stories. Story momentum = max member
	//    score; we also track the newest-member time for the cursor.
	aggByStory := make(map[uuid.UUID]*storyAgg)
	order := make([]*storyAgg, 0)
	for _, s := range scored {
		if s.Item.StoryID == nil {
			continue
		}
		sid := *s.Item.StoryID
		a := aggByStory[sid]
		if a == nil {
			a = &storyAgg{storyID: sid}
			aggByStory[sid] = a
			order = append(order, a)
		}
		a.members = append(a.members, s.Item)
		if s.FinalScore > a.score {
			a.score = s.FinalScore
		}
		if t := itemTime(s.Item); t.After(a.newest) {
			a.newest = t
			a.newestID = s.Item.PublicID
		}
	}
	for _, a := range order {
		topic, ok := topicByID[a.storyID]
		if !ok || topic.NewsRetentionState == "full" {
			continue
		}
		if topic.LastMemberAt != nil {
			a.newest = *topic.LastMemberAt
		}
		for _, member := range a.members {
			if derefStr(member.NewsFeedRole) == "lead" {
				a.newestID = member.PublicID
				break
			}
		}
	}

	perspectivesPolicy := loadStoryPerspectivesPolicy(db, tenantID)
	if !perspectivesPolicy.AllowStandaloneStory {
		nonOrphan := make([]*storyAgg, 0, len(order))
		for _, a := range order {
			if hasNonReactionMember(a.members) {
				nonOrphan = append(nonOrphan, a)
			}
		}
		order = nonOrphan
	}

	// 3. Rank stories by COVERAGE-AWARE momentum. Aggregation is the product:
	//    a story many posts are covering IS the bigger story, so the per-item
	//    momentum (freshness/engagement/velocity) is lifted by ln(1 + recent
	//    members). At the 0.30 default a 24-post story gets ~2× over a
	//    singleton — the story of the day outranks fresher one-off posts
	//    without freezing out breaking singletons.
	coverageW := config.StoryCoverageWeight
	if coverageW < 0 {
		coverageW = 0
	}
	if coverageW > 0 {
		for _, a := range order {
			a.score *= 1 + coverageW*math.Log1p(float64(len(a.members)))
		}
	}

	storyIDsForOverrides := make([]uuid.UUID, 0, len(order))
	for _, a := range order {
		storyIDsForOverrides = append(storyIDsForOverrides, a.storyID)
	}
	order, preferenceEligible := applyNewsPreferenceBoost(db, tenantID, userIDStr, order, storyIDsForOverrides)
	overrides := activeStoryOverrides(db, tenantID, storyIDsForOverrides, now)
	filteredByOverride := order[:0]
	for _, a := range order {
		if ov, ok := overrides[a.storyID]; ok {
			if ov.ExcludeFromFeed {
				continue
			}
			if ov.PinToTop {
				a.score = math.MaxFloat64
				a.reason = "Editor priority"
			} else {
				if ov.ImportanceBoost > 0 && ov.ImportanceBoost != 1 {
					a.score *= ov.ImportanceBoost
					if ov.ImportanceBoost > 1 {
						a.reason = "Editor priority"
					}
				}
				if ov.Suppress {
					a.score *= 0.1
					if a.reason == "" {
						a.reason = "Suppressed"
					}
				}
			}
		}
		filteredByOverride = append(filteredByOverride, a)
	}
	order = filteredByOverride

	sort.SliceStable(order, func(i, j int) bool {
		if order[i].score != order[j].score {
			return order[i].score > order[j].score
		}
		return order[i].newest.After(order[j].newest)
	})

	if circ.Window.Name == models.NewsWindowToday {
		primary := make([]*storyAgg, 0, len(order))
		carryovers := make([]*storyAgg, 0)
		for _, a := range order {
			if !a.newest.Before(circ.Window.PrimaryStart) {
				if a.reason == "" {
					a.reason = "Updated today"
				}
				primary = append(primary, a)
				continue
			}
			if a.score >= circ.Policy.CarryoverMinScore {
				a.carryover = true
				if a.reason == "" {
					a.reason = "Carryover fill"
				}
				carryovers = append(carryovers, a)
			}
		}
		order = primary
		if len(order) < circ.Policy.MinTodayStories {
			need := circ.Policy.MinTodayStories - len(order)
			if need > len(carryovers) {
				need = len(carryovers)
			}
			order = append(order, carryovers[:need]...)
		}
	} else {
		filtered := order[:0]
		for _, a := range order {
			if !a.newest.Before(circ.Window.PrimaryStart) {
				if a.reason == "" {
					a.reason = "Inside selected window"
				}
				filtered = append(filtered, a)
			}
		}
		order = filtered
	}

	for _, a := range order {
		a.lifecycle = storyLifecycle(circ.Policy, circ.Window, a.newest, len(a.members), a.carryover)
	}

	// 3b. Drop already-seen slides (the client reports views against the slide's
	//     rendered lead member id). News is a bounded editorial
	//     window, not the infinite organic Pods stream: after the viewer exhausts
	//     the window, recycle it instead of turning valid inventory into an empty
	//     state. The deprecated organic-feed recycle flag intentionally does not
	//     control News.
	if len(seenIDs) > 0 {
		seenSet := make(map[uuid.UUID]bool, len(seenIDs))
		for _, id := range seenIDs {
			seenSet[id] = true
		}
		filtered := make([]*storyAgg, 0, len(order))
		for _, a := range order {
			if !seenSet[storyAggLeadID(topicByID[a.storyID], a)] {
				filtered = append(filtered, a)
			}
		}
		if len(filtered) > 0 {
			order = filtered
		}
	}

	// 3c. Inter-slide diversity: prefer both a different lead source and a
	//     non-sibling story from the previous slide. This operates after the
	//     final story-score sort; item-level diversity cannot protect the slide
	//     order because aggregation sorts stories again. It falls back through
	//     each constraint without hiding inventory when only one source/topic
	//     remains.
	order = diversifyStoryOrder(order, topicByID)

	// 4. Cursor pagination over the ranked story list.
	startIdx := 0
	if !lastTimestamp.IsZero() && lastID != uuid.Nil {
		found := false
		for i, a := range order {
			if a.storyID == lastID {
				startIdx = i + 1
				found = true
				break
			}
		}
		if !found {
			// The cursor story dropped out (re-scored, reclassified, or expired
			// between pages). Resume by the cursor timestamp instead of silently
			// restarting at page 1 and re-serving the same slides.
			for i, a := range order {
				if !a.newest.After(lastTimestamp) {
					startIdx = i
					break
				}
			}
		}
	}
	endIdx := startIdx + slideLimit
	if endIdx > len(order) {
		endIdx = len(order)
	}
	if startIdx >= len(order) {
		return []StorySlide{}, nil, nil
	}
	page := order[startIdx:endIdx]

	// 6. Build each slide in parallel (per-slide related-story hydration is a
	//    handful of indexed queries; gorm.DB is goroutine-safe and topicByID is
	//    read-only here). Reranking does NOT happen here — related-story order
	//    is computed at WRITE time (refreshStoryRelated) and stored on the
	//    topic row, so the read path stays pure-Postgres and real-time.
	// A related card must never duplicate a featured slide on the same page.
	pageIDs := make(map[uuid.UUID]bool, len(page))
	pageStoryIDs := make([]uuid.UUID, 0, len(page))
	for _, a := range page {
		pageIDs[a.storyID] = true
		pageStoryIDs = append(pageStoryIDs, a.storyID)
	}

	// Hydrate display fields (title/body/excerpt/author) for the PAGE's
	// members only — the 1000-row scoring pool is deliberately text-free, and
	// a page renders at most ~storyMaxMembers per slide.
	maxHydrate := len(page) * storyMaxMembers * 3
	if maxHydrate > 500 {
		maxHydrate = 500
	}
	var pageMembers []models.ContentItem
	pageMemberQuery := applyActiveGenerationMembership(db, db.Model(&models.ContentItem{}).Where("tenant_id = ? AND type = ? AND status = ? AND story_id IN ?", tenantID, models.ContentTypeNews, models.ContentStatusReady, pageStoryIDs).Where("COALESCE(feed_visibility, 'visible') = 'visible'").Where(newsRetentionFeedPredicate).Where("COALESCE(published_at, created_at) > ?", windowStart), tenantID, "news", "story", "content_items.story_id")
	pageMemberQuery = applyActiveGenerationMembership(db, pageMemberQuery, tenantID, "news", "news_item", "content_items.public_id")
	if err := pageMemberQuery.Select(storyFeedColumns).Order("COALESCE(published_at, created_at) DESC").Limit(maxHydrate).Find(&pageMembers).Error; err != nil {
		return nil, nil, err
	}
	membersByStory := make(map[uuid.UUID][]models.ContentItem, len(page))
	for _, m := range pageMembers {
		if m.StoryID != nil {
			membersByStory[*m.StoryID] = append(membersByStory[*m.StoryID], m)
		}
	}
	sourceImageByFeedURL := loadSourceImagesByFeedURL(db, tenantID, pageMembers)

	// Resolve related IDs and hydrate every related lead in one batch. A cache
	// rebuild can contain 60 slides; per-slide hydration multiplied WAN trips.
	relatedIDs, err := relatedCandidatesForPage(db, activeStories, pageStoryIDs, topicByID)
	if err != nil {
		return nil, nil, err
	}
	allRelated := make([]uuid.UUID, 0)
	relatedSet := make(map[uuid.UUID]bool)
	for _, ids := range relatedIDs {
		for _, id := range ids {
			if !pageIDs[id] && !relatedSet[id] {
				allRelated = append(allRelated, id)
				relatedSet[id] = true
			}
		}
	}
	if len(allRelated) > 0 {
		var relatedTopics []models.Story
		if err := activeStories.Session(&gorm.Session{}).Select(topicMetaColumns).Where("public_id IN ?", allRelated).Find(&relatedTopics).Error; err != nil {
			return nil, nil, err
		}
		for _, topic := range relatedTopics {
			topicByID[topic.PublicID] = topic
		}
	}
	leads := leadSummariesByStory(db, tenantID, allRelated, topicByID, circ)
	slides := make([]StorySlide, len(page))
	relCandidates := make([][]StorySummary, len(page))
	for i, ag := range page {
		topic := topicByID[ag.storyID]
		storyMembers := membersByStory[ag.storyID]
		if len(storyMembers) == 0 {
			storyMembers = ag.members
		}
		slides[i] = StorySlide{SlideID: uuid.New(), Featured: buildStoryFeatured(topic, ag, storyMembers, sourceImageByFeedURL, perspectivesPolicy)}
		for _, id := range relatedIDs[ag.storyID] {
			if pageIDs[id] {
				continue
			}
			if _, active := topicByID[id]; !active {
				continue
			}
			if summary, ok := leads[id]; ok && summary.LeadID != uuid.Nil {
				relCandidates[i] = append(relCandidates[i], summary)
			}
		}
	}

	// Cross-slide dedup: a related story appears on at most one slide. Walk
	// slides in page order, picking each slide's first still-unused candidates
	// (the candidate lists are over-fetched, so this backfills rather than
	// just dropping).
	usedRelated := make(map[uuid.UUID]bool)
	for i := range slides {
		picked := make([]StorySummary, 0, storyRelatedLimit)
		for _, s := range relCandidates[i] {
			if usedRelated[s.StoryID] {
				continue
			}
			picked = append(picked, s)
			usedRelated[s.StoryID] = true
			if len(picked) == storyRelatedLimit {
				break
			}
		}
		picked = reorderRelatedByPreference(db, tenantID, userIDStr, picked)
		slides[i].Related = picked
	}

	// 7. Next cursor — the last story on the page, when a full page was served.
	var nextCursor *string
	if len(page) == slideLimit && endIdx < len(order) {
		last := page[len(page)-1]
		cursor := utils.EncodeCursor(last.newest, last.storyID)
		nextCursor = &cursor
	}
	boosted := int64(0)
	for _, a := range page {
		if a.preferenceBoosted {
			boosted++
		}
	}
	if recordTelemetry {
		recordPreferenceServes(db, tenantID, preferenceEligible, boosted, int64(len(page)))
	}

	return slides, nextCursor, nil
}

// editorialLeadPriority protects News hero headlines/images: verified
// journalistic ARTICLE members (and DISPATCH items from verified official
// accounts) outrank regular DISPATCH/CAROUSEL/TWEET items, which in turn
// outrank REACTION/COMMENT items.
func editorialLeadPriority(item models.ContentItem) int {
	format := strings.ToUpper(strings.TrimSpace(derefStr(item.Format)))
	switch format {
	case "", string(models.ContentFormatArticle):
		return 0
	case string(models.ContentFormatDispatch):
		if item.IsVerifiedOfficialSource {
			return 0
		}
		return 1
	case string(models.ContentFormatCarousel):
		return 1
	case string(models.ContentFormatReaction), string(models.ContentFormatComment):
		return 2
	default:
		return 1
	}
}

// topMember returns the highest-priority editorial member from a story's
// members, breaking ties by engagement score.
func topMember(members []models.ContentItem) models.ContentItem {
	best := members[0]
	bestPriority := editorialLeadPriority(best)
	bestScore := engagementScore(best)
	for _, m := range members[1:] {
		p := editorialLeadPriority(m)
		s := engagementScore(m)
		if p < bestPriority || (p == bestPriority && s > bestScore) {
			best, bestPriority, bestScore = m, p, s
		}
	}
	return best
}

func storyAggLeadID(topic models.Story, ag *storyAgg) uuid.UUID {
	member, ok := storyAggLeadMember(topic, ag)
	if !ok {
		return uuid.Nil
	}
	return member.PublicID
}

func storyAggLeadMember(topic models.Story, ag *storyAgg) (models.ContentItem, bool) {
	if ag == nil || len(ag.members) == 0 {
		return models.ContentItem{}, false
	}
	top := topMember(ag.members)
	if topic.NewsRetentionState != "full" {
		for _, member := range ag.members {
			if derefStr(member.NewsFeedRole) == "lead" {
				return member, true
			}
		}
	}
	return top, true
}

func storyAggSourceKey(topic models.Story, ag *storyAgg) string {
	member, ok := storyAggLeadMember(topic, ag)
	if !ok {
		return ""
	}
	for _, raw := range []string{derefStr(member.SourceName), derefStr(member.SourceFeedURL), string(member.Source)} {
		if key := strings.ToLower(strings.TrimSpace(raw)); key != "" {
			return key
		}
	}
	return ""
}

func diversifyStoryOrder(order []*storyAgg, topicByID map[uuid.UUID]models.Story) []*storyAgg {
	if len(order) <= 2 {
		return order
	}
	siblingSets := make(map[uuid.UUID]map[uuid.UUID]bool, len(order))
	siblings := func(id uuid.UUID) map[uuid.UUID]bool {
		if set, ok := siblingSets[id]; ok {
			return set
		}
		set := make(map[uuid.UUID]bool)
		if topic, ok := topicByID[id]; ok {
			if ids, computed := storedRelatedIDs(topic); computed {
				for _, relatedID := range ids {
					set[relatedID] = true
				}
			}
		}
		siblingSets[id] = set
		return set
	}

	reordered := make([]*storyAgg, 0, len(order))
	pool := append([]*storyAgg(nil), order...)
	var previous *storyAgg
	for len(pool) > 0 {
		pick := 0
		if previous != nil {
			previousSource := storyAggSourceKey(topicByID[previous.storyID], previous)
			previousSiblings := siblings(previous.storyID)
			pick = -1
			// Preserve ranking as much as possible while satisfying both guards.
			for i, candidate := range pool {
				candidateSource := storyAggSourceKey(topicByID[candidate.storyID], candidate)
				sameSource := previousSource != "" && candidateSource == previousSource
				sibling := previousSiblings[candidate.storyID] || siblings(candidate.storyID)[previous.storyID]
				if !sameSource && !sibling {
					pick = i
					break
				}
			}
			// If topic diversity is impossible, still break a source monopoly.
			if pick < 0 && previousSource != "" {
				for i, candidate := range pool {
					if storyAggSourceKey(topicByID[candidate.storyID], candidate) != previousSource {
						pick = i
						break
					}
				}
			}
			// If source diversity is impossible, preserve topic diversity.
			if pick < 0 {
				for i, candidate := range pool {
					if !previousSiblings[candidate.storyID] && !siblings(candidate.storyID)[previous.storyID] {
						pick = i
						break
					}
				}
			}
			if pick < 0 {
				pick = 0
			}
		}
		previous = pool[pick]
		reordered = append(reordered, previous)
		pool = append(pool[:pick], pool[pick+1:]...)
	}
	return reordered
}

func isReactionItem(m models.ContentItem) bool {
	return strings.EqualFold(strings.TrimSpace(derefStr(m.Format)), string(models.ContentFormatReaction))
}

func hasNonReactionMember(members []models.ContentItem) bool {
	for _, m := range members {
		if !isReactionItem(m) {
			return true
		}
	}
	return false
}

func extractProvenanceField(raw datatypes.JSON, key string) string {
	if len(raw) == 0 {
		return ""
	}
	var obj map[string]interface{}
	if err := json.Unmarshal(raw, &obj); err != nil || obj == nil {
		return ""
	}
	if v, ok := obj[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func normalizedCreatorHandle(m models.ContentItem) string {
	for _, raw := range []string{
		extractProvenanceField(m.SourceProvenance, "creator_handle"),
		derefStr(m.Author),
		derefStr(m.SourceName),
	} {
		clean := strings.ToLower(strings.TrimPrefix(strings.TrimSpace(raw), "@"))
		if clean != "" {
			return clean
		}
	}
	return ""
}

func extractCreatorDisplayName(m models.ContentItem) string {
	for _, raw := range []string{
		extractProvenanceField(m.SourceProvenance, "creator_display_name"),
		derefStr(m.Author),
		derefStr(m.SourceName),
	} {
		if s := strings.TrimSpace(raw); s != "" {
			return s
		}
	}
	return ""
}

func perspectiveStanceSummary(m models.ContentItem) string {
	for _, raw := range []string{derefStr(m.Excerpt), derefStr(m.Title), derefStr(m.BodyText)} {
		s := strings.TrimSpace(raw)
		if s != "" {
			runes := []rune(s)
			if len(runes) > 280 {
				return strings.TrimSpace(string(runes[:280])) + "…"
			}
			return s
		}
	}
	return ""
}

// selectStoryPerspectives filters REACTION members, ranks by engagement, enforces
// the anti-astroturf per-creator cap, and bounds the total perspectives per story.
func selectStoryPerspectives(members []models.ContentItem, policy models.StoryPerspectivesPolicy) []StoryPerspective {
	maxTotal := policy.MaxReactionsPerStory
	if maxTotal <= 0 {
		maxTotal = 5
	}
	maxPerCreator := policy.MaxPerCreatorPerStory
	if maxPerCreator <= 0 {
		maxPerCreator = 1
	}
	reactions := make([]models.ContentItem, 0)
	for _, m := range members {
		if isReactionItem(m) {
			reactions = append(reactions, m)
		}
	}
	if len(reactions) == 0 {
		return nil
	}
	sort.SliceStable(reactions, func(i, j int) bool {
		si, sj := engagementScore(reactions[i]), engagementScore(reactions[j])
		if si != sj {
			return si > sj
		}
		return itemTime(reactions[i]).After(itemTime(reactions[j]))
	})
	perCreator := make(map[string]int, len(reactions))
	out := make([]StoryPerspective, 0, min(len(reactions), maxTotal))
	for _, r := range reactions {
		if len(out) >= maxTotal {
			break
		}
		handle := normalizedCreatorHandle(r)
		creatorKey := handle
		if creatorKey == "" {
			creatorKey = r.PublicID.String()
		}
		if perCreator[creatorKey] >= maxPerCreator {
			continue
		}
		perCreator[creatorKey]++
		platform := extractProvenanceField(r.SourceProvenance, "platform")
		if platform == "" {
			platform = strings.ToLower(string(r.Source))
		}
		out = append(out, StoryPerspective{
			ID:                 r.PublicID,
			Platform:           platform,
			CreatorHandle:      handle,
			CreatorDisplayName: extractCreatorDisplayName(r),
			StanceSummary:      perspectiveStanceSummary(r),
			SharedAudioID:      derefStr(r.SharedAudioID),
			OriginalURL:        derefStr(r.OriginalURL),
			PublishedAt:        itemTime(r),
		})
	}
	return out
}

func buildStoryFeatured(topic models.Story, ag *storyAgg, members []models.ContentItem, sourceImageByFeedURL map[string]string, perspectivesPolicy models.StoryPerspectivesPolicy) StoryFeatured {
	// Newest-first members for display.
	sort.SliceStable(members, func(i, j int) bool {
		return itemTime(members[i]).After(itemTime(members[j]))
	})

	primaryMembers := make([]models.ContentItem, 0, len(members))
	for _, m := range members {
		if !isReactionItem(m) {
			primaryMembers = append(primaryMembers, m)
		}
	}
	if len(primaryMembers) == 0 {
		primaryMembers = members
	}

	top := topMember(primaryMembers)
	if topic.NewsRetentionState != "full" {
		for _, member := range primaryMembers {
			if derefStr(member.NewsFeedRole) == "lead" {
				top = member
				break
			}
		}
	}
	// Story size = the topic's all-time member count (matches the related-story
	// cards); fall back to the recent members on hand when the centroid count
	// lags a fresh burst.
	memberCount := topic.ArticleCount
	if topic.NewsRetentionState != "full" && topic.RetainedMemberCount > 0 {
		memberCount = topic.RetainedMemberCount
	}
	if memberCount < len(primaryMembers) {
		memberCount = len(primaryMembers)
	}
	// Distinct sources among the visible editorial members — the "covered by N sources"
	// aggregation signal. Free: members are already in hand.
	distinctSources := make(map[string]bool, len(primaryMembers))
	for _, m := range primaryMembers {
		if s := derefStr(m.SourceName); s != "" {
			distinctSources[s] = true
		}
	}
	// Story image: prefer the lead member's own post image; if the lead has none,
	// borrow a real image from ANY editorial member that carries one.
	storyImage := derefStr(top.ThumbnailURL)
	if storyImage == "" {
		for _, m := range primaryMembers {
			if mt := derefStr(m.ThumbnailURL); mt != "" {
				storyImage = mt
				break
			}
		}
	}
	var perspectives []StoryPerspective
	if perspectivesPolicy.Enabled {
		perspectives = selectStoryPerspectives(members, perspectivesPolicy)
	}
	summary := StorySummary{
		StoryID:                   ag.storyID,
		LeadID:                    top.PublicID,
		Label:                     topic.Label,
		LastMemberAt:              ag.newest,
		Lifecycle:                 ag.lifecycle,
		IsCarryover:               ag.carryover,
		Reason:                    ag.reason,
		Summary:                   derefStr(topic.Summary),
		Bullets:                   parseStoryBullets(topic.Bullets),
		Category:                  derefStr(topic.Category),
		TopicTags:                 []string(top.TopicTags),
		Title:                     derefStr(top.Title),
		Excerpt:                   derefStr(top.Excerpt),
		ThumbnailURL:              storyImage,
		SourceName:                derefStr(top.SourceName),
		SourceImageURL:            sourceImageForItem(top, sourceImageByFeedURL),
		Format:                    derefStr(top.Format),
		Source:                    string(top.Source),
		SourceProvenance:          top.SourceProvenance,
		SlideGallery:              top.SlideGallery,
		CompanionAudioURL:         derefStr(top.CompanionAudioURL),
		CompanionAudioDurationSec: top.CompanionAudioDurationSec,
		IsVerifiedOfficialSource:  top.IsVerifiedOfficialSource,
		PublishedAt:               itemTime(top),
		MemberCount:               memberCount,
		SourceCount:               len(distinctSources),
		PerspectivesCount:         len(perspectives),
		LikeCount:                 top.LikeCount,
		CommentCount:              top.CommentCount,
		ShareCount:                top.ShareCount,
		ViewCount:                 top.ViewCount,
	}

	limit := len(primaryMembers)
	if limit > storyMaxMembers {
		limit = storyMaxMembers
	}
	out := make([]StoryMember, 0, limit)
	for _, m := range primaryMembers[:limit] {
		out = append(out, mapStoryMember(m, sourceImageByFeedURL))
	}
	return StoryFeatured{StorySummary: summary, Members: out, Perspectives: perspectives}
}

func mapStoryMember(m models.ContentItem, sourceImageByFeedURL map[string]string) StoryMember {
	return StoryMember{
		ID:                        m.PublicID,
		Type:                      string(m.Type),
		Format:                    derefStr(m.Format),
		Source:                    string(m.Source),
		Title:                     derefStr(m.Title),
		Excerpt:                   derefStr(m.Excerpt),
		BodyText:                  derefStr(m.BodyText),
		Author:                    derefStr(m.Author),
		SourceName:                derefStr(m.SourceName),
		ThumbnailURL:              derefStr(m.ThumbnailURL),
		SourceImageURL:            sourceImageForItem(m, sourceImageByFeedURL),
		SourceProvenance:          m.SourceProvenance,
		SlideGallery:              m.SlideGallery,
		CompanionAudioURL:         derefStr(m.CompanionAudioURL),
		CompanionAudioDurationSec: m.CompanionAudioDurationSec,
		IsVerifiedOfficialSource:  m.IsVerifiedOfficialSource,
		PublishedAt:               itemTime(m),
		LikeCount:                 m.LikeCount,
		CommentCount:              m.CommentCount,
		ShareCount:                m.ShareCount,
		ViewCount:                 m.ViewCount,
	}
}

func loadSourceImagesByFeedURL(db *gorm.DB, tenantID string, items []models.ContentItem) map[string]string {
	lookupKeys := make([]string, 0)
	seen := make(map[string]bool)
	for _, it := range items {
		for _, key := range sourceLookupKeys(derefStr(it.SourceFeedURL), derefStr(it.SourceName)) {
			if key == "" || seen[key] {
				continue
			}
			seen[key] = true
			lookupKeys = append(lookupKeys, key)
		}
	}
	if len(lookupKeys) == 0 {
		return nil
	}

	var sources []models.ContentSource
	db.Select("public_id, name, feed_url, image_url").
		Where("tenant_id = ? AND image_url IS NOT NULL AND image_url != ''", tenantID).
		Find(&sources)

	out := make(map[string]string, len(sources)*2)
	for _, source := range sources {
		value := strings.TrimSpace(derefStr(source.ImageURL))
		if value == "" {
			continue
		}
		if source.PublicID != uuid.Nil {
			out["id:"+strings.ToLower(source.PublicID.String())] = value
		}
		for _, key := range sourceLookupKeys(derefStr(source.FeedURL), source.Name) {
			if key != "" {
				out[key] = value
			}
		}
	}
	return out
}

func sourceLookupKeys(rawURL string, sourceName string) []string {
	keys := make([]string, 0, 6)
	add := func(value string) {
		value = strings.ToLower(strings.TrimSpace(value))
		if value == "" {
			return
		}
		for _, existing := range keys {
			if existing == value {
				return
			}
		}
		keys = append(keys, value)
	}

	add(rawURL)
	add(sourceName)
	if sub := extractRedditSubredditKey(rawURL); sub != "" {
		add(sub)
	}
	if sub := extractRedditSubredditKey(sourceName); sub != "" {
		add(sub)
	}
	if host := hostKey(rawURL); host != "" {
		add(host)
	}
	if host := hostKey(sourceName); host != "" {
		add(host)
	}
	return keys
}

func extractRedditSubredditKey(value string) string {
	v := strings.TrimSpace(value)
	if v == "" {
		return ""
	}
	lower := strings.ToLower(v)
	if idx := strings.Index(lower, "/r/"); idx >= 0 {
		rest := lower[idx+3:]
		if end := strings.IndexAny(rest, "/?# \t("); end >= 0 {
			rest = rest[:end]
		}
		if rest != "" {
			return "r/" + rest
		}
	}
	if strings.HasPrefix(lower, "r/") {
		rest := lower[2:]
		if end := strings.IndexAny(rest, "/?# \t("); end >= 0 {
			rest = rest[:end]
		}
		if rest != "" {
			return "r/" + rest
		}
	}
	return ""
}

func hostKey(value string) string {
	value = strings.TrimSpace(value)
	if value == "" {
		return ""
	}
	if !strings.Contains(value, "://") {
		value = "https://" + value
	}
	parsed, err := url.Parse(value)
	if err != nil || parsed.Host == "" {
		return ""
	}
	return strings.TrimPrefix(strings.ToLower(parsed.Hostname()), "www.")
}

func sourceImageForItem(it models.ContentItem, sourceImageByFeedURL map[string]string) string {
	if it.ContentSourceID != nil && *it.ContentSourceID != uuid.Nil {
		if value := sourceImageByFeedURL["id:"+strings.ToLower(it.ContentSourceID.String())]; value != "" {
			return value
		}
	}
	for _, key := range sourceLookupKeys(derefStr(it.SourceFeedURL), derefStr(it.SourceName)) {
		if value := sourceImageByFeedURL[key]; value != "" {
			return value
		}
	}
	// Telegram channels carry no stored image_url, but their public avatar is
	// derivable from the t.me handle — give them a source image like RSS sources.
	if it.Source == models.SourceTypeTelegram {
		if avatar := telegramAvatarURL(derefStr(it.SourceFeedURL)); avatar != "" {
			return avatar
		}
	}
	return ""
}

// telegramAvatarURL turns a Telegram channel's t.me handle (t.me/<user> or
// t.me/s/<user>, with or without scheme) into its public avatar URL. Telegram's
// userpic endpoint 302-redirects to the channel photo on its CDN, so browsers
// load it directly. Empty when no username can be parsed.
func telegramAvatarURL(feedURL string) string {
	u := strings.TrimSpace(feedURL)
	if u == "" {
		return ""
	}
	u = strings.TrimPrefix(u, "https://")
	u = strings.TrimPrefix(u, "http://")
	u = strings.TrimPrefix(u, "www.")
	u = strings.TrimPrefix(u, "t.me/")
	u = strings.TrimPrefix(u, "telegram.me/")
	u = strings.TrimPrefix(u, "s/") // t.me/s/<user>
	u = strings.TrimPrefix(u, "@")
	// Keep only the first path segment (channel username), drop message ids etc.
	if i := strings.IndexAny(u, "/?#"); i >= 0 {
		u = u[:i]
	}
	u = strings.TrimSpace(u)
	if u == "" {
		return ""
	}
	return "https://t.me/i/userpic/320/" + u + ".jpg"
}

// parseStoryBullets decodes the topic's jsonb bullets array (Slice 8). Returns
// nil for a null/invalid column so the slide cleanly falls back to the excerpt.
func parseStoryBullets(raw datatypes.JSON) []string {
	if len(raw) == 0 {
		return nil
	}
	var bullets []string
	if json.Unmarshal(raw, &bullets) != nil {
		return nil
	}
	return bullets
}

// storedRelatedIDs parses the write-time-computed related list. The second
// return distinguishes "computed" from "never computed": an EMPTY stored array
// is a real answer ("nothing genuinely related") and must NOT trigger a live
// kNN fallback on every read.
func storedRelatedIDs(topic models.Story) ([]uuid.UUID, bool) {
	if len(topic.RelatedIDs) == 0 {
		return nil, false // NULL — never computed
	}
	var raw []string
	if json.Unmarshal(topic.RelatedIDs, &raw) != nil {
		return nil, false
	}
	ids := make([]uuid.UUID, 0, len(raw))
	for _, s := range raw {
		if u, err := uuid.Parse(s); err == nil {
			ids = append(ids, u)
		}
	}
	return ids, true
}

// relatedCandidateIDs returns the ordered related-story id candidates for a
// story. Prefers the WRITE-TIME-computed order stored on the topic row
// (refreshStoryRelated: floored centroid kNN + optional cross-encoder rerank);
// falls back to a live centroid kNN only when the stored list was never
// computed (story predates the feature or its refresh hasn't landed yet).
func relatedCandidateIDs(db *gorm.DB, tenantID string, topic models.Story, storyID uuid.UUID) []uuid.UUID {
	if ids, computed := storedRelatedIDs(topic); computed {
		return ids // may be empty — an honest "no related stories"
	}
	return relatedKNNIDs(db, tenantID, storyID, storyRelatedPoolLimit)
}

// relatedCandidatesForPage keeps stored write-time ordering, including an
// explicit empty list. Only missing plans use the existing cosine fallback.
func relatedCandidatesForPage(db, activeStories *gorm.DB, storyIDs []uuid.UUID, topics map[uuid.UUID]models.Story) (map[uuid.UUID][]uuid.UUID, error) {
	out := make(map[uuid.UUID][]uuid.UUID, len(storyIDs))
	var missing []uuid.UUID
	for _, id := range storyIDs {
		if ids, computed := storedRelatedIDs(topics[id]); computed {
			out[id] = ids
		} else {
			missing = append(missing, id)
		}
	}
	if len(missing) == 0 {
		return out, nil
	}
	anchors := activeStories.Session(&gorm.Session{}).Select("public_id, embedding, embedding_space_id").Where("public_id IN ? AND embedding IS NOT NULL AND embedding_space_id IS NOT NULL", missing)
	neighbors := activeStories.Session(&gorm.Session{}).Select("public_id, embedding, embedding_space_id, article_count, last_member_at")
	var pairs []struct{ AnchorID, RelatedID uuid.UUID }
	err := db.Raw(`SELECT anchor.public_id AS anchor_id, neighbor.public_id AS related_id
	 FROM (?) anchor JOIN LATERAL (
	  SELECT candidate.public_id FROM (?) candidate
	  WHERE candidate.public_id<>anchor.public_id AND candidate.embedding IS NOT NULL
	    AND candidate.embedding_space_id=anchor.embedding_space_id AND candidate.article_count>0
	    AND (candidate.last_member_at IS NULL OR candidate.last_member_at>?)
	    AND candidate.embedding <=> anchor.embedding <= ?
	  ORDER BY candidate.embedding <=> anchor.embedding, candidate.public_id LIMIT ?
	 ) neighbor ON TRUE`, anchors, neighbors, time.Now().AddDate(0, 0, -storyRelatedWindowDays), 1-storyRelatedMinSimilarity, storyRelatedPoolLimit).Scan(&pairs).Error
	for _, pair := range pairs {
		out[pair.AnchorID] = append(out[pair.AnchorID], pair.RelatedID)
	}
	return out, err
}

// relatedKNNIDs is the raw centroid-cosine neighbor query: active stories with
// members, nearest first — FLOORED at storyRelatedMinSimilarity. Without the
// floor, kNN dutifully returns the 3 "nearest" stories even when nearest means
// cosine 0.35 (unrelated news), and the related section lies to the user.
// Self-contained — fetches the one centroid it needs (the bulk topic load
// deliberately skips centroids; see topicMetaColumns).
func relatedKNNIDs(db *gorm.DB, tenantID string, storyID uuid.UUID, limit int) []uuid.UUID {
	ids, _ := relatedKNNIDsChecked(db, tenantID, storyID, limit)
	return ids
}

func relatedKNNIDsChecked(db *gorm.DB, tenantID string, storyID uuid.UUID, limit int) ([]uuid.UUID, error) {
	var anchor struct {
		Embedding string
		SpaceID   string
	}
	if err := feedstate.ActiveNewsStoryQuery(db, tenantID).
		Select("embedding::text AS embedding, embedding_space_id AS space_id").
		Where("public_id = ? AND embedding IS NOT NULL AND embedding_space_id IS NOT NULL", storyID).
		Scan(&anchor).Error; err != nil {
		return nil, err
	}
	if anchor.Embedding == "" || anchor.SpaceID == "" {
		return nil, nil
	}
	relatedFloor := time.Now().AddDate(0, 0, -storyRelatedWindowDays)
	var relIDs []uuid.UUID
	if err := feedstate.ActiveNewsStoryQuery(db, tenantID).
		Where("tenant_id = ? AND public_id != ? AND embedding IS NOT NULL AND embedding_space_id = ? AND article_count > 0", tenantID, storyID, anchor.SpaceID).
		Where("last_member_at IS NULL OR last_member_at > ?", relatedFloor).
		Where("embedding <=> '"+anchor.Embedding+"' <= ?", 1-storyRelatedMinSimilarity).
		Order("embedding <=> '"+anchor.Embedding+"'").
		Limit(limit).
		Pluck("public_id", &relIDs).Error; err != nil {
		return nil, err
	}
	return relIDs, nil
}

// leadSummariesByStory hydrates summaries for a SET of stories in one query:
// DISTINCT ON picks each story's highest-engagement READY member. Replaces the
// per-story lookups that fanned out N×RTT against the remote DB (the main
// culprit in multi-minute feed responses). Stories with no READY member are
// simply absent from the result (callers drop them — blank cards).
func leadSummariesByStory(
	db *gorm.DB,
	tenantID string,
	storyIDs []uuid.UUID,
	topicByID map[uuid.UUID]models.Story,
	circ circulationContext,
) map[uuid.UUID]StorySummary {
	out := make(map[uuid.UUID]StorySummary, len(storyIDs))
	if len(storyIDs) == 0 {
		return out
	}
	var leads []models.ContentItem
	leadsQuery := db.Model(&models.ContentItem{}).
		Select("DISTINCT ON (story_id) "+storyFeedColumns).
		Where("tenant_id = ? AND story_id IN ? AND status = ? AND COALESCE(feed_visibility, 'visible') = 'visible' AND "+newsRetentionFeedPredicate, tenantID, storyIDs, models.ContentStatusReady)
	leadsQuery = applyActiveGenerationMembership(db, leadsQuery, tenantID, "news", "story", "content_items.story_id")
	leadsQuery = applyActiveGenerationMembership(db, leadsQuery, tenantID, "news", "news_item", "content_items.public_id")
	leadsQuery.Order("story_id, CASE WHEN COALESCE(news_retention_state, 'full') <> 'full' AND news_feed_role = 'lead' THEN 0 ELSE 1 END, CASE WHEN UPPER(COALESCE(format, 'ARTICLE')) = 'ARTICLE' OR (UPPER(COALESCE(format, '')) = 'DISPATCH' AND is_verified_official_source = true) THEN 0 WHEN UPPER(COALESCE(format, '')) IN ('COMMENT', 'REACTION') THEN 2 ELSE 1 END, like_count*3 + share_count*5 + comment_count*2 DESC").Find(&leads)
	sourceImageByFeedURL := loadSourceImagesByFeedURL(db, tenantID, leads)
	missingThumbStoryIDs := make([]uuid.UUID, 0)
	for _, top := range leads {
		if top.StoryID != nil && strings.TrimSpace(derefStr(top.ThumbnailURL)) == "" {
			missingThumbStoryIDs = append(missingThumbStoryIDs, *top.StoryID)
		}
	}
	siblingThumbByStory := make(map[uuid.UUID]string, len(missingThumbStoryIDs))
	if len(missingThumbStoryIDs) > 0 {
		type thumbRow struct {
			StoryID      uuid.UUID
			ThumbnailURL string
		}
		var rows []thumbRow
		thumbQuery := db.Model(&models.ContentItem{}).
			Select("DISTINCT ON (story_id) story_id, thumbnail_url").
			Where("tenant_id = ? AND story_id IN ? AND status = ? AND thumbnail_url IS NOT NULL AND thumbnail_url != '' AND "+newsRetentionFeedPredicate, tenantID, missingThumbStoryIDs, models.ContentStatusReady)
		thumbQuery = applyActiveGenerationMembership(db, thumbQuery, tenantID, "news", "story", "content_items.story_id")
		thumbQuery = applyActiveGenerationMembership(db, thumbQuery, tenantID, "news", "news_item", "content_items.public_id")
		thumbQuery.Order("story_id, COALESCE(published_at, created_at) DESC").Scan(&rows)
		for _, r := range rows {
			if strings.TrimSpace(r.ThumbnailURL) != "" {
				siblingThumbByStory[r.StoryID] = strings.TrimSpace(r.ThumbnailURL)
			}
		}
	}
	for _, top := range leads {
		if top.StoryID == nil {
			continue
		}
		sid := *top.StoryID
		t, active := topicByID[sid]
		if !active {
			continue
		}
		memberCount := t.ArticleCount
		lastMemberAt := itemTime(top)
		if t.LastMemberAt != nil {
			lastMemberAt = *t.LastMemberAt
		}
		thumbURL := strings.TrimSpace(derefStr(top.ThumbnailURL))
		if thumbURL == "" {
			thumbURL = siblingThumbByStory[sid]
		}
		out[sid] = StorySummary{
			StoryID:                   sid,
			LeadID:                    top.PublicID,
			Label:                     t.Label,
			LastMemberAt:              lastMemberAt,
			Lifecycle:                 storyLifecycle(circ.Policy, circ.Window, lastMemberAt, memberCount, false),
			Category:                  derefStr(t.Category),
			TopicTags:                 []string(top.TopicTags),
			Title:                     derefStr(top.Title),
			Excerpt:                   derefStr(top.Excerpt),
			ThumbnailURL:              thumbURL,
			SourceName:                derefStr(top.SourceName),
			SourceImageURL:            sourceImageForItem(top, sourceImageByFeedURL),
			Format:                    derefStr(top.Format),
			Source:                    string(top.Source),
			SourceProvenance:          top.SourceProvenance,
			SlideGallery:              top.SlideGallery,
			CompanionAudioURL:         derefStr(top.CompanionAudioURL),
			CompanionAudioDurationSec: top.CompanionAudioDurationSec,
			IsVerifiedOfficialSource:  top.IsVerifiedOfficialSource,
			PublishedAt:               itemTime(top),
			MemberCount:               memberCount,
			LikeCount:                 top.LikeCount,
			CommentCount:              top.CommentCount,
			ShareCount:                top.ShareCount,
			ViewCount:                 top.ViewCount,
		}
	}
	return out
}

// buildRelatedStories returns ranked related-story CANDIDATES (not truncated to
// the final 3 — the caller dedups across slides and truncates). Order comes
// from the write-time-computed list (or a kNN fallback); hydration is one
// batched query. Excludes the page's featured stories and stories with no
// renderable lead member.
func buildRelatedStories(
	db *gorm.DB,
	tenantID string,
	topic models.Story,
	storyID uuid.UUID,
	topicByID map[uuid.UUID]models.Story,
	excludeIDs map[uuid.UUID]bool,
	circ circulationContext,
) []StorySummary {
	relIDs := relatedCandidateIDs(db, tenantID, topic, storyID)

	cands := make([]uuid.UUID, 0, len(relIDs))
	for _, rid := range relIDs {
		// Related IDs are a cached, write-time projection and can outlive a
		// serving-head change. Keep only stories present in the page's already
		// pinned active story projection before hydrating any member text.
		if !excludeIDs[rid] {
			if _, activeInView := topicByID[rid]; !activeInView {
				continue
			}
			cands = append(cands, rid)
		}
	}
	leads := leadSummariesByStory(db, tenantID, cands, topicByID, circ)

	out := make([]StorySummary, 0, len(cands))
	for _, rid := range cands {
		if s, ok := leads[rid]; ok && s.LeadID != uuid.Nil {
			out = append(out, s)
		}
	}
	return out
}

// ─── Read-through cache (freshness-bounded, never authoritative) ───────────

// buildNewsSnapshot assembles the top story-slides live and upserts them into
// the per-tenant/window news_snapshots cache row (clearing Dirty). Called by the SWR
// background refresh, the admin Refresh endpoint, the classification backfill,
// and lazily when the cache is empty.
func buildNewsSnapshot(db *gorm.DB, tenantID string, window string) (int, error) {
	snap, err := buildNewsSnapshotResult(db, tenantID, window)
	return snap.SlideCount, err
}

func buildNewsSnapshotResult(db *gorm.DB, tenantID string, window string) (models.NewsSnapshot, error) {
	db = feedcontract.WithReadSchema(db)
	started := time.Now().Truncate(time.Microsecond)
	config := loadTenantConfig(db, tenantID)
	circ := circulationContextFor(db, tenantID, window, time.Now())
	generation, err := ensureNewsSnapshotGeneration(db, tenantID, circ.Window.Name)
	if err != nil {
		return models.NewsSnapshot{}, err
	}
	slides, _, err := assembleStoryNewsFeed(db, tenantID, config, circ, time.Time{}, uuid.Nil, newsSnapshotSlideCount, nil, "", false)
	if err != nil {
		return models.NewsSnapshot{}, err
	}
	if slides == nil {
		slides = []StorySlide{}
	}
	data, err := json.Marshal(slides)
	if err != nil {
		return models.NewsSnapshot{}, err
	}
	// Atomic upsert on tenant + window avoids the SELECT-then-INSERT race
	// (lazy build on read vs admin Refresh) that a FirstOrCreate would hit.
	// built_at truncated to microseconds (Postgres timestamp precision) so the
	// in-memory copy's built_at compares Equal to what reads see from the DB.
	snap := models.NewsSnapshot{
		TenantID:   tenantID,
		Window:     circ.Window.Name,
		Slides:     datatypes.JSON(data),
		SlideCount: len(slides),
		Dirty:      false,
		Generation: generation,
		BuiltAt:    started,
	}
	err = db.Clauses(clause.OnConflict{
		Columns:   []clause.Column{{Name: "tenant_id"}, {Name: "window"}},
		DoUpdates: clause.AssignmentColumns([]string{"slides", "slide_count", "dirty", "generation", "built_at"}),
	}).Create(&snap).Error
	if err != nil {
		return models.NewsSnapshot{}, err
	}
	// Seed process memory directly — the next read serves without re-pulling
	// the JSON it just wrote.
	newsSnapshotMem.Store(snapshotMemKey(tenantID, circ.Window.Name), &memCachedSnapshot{tenantID: tenantID, window: circ.Window.Name, slides: slides, builtAt: snap.BuiltAt, generation: generation})
	return snap, nil
}

// newsSnapshotTTL is the freshness SLO of the News-feed cache: a cached page
// is served only while younger than this AND not marked dirty by an ingest
// event. Past it, requests assemble LIVE (the product is real-time — PRD:
// "write-time intelligence, read-time freshness") while the cache refreshes
// in the background.
const newsSnapshotTTL = 60 * time.Second

// newsSnapshotMaxStale is the degraded cache-only diagnostic ceiling:
// Live mode uses the 60-second freshness SLO above. Cached-only policy may
// deliberately serve stale data while rebuilding; the checker reports its age.
const newsSnapshotMaxStale = 15 * time.Minute

// memCachedSnapshot is the in-process copy of the news cache. The DB row stays
// the source of truth (and the cross-instance invalidation signal); memory
// only avoids re-pulling and re-parsing the multi-MB slides JSON over the WAN
// on every request. The hot path validates with one tiny (dirty, built_at)
// header query and serves from memory when built_at matches.
type memCachedSnapshot struct {
	tenantID   string
	window     string
	slides     []StorySlide
	builtAt    time.Time
	generation int64
}

var newsSnapshotMem sync.Map

func snapshotMemKey(tenantID, window string) string {
	return tenantID + ":" + normalizeNewsWindow(window)
}

// loadCachedSnapshot returns the cached slides plus their freshness header,
// preferring process memory after a small shared-generation header query on
// the hot path. ok=false means there is no usable cache row at all.
func ensureNewsSnapshotGeneration(db *gorm.DB, tenantID, window string) (int64, error) {
	window = normalizeNewsWindow(window)
	row := models.NewsSnapshotGeneration{TenantID: tenantID, Window: window, Generation: 1}
	if err := db.Clauses(clause.OnConflict{DoNothing: true}).Create(&row).Error; err != nil {
		return 0, err
	}
	if err := db.Select("generation").Where("tenant_id = ? AND \"window\" = ?", tenantID, window).First(&row).Error; err != nil {
		return 0, err
	}
	return row.Generation, nil
}

// hardInvalidateNewsSnapshots advances a shared DB generation before deleting
// persisted payloads. Every replica checks this head on every cache read, so a
// local in-memory value from a prior generation cannot be served elsewhere.
func hardInvalidateNewsSnapshots(db *gorm.DB, tenantID string) error {
	windows := []string{models.NewsWindowToday, models.NewsWindowWeek, models.NewsWindowMonth}
	err := db.Transaction(func(tx *gorm.DB) error {
		for _, window := range windows {
			if err := tx.Exec(`INSERT INTO news_snapshot_generations (tenant_id, "window", generation, updated_at)
                VALUES (?, ?, 2, NOW())
                ON CONFLICT (tenant_id, "window") DO UPDATE
                SET generation = news_snapshot_generations.generation + 1, updated_at = NOW()`, tenantID, window).Error; err != nil {
				return err
			}
			if err := tx.Where("tenant_id = ? AND \"window\" = ?", tenantID, window).Delete(&models.NewsSnapshot{}).Error; err != nil {
				return err
			}
		}
		return nil
	})
	if err == nil {
		evictLocalNewsSnapshots(tenantID)
	}
	return err
}

func evictLocalNewsSnapshots(tenantID string) {
	for _, window := range []string{models.NewsWindowToday, models.NewsWindowWeek, models.NewsWindowMonth} {
		newsSnapshotMem.Delete(snapshotMemKey(tenantID, window))
	}
}

func loadCachedSnapshot(db *gorm.DB, tenantID string, window string) (slides []StorySlide, builtAt time.Time, dirty bool, ok bool) {
	window = normalizeNewsWindow(window)
	var head struct {
		Dirty             bool
		BuiltAt           time.Time
		Generation        int64
		CurrentGeneration int64
	}
	if err := db.Table("news_snapshots snapshot").
		Select("snapshot.dirty, snapshot.built_at, snapshot.generation, generation.generation AS current_generation").
		Joins("JOIN news_snapshot_generations generation ON generation.tenant_id = snapshot.tenant_id AND generation.\"window\" = snapshot.\"window\"").
		Where("snapshot.tenant_id = ? AND snapshot.\"window\" = ?", tenantID, window).
		Scan(&head).Error; err != nil || head.BuiltAt.IsZero() {
		return nil, time.Time{}, false, false
	}
	if head.Generation != head.CurrentGeneration {
		newsSnapshotMem.Delete(snapshotMemKey(tenantID, window))
		return nil, time.Time{}, false, false
	}
	if raw, exists := newsSnapshotMem.Load(snapshotMemKey(tenantID, window)); exists {
		if mem, ok := raw.(*memCachedSnapshot); ok && mem.tenantID == tenantID && mem.window == window && mem.builtAt.Equal(head.BuiltAt) && mem.generation == head.CurrentGeneration {
			return mem.slides, head.BuiltAt, head.Dirty, true
		}
	}
	var snap models.NewsSnapshot
	if err := db.Where("tenant_id = ? AND \"window\" = ? AND generation = ?", tenantID, window, head.CurrentGeneration).First(&snap).Error; err != nil || len(snap.Slides) == 0 {
		return nil, time.Time{}, false, false
	}
	var all []StorySlide
	if json.Unmarshal(snap.Slides, &all) != nil || len(all) == 0 {
		return nil, time.Time{}, false, false
	}
	newsSnapshotMem.Store(snapshotMemKey(tenantID, window), &memCachedSnapshot{tenantID: tenantID, window: window, slides: all, builtAt: snap.BuiltAt, generation: head.CurrentGeneration})
	return all, snap.BuiltAt, snap.Dirty, true
}

// markNewsSnapshotDirty invalidates the cache ahead of its TTL — called when
// classification adds a member to a story (a news event happened, the feed
// must reflect it now). Cheap single-row UPDATE; missing row is a no-op.
func markNewsSnapshotDirty(db *gorm.DB, tenantID string) {
	db.Model(&models.NewsSnapshot{}).
		Where("tenant_id = ?", tenantID).
		UpdateColumn("dirty", true)
}

// snapshotRebuildRunning guards SWR background rebuilds against stampedes per
// tenant+window. Today, week, and month snapshots should not block each other.
var snapshotRebuildRunning sync.Map

// startSnapshotRebuild rebuilds the precompute snapshot in the background.
// No-ops when a rebuild is already in flight.
func startSnapshotRebuild(db *gorm.DB, tenantID string, window string) {
	window = normalizeNewsWindow(window)
	key := snapshotMemKey(tenantID, window)
	if _, loaded := snapshotRebuildRunning.LoadOrStore(key, true); loaded {
		return
	}
	backgroundDB := db.WithContext(context.WithoutCancel(db.Statement.Context))
	go func() {
		defer snapshotRebuildRunning.Delete(key)
		ctx, cancel := context.WithTimeout(backgroundDB.Statement.Context, 2*time.Minute)
		defer cancel()
		db := feedcontract.WithReadSchema(backgroundDB.WithContext(ctx))
		if _, err := buildNewsSnapshot(db, tenantID, window); err != nil {
			log.Printf("[news-snapshot] background rebuild failed: %v", err)
		}
	}()
}

// paginateStorySlides applies session seen-filtering + cursor pagination to a
// cached slide list. Shared by the read-through fresh-cache path and the
// cached_only emergency mode.
func paginateStorySlides(all []StorySlide, lastTimestamp time.Time, lastID uuid.UUID, slideLimit int, seenIDs []uuid.UUID) ([]StorySlide, *string) {
	// Drop already-seen slides using the rendered lead identity. Legacy cached
	// rows without lead_id fall back to the first hydrated member.
	if len(seenIDs) > 0 {
		seenSet := make(map[uuid.UUID]bool, len(seenIDs))
		for _, id := range seenIDs {
			seenSet[id] = true
		}
		filtered := make([]StorySlide, 0, len(all))
		for _, s := range all {
			leadID := s.Featured.LeadID
			if leadID == uuid.Nil && len(s.Featured.Members) > 0 {
				leadID = s.Featured.Members[0].ID
			}
			if seenSet[leadID] {
				continue
			}
			filtered = append(filtered, s)
		}
		if len(filtered) > 0 {
			all = filtered
		}
	}

	start := 0
	if lastID != uuid.Nil {
		found := false
		for i, s := range all {
			if s.Featured.StoryID == lastID {
				start = i + 1
				found = true
				break
			}
		}
		if !found && !lastTimestamp.IsZero() {
			// Cache was rebuilt between pages and the cursor story moved or
			// dropped — resume by timestamp instead of restarting page 1.
			for i, s := range all {
				if !s.Featured.LastMemberAt.After(lastTimestamp) {
					start = i
					break
				}
			}
		}
	}
	if start >= len(all) {
		return []StorySlide{}, nil
	}
	end := start + slideLimit
	if end > len(all) {
		end = len(all)
	}
	page := all[start:end]

	// A full page always carries a cursor — even when it drained the cache.
	// The cache is a bounded window over a larger corpus, so IT must never
	// declare end-of-feed: the follow-up request's cursor lands on the cache's
	// last slide, paginates to an empty page, and falls through to live
	// assembly, which continues past the cached depth. Only live assembly
	// (full corpus) may terminate the feed.
	var nextCursor *string
	if len(page) == slideLimit {
		last := page[len(page)-1]
		cursor := utils.EncodeCursor(last.Featured.LastMemberAt, last.Featured.StoryID)
		nextCursor = &cursor
	}
	return page, nextCursor
}

// serveNewsSnapshot serves strictly from the cache (cached_only emergency mode).
// Lazily builds the cache on first read if it's missing/empty, and kicks a
// background rebuild when stale — even the escape hatch never fossilizes.
func serveNewsSnapshot(db *gorm.DB, tenantID string, circ circulationContext, lastTimestamp time.Time, lastID uuid.UUID, slideLimit int, seenIDs []uuid.UUID) ([]StorySlide, *string) {
	all, builtAt, dirty, ok := loadCachedSnapshot(db, tenantID, circ.Window.Name)
	if !ok || len(all) == 0 {
		_, _ = buildNewsSnapshot(db, tenantID, circ.Window.Name)
		all, builtAt, dirty, ok = loadCachedSnapshot(db, tenantID, circ.Window.Name)
		if !ok {
			return []StorySlide{}, nil
		}
	} else if dirty || time.Since(builtAt) > newsSnapshotTTL {
		startSnapshotRebuild(db, tenantID, circ.Window.Name)
	}
	return paginateStorySlides(all, lastTimestamp, lastID, slideLimit, seenIDs)
}

// serveStoryNewsFeed is the News-feed serving orchestrator — the dynamic
// combination of live + cached. The PRODUCT is live assembly ("write-time
// intelligence, read-time freshness"): every request reflects current story
// state. The cache is a freshness-bounded shortcut, never authoritative:
//
//   - cache fresh (≤TTL) and clean (no story gained a member since build) →
//     serve it, saving the ~100-300ms live query;
//   - cache stale, dirty, or missing → assemble LIVE for this request and
//     refresh the cache in the background for the next reader;
//   - NewsFeedMode="cached_only" → emergency escape hatch, cache always
//     (admin-disable switch for the live path).
type newsServeMeta struct {
	Source          string
	SnapshotAge     time.Duration
	Window          string
	SnapshotBuiltAt time.Time
	SnapshotDirty   bool
}

func serveStoryNewsFeed(
	db *gorm.DB,
	tenantID string,
	config models.RankingConfig,
	circ circulationContext,
	lastTimestamp time.Time,
	lastID uuid.UUID,
	slideLimit int,
	waitSeen func() []uuid.UUID,
	userIDStr string,
	recordTelemetry bool,
) ([]StorySlide, *string, newsServeMeta, error) {
	if config.NewsFeedMode == "cached_only" {
		slides, cursor := serveNewsSnapshot(db, tenantID, circ, lastTimestamp, lastID, slideLimit, waitSeen())
		_, builtAt, dirty, ok := loadCachedSnapshot(db, tenantID, circ.Window.Name)
		meta := newsServeMeta{Source: "cache", Window: circ.Window.Name}
		if ok {
			meta.SnapshotAge = time.Since(builtAt)
			meta.SnapshotBuiltAt = builtAt
			meta.SnapshotDirty = dirty
		}
		return slides, cursor, meta, nil
	}
	if shouldPersonalizeNews(db, tenantID, userIDStr) {
		slides, nextCursor, err := assembleStoryNewsFeed(
			db, tenantID, config, circ, lastTimestamp, lastID, slideLimit, waitSeen(), userIDStr, recordTelemetry,
		)
		if err != nil {
			return nil, nil, newsServeMeta{Source: "live", Window: circ.Window.Name}, err
		}
		startSnapshotRebuild(db, tenantID, circ.Window.Name)
		return slides, nextCursor, newsServeMeta{Source: "live", Window: circ.Window.Name}, nil
	}

	// Live reads use only a clean cache inside the product freshness SLO.
	// Cursor coverage and seen filtering still determine whether it can answer.
	if all, builtAt, dirty, ok := loadCachedSnapshot(db, tenantID, circ.Window.Name); ok {
		age := time.Since(builtAt)
		if newsSnapshotFreshForLive(builtAt, dirty, time.Now()) {
			cursorCovered := lastID == uuid.Nil
			if !cursorCovered {
				for _, s := range all {
					if s.Featured.StoryID == lastID {
						cursorCovered = true
						break
					}
				}
			}
			if cursorCovered {
				slides, nextCursor := paginateStorySlides(all, lastTimestamp, lastID, slideLimit, waitSeen())
				if len(slides) > 0 {
					return slides, nextCursor, newsServeMeta{Source: "cache", SnapshotAge: age, Window: circ.Window.Name, SnapshotBuiltAt: builtAt, SnapshotDirty: dirty}, nil
				}
			}
		}
	}

	// Cache can't serve this request (cold, idle past the stale ceiling, deep
	// cursor, or seen-exhausted page) — assemble inline from the full corpus.
	slides, nextCursor, err := assembleStoryNewsFeed(
		db, tenantID, config, circ, lastTimestamp, lastID, slideLimit, waitSeen(), userIDStr, recordTelemetry,
	)
	if err != nil {
		return nil, nil, newsServeMeta{Source: "live", Window: circ.Window.Name}, err
	}
	startSnapshotRebuild(db, tenantID, circ.Window.Name)
	return slides, nextCursor, newsServeMeta{Source: "live", Window: circ.Window.Name}, nil
}

// ─── Write-time related-story computation ──────────────────────────────────
//
// Related-story ORDER is a quality concern, not a freshness concern — so it is
// computed when a story CHANGES (gains a member), not when a user reads. The
// ordered ids land on topics.related_ids; the read path hydrates them fresh.
// This keeps cross-encoder quality entirely off the request path.

// storyRelatedRefreshInFlight debounces per-story recomputation (a burst of
// same-story ingests collapses to one refresh).
var storyRelatedRefreshInFlight sync.Map

// storyRelatedWorkers bounds concurrent write-time refreshes. Bulk
// classification (startup backfill / admin recluster) fires one refresh per
// story; unbounded, hundreds of goroutines each holding DB queries + a rerank
// HTTP call would starve the read path.
var storyRelatedWorkers = make(chan struct{}, 2)

// storySummaryRefreshInFlight + storySummaryWorkers mirror the related-refresh
// debounce/bound for the LLM digest. A separate channel so digest generation
// (a slower LLM call) never starves related-story refresh.
var storySummaryRefreshInFlight sync.Map
var storySummaryWorkers = make(chan struct{}, 2)

// storyDigestMemberLimit caps how many member posts seed a digest — the LLM
// signal saturates well before the full story; the lead dozen carry it.
const storyDigestMemberLimit = 12

// storyDigestMemberTexts pulls the recent READY member posts of a story as the
// LLM digest input (title+excerpt, body fallback). READY-only so the digest is
// grounded in exactly what the feed shows — used by both the write-time refresh
// and the admin backfill so they stay consistent.
func storyDigestMemberTexts(db *gorm.DB, tenantID string, storyID uuid.UUID) []string {
	windowStart := time.Now().AddDate(0, 0, -storyRelatedWindowDays)
	var members []models.ContentItem
	query := db.Model(&models.ContentItem{}).Select("title, excerpt, LEFT(body_text, 600) AS body_text, published_at, created_at").
		Where("tenant_id = ? AND type = ? AND status = ? AND story_id = ?",
			tenantID, models.ContentTypeNews, models.ContentStatusReady, storyID).
		Where("COALESCE(published_at, created_at) > ?", windowStart).
		Order("COALESCE(published_at, created_at) DESC").
		Limit(storyDigestMemberLimit)
	query = applyActiveGenerationMembership(db, query, tenantID, "news", "story", "content_items.story_id")
	query = applyActiveGenerationMembership(db, query, tenantID, "news", "news_item", "content_items.public_id")
	if query.Find(&members).Error != nil {
		return nil
	}

	texts := make([]string, 0, len(members))
	for _, m := range members {
		t := strings.TrimSpace(derefStr(m.Title) + " " + derefStr(m.Excerpt))
		if t == "" {
			t = strings.TrimSpace(derefStr(m.BodyText))
		}
		if t != "" {
			texts = append(texts, t)
		}
	}
	return texts
}

// refreshStorySummary recomputes one story's source-grounded LLM digest
// (headline lede + bullets) at WRITE time. Harnessed: debounced per story,
// worker-bounded, and GATED — skipped when disabled, when the story is too
// small to be worth a digest (singletons keep their lead excerpt), or when it
// was digested within the min-interval (cost cap on hot stories). Best-effort:
// any failure leaves the previous digest in place; the feed falls back to the
// headline + lead excerpt when there is none.
func refreshStorySummary(db *gorm.DB, tenantID string, storyID uuid.UUID) {
	cfg := loadTenantConfig(db, tenantID)
	if !cfg.StorySummaryEnabled {
		return
	}
	if _, busy := storySummaryRefreshInFlight.LoadOrStore(storyID, true); busy {
		return
	}
	defer storySummaryRefreshInFlight.Delete(storyID)

	storySummaryWorkers <- struct{}{}
	defer func() { <-storySummaryWorkers }()
	scope, err := feedstate.CaptureNewsMetadataScope(db, tenantID, storyID)
	if err != nil {
		return
	}

	var topic models.Story
	if err := feedstate.ActiveNewsStoryQuery(db, tenantID).Select(topicMetaColumns).
		Where("tenant_id = ? AND public_id = ?", tenantID, storyID).
		First(&topic).Error; err != nil {
		return
	}
	minMembers := cfg.StorySummaryMinMembers
	if minMembers < 1 {
		minMembers = 1
	}
	if topic.ArticleCount < minMembers {
		return // singleton / tiny story — the lead excerpt already suffices
	}
	// Rate-cap regeneration: a hot story re-digests at most once per interval,
	// unless it has no digest yet (first time always runs).
	if topic.SummaryBuiltAt != nil && len(topic.Bullets) > 0 {
		interval := time.Duration(cfg.StorySummaryMinIntervalMinutes) * time.Minute
		if interval > 0 && time.Since(*topic.SummaryBuiltAt) < interval {
			return
		}
	}

	texts := storyDigestMemberTexts(db, tenantID, storyID)
	if len(texts) < minMembers {
		return
	}

	summary, bullets, category, err := generateStorySummaryViaEnrichment(texts, AISpendContext{EconomicsAttributionRef: "story:" + storyID.String(), TenantID: tenantID, TriggerSource: "serving_news_summary", SystemRunID: storyID.String(), ServingExempt: true})
	if err != nil || len(bullets) == 0 {
		return // best-effort — keep the previous digest (or none)
	}

	bulletsJSON, err := json.Marshal(bullets)
	if err != nil {
		return
	}
	now := time.Now()
	_ = feedstate.WriteNewsMetadata(db, tenantID, storyID, scope, map[string]interface{}{
		"summary":          summary,
		"bullets":          datatypes.JSON(bulletsJSON),
		"summary_built_at": now,
		"category":         normalizeStoryCategory(category),
	})
}

// normalizeStoryCategory keeps the stored slug non-empty so the backfill's
// "category IS NULL" selection drains (an attempted-but-uncategorized story
// lands on "general", which the UI renders as no chip).
func normalizeStoryCategory(category string) string {
	cat := strings.ToLower(strings.TrimSpace(category))
	if cat == "" {
		return "general"
	}
	return cat
}

// refreshStoryRelated recomputes one story's ordered related-story list:
// centroid kNN candidates, cross-encoder reranked when NewsRerankEnabled
// (pure quality knob — disabled means centroid order, still precomputed).
// Best-effort: any failure leaves the previous list in place.
func refreshStoryRelated(db *gorm.DB, tenantID string, storyID uuid.UUID) {
	_ = refreshStoryRelatedChecked(db, tenantID, storyID)
}

func refreshStoryRelatedChecked(db *gorm.DB, tenantID string, storyID uuid.UUID) error {
	if _, busy := storyRelatedRefreshInFlight.LoadOrStore(storyID, true); busy {
		return fmt.Errorf("related-story refresh already running")
	}
	defer storyRelatedRefreshInFlight.Delete(storyID)

	storyRelatedWorkers <- struct{}{}
	defer func() { <-storyRelatedWorkers }()
	scope, err := feedstate.CaptureNewsMetadataScope(db, tenantID, storyID)
	if err != nil {
		return err
	}

	// NOTE: an empty result is STORED (as []) — "computed, nothing genuinely
	// related" is a real answer that stops the read path from re-running a
	// live kNN for this story on every request.
	ids, err := relatedKNNIDsChecked(db, tenantID, storyID, storyRelatedPoolLimit*2)
	if err != nil {
		return err
	}

	if loadTenantConfig(db, tenantID).NewsRerankEnabled && len(ids) > 1 {
		// Hydrate candidate + self summaries in ONE batched query, rerank
		// against this story's lead headline, keep the reranked id order.
		all := make([]uuid.UUID, 0, len(ids)+1)
		all = append(all, ids...)
		all = append(all, storyID)
		var metas []models.Story
		feedstate.ActiveNewsStoryQuery(db, tenantID).Select(topicMetaColumns).
			Where("tenant_id = ? AND public_id IN ?", tenantID, all).
			Find(&metas)
		metaByID := make(map[uuid.UUID]models.Story, len(metas))
		for _, t := range metas {
			metaByID[t.PublicID] = t
		}
		circ := circulationContextFor(db, tenantID, models.NewsWindowMonth, time.Now())
		leads := leadSummariesByStory(db, tenantID, all, metaByID, circ)

		self := leads[storyID]
		query := strings.TrimSpace(self.Title + " " + self.Excerpt)
		if query == "" {
			query = metaByID[storyID].Label
		}
		summaries := make([]StorySummary, 0, len(ids))
		for _, rid := range ids {
			if s, ok := leads[rid]; ok && s.LeadID != uuid.Nil {
				summaries = append(summaries, s)
			}
		}
		if len(summaries) > 1 && query != "" {
			reranked := rerankStorySummaries(query, summaries, spendContext(tenantID, "story_related", storyID.String()))
			ids = ids[:0]
			for _, s := range reranked {
				ids = append(ids, s.StoryID)
			}
		}
	}

	raw := make([]string, len(ids))
	for i, id := range ids {
		raw[i] = id.String()
	}
	data, err := json.Marshal(raw)
	if err != nil {
		return err
	}
	return feedstate.WriteNewsMetadata(db, tenantID, storyID, scope, map[string]any{"related_ids": datatypes.JSON(data)})
}

type storyRerankResponse struct {
	Scores []float64 `json:"scores"`
}

// rerankStorySummaries reorders related-story candidates with the Enrichment
// cross-encoder, keyed on the story's lead headline. Called ONLY from
// refreshStoryRelated (write time) — never on the read path. On any failure it
// returns the input unchanged (centroid order); rerank is enrichment, not a
// hard requirement.
func rerankStorySummaries(query string, summaries []StorySummary, contexts ...AISpendContext) []StorySummary {
	baseURL := enrichmentBaseURL()
	token := enrichmentServiceToken()
	if baseURL == "" || token == "" || len(summaries) == 0 {
		return summaries
	}

	// Cap pair texts — long excerpts balloon cross-encoder latency for no
	// ordering gain (the headline + first sentences carry the signal).
	capText := func(s string) string {
		if r := []rune(s); len(r) > 300 {
			return string(r[:300])
		}
		return s
	}
	query = capText(query)
	candidates := make([]string, len(summaries))
	for i, s := range summaries {
		text := strings.TrimSpace(s.Title + " " + s.Excerpt)
		if text == "" {
			text = s.Label
		}
		candidates[i] = capText(text)
	}

	body, err := json.Marshal(map[string]interface{}{"query": query, "candidates": candidates, "spend_context": firstSpendContext(contexts)})
	if err != nil {
		return summaries
	}
	req, err := http.NewRequest(http.MethodPost, baseURL+"/v1/rerank", bytes.NewReader(body))
	if err != nil {
		return summaries
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	client := &http.Client{Timeout: 30 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return summaries
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return summaries
	}

	var decoded storyRerankResponse
	if err := json.NewDecoder(resp.Body).Decode(&decoded); err != nil || len(decoded.Scores) != len(summaries) {
		return summaries
	}

	idx := make([]int, len(summaries))
	for i := range idx {
		idx[i] = i
	}
	sort.SliceStable(idx, func(a, b int) bool {
		return decoded.Scores[idx[a]] > decoded.Scores[idx[b]]
	})
	out := make([]StorySummary, len(summaries))
	for i, j := range idx {
		out[i] = summaries[j]
	}
	return out
}

func newsSnapshotFreshForLive(builtAt time.Time, dirty bool, now time.Time) bool {
	age := now.Sub(builtAt)
	return !dirty && age >= 0 && age <= newsSnapshotTTL
}
