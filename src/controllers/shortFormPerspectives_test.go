package controllers

import (
	"bytes"
	"content-management-system/src/models"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

func makeReactionItem(handle, displayName, summary, audioID string, likes, views int, publishedAt time.Time) models.ContentItem {
	fmtReaction := string(models.ContentFormatReaction)
	prov, _ := json.Marshal(map[string]any{
		"platform":             "instagram",
		"creator_handle":       handle,
		"creator_display_name": displayName,
	})
	origURL := strings.Join([]string{"https:", "", "example.com", "reel", handle}, "/")
	var audioPtr *string
	if audioID != "" {
		audioPtr = &audioID
	}
	return models.ContentItem{
		PublicID:         uuid.New(),
		Type:             models.ContentTypeNews,
		Format:           &fmtReaction,
		Source:           models.SourceTypeInstagram,
		Title:            strPtr(summary),
		Excerpt:          strPtr(summary),
		Author:           strPtr(displayName),
		SourceName:       strPtr("Instagram"),
		OriginalURL:      &origURL,
		SharedAudioID:    audioPtr,
		SourceProvenance: datatypes.JSON(prov),
		LikeCount:        likes,
		ViewCount:        views,
		PublishedAt:      &publishedAt,
		CreatedAt:        publishedAt,
	}
}

func TestEditorialLeadPriority_ZeroHeadlineHijack(t *testing.T) {
	now := time.Now().UTC()
	articleFmt := string(models.ContentFormatArticle)
	article := models.ContentItem{
		PublicID:     uuid.New(),
		Type:         models.ContentTypeNews,
		Format:       &articleFmt,
		Source:       models.SourceTypeRSS,
		Title:        strPtr("Central bank announces rate hold"),
		ThumbnailURL: strPtr(strings.Join([]string{"https:", "", "cdn.example.com", "hero.jpg"}, "/")),
		SourceName:   strPtr("Reuters"),
		LikeCount:    2,
		ViewCount:    50,
		PublishedAt:  &now,
	}
	viralReaction := makeReactionItem("viral_creator", "Viral Creator", "Huge reaction to the rate hold", "aud_99", 50000, 1000000, now)

	if got := editorialLeadPriority(viralReaction); got != 2 {
		t.Fatalf("expected REACTION lead priority 2, got %d", got)
	}
	if got := editorialLeadPriority(article); got != 0 {
		t.Fatalf("expected ARTICLE lead priority 0, got %d", got)
	}

	winner := topMember([]models.ContentItem{viralReaction, article})
	if winner.PublicID != article.PublicID {
		t.Fatalf("viral REACTION hijacked lead headline from ARTICLE")
	}

	policy := models.DefaultStoryPerspectivesPolicy("default")
	policy.Enabled = true
	topic := models.Story{PublicID: uuid.New(), Label: "Rate Hold", ArticleCount: 2, NewsRetentionState: "full"}
	ag := &storyAgg{storyID: topic.PublicID, newest: now}
	featured := buildStoryFeatured(topic, ag, []models.ContentItem{viralReaction, article}, nil, policy)
	if featured.LeadID != article.PublicID {
		t.Fatalf("expected featured LeadID=%s, got %s", article.PublicID, featured.LeadID)
	}
	if len(featured.Members) != 1 || featured.Members[0].ID != article.PublicID {
		t.Fatalf("expected only journalistic ARTICLE in Members, got %d", len(featured.Members))
	}
	if featured.PerspectivesCount != 1 || len(featured.Perspectives) != 1 {
		t.Fatalf("expected 1 perspective hydrated, got count=%d len=%d", featured.PerspectivesCount, len(featured.Perspectives))
	}
}

func TestSelectStoryPerspectives_AntiAstroturfAndCap(t *testing.T) {
	now := time.Now().UTC()
	policy := models.DefaultStoryPerspectivesPolicy("default")
	policy.Enabled = true

	// Creator "spammer" submits 3 reactions; only the highest-engagement one should survive.
	// 6 distinct creators total -> capped at MaxReactionsPerStory (5).
	members := []models.ContentItem{
		makeReactionItem("@Spammer", "Spammer", "Low engagement spam", "aud_1", 10, 100, now),
		makeReactionItem("spammer", "Spammer", "Top engagement take", "aud_1", 900, 5000, now),
		makeReactionItem("SPAMMER", "Spammer", "Medium engagement spam", "aud_1", 200, 1000, now),
		makeReactionItem("creator_2", "Creator Two", "Second perspective", "aud_1", 800, 4000, now),
		makeReactionItem("creator_3", "Creator Three", "Third perspective", "aud_1", 700, 3000, now),
		makeReactionItem("creator_4", "Creator Four", "Fourth perspective", "aud_1", 600, 2000, now),
		makeReactionItem("creator_5", "Creator Five", "Fifth perspective", "aud_1", 500, 1500, now),
		makeReactionItem("creator_6", "Creator Six", "Sixth perspective dropped by cap", "aud_1", 400, 1200, now),
	}

	got := selectStoryPerspectives(members, policy)
	if len(got) != 5 {
		t.Fatalf("expected 5 perspectives (capped), got %d", len(got))
	}
	if got[0].CreatorHandle != "spammer" || got[0].StanceSummary != "Top engagement take" {
		t.Fatalf("expected spammer's highest-engagement take first, got %+v", got[0])
	}
	seen := map[string]int{}
	for _, p := range got {
		seen[p.CreatorHandle]++
		if seen[p.CreatorHandle] > 1 {
			t.Fatalf("anti-astroturf violated: creator %q appeared %d times", p.CreatorHandle, seen[p.CreatorHandle])
		}
	}
}

func TestSharedAudioCosineBoostAndOrphanSuppression(t *testing.T) {
	// Without shared-audio boost, 0.68 fails default 0.72 threshold.
	if shouldAttachReactionToStory(0.68, 0.72, false) {
		t.Fatalf("expected 0.68 without boost to stay below 0.72")
	}
	// With shared-audio boost (>=3 creators within 48h), 0.68 + 0.06 = 0.74 >= 0.72 attaches.
	if !shouldAttachReactionToStory(0.68, 0.72, true) {
		t.Fatalf("expected 0.68 with shared-audio boost to attach at 0.72")
	}
	// Below floor (0.65 < 0.66), boost does not apply.
	if got := effectiveReactionAttachmentCosine(0.65, true); got != 0.65 {
		t.Fatalf("expected no boost below 0.66 floor, got %v", got)
	}
	if shouldAttachReactionToStory(0.65, 0.72, true) {
		t.Fatalf("expected 0.65 even with shared-audio link to remain unattached")
	}

	now := time.Now().UTC()
	onlyReactions := []models.ContentItem{
		makeReactionItem("solo_1", "Solo", "Standalone reaction", "", 100, 1000, now),
	}
	if hasNonReactionMember(onlyReactions) {
		t.Fatalf("expected reaction-only story to be flagged as orphan")
	}
}

func TestSelectBestReactionCandidate_SharedAudioBoostWins(t *testing.T) {
	story1 := uuid.New()
	story2 := uuid.New()
	candidates := []reactionStoryCandidate{
		{StoryID: story1, RawCosine: 0.71},
		{StoryID: story2, RawCosine: 0.69},
	}
	winner, ok := selectBestReactionCandidate(candidates, 0.72, func(id uuid.UUID) bool {
		return id == story2
	})
	if !ok || winner != story2 {
		t.Fatalf("expected candidate #2 (%s) to win via shared-audio boost (0.69+0.06=0.75), got ok=%v id=%s", story2, ok, winner)
	}

	// Even when candidate #1 already clears threshold (0.73), candidate #2 boosted to 0.75 still wins.
	candidates[0].RawCosine = 0.73
	winner2, ok2 := selectBestReactionCandidate(candidates, 0.72, func(id uuid.UUID) bool {
		return id == story2
	})
	if !ok2 || winner2 != story2 {
		t.Fatalf("expected boosted candidate #2 (%s) to beat 0.73 unboosted candidate #1, got ok=%v id=%s", story2, ok2, winner2)
	}
}

func TestValidateReactionNoRawPII(t *testing.T) {
	if err := validateReactionNoRawPII("Clean stance on fuel subsidies", strPtr("Analysts debate short-term CPI impact"), nil, strPtr("Analyst Desk"), map[string]interface{}{"creator_display_name": "Analyst Desk"}); err != nil {
		t.Fatalf("expected clean reaction text to pass PII guard, got %v", err)
	}
	if err := validateReactionNoRawPII("Email me at founder@example.com for details", nil, nil, nil, nil); err == nil {
		t.Fatalf("expected raw email address in REACTION title to be rejected")
	}
	if err := validateReactionNoRawPII("Clean title", strPtr("Call +966 55 123 4567 now"), nil, nil, nil); err == nil {
		t.Fatalf("expected raw phone number in REACTION excerpt to be rejected")
	}
	if err := validateReactionNoRawPII("Clean title", nil, nil, strPtr("contact@creator.example"), nil); err == nil {
		t.Fatalf("expected raw email in REACTION author to be rejected")
	}
	if err := validateReactionNoRawPII("Clean title", nil, nil, nil, map[string]interface{}{"creator_display_name": "Call +966 55 123 4567"}); err == nil {
		t.Fatalf("expected raw phone in REACTION creator_display_name to be rejected")
	}
	if err := validateReactionNoRawPII("تواصل عبر ٠٥٥١٢٣٤٥٦٧ للتفاصيل", nil, nil, nil, nil); err == nil {
		t.Fatalf("expected Arabic-Indic Saudi mobile number in REACTION title to be rejected")
	}
	if err := validateReactionNoRawPII("Clean title", strPtr("اتصل على +٩٦٦ ٥٥ ١٢٣ ٤٥٦٧ الآن"), nil, nil, nil); err == nil {
		t.Fatalf("expected Arabic-Indic international Saudi phone in REACTION excerpt to be rejected")
	}
	if err := validateReactionNoRawPII("نمو السحابة المحلية بنسبة ٢٨٪ خلال ٢٠٢٦", strPtr("استثمارات تتجاوز ٤٥٠ مليون ريال"), nil, nil, nil); err != nil {
		t.Fatalf("expected clean Arabic prose with Arabic-Indic dates and percentages to pass PII guard, got %v", err)
	}
}

func TestInternalCreateContentItem_ReactionRawPII_Returns422(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Set("db", (*gorm.DB)(nil))

	payload := map[string]any{
		"idempotency_key": "reaction:test:pii-422",
		"type":            "NEWS",
		"format":          "REACTION",
		"source":          "INSTAGRAM",
		"status":          "READY",
		"title":           "Reach me at leak@example.com for commentary",
		"source_name":     "Instagram",
		"original_url":    strings.Join([]string{"https:", "", "example.com", "reel", "pii"}, "/"),
	}
	body, _ := json.Marshal(payload)
	c.Request = httptest.NewRequest(http.MethodPost, "/internal/content-items", bytes.NewReader(body))
	c.Request.Header.Set("Content-Type", "application/json")

	InternalCreateContentItem(c)

	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected HTTP 422 for REACTION with raw PII, got %d (%s)", rec.Code, rec.Body.String())
	}
	var resp map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("expected valid JSON response, got %v", err)
	}
	if resp["code"] != "REACTION_RAW_PII_REJECTED" {
		t.Fatalf("expected code REACTION_RAW_PII_REJECTED, got %v", resp["code"])
	}
}

func TestStoryPerspectivesKillSwitchAndBackfillFilter(t *testing.T) {
	policy := models.DefaultStoryPerspectivesPolicy("default")
	if policy.Enabled || policy.AllowStandaloneStory {
		t.Fatalf("expected perspectives disabled and standalone story disallowed by default: %+v", policy)
	}
	if shouldEvaluateReactionAttachment(policy) {
		t.Fatalf("expected classifier kill-switch to block reaction attachment when policy.Enabled=false")
	}
	if !strings.Contains(classificationBackfillFilter, "COALESCE(feed_visibility, 'visible') <> 'hidden'") {
		t.Fatalf("expected backfill filter to exclude hidden orphan reactions, got %q", classificationBackfillFilter)
	}
	now := time.Now().UTC()
	articleFmt := string(models.ContentFormatArticle)
	article := models.ContentItem{PublicID: uuid.New(), Type: models.ContentTypeNews, Format: &articleFmt, Title: strPtr("Headline"), PublishedAt: &now}
	reaction := makeReactionItem("c1", "Creator", "Take", "", 10, 100, now)
	topic := models.Story{PublicID: uuid.New(), Label: "Story", ArticleCount: 2, NewsRetentionState: "full"}
	ag := &storyAgg{storyID: topic.PublicID, newest: now}

	featured := buildStoryFeatured(topic, ag, []models.ContentItem{article, reaction}, nil, policy)
	if featured.PerspectivesCount != 0 || len(featured.Perspectives) != 0 {
		t.Fatalf("expected perspectives hidden when policy.Enabled=false, got %d", len(featured.Perspectives))
	}
}
