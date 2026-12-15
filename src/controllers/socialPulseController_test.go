package controllers

import (
	"net/http"
	"testing"
	"time"

	"content-management-system/src/models"
	"content-management-system/src/utils"

	"github.com/google/uuid"
)

func TestSocialPulsePIIDetectorRejectsRawPIIAndPassesCleanText(t *testing.T) {
	piiCases := []string{
		"تواصل مع @arabic_user للمزيد",
		"posted by u/riyadh_dev on reddit",
		"email me at founder@example.com",
		"اتصل على +966501234567 الآن",
		"رقمي 0551234567",
		"visit https://spam.example.com/link",
	}
	for _, s := range piiCases {
		if !ContainsRawPII(s) {
			t.Fatalf("expected PII detected in %q", s)
		}
	}
	cleanCases := []string{
		"الذكاء الاصطناعي في التعليم السعودي",
		"نريد حلقة أعمق عن اقتصاد البودكاست العربي",
		"Saudi AI infrastructure investment 2026",
	}
	for _, s := range cleanCases {
		if ContainsRawPII(s) {
			t.Fatalf("expected clean text %q to pass PII check", s)
		}
	}
}

func TestNewsEditorialLeadArticleOutranksViralComment(t *testing.T) {
	articleID := uuid.New()
	commentID := uuid.New()
	articleFmt := string(models.ContentFormatArticle)
	commentFmt := string(models.ContentFormatComment)

	members := []models.ContentItem{
		{PublicID: commentID, Type: models.ContentTypeNews, Format: &commentFmt, LikeCount: 10000, ShareCount: 500},
		{PublicID: articleID, Type: models.ContentTypeNews, Format: &articleFmt, LikeCount: 10, ShareCount: 1},
	}
	lead := topMember(members)
	if lead.PublicID != articleID {
		t.Fatalf("editorial guardrail violated: ARTICLE (%s) must outrank viral COMMENT (%s), got %s", articleID, commentID, lead.PublicID)
	}

	// When no ARTICLE exists yet, COMMENT can lead cleanly.
	onlyComments := []models.ContentItem{
		{PublicID: commentID, Type: models.ContentTypeNews, Format: &commentFmt, LikeCount: 50},
	}
	if got := topMember(onlyComments); got.PublicID != commentID {
		t.Fatalf("expected COMMENT to lead when no ARTICLE exists")
	}
}

func TestSocialPulseTrendingBlendAndOverridesTTL(t *testing.T) {
	now := time.Now().UTC()
	policy := models.DefaultSocialPulsePolicy("default")

	internal := []models.SearchTrendingItem{
		{ID: "t1", Query: "الذكاء الاصطناعي", LabelAR: "الذكاء الاصطناعي", LabelEN: "AI", OriginBadge: "topic", MomentumScore: 0.9},
		{ID: "t2", Query: "موضوع محظور", LabelAR: "موضوع محظور", LabelEN: "Blocked", OriginBadge: "topic", MomentumScore: 0.95},
	}
	stories := []models.SearchTrendingItem{
		{ID: "s1", Query: "قمة الرياض", LabelAR: "قمة الرياض", LabelEN: "Riyadh Summit", OriginBadge: "story", MomentumScore: 0.85},
	}
	pulse := []models.SearchTrendingItem{
		{ID: "p1", Query: "الذكاء الاصطناعي", LabelAR: "الذكاء الاصطناعي", LabelEN: "AI", OriginBadge: "social_pulse", MomentumScore: 0.8},
		{ID: "p2", Query: "اقتصاد البودكاست", LabelAR: "اقتصاد البودكاست", LabelEN: "Podcast Economy", OriginBadge: "social_pulse", MomentumScore: 0.7},
	}
	overrides := []models.SearchTrendingOverride{
		// Active pin sits at top
		{PublicID: uuid.New(), Action: models.TrendingOverridePin, QueryKey: "رؤية 2030", ExpiresAt: now.Add(2 * time.Hour)},
		// Active suppress hides item
		{PublicID: uuid.New(), Action: models.TrendingOverrideSuppress, QueryKey: "موضوع محظور", ExpiresAt: now.Add(2 * time.Hour)},
		// Expired suppress MUST be ignored
		{PublicID: uuid.New(), Action: models.TrendingOverrideSuppress, QueryKey: "قمة الرياض", ExpiresAt: now.Add(-1 * time.Hour)},
	}

	res := BlendSearchTrendingItems(internal, stories, pulse, overrides, policy, now, 10)
	if len(res) < 3 {
		t.Fatalf("expected at least 3 blended items, got %d", len(res))
	}
	if res[0].Query != "رؤية 2030" || res[0].OriginBadge != "pinned" {
		t.Fatalf("expected pinned item first, got %+v", res[0])
	}
	for _, it := range res {
		if it.Query == "موضوع محظور" {
			t.Fatalf("active suppress override failed to exclude item")
		}
	}
	foundExpiredSuppress := false
	for _, it := range res {
		if it.Query == "قمة الرياض" {
			foundExpiredSuppress = true
		}
	}
	if !foundExpiredSuppress {
		t.Fatalf("expired suppress override should not exclude item")
	}
}

func TestSocialPulseInternalRoutePoliciesAuthorized(t *testing.T) {
	policies := utils.InternalRoutePolicies()
	foundGet, foundPost := false, false
	for _, p := range policies {
		if p.Method == http.MethodGet && p.Path == "/social-pulse/policy" {
			foundGet = true
		}
		if p.Method == http.MethodPost && p.Path == "/social-pulse/signals" {
			foundPost = true
		}
	}
	if !foundGet || !foundPost {
		t.Fatalf("missing internal policies for social-pulse routes (%v, %v)", foundGet, foundPost)
	}
}
