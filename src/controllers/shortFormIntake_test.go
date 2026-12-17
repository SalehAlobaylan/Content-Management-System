package controllers

import (
	"bytes"
	"content-management-system/src/models"
	"content-management-system/src/utils"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

func TestResolveSourceNormalizationMode(t *testing.T) {
	for _, st := range []models.SourceType{models.SourceTypeTikTok, models.SourceTypeInstagram} {
		if _, err := resolveSourceNormalizationMode(st, nil); err == nil {
			t.Fatalf("expected error for %s with nil normalization_mode", st)
		}
		if _, err := resolveSourceNormalizationMode(st, strPtr("   ")); err == nil {
			t.Fatalf("expected error for %s with blank normalization_mode", st)
		}
		if _, err := resolveSourceNormalizationMode(st, strPtr("bogus_mode")); err == nil {
			t.Fatalf("expected error for %s with invalid normalization_mode", st)
		}
		for _, valid := range []string{"auto_route", "news_dispatches_only", "news_and_digest_pods", "long_pods_only", "clip_radar_only", "AUTO_ROUTE"} {
			got, err := resolveSourceNormalizationMode(st, strPtr(valid))
			if err != nil {
				t.Fatalf("expected valid normalization_mode %q for %s, got %v", valid, st, err)
			}
			if got == nil || !models.IsValidNormalizationMode(*got) {
				t.Fatalf("expected normalized valid mode, got %v", got)
			}
		}
	}

	got, err := resolveSourceNormalizationMode(models.SourceTypeRSS, nil)
	if err != nil || got != nil {
		t.Fatalf("expected nil, nil for RSS without normalization_mode, got %v, %v", got, err)
	}
	if _, err := resolveSourceNormalizationMode(models.SourceTypeRSS, strPtr("auto_route")); err == nil {
		t.Fatalf("expected error when non-short-form source supplies normalization_mode")
	}
}

func TestValidateSuggestionApprovableWithMode(t *testing.T) {
	for _, st := range []models.SourceType{models.SourceTypeTikTok, models.SourceTypeInstagram} {
		sug := &models.SourceSuggestion{Type: st}
		if err := validateSuggestionApprovableWithMode(sug, nil); !errors.Is(err, errSuggestionNotApprovable) {
			t.Fatalf("expected errSuggestionNotApprovable when %s has nil mode, got %v", st, err)
		}
		if err := validateSuggestionApprovableWithMode(sug, strPtr("invalid")); !errors.Is(err, errSuggestionNotApprovable) {
			t.Fatalf("expected errSuggestionNotApprovable when %s has invalid mode, got %v", st, err)
		}
		if err := validateSuggestionApprovableWithMode(sug, strPtr(models.NormalizationModeAutoRoute)); err != nil {
			t.Fatalf("expected %s suggestion with auto_route to be approvable, got %v", st, err)
		}
	}
}

func TestCreateContentSourceRejectsInvalidNormalizationModeWith422(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name string
		body map[string]interface{}
	}{
		{
			name: "tiktok_missing_mode",
			body: map[string]interface{}{
				"name":     "@test_tt",
				"type":     "TIKTOK",
				"feed_url": "https://www.tiktok.com/@test_tt",
			},
		},
		{
			name: "instagram_invalid_mode",
			body: map[string]interface{}{
				"name":               "@test_ig",
				"type":               "INSTAGRAM",
				"feed_url":           "https://www.instagram.com/test_ig/",
				"normalization_mode": "invalid_mode",
			},
		},
		{
			name: "rss_with_mode",
			body: map[string]interface{}{
				"name":               "RSS Feed",
				"type":               "RSS",
				"feed_url":           "https://example.com/rss.xml",
				"normalization_mode": "auto_route",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			payload, _ := json.Marshal(tc.body)
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/admin/sources", bytes.NewReader(payload))
			c.Request.Header.Set("Content-Type", "application/json")
			c.Set("db", (*gorm.DB)(nil))
			c.Set(utils.AdminPrincipalContextKey, utils.AdminPrincipal{
				UserID:   "admin-1",
				Email:    "admin@wahb.test",
				TenantID: "default",
				Role:     "admin",
			})

			CreateContentSource(c)

			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("expected 422, got %d: %s", rec.Code, rec.Body.String())
			}
			var errResp authErrorResponse
			if err := json.Unmarshal(rec.Body.Bytes(), &errResp); err != nil {
				t.Fatalf("invalid json response: %v", err)
			}
			if errResp.Code != "INVALID_NORMALIZATION_MODE" {
				t.Fatalf("expected INVALID_NORMALIZATION_MODE, got %q", errResp.Code)
			}
		})
	}
}

func TestShortFormDecisionGovernanceAndCapabilities(t *testing.T) {
	if !models.IsRegisteredDecisionTask(models.DecisionTaskShortFormIntakeRoute) {
		t.Fatalf("expected %s to be registered in DecisionRegisteredTasks", models.DecisionTaskShortFormIntakeRoute)
	}
	for _, capName := range []string{"tiktok.profile_videos", "instagram.reels", "instagram.reel_transcript"} {
		if !models.IsValidExternalCapability(capName) {
			t.Fatalf("expected %s to be registered in SupportedExternalCapabilities", capName)
		}
	}
}

func TestInternalCreateShortFormDecisionValidation(t *testing.T) {
	gin.SetMode(gin.TestMode)
	invalidBodies := []map[string]interface{}{
		{
			"source_id":   "11111111-1111-1111-1111-111111111111",
			"platform":    "YOUTUBE",
			"external_id": "ext-1",
			"route_class": "spoken_news_dispatch",
			"decided_by":  "deterministic",
		},
		{
			"source_id":   "11111111-1111-1111-1111-111111111111",
			"platform":    "TIKTOK",
			"external_id": "ext-2",
			"route_class": "invalid_route",
			"decided_by":  "deterministic",
		},
		{
			"source_id":   "11111111-1111-1111-1111-111111111111",
			"platform":    "INSTAGRAM",
			"external_id": "ext-3",
			"route_class": "visual_noise_drop",
			"decided_by":  "unknown_decider",
		},
	}
	for _, body := range invalidBodies {
		payload, _ := json.Marshal(body)
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/internal/short-form/decisions", bytes.NewReader(payload))
		c.Request.Header.Set("Content-Type", "application/json")
		c.Set("db", (*gorm.DB)(nil))
		InternalCreateShortFormDecision(c)
		if rec.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 for invalid decision payload %v, got %d: %s", body, rec.Code, rec.Body.String())
		}
	}
}
