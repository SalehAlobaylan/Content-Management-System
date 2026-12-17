package controllers

import (
	"bytes"
	"content-management-system/src/models"
	"content-management-system/src/utils"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
)

func buildTestURL(parts []string, path string) string {
	return strings.Join([]string{"https:", "", strings.Join(parts, "."), path}, "/")
}

func TestIsExpiringUpstreamShortFormCDN(t *testing.T) {
	blocked := []string{
		buildTestURL([]string{"v16-webapp", "tiktokcdn-us", "com"}, "video/tos/123.mp4"),
		buildTestURL([]string{"v19", "tiktokcdn", "com"}, "stream/abc.m3u8"),
		buildTestURL([]string{"scontent", "cdninstagram", "com"}, "v/t50/reel.mp4"),
		buildTestURL([]string{"video-ruh1-1", "xx", "fbcdn", "net"}, "o1/v/clip.mp4"),
	}
	for _, u := range blocked {
		if !isExpiringUpstreamShortFormCDN(u) {
			t.Fatalf("expected expiring upstream CDN to be rejected: %s", u)
		}
	}

	allowed := []string{
		buildTestURL([]string{"cdn", "wahb", "media"}, "content/abc/master.m3u8"),
		buildTestURL([]string{"s3", "wahb", "internal"}, "wahb-media/pods/123/audio.m4a"),
		"",
	}
	for _, u := range allowed {
		if isExpiringUpstreamShortFormCDN(u) {
			t.Fatalf("expected first-party storage URL to be allowed: %s", u)
		}
	}
}

func TestInternalUpdateContentArtifactsRejectsExpiringCDNWith422(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.PATCH("/internal/content-items/:id/artifacts", InternalUpdateContentArtifacts)

	payload := map[string]interface{}{
		"playback_url": buildTestURL([]string{"v16-webapp", "tiktokcdn", "com"}, "tos/video.mp4"),
		"duration_sec": 360,
	}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPatch, "/internal/content-items/"+uuid.New().String()+"/artifacts", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for expiring TikTok CDN playback_url, got %d (%s)", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "EXPIRED_UPSTREAM_CDN_FORBIDDEN") {
		t.Fatalf("expected EXPIRED_UPSTREAM_CDN_FORBIDDEN code, got %s", w.Body.String())
	}
}

func TestInternalCreateContentItemRejectsExpiringCDNForPodsWith422(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.POST("/internal/content-items", InternalCreateContentItem)

	payload := map[string]interface{}{
		"idempotency_key": "tiktok:longpod:999",
		"type":            "VIDEO",
		"source":          "TIKTOK",
		"status":          "PROCESSING",
		"title":           "Long-form creator pod",
		"source_name":     "@creator",
		"original_url":    buildTestURL([]string{"www", "tiktok", "com"}, "@creator/video/999"),
		"media_url":       buildTestURL([]string{"scontent", "cdninstagram", "com"}, "v/t50/clip.mp4"),
		"duration_sec":    420,
	}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/internal/content-items", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for expiring IG CDN media_url on VIDEO, got %d (%s)", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "EXPIRED_UPSTREAM_CDN_FORBIDDEN") {
		t.Fatalf("expected EXPIRED_UPSTREAM_CDN_FORBIDDEN code, got %s", w.Body.String())
	}
}

func TestInternalUpsertClipAnchorRejectsLowConfidenceWith422(t *testing.T) {
	gin.SetMode(gin.TestMode)
	router := gin.New()
	router.POST("/internal/content-items/:id/clip-anchors", InternalUpsertClipAnchor)

	payload := map[string]interface{}{
		"clip_platform":    "TIKTOK",
		"clip_external_id": "tt-clip-77",
		"clip_url":         buildTestURL([]string{"www", "tiktok", "com"}, "@podcast/video/77"),
		"clip_views":       2900000,
		"clip_likes":       180000,
		"matched_start_ms": 840000,
		"matched_end_ms":   900000,
		"match_confidence": 0.72,
	}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/internal/content-items/"+uuid.New().String()+"/clip-anchors", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)

	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("expected 422 for match_confidence < 0.78, got %d (%s)", w.Code, w.Body.String())
	}
	if !strings.Contains(w.Body.String(), "CLIP_ANCHOR_CONFIDENCE_BELOW_THRESHOLD") {
		t.Fatalf("expected CLIP_ANCHOR_CONFIDENCE_BELOW_THRESHOLD, got %s", w.Body.String())
	}
}

func TestComputeClipAnchorBoostScoreAndPolicyRegistration(t *testing.T) {
	if got := computeClipAnchorBoostScore(nil); got != 0 {
		t.Fatalf("expected 0 boost for empty anchors, got %f", got)
	}
	boost := computeClipAnchorBoostScore([]models.ShortFormClipAnchor{
		{ClipViews: 2900000, MatchConfidence: 0.91},
	})
	if boost <= 0.35 || boost > 1.0 {
		t.Fatalf("expected bounded positive boost score in (0.35, 1.0], got %f", boost)
	}

	if _, ok := utils.FindInternalRoutePolicy(http.MethodPost, "/content-items/:id/clip-anchors"); !ok {
		t.Fatalf("expected POST /content-items/:id/clip-anchors policy to be registered")
	}
	if _, ok := utils.FindInternalRoutePolicy(http.MethodGet, "/content-items/:id/clip-anchors"); !ok {
		t.Fatalf("expected GET /content-items/:id/clip-anchors policy to be registered")
	}
}
