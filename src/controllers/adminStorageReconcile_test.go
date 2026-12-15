package controllers

import (
	"bytes"
	"content-management-system/src/utils"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"gorm.io/datatypes"
)

func TestExtractStorageRefFromURL(t *testing.T) {
	tiers := []aggStorageTierInventory{
		{Tier: "primary", Bucket: "wahb-local", PublicURL: "http://127.0.0.1:59000/wahb-local"},
		{Tier: "cold", Bucket: "wahb-cold", PublicURL: "https://cold.example.com/wahb-cold/"},
	}

	cases := []struct {
		name     string
		raw      string
		wantTier string
		wantKey  string
		wantOK   bool
	}{
		{
			name:     "primary object with query string",
			raw:      "http://127.0.0.1:59000/wahb-local/content/abc/processed.mp4?v=2#frag",
			wantTier: "primary",
			wantKey:  "content/abc/processed.mp4",
			wantOK:   true,
		},
		{
			name:     "cold object with url-encoded path",
			raw:      "https://cold.example.com/wahb-cold/content/abc/audio%20128k.m4a",
			wantTier: "cold",
			wantKey:  "content/abc/audio 128k.m4a",
			wantOK:   true,
		},
		{
			name:   "external news image ignored",
			raw:    "https://cdn.reuters.com/images/story.jpg",
			wantOK: false,
		},
		{
			name:   "prefix without trailing slash ignored",
			raw:    "http://127.0.0.1:59000/wahb-local-other/content/abc/processed.mp4",
			wantOK: false,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			tier, key, ok := extractStorageRefFromURL(tc.raw, tiers)
			if ok != tc.wantOK || tier != tc.wantTier || key != tc.wantKey {
				t.Fatalf("extractStorageRefFromURL(%q) = (%q, %q, %v), want (%q, %q, %v)",
					tc.raw, tier, key, ok, tc.wantTier, tc.wantKey, tc.wantOK)
			}
		})
	}
}

func TestExtractURLsFromRenditions(t *testing.T) {
	raw := datatypes.JSON([]byte(`{
		"items": [
			{"url": "http://127.0.0.1:59000/wahb-local/content/a/audio-128k.m4a"},
			{"playback_url": "http://127.0.0.1:59000/wahb-local/content/a/hls/master.m3u8", "nested": {"progressive_url": "http://127.0.0.1:59000/wahb-local/content/a/fallback.mp4"}}
		]
	}`))
	urls := extractURLsFromRenditions(raw)
	if len(urls) != 3 {
		t.Fatalf("expected 3 extracted rendition URLs, got %d (%v)", len(urls), urls)
	}
}

func TestReconcileAndQuarantineFailClosedOnIncompleteInventory(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, _ := newMockGorm(t)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/internal/storage/inventory" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"complete":false,"tiers":[],"scanned_object_count":0,"cold_enabled":false}`))
	}))
	defer server.Close()

	t.Setenv("AGGREGATION_BASE_URL", server.URL)
	t.Setenv("AGGREGATION_CMS_SERVICE_TOKEN", "reconcile-test-token")

	run := func(handler gin.HandlerFunc, body string) int {
		router := gin.New()
		router.POST("/test", func(c *gin.Context) {
			c.Set("db", db)
			c.Set(utils.AdminPrincipalContextKey, utils.AdminPrincipal{
				TenantID: "default",
				Email:    "admin@example.com",
				Role:     "admin",
			})
			handler(c)
		})
		w := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodPost, "/test", bytes.NewBufferString(body))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(w, req)
		return w.Code
	}

	if code := run(ReconcileStorage, ""); code != http.StatusBadGateway {
		t.Fatalf("ReconcileStorage with incomplete inventory = %d, want 502", code)
	}
	if code := run(QuarantineMissingStorageItems, `{"dry_run":false}`); code != http.StatusBadGateway {
		t.Fatalf("QuarantineMissingStorageItems with incomplete inventory = %d, want 502", code)
	}
}
