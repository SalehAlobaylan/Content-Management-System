package controllers

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"content-management-system/src/models"
	"content-management-system/src/supply"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

type remoteProviderCapability struct {
	Ready            bool   `json:"ready"`
	Reason           string `json:"reason,omitempty"`
	NativeReady      bool   `json:"native_ready"`
	NativeLabel      string `json:"native_label,omitempty"`
	OfficialAPIReady bool   `json:"official_api_ready"`
	OfficialAPILabel string `json:"official_api_label,omitempty"`
	MonidCapability  string `json:"monid_capability,omitempty"`
}

type remoteCapabilitiesSnapshot struct {
	CheckedAt       string                              `json:"checked_at"`
	MonidConfigured bool                                `json:"monid_configured"`
	Providers       map[string]remoteProviderCapability `json:"providers"`
}

// PullingRouteInfo describes the resolved pulling origin, fallback chain, and
// 24h adapter telemetry for one source type in the current environment.
type PullingRouteInfo struct {
	SourceType         string   `json:"source_type"`
	Label              string   `json:"label"`
	Category           string   `json:"category"` // news | media | dual
	Ready              bool     `json:"ready"`
	PrimaryOriginCode  string   `json:"primary_origin_code"` // native | monid_t1_free | monid_t2_paid | official_api | enrichment | not_configured
	PrimaryOriginLabel string   `json:"primary_origin_label"`
	FallbackChain      []string `json:"fallback_chain"`
	MonidCapability    string   `json:"monid_capability,omitempty"`
	Tier1FreeEnabled   bool     `json:"tier1_free_enabled"`
	Tier2PaidEnabled   bool     `json:"tier2_paid_enabled"`
	Calls24h           int64    `json:"calls_24h"`
	OK24h              int64    `json:"ok_24h"`
	SettledCost24hUSD  string   `json:"settled_cost_24h_usd"`
	BlockerReason      string   `json:"blocker_reason,omitempty"`
}

type capabilityHealth24h struct {
	CallsTotal     int64
	CallsOK        int64
	SettledCostUSD float64
}

func fetchAggregationCapabilitiesSnapshot(c *gin.Context) remoteCapabilitiesSnapshot {
	snap := remoteCapabilitiesSnapshot{
		CheckedAt: time.Now().UTC().Format(time.RFC3339),
		Providers: map[string]remoteProviderCapability{},
	}
	base := strings.TrimRight(os.Getenv("AGGREGATION_BASE_URL"), "/")
	if base == "" {
		return snap
	}
	req, err := http.NewRequestWithContext(c.Request.Context(), http.MethodGet, base+"/internal/source-capabilities", nil)
	if err != nil {
		return snap
	}
	req.Header.Set("Authorization", "Bearer "+aggregationInternalServiceToken())
	resp, err := (&http.Client{Timeout: 4 * time.Second}).Do(req)
	if err != nil {
		return snap
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return snap
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 32*1024+1))
	if err != nil || len(raw) > 32*1024 {
		return snap
	}
	_ = json.Unmarshal(raw, &snap)
	if snap.Providers == nil {
		snap.Providers = map[string]remoteProviderCapability{}
	}
	return snap
}

// ResolvePullingRoute computes the human-readable pulling origin and ordered
// fallback chain for a source type from live capabilities + CMS policy.
func ResolvePullingRoute(
	sourceType string,
	cap remoteProviderCapability,
	policy *models.ExternalProviderPolicy,
	monidConfigured bool,
) PullingRouteInfo {
	st := strings.ToUpper(strings.TrimSpace(sourceType))
	meta := map[string]struct{ label, category, defaultCap string }{
		"RSS":      {"RSS Feed", "news", ""},
		"WEBSITE":  {"Website", "news", "web.extract"},
		"PODCAST":  {"Podcast RSS", "media", ""},
		"YOUTUBE":  {"YouTube", "media", "youtube.channel_videos"},
		"TWITTER":  {"Twitter / X", "news", "x.user_tweets"},
		"TELEGRAM": {"Telegram", "dual", "telegram.channel_posts"},
		"REDDIT":   {"Reddit", "news", "reddit.subreddit_posts"},
	}[st]

	monidCap := cap.MonidCapability
	if monidCap == "" {
		monidCap = meta.defaultCap
	}
	tier1 := policy != nil && policy.Tier1FreeEnabled && monidConfigured
	tier2 := policy != nil && policy.Tier2PaidEnabled && monidConfigured

	info := PullingRouteInfo{
		SourceType:        st,
		Label:             meta.label,
		Category:          meta.category,
		MonidCapability:   monidCap,
		Tier1FreeEnabled:  policy != nil && policy.Tier1FreeEnabled,
		Tier2PaidEnabled:  policy != nil && policy.Tier2PaidEnabled,
		FallbackChain:     []string{},
		SettledCost24hUSD: "0.000000000000",
	}

	switch st {
	case "RSS":
		info.Ready = true
		info.PrimaryOriginCode = "native"
		info.PrimaryOriginLabel = "Direct RSS/Atom"
		info.FallbackChain = []string{"Tier 0: Direct RSS/Atom"}
	case "PODCAST":
		info.Ready = true
		info.PrimaryOriginCode = "native"
		info.PrimaryOriginLabel = "Direct Podcast RSS"
		info.FallbackChain = []string{"Tier 0: Direct Podcast RSS"}
	case "YOUTUBE":
		info.Ready = true
		if cap.OfficialAPIReady {
			info.PrimaryOriginCode = "official_api"
			info.PrimaryOriginLabel = "YouTube Data API v3"
			info.FallbackChain = append(info.FallbackChain, "Tier 3: YouTube Data API v3")
		} else {
			info.PrimaryOriginCode = "native"
			info.PrimaryOriginLabel = "YouTube RSS + yt-dlp"
		}
		info.FallbackChain = append(info.FallbackChain, "Tier 0: YouTube RSS + yt-dlp")
		if tier1 {
			info.FallbackChain = append(info.FallbackChain, "Tier 1: Monid Free (sft)")
		}
		if tier2 {
			info.FallbackChain = append(info.FallbackChain, "Tier 2: Monid Paid")
		}
	case "WEBSITE":
		if cap.NativeReady {
			info.Ready = true
			info.PrimaryOriginCode = "enrichment"
			info.PrimaryOriginLabel = "Scrapling (Enrichment)"
			info.FallbackChain = append(info.FallbackChain, "Tier 0: Scrapling (Enrichment)")
		}
		if tier1 {
			info.FallbackChain = append(info.FallbackChain, "Tier 1: Monid Free")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t1_free"
				info.PrimaryOriginLabel = "Monid Tier 1 (Free)"
			}
		}
		if tier2 {
			info.FallbackChain = append(info.FallbackChain, "Tier 2: Monid Paid")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t2_paid"
				info.PrimaryOriginLabel = "Monid Tier 2 (Paid)"
			}
		}
		if !info.Ready {
			info.PrimaryOriginCode = "not_configured"
			info.PrimaryOriginLabel = "Not Configured"
			info.BlockerReason = firstNonEmpty(cap.Reason, "enrichment_unavailable")
		}
	case "TWITTER":
		if cap.OfficialAPIReady {
			info.Ready = true
			info.PrimaryOriginCode = "official_api"
			info.PrimaryOriginLabel = "X API v2"
			info.FallbackChain = append(info.FallbackChain, "Tier 3: X API v2")
		} else if cap.NativeReady {
			info.Ready = true
			info.PrimaryOriginCode = "enrichment"
			info.PrimaryOriginLabel = "Enrichment X Scraper"
			info.FallbackChain = append(info.FallbackChain, "Tier 0: Enrichment X Scraper")
		}
		if tier1 {
			info.FallbackChain = append(info.FallbackChain, "Tier 1: Monid Free")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t1_free"
				info.PrimaryOriginLabel = "Monid Tier 1 (Free)"
			}
		}
		if tier2 {
			info.FallbackChain = append(info.FallbackChain, "Tier 2: Monid Paid")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t2_paid"
				info.PrimaryOriginLabel = "Monid Tier 2 (Paid)"
			}
		}
		if !info.Ready {
			info.PrimaryOriginCode = "not_configured"
			info.PrimaryOriginLabel = "Not Configured"
			info.BlockerReason = firstNonEmpty(cap.Reason, "twitter_not_configured")
		}
	case "TELEGRAM":
		if cap.NativeReady {
			info.Ready = true
			info.PrimaryOriginCode = "native"
			info.PrimaryOriginLabel = "Telegram MTProto"
			info.FallbackChain = append(info.FallbackChain, "Tier 0: Telegram MTProto")
		}
		if tier1 {
			info.FallbackChain = append(info.FallbackChain, "Tier 1: Monid Free")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t1_free"
				info.PrimaryOriginLabel = "Monid Tier 1 (Free)"
			}
		}
		if tier2 {
			info.FallbackChain = append(info.FallbackChain, "Tier 2: Monid Paid")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t2_paid"
				info.PrimaryOriginLabel = "Monid Tier 2 (Paid)"
			}
		}
		if !info.Ready {
			info.PrimaryOriginCode = "not_configured"
			info.PrimaryOriginLabel = "Not Configured"
			info.BlockerReason = firstNonEmpty(cap.Reason, "telegram_not_configured")
		}
	case "REDDIT":
		if cap.OfficialAPIReady {
			info.Ready = true
			info.PrimaryOriginCode = "official_api"
			info.PrimaryOriginLabel = "Reddit OAuth API"
			info.FallbackChain = append(info.FallbackChain, "Tier 3: Reddit OAuth API")
		}
		if tier1 {
			info.FallbackChain = append(info.FallbackChain, "Tier 1: Monid Free (sft)")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t1_free"
				info.PrimaryOriginLabel = "Monid Tier 1 (Free)"
			}
		}
		if tier2 {
			info.FallbackChain = append(info.FallbackChain, "Tier 2: Monid Paid")
			if !info.Ready {
				info.Ready = true
				info.PrimaryOriginCode = "monid_t2_paid"
				info.PrimaryOriginLabel = "Monid Tier 2 (Paid)"
			}
		}
		if !info.Ready {
			info.PrimaryOriginCode = "not_configured"
			info.PrimaryOriginLabel = "Needs Monid T1 or OAuth"
			if !monidConfigured {
				info.BlockerReason = "monid_key_missing"
			} else {
				info.BlockerReason = "enable_monid_tier1_for_reddit"
			}
		}
	default:
		info.PrimaryOriginCode = "not_configured"
		info.PrimaryOriginLabel = "Unknown"
	}

	return info
}

// GetSourcesPullingEnvironment handles GET /admin/sources/pulling-environment.
func GetSourcesPullingEnvironment(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB).WithContext(c.Request.Context())
	now := time.Now().UTC()

	caps := fetchAggregationCapabilitiesSnapshot(c)

	policiesByCap := map[string]*models.ExternalProviderPolicy{}
	if db.Migrator().HasTable(&models.ExternalProviderPolicy{}) {
		var policies []models.ExternalProviderPolicy
		if err := db.Where("tenant_id = ?", principal.TenantID).Find(&policies).Error; err == nil {
			for i := range policies {
				p := policies[i]
				policiesByCap[p.Capability] = &p
			}
		}
	}

	healthByCap := map[string]capabilityHealth24h{}
	if db.Migrator().HasTable(&models.ExternalAdapterHealthRollup{}) {
		since := now.Add(-24 * time.Hour)
		var rows []struct {
			Capability     string
			CallsTotal     int64
			CallsOK        int64
			SettledCostUSD float64
		}
		if err := db.Model(&models.ExternalAdapterHealthRollup{}).
			Select("capability, COALESCE(SUM(calls_total), 0) AS calls_total, COALESCE(SUM(calls_ok), 0) AS calls_ok, COALESCE(SUM(settled_cost_usd::double precision), 0) AS settled_cost_usd").
			Where("tenant_id = ? AND window_start >= ?", principal.TenantID, since).
			Group("capability").
			Scan(&rows).Error; err == nil {
			for _, r := range rows {
				healthByCap[r.Capability] = capabilityHealth24h{
					CallsTotal:     r.CallsTotal,
					CallsOK:        r.CallsOK,
					SettledCostUSD: r.SettledCostUSD,
				}
			}
		}
	}

	order := []string{"RSS", "WEBSITE", "REDDIT", "TWITTER", "TELEGRAM", "YOUTUBE", "PODCAST"}
	routes := make([]PullingRouteInfo, 0, len(order))
	for _, st := range order {
		capInfo := caps.Providers[st]
		defaultCap := ""
		switch st {
		case "WEBSITE":
			defaultCap = "web.extract"
		case "REDDIT":
			defaultCap = "reddit.subreddit_posts"
		case "TWITTER":
			defaultCap = "x.user_tweets"
		case "TELEGRAM":
			defaultCap = "telegram.channel_posts"
		case "YOUTUBE":
			defaultCap = "youtube.channel_videos"
		}
		capKey := firstNonEmpty(capInfo.MonidCapability, defaultCap)
		var pol *models.ExternalProviderPolicy
		if capKey != "" {
			if existing, ok := policiesByCap[capKey]; ok {
				pol = existing
			} else {
				def := models.DefaultExternalProviderPolicy(principal.TenantID, capKey)
				pol = &def
			}
		}
		route := ResolvePullingRoute(st, capInfo, pol, caps.MonidConfigured)
		if capKey != "" {
			if h, ok := healthByCap[capKey]; ok {
				route.Calls24h = h.CallsTotal
				route.OK24h = h.CallsOK
				route.SettledCost24hUSD = fmt.Sprintf("%.12f", h.SettledCostUSD)
			}
		}
		routes = append(routes, route)
	}

	budget, err := supply.InspectTenantSourceRunBudget(db, principal.TenantID, now)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to inspect source-run budget", "code": "BUDGET_INSPECT_FAILED"})
		return
	}

	c.Header("Cache-Control", "no-store")
	c.JSON(http.StatusOK, gin.H{
		"environment":     os.Getenv("WAHB_ENVIRONMENT_ID"),
		"tenant_id":       principal.TenantID,
		"monid_configured": caps.MonidConfigured,
		"scheduler_ready": supply.SourceRunSchedulerHealthy(now),
		"budget":          budget,
		"routes":          routes,
		"checked_at":      now.Format(time.RFC3339),
	})
}

// ReconcileStalePullingBudget handles POST /admin/sources/pulling-budget/reconcile.
func ReconcileStalePullingBudget(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB).WithContext(c.Request.Context())
	res, err := supply.SettleStaleReservedBudgets(db, principal.TenantID, time.Now().UTC())
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"message": "Failed to reconcile stale pulling budget", "code": "BUDGET_RECONCILE_FAILED"})
		return
	}
	c.JSON(http.StatusOK, res)
}
