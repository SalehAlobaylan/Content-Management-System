package controllers

import (
	"net/http"
	"testing"

	"content-management-system/src/models"
	"content-management-system/src/utils"
)

func TestSourceTypeRedditRegistered(t *testing.T) {
	if models.SourceTypeReddit != "REDDIT" {
		t.Fatalf("expected REDDIT, got %q", models.SourceTypeReddit)
	}
	found := false
	for _, st := range models.NewsSourceTypes {
		if st == models.SourceTypeReddit {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("SourceTypeReddit must be included in NewsSourceTypes")
	}
}

func TestExternalProviderInternalPoliciesAuthorizeAggregation(t *testing.T) {
	checks := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/ai-spend/events"},
		{http.MethodGet, "/ai-spend/allowance"},
		{http.MethodGet, "/external-providers/policy"},
		{http.MethodPost, "/external-providers/health"},
	}
	for _, chk := range checks {
		p, ok := utils.FindInternalRoutePolicy(chk.method, chk.path)
		if !ok {
			t.Fatalf("missing internal policy for %s %s", chk.method, chk.path)
		}
		if !p.Allows(utils.MachinePrincipalAggregation) {
			t.Fatalf("policy %s %s must allow aggregation principal", chk.method, chk.path)
		}
		if p.Allows(utils.MachinePrincipalIAM) {
			t.Fatalf("policy %s %s must not allow IAM principal", chk.method, chk.path)
		}
	}
}

func TestDefaultExternalProviderPolicyFailSafeDefaults(t *testing.T) {
	p := models.DefaultExternalProviderPolicy("tenant-a", "reddit.subreddit_posts")
	if !p.Tier0Enabled || !p.Tier3OfficialEnabled {
		t.Fatalf("expected Tier 0 and Tier 3 enabled by default, got %+v", p)
	}
	if p.Tier1FreeEnabled || p.Tier2PaidEnabled {
		t.Fatalf("expected Tier 1 and Tier 2 disabled by default, got %+v", p)
	}
	if p.Version != 1 || p.DailyFreeSoftCap != 180 {
		t.Fatalf("unexpected default version/cap: %+v", p)
	}
	if !models.IsValidExternalCapability("reddit.subreddit_posts") {
		t.Fatal("reddit.subreddit_posts should be valid")
	}
	if models.IsValidExternalCapability("arbitrary.unregistered") {
		t.Fatal("unregistered capability must be rejected")
	}
}

func TestResolveExternalDataPriceZeroChargeAndSettledCost(t *testing.T) {
	priceRow := &models.AIPriceBook{
		ID:         7,
		SpendClass: "external_data",
		Provider:   "monid:litescrape",
		UnitUSD:    0.00015,
	}

	// 1. Non-2xx or empty response settled at $0.00 (proven free, not unpriced).
	_, cost, unpriced := resolveExternalDataPrice(aiSpendEventInput{
		SpendClass: "external_data",
		Provider:   "monid:litescrape",
		Units:      map[string]any{"calls": float64(1), "settled_zero": float64(1)},
	}, priceRow)
	if cost != 0 || unpriced {
		t.Fatalf("expected proven zero cost, got cost=%v unpriced=%v", cost, unpriced)
	}

	// 2. Cache hit still resolves baseline cost so caller records AvoidedCostUSD before zeroing CostUSD.
	_, cost, unpriced = resolveExternalDataPrice(aiSpendEventInput{
		SpendClass: "external_data",
		Provider:   "monid:litescrape",
		Cached:     true,
		Units:      map[string]any{"calls": float64(2), "settled_zero": float64(1)},
	}, priceRow)
	if cost <= 0 || unpriced {
		t.Fatalf("expected positive avoided baseline cost on cache hit, got cost=%v unpriced=%v", cost, unpriced)
	}

	// 3. Explicit raw-envelope settled_cost_usd takes precedence.
	_, cost, unpriced = resolveExternalDataPrice(aiSpendEventInput{
		SpendClass: "external_data",
		Provider:   "monid:litescrape",
		Units:      map[string]any{"calls": float64(1), "settled_cost_usd": float64(0.00042)},
	}, priceRow)
	if cost != 0.00042 || unpriced {
		t.Fatalf("expected exact settled_cost_usd=0.00042, got cost=%v unpriced=%v", cost, unpriced)
	}

	// 4. Missing price row without settled_cost_usd stays explicitly unpriced.
	_, cost, unpriced = resolveExternalDataPrice(aiSpendEventInput{
		SpendClass: "external_data",
		Provider:   "monid:unknown",
		Units:      map[string]any{"calls": float64(1)},
	}, nil)
	if cost != 0 || !unpriced {
		t.Fatalf("expected unpriced=true when no price row or settled cost, got cost=%v unpriced=%v", cost, unpriced)
	}
}

func TestValidateUpdateExternalProviderPolicy(t *testing.T) {
	valid := updateExternalProviderPolicyRequest{
		ExpectedVersion:      1,
		Tier0Enabled:         true,
		Tier1FreeEnabled:     true,
		Tier2PaidEnabled:     false,
		Tier3OfficialEnabled: true,
		PinnedAdapters:       []string{"monid:sft:/free/reddit/subreddit-posts"},
		MaxCostPerCallUSD:    "0.0025",
		DailyFreeSoftCap:     180,
		RawCacheTTLSec:       1800,
		BreakerFailThreshold: 5,
		BreakerCooldownSec:   300,
	}
	costNorm, pinned, err := validateUpdateExternalProviderPolicy(valid)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if costNorm != "0.002500000000" {
		t.Fatalf("expected 12-decimal normalized cost, got %q", costNorm)
	}
	if string(pinned) != `["monid:sft:/free/reddit/subreddit-posts"]` {
		t.Fatalf("unexpected pinned json: %s", string(pinned))
	}

	badCost := valid
	badCost.MaxCostPerCallUSD = "-0.01"
	if _, _, err := validateUpdateExternalProviderPolicy(badCost); err == nil {
		t.Fatal("negative max_cost_per_call_usd must fail validation")
	}

	badVersion := valid
	badVersion.ExpectedVersion = 0
	if _, _, err := validateUpdateExternalProviderPolicy(badVersion); err == nil {
		t.Fatal("expected_version < 1 must fail validation")
	}
}

func TestComputeAdapterHealthView(t *testing.T) {
	v := computeAdapterHealthView(models.ExternalAdapterHealthRollup{
		CallsTotal:        10,
		CallsOK:           6,
		CallsEmpty:        2,
		CallsRateLimited:  1,
		CallsSchemaDrift:  1,
		SettledCostUSD:    "0.003000000000",
		ReadyItemsYielded: 3,
	})
	if v.ZeroYieldRate != 0.2 || v.ErrorRate != 0.1 || v.DriftRate != 0.1 {
		t.Fatalf("unexpected rates: %+v", v)
	}
	if v.USDPerReadyItem == nil || *v.USDPerReadyItem != 0.001 {
		t.Fatalf("expected usd_per_ready_item=0.001, got %v", v.USDPerReadyItem)
	}
}
