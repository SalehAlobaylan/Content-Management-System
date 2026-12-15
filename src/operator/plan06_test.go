package operator

import (
	"encoding/json"
	"errors"
	"sort"
	"strings"
	"testing"
	"time"

	"content-management-system/src/accesssnapshot"
	"content-management-system/src/operator/collectors"
)

func fullAdminSnapshot() AccessSnapshot {
	return accesssnapshot.Snapshot{
		UserID:        "admin-1",
		TenantID:      "tenant-a",
		AccessVersion: "v1",
		Permissions: []string{
			"economics:read",
			"news:read",
			"media:read",
			"feeds:read",
			"sources:read",
			"content:read",
			"pipeline:read",
			"retention:read",
			"topics:read",
			"system:read",
			"moderation:read",
		},
	}
}

func TestProgressiveHydration20QuestionsENARReductionAndRecall(t *testing.T) {
	type questionCase struct {
		question    string
		routeDomain string
		mustInclude string
	}

	cases := []questionCase{
		// 10 English multi-domain questions
		{"Why did YouTube source yield 0 items with 429 rate limit and fallback disabled?", "", "external_providers.adapter_health"},
		{"What is our LLM spend and budget utilization over pace today?", "", "ai_economics.spend_and_budgets"},
		{"Why are news story slides missing featured articles in circulation?", "", "news_circulation.slide_health"},
		{"Which podcast episodes have missed admissions or playback failures?", "", "media_circulation.supply_continuity"},
		{"Why are long media chapters below 270 seconds stuck in atomization review?", "", "atomization.chapter_pipeline"},
		{"Is the pods feed integrity guard suppressing any episodes?", "", "feed_integrity.snapshot_guards"},
		{"Are there open real experience incidents for buffering or p95 latency?", "", "real_experience.probe_telemetry"},
		{"Which RSS and Reddit sources failed to fetch on the last backfill?", "", "sources.ingestion_health"},
		{"How many near duplicate redundancy pairs are waiting for hygiene?", "", "redundancy.dedupe_hygiene"},
		{"Why is the BullMQ pipeline queue backlog growing with failed jobs?", "", "pipeline.queue_workers"},
		// 10 Arabic multi-domain questions
		{"لماذا أعاد المحول الخارجي صفر عناصر مع حد الطلبات؟", "", "external_providers.adapter_health"},
		{"ما هو حجم الإنفاق والميزانية الحالية لنماذج الذكاء الاصطناعي؟", "", "ai_economics.spend_and_budgets"},
		{"ما حالة تداول الأخبار وشرائح القصة اليوم؟", "", "news_circulation.slide_health"},
		{"هل هناك مشاكل في توريد الحلقات أو تشغيل البودكاست؟", "", "media_circulation.supply_continuity"},
		{"ما حالة تجزئة الفصول والتفريغ للمقاطع الطويلة؟", "", "atomization.chapter_pipeline"},
		{"هل هناك مشكلة في سلامة الخلاصة أو ظهور المحتوى؟", "", "feed_integrity.snapshot_guards"},
		{"ما حالة تجربة المستخدم وزمن الاستجابة؟", "", "real_experience.probe_telemetry"},
		{"ما هي حالة المصادر وفشل الجلب من يوتيوب وريديت؟", "", "sources.ingestion_health"},
		{"ما هي حالة المواضيع الرائجة والنبض الاجتماعي والتفضيلات؟", "", "topics_preferences.interest_graph"},
		{"هل هناك أعطال في صحة النظام أو قاعدة البيانات وريديس؟", "", "system_health.service_readiness"},
	}

	registry := DefaultCollectorRegistry()
	snapshot := fullAdminSnapshot()
	reductions := make([]float64, 0, len(cases))

	for idx, tc := range cases {
		res := HydrateCollectors(HydrationRequest{
			Question:    tc.question,
			RouteDomain: tc.routeDomain,
			Snapshot:    snapshot,
		}, registry)

		if len(res.Selected) == 0 || len(res.Selected) > DefaultMaxHydratedCollectors {
			t.Fatalf("case %d (%q): expected 1..%d collectors, got %d", idx, tc.question, DefaultMaxHydratedCollectors, len(res.Selected))
		}
		found := false
		for _, key := range res.SelectedKeys {
			if key == tc.mustInclude {
				found = true
				break
			}
		}
		if !found {
			t.Fatalf("case %d (%q): expected collector %q in %v", idx, tc.question, tc.mustInclude, res.SelectedKeys)
		}
		reductions = append(reductions, res.TokenReductionRatio)
	}

	sort.Float64s(reductions)
	median := reductions[len(reductions)/2]
	if median < 0.40 {
		t.Fatalf("expected median packet token reduction >= 0.40, got %.4f", median)
	}
}

func TestProgressiveHydrationRBACIsolation(t *testing.T) {
	restricted := accesssnapshot.Snapshot{
		UserID:        "viewer-1",
		TenantID:      "tenant-a",
		AccessVersion: "v1",
		Permissions:   []string{"content:read"},
	}
	res := HydrateCollectors(HydrationRequest{
		Question:    "Show me external adapter spend, LLM budget, pipeline queue backlog, and moderation reports",
		RouteDomain: "ai_economics",
		Snapshot:    restricted,
	}, DefaultCollectorRegistry())

	if res.FilteredOutByRBAC == 0 {
		t.Fatalf("expected RBAC to filter out unauthorized collectors")
	}
	for _, desc := range res.Selected {
		for _, perm := range desc.RequiredPermissions {
			if perm != "content:read" {
				t.Fatalf("unauthorized collector %q (requires %q) leaked into selected_collectors", desc.Key, perm)
			}
		}
	}
	if len(res.SelectedKeys) != 1 || res.SelectedKeys[0] != "redundancy.dedupe_hygiene" {
		t.Fatalf("expected only content:read collector redundancy.dedupe_hygiene, got %v", res.SelectedKeys)
	}
}

func TestHonestZeroVsUnavailableCostEstimate(t *testing.T) {
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)

	// 1. Proven-free action -> exact "$0.000000000000", nil unavailable_reason
	freeEst := EstimatePlanCost(nil, "tenant-a", "feed_integrity.refresh_snapshot", []string{"snap-1"}, now)
	if freeEst.EstimationBasis != EstimationBasisExact {
		t.Fatalf("expected proven-free basis %q, got %q", EstimationBasisExact, freeEst.EstimationBasis)
	}
	if freeEst.UnavailableReason != nil {
		t.Fatalf("expected nil unavailable_reason for proven-free action, got %q", *freeEst.UnavailableReason)
	}
	if freeEst.EstimatedTotalUSD == nil || *freeEst.EstimatedTotalUSD != "0.000000000000" {
		t.Fatalf("expected exact 0.000000000000 total USD, got %v", freeEst.EstimatedTotalUSD)
	}
	if freeEst.EstimateDigest == "" {
		t.Fatalf("expected non-empty estimate_digest")
	}

	// 2. Unpriced expensive action (no DB price book) -> unavailable, nil USD fields (NEVER $0.00)
	unpricedEst := EstimatePlanCost(nil, "tenant-a", "discovery.profile_sweep", []string{"profile-1", "profile-2"}, now)
	if unpricedEst.EstimationBasis != EstimationBasisUnavailable {
		t.Fatalf("expected unavailable basis, got %q", unpricedEst.EstimationBasis)
	}
	if unpricedEst.UnavailableReason == nil || strings.TrimSpace(*unpricedEst.UnavailableReason) == "" {
		t.Fatalf("expected explicit unavailable_reason")
	}
	if unpricedEst.EstimatedTotalUSD != nil || unpricedEst.EstimatedExternalUSD != nil || unpricedEst.EstimatedLLMUSD != nil {
		t.Fatalf("unpriced action must have nil USD fields, never $0.00")
	}
}

func TestSignedPlanEstimateDigestBindingTamperAndStaleness(t *testing.T) {
	key := []byte("this-is-a-test-only-plan-signing-key-123")
	now := time.Date(2026, time.December, 15, 12, 0, 0, 0, time.UTC)

	est1 := EstimatePlanCost(nil, "tenant-a", "feed_integrity.refresh_snapshot", []string{"target-1"}, now)
	plan := CanonicalPlan{
		SchemaVersion:       ContractVersion,
		PlanID:              "plan-est-1",
		TenantID:            "tenant-a",
		ActorID:             "admin-a",
		ToolKey:             "feed_integrity.refresh_snapshot",
		ToolVersion:         "v1",
		TargetIDs:           []string{"target-1"},
		NormalizedArguments: map[string]any{"target": "target-1"},
		EvidenceIDs:         []string{"ev-1"},
		EvidenceFingerprint: "fp-1",
		AccessVersion:       "v1",
		RiskTier:            RiskRoutine,
		Cancellation:        "before_start",
		Rollback:            "none",
		Contingencies:       []string{"retry"},
		EstimateDigest:      est1.EstimateDigest,
	}

	digest, sig, err := SignCanonicalPlan(key, plan)
	if err != nil {
		t.Fatalf("SignCanonicalPlan failed: %v", err)
	}
	if err := VerifyCanonicalPlanSignature(key, plan, digest, sig); err != nil {
		t.Fatalf("VerifyCanonicalPlanSignature failed: %v", err)
	}

	// Tamper with EstimateDigest on the plan -> signature verification MUST fail
	tamperedPlan := plan
	tamperedPlan.EstimateDigest = strings.Repeat("a", 64)
	if err := VerifyCanonicalPlanSignature(key, tamperedPlan, digest, sig); err == nil {
		t.Fatalf("expected signature failure when estimate_digest is tampered")
	}

	// Tamper with EstimatedTotalUSD on stored estimate -> VerifyPlanEstimateFresh MUST fail
	tamperedEst := est1
	tamperedVal := "9.990000000000"
	tamperedEst.EstimatedTotalUSD = &tamperedVal
	if err := VerifyPlanEstimateFresh(tamperedEst, est1); err == nil || !errors.Is(err, ErrInvalidContract) {
		t.Fatalf("expected ErrInvalidContract when stored estimate payload is tampered, got %v", err)
	}

	// Underlying target count changes -> fresh estimate digest differs -> MUST return ErrEstimateStale
	freshEst := EstimatePlanCost(nil, "tenant-a", "feed_integrity.refresh_snapshot", []string{"target-1", "target-2"}, now.Add(30*time.Second))
	if err := VerifyPlanEstimateFresh(est1, freshEst); !errors.Is(err, ErrEstimateStale) {
		t.Fatalf("expected ErrEstimateStale when target count changes, got %v", err)
	}

	// Same targets 30s later -> still fresh
	sameFresh := EstimatePlanCost(nil, "tenant-a", "feed_integrity.refresh_snapshot", []string{"target-1"}, now.Add(30*time.Second))
	if err := VerifyPlanEstimateFresh(est1, sameFresh); err != nil {
		t.Fatalf("expected unchanged estimate to remain fresh, got %v", err)
	}
}

func TestReasonRequestPlan06MarshalsHydrationAndProvenance(t *testing.T) {
	req := ReasonRequest{
		SchemaVersion:      ContractVersion,
		InvestigationID:    "inv-1",
		ThreadID:           "thread-1",
		TaskKind:           IntentInvestigate,
		Language:           "en",
		Tier:               "fast",
		AdminMessage:       "Why did youtube yield 0 items?",
		SelectedCollectors: []string{"external_providers.adapter_health"},
		AdapterProvenance: &collectors.AdapterProvenanceReport{
			CollectorKey: "external_providers.adapter_health",
			Status:       "ok",
			WindowHours:  24,
			Entries: []collectors.AdapterProvenanceEntry{
				{
					Capability:         "youtube.channel_videos",
					AdapterID:          "yt-native",
					Tier:               0,
					ProvenanceCode:     collectors.ProvenanceTier0DegradedFallbackOff,
					CallsTotal:         4,
					CallsOK:            0,
					CallsEmpty:         0,
					CallsRateLimited:   4,
					CallsSchemaDrift:   0,
					CallsProviderErr:   0,
					CallsBudgetBlocked: 0,
					SettledCostUSD:     "0.000000000000",
					ReadyItemsYielded:  0,
					DeepLink:           "/platform/system-health?capability=youtube.channel_videos",
				},
			},
			DeepLinks: []string{"/platform/economics", "/platform/system-health"},
		},
	}

	raw, err := json.Marshal(req)
	if err != nil {
		t.Fatalf("marshal ReasonRequest: %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("unmarshal ReasonRequest: %v", err)
	}
	prov, ok := decoded["adapter_provenance"].(map[string]any)
	if !ok {
		t.Fatalf("expected adapter_provenance object in ReasonRequest JSON")
	}
	entries, ok := prov["entries"].([]any)
	if !ok || len(entries) != 1 {
		t.Fatalf("expected 1 adapter_provenance entry")
	}
	entry := entries[0].(map[string]any)
	for _, key := range []string{"calls_ok", "calls_provider_err", "provenance_code", "settled_cost_usd"} {
		if _, exists := entry[key]; !exists {
			t.Fatalf("missing expected key %q in serialized AdapterProvenanceEntry", key)
		}
	}
}
