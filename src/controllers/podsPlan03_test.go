package controllers

import (
	"net/http"
	"testing"

	"content-management-system/src/intelligence"
	"content-management-system/src/models"
	"content-management-system/src/utils"
)

func TestPodsPlan03MediaIntelligenceConfigPatchAndSanitize(t *testing.T) {
	base := models.DefaultMediaIntelligenceConfig("default")
	if base.OutlierPriorWeight != 0.0 || base.OutlierPriorK != 1.5 || base.OutlierMinSampleSize != 5 {
		t.Fatalf("unexpected safe defaults: weight=%v k=%v minSample=%d", base.OutlierPriorWeight, base.OutlierPriorK, base.OutlierMinSampleSize)
	}

	w := 0.2
	k := 2.0
	n := 8
	patched := applyMediaIntelligenceConfigPatch(base, mediaIntelligenceConfigPatch{
		OutlierPriorWeight:   &w,
		OutlierPriorK:        &k,
		OutlierMinSampleSize: &n,
	})
	sanitized := intelligence.SanitizeConfig(patched)
	if sanitized.OutlierPriorWeight != 0.2 || sanitized.OutlierPriorK != 2.0 || sanitized.OutlierMinSampleSize != 8 {
		t.Fatalf("unexpected sanitized values: %+v", sanitized)
	}

	// Out-of-range values clamp safely.
	tooHigh := 9.5
	tooLowSample := 1
	clamped := intelligence.SanitizeConfig(applyMediaIntelligenceConfigPatch(base, mediaIntelligenceConfigPatch{
		OutlierPriorWeight:   &tooHigh,
		OutlierMinSampleSize: &tooLowSample,
	}))
	if clamped.OutlierPriorWeight > 0.5 || clamped.OutlierMinSampleSize < 3 {
		t.Fatalf("expected clamped bounds, got weight=%v minSample=%d", clamped.OutlierPriorWeight, clamped.OutlierMinSampleSize)
	}
}

func TestPodsPlan03ChapterHookTypeValidation(t *testing.T) {
	valid := []string{"result_first", "question", "story", "contrarian", "insight", "transition_weak"}
	for _, ht := range valid {
		if !models.IsValidChapterHookType(ht) {
			t.Fatalf("expected %q to be valid hook_type", ht)
		}
	}
	if models.IsValidChapterHookType("clickbait") || models.IsValidChapterHookType("") {
		t.Fatalf("invalid hook types must be rejected")
	}
}

func TestPodsPlan03UpstreamSignalInternalPolicyAuthorized(t *testing.T) {
	policies := utils.InternalRoutePolicies()
	found := false
	for _, p := range policies {
		if p.Method == http.MethodPut && p.Path == "/content-items/:id/upstream-signal" {
			found = true
			allowed := false
			for _, principal := range p.Principals {
				if principal == utils.MachinePrincipalAggregation {
					allowed = true
				}
			}
			if !allowed {
				t.Fatalf("expected MachinePrincipalAggregation allowed on PUT /content-items/:id/upstream-signal")
			}
		}
	}
	if !found {
		t.Fatalf("missing internal policy for PUT /content-items/:id/upstream-signal")
	}
}

func TestPodsPlan03OutlierPriorBoostsAtomizationPriority(t *testing.T) {
	mult := 6.5
	sig := &models.MediaUpstreamSignal{
		SampleSize:        15,
		OutlierMultiplier: &mult,
	}
	prior := intelligence.OutlierPriorScore(sig, 1.5, 5)
	if prior <= 0.4 || prior >= 1.0 {
		t.Fatalf("expected bounded positive prior for 6.5x outlier, got %v", prior)
	}
	smallSig := &models.MediaUpstreamSignal{
		SampleSize:        3,
		OutlierMultiplier: &mult,
	}
	if got := intelligence.OutlierPriorScore(smallSig, 1.5, 5); got != 0 {
		t.Fatalf("expected 0 prior for sample_size < 5, got %v", got)
	}
}
