package controllers

import (
	"math"
	"net/http"
	"testing"

	"content-management-system/src/models"
	"content-management-system/src/utils"
)

func strPtr(s string) *string { return &s }

func TestDecisionGovernanceSelfGradingExclusionAndBrierECE(t *testing.T) {
	obs := []models.DecisionCalibrationObservation{
		// Independent human-resolved correct predictions (p = 0.9 -> diff^2 = 0.01)
		{PredictedLabel: "publish", PredictedProb: 0.9, HumanLabel: strPtr("publish"), ExcludedSelfGraded: false},
		{PredictedLabel: "publish", PredictedProb: 0.9, HumanLabel: strPtr("publish"), ExcludedSelfGraded: false},
		// Independent human-resolved wrong prediction (p = 0.8 -> diff^2 = 0.64)
		{PredictedLabel: "publish", PredictedProb: 0.8, HumanLabel: strPtr("reject"), ExcludedSelfGraded: false},
		// Autopilot self-graded rows MUST be excluded even if they look perfect
		{PredictedLabel: "publish", PredictedProb: 1.0, HumanLabel: strPtr("publish"), ExcludedSelfGraded: true},
		{PredictedLabel: "publish", PredictedProb: 1.0, HumanLabel: strPtr("publish"), ExcludedSelfGraded: true},
		// Unresolved row ignored
		{PredictedLabel: "publish", PredictedProb: 0.95, HumanLabel: nil, ExcludedSelfGraded: false},
	}

	m := ComputeDecisionCalibrationMetrics(obs)
	if m.HumanSamples != 3 {
		t.Fatalf("expected 3 independent human samples, got %d", m.HumanSamples)
	}
	if m.ExcludedSelfGraded != 2 {
		t.Fatalf("expected 2 excluded self-graded rows, got %d", m.ExcludedSelfGraded)
	}
	wantBrier := (0.01 + 0.01 + 0.64) / 3.0
	if m.BrierScore == nil || math.Abs(*m.BrierScore-wantBrier) > 1e-3 {
		t.Fatalf("expected Brier ~%.4f, got %v", wantBrier, m.BrierScore)
	}
	if m.ECE == nil || *m.ECE <= 0 {
		t.Fatalf("expected positive ECE, got %v", m.ECE)
	}
	if m.ShadowAgreement == nil || math.Abs(*m.ShadowAgreement-(2.0/3.0)) > 1e-3 {
		t.Fatalf("expected agreement ~0.6667, got %v", m.ShadowAgreement)
	}
}

func TestDecisionGovernancePromotionGateAndDegradationAlert(t *testing.T) {
	brierGood := 0.14
	brierBad := 0.22

	// Under 100 human samples -> blocked
	if ok, _ := ValidateDecisionPolicyPromotion(models.DecisionModeActive, DecisionCalibrationMetrics{
		HumanSamples: 99, BrierScore: &brierGood,
	}); ok {
		t.Fatalf("expected promotion blocked when human_samples < 100")
	}

	// >= 100 samples but Brier > 0.18 -> blocked
	if ok, _ := ValidateDecisionPolicyPromotion(models.DecisionModeActive, DecisionCalibrationMetrics{
		HumanSamples: 120, BrierScore: &brierBad,
	}); ok {
		t.Fatalf("expected promotion blocked when Brier > 0.18")
	}

	// >= 100 samples and Brier <= 0.18 -> allowed
	if ok, reason := ValidateDecisionPolicyPromotion(models.DecisionModeActive, DecisionCalibrationMetrics{
		HumanSamples: 100, BrierScore: &brierGood,
	}); !ok {
		t.Fatalf("expected promotion allowed, got blocked: %s", reason)
	}

	// Shadow / disabled always allowed without gate
	if ok, _ := ValidateDecisionPolicyPromotion(models.DecisionModeShadow, DecisionCalibrationMetrics{}); !ok {
		t.Fatalf("shadow mode must always be allowed")
	}

	// Degradation alert triggers when n >= 20 and Brier > 0.25
	degradedObs := make([]models.DecisionCalibrationObservation, 25)
	for i := range degradedObs {
		degradedObs[i] = models.DecisionCalibrationObservation{
			PredictedLabel: "publish",
			PredictedProb:  0.85,
			HumanLabel:     strPtr("reject"),
		}
	}
	dm := ComputeDecisionCalibrationMetrics(degradedObs)
	if !dm.CalibrationDegraded {
		t.Fatalf("expected CalibrationDegraded=true when Brier > 0.25 over >=20 samples")
	}
}

func TestDecisionGovernanceClosedRegistryAndInternalPolicies(t *testing.T) {
	if len(models.DecisionRegisteredTasks) != 7 {
		t.Fatalf("expected 7 closed decision tasks, got %d", len(models.DecisionRegisteredTasks))
	}
	if models.IsRegisteredDecisionTask("arbitrary_open_prompt") {
		t.Fatalf("unregistered task key must be rejected")
	}
	for _, key := range models.DecisionRegisteredTasks {
		def := models.DefaultDecisionTaskPolicy("default", key)
		if def.Mode != models.DecisionModeDisabled {
			t.Fatalf("expected fail-safe default disabled for %s, got %s", key, def.Mode)
		}
	}

	policies := utils.InternalRoutePolicies()
	foundGet, foundPost := false, false
	for _, p := range policies {
		if p.Method == http.MethodGet && p.Path == "/decision/policies" {
			foundGet = true
		}
		if p.Method == http.MethodPost && p.Path == "/decision/observations" {
			foundPost = true
		}
	}
	if !foundGet || !foundPost {
		t.Fatalf("missing internal policies for /decision/policies (%v) or /decision/observations (%v)", foundGet, foundPost)
	}
}
