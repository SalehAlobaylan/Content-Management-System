package collectors

import (
	"testing"
	"time"

	"content-management-system/src/models"
)

func TestClassifyZeroItemProvenanceAll5Codes(t *testing.T) {
	tier0Only := &models.ExternalProviderPolicy{
		Capability:       "youtube.channel_videos",
		Tier0Enabled:     true,
		Tier1FreeEnabled: false,
		Tier2PaidEnabled: false,
	}
	fallbackEnabled := &models.ExternalProviderPolicy{
		Capability:       "youtube.channel_videos",
		Tier0Enabled:     true,
		Tier1FreeEnabled: true,
		Tier2PaidEnabled: true,
	}

	tests := []struct {
		name   string
		rollup models.ExternalAdapterHealthRollup
		policy *models.ExternalProviderPolicy
		want   string
	}{
		{
			name: "upstream_confirmed_empty",
			rollup: models.ExternalAdapterHealthRollup{
				CallsTotal:        5,
				CallsOK:           5,
				CallsEmpty:        5,
				ReadyItemsYielded: 0,
			},
			policy: tier0Only,
			want:   ProvenanceUpstreamConfirmedEmpty,
		},
		{
			name: "tier0_degraded_fallback_disabled",
			rollup: models.ExternalAdapterHealthRollup{
				CallsTotal:       4,
				CallsRateLimited: 4,
			},
			policy: tier0Only,
			want:   ProvenanceTier0DegradedFallbackOff,
		},
		{
			name: "tier1_quota_exhausted_tier2_capped",
			rollup: models.ExternalAdapterHealthRollup{
				CallsTotal:         3,
				CallsBudgetBlocked: 3,
			},
			policy: fallbackEnabled,
			want:   ProvenanceTier1QuotaTier2Capped,
		},
		{
			name: "adapter_schema_drift",
			rollup: models.ExternalAdapterHealthRollup{
				CallsTotal:       2,
				CallsSchemaDrift: 2,
			},
			policy: fallbackEnabled,
			want:   ProvenanceAdapterSchemaDrift,
		},
		{
			name: "unknown_missing_receipt",
			rollup: models.ExternalAdapterHealthRollup{
				CallsTotal: 0,
			},
			policy: tier0Only,
			want:   ProvenanceUnknownMissingReceipt,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyZeroItemProvenance(tc.rollup, tc.policy)
			if got != tc.want {
				t.Fatalf("ClassifyZeroItemProvenance() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestCollectExternalProviderProvenanceGracefulNotEnabled(t *testing.T) {
	report := CollectExternalProviderProvenance(nil, "tenant-a", 24, time.Now().UTC())
	if report.Status != ProvenanceNotEnabled {
		t.Fatalf("expected status %q when Plan 01 tables unavailable, got %q", ProvenanceNotEnabled, report.Status)
	}
	if report.CollectorKey != "external_providers.adapter_health" {
		t.Fatalf("unexpected collector key %q", report.CollectorKey)
	}
}
