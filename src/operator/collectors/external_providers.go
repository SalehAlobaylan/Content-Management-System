package collectors

import (
	"fmt"
	"strings"
	"time"

	"content-management-system/src/models"

	"gorm.io/gorm"
)

// Closed vocabulary of zero-item & degraded adapter outcomes (Plan 06 §2.3).
const (
	ProvenanceUpstreamConfirmedEmpty     = "upstream_confirmed_empty"
	ProvenanceTier0DegradedFallbackOff   = "tier0_degraded_fallback_disabled"
	ProvenanceTier1QuotaTier2Capped      = "tier1_quota_exhausted_tier2_capped"
	ProvenanceAdapterSchemaDrift         = "adapter_schema_drift"
	ProvenanceUnknownMissingReceipt      = "unknown_missing_receipt"
	ProvenanceNotEnabled                 = "not_enabled"
)

// AdapterProvenanceEntry is a bounded read-only evidence record for Wahb
// Operator answering "why did source/capability X yield 0 items?".
type AdapterProvenanceEntry struct {
	Capability         string `json:"capability"`
	AdapterID          string `json:"adapter_id"`
	Tier               int16  `json:"tier"`
	ProvenanceCode     string `json:"provenance_code"`
	CallsTotal         int64  `json:"calls_total"`
	CallsOK            int64  `json:"calls_ok"`
	CallsEmpty         int64  `json:"calls_empty"`
	CallsRateLimited   int64  `json:"calls_rate_limited"`
	CallsSchemaDrift   int64  `json:"calls_schema_drift"`
	CallsProviderErr   int64  `json:"calls_provider_err"`
	CallsBudgetBlocked int64  `json:"calls_budget_blocked"`
	SettledCostUSD     string `json:"settled_cost_usd"`
	ReadyItemsYielded  int64  `json:"ready_items_yielded"`
	DeepLink           string `json:"deep_link"`
}

// AdapterProvenanceReport is the collector output serialized into the Operator
// DecisionPacket.
type AdapterProvenanceReport struct {
	CollectorKey string                   `json:"collector_key"`
	Status       string                   `json:"status"` // ok | not_enabled | unavailable
	WindowHours  int                      `json:"window_hours"`
	Entries      []AdapterProvenanceEntry `json:"entries"`
	DeepLinks    []string                 `json:"deep_links"`
}

// ClassifyZeroItemProvenance maps a capability's rollup telemetry + policy into
// the closed provenance vocabulary.
func ClassifyZeroItemProvenance(rollup models.ExternalAdapterHealthRollup, policy *models.ExternalProviderPolicy) string {
	if rollup.CallsTotal == 0 {
		return ProvenanceUnknownMissingReceipt
	}
	if rollup.CallsSchemaDrift > 0 {
		return ProvenanceAdapterSchemaDrift
	}
	if rollup.CallsBudgetBlocked > 0 {
		return ProvenanceTier1QuotaTier2Capped
	}
	if rollup.CallsRateLimited > 0 || rollup.CallsProviderErr > 0 {
		if policy == nil || (!policy.Tier1FreeEnabled && !policy.Tier2PaidEnabled) {
			return ProvenanceTier0DegradedFallbackOff
		}
		return ProvenanceTier1QuotaTier2Capped
	}
	if rollup.CallsEmpty > 0 || (rollup.CallsOK > 0 && rollup.ReadyItemsYielded == 0) {
		return ProvenanceUpstreamConfirmedEmpty
	}
	return ProvenanceUnknownMissingReceipt
}

// CollectExternalProviderProvenance reads bounded Plan 01 adapter health
// rollups and policy rows for the tenant. Degrades cleanly to status
// "not_enabled" if Plan 01 tables are not yet populated.
func CollectExternalProviderProvenance(db *gorm.DB, tenantID string, windowHours int, now time.Time) AdapterProvenanceReport {
	if windowHours <= 0 {
		windowHours = 24
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	report := AdapterProvenanceReport{
		CollectorKey: "external_providers.adapter_health",
		Status:       ProvenanceNotEnabled,
		WindowHours:  windowHours,
		Entries:      []AdapterProvenanceEntry{},
		DeepLinks:    []string{"/platform/economics", "/platform/system-health"},
	}
	if db == nil {
		return report
	}
	if !db.Migrator().HasTable(&models.ExternalAdapterHealthRollup{}) {
		return report
	}

	since := now.Add(-time.Duration(windowHours) * time.Hour)
	var rollups []models.ExternalAdapterHealthRollup
	if err := db.Where("tenant_id = ? AND window_start >= ?", strings.TrimSpace(tenantID), since).
		Order("window_start DESC, id DESC").
		Limit(25).
		Find(&rollups).Error; err != nil {
		report.Status = "unavailable"
		return report
	}
	if len(rollups) == 0 {
		return report
	}

	policiesByCap := map[string]*models.ExternalProviderPolicy{}
	if db.Migrator().HasTable(&models.ExternalProviderPolicy{}) {
		var policies []models.ExternalProviderPolicy
		if err := db.Where("tenant_id = ?", strings.TrimSpace(tenantID)).Find(&policies).Error; err == nil {
			for i := range policies {
				p := policies[i]
				policiesByCap[p.Capability] = &p
			}
		}
	}

	report.Status = "ok"
	for _, r := range rollups {
		code := ClassifyZeroItemProvenance(r, policiesByCap[r.Capability])
		deepLink := "/platform/economics?tab=external_data"
		if code == ProvenanceTier0DegradedFallbackOff || code == ProvenanceAdapterSchemaDrift {
			deepLink = fmt.Sprintf("/platform/system-health?capability=%s", r.Capability)
		}
		report.Entries = append(report.Entries, AdapterProvenanceEntry{
			Capability:         r.Capability,
			AdapterID:          r.AdapterID,
			Tier:               r.Tier,
			ProvenanceCode:     code,
			CallsTotal:         r.CallsTotal,
			CallsOK:            r.CallsOK,
			CallsEmpty:         r.CallsEmpty,
			CallsRateLimited:   r.CallsRateLimited,
			CallsSchemaDrift:   r.CallsSchemaDrift,
			CallsProviderErr:   r.CallsProviderErr,
			CallsBudgetBlocked: r.CallsBudgetBlocked,
			SettledCostUSD:     r.SettledCostUSD,
			ReadyItemsYielded:  r.ReadyItemsYielded,
			DeepLink:           deepLink,
		})
	}
	return report
}
