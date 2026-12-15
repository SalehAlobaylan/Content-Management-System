package operator

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"content-management-system/src/models"

	"gorm.io/gorm"
)

const (
	EstimationBasisExact        = "exact"
	EstimationBasisBoundedUpper = "bounded_upper"
	EstimationBasisUnavailable  = "unavailable"
)

// ErrEstimateStale is returned when a signed plan's pre-flight cost estimate
// no longer matches the current target set or price book at approval time.
var ErrEstimateStale = errors.New("operator plan cost estimate is stale")

// OperatorCostEstimate is the pure-arithmetic pre-flight cost & impact card
// computed strictly in CMS Go code (Plan 06 §2.2). Unknown USD fields are nil
// (serialized as JSON null) — never "$0.000000000000".
type OperatorCostEstimate struct {
	EstimationBasis           string   `json:"estimation_basis"`
	UnavailableReason         *string  `json:"unavailable_reason"`
	EstimatedItemsAffected    int      `json:"estimated_items_affected"`
	EstimatedExternalCalls    int      `json:"estimated_external_calls"`
	EstimatedExternalUSD      *string  `json:"estimated_external_usd"`
	EstimatedLLMUSD           *string  `json:"estimated_llm_usd"`
	EstimatedSTTMinutes       float64  `json:"estimated_stt_minutes"`
	EstimatedSTTUSD           *string  `json:"estimated_stt_usd"`
	EstimatedTotalUSD         *string  `json:"estimated_total_usd"`
	BudgetUtilizationAfterPct *float64 `json:"budget_utilization_after_pct"`
	PriceBookAsOf             string   `json:"price_book_as_of"`
	EstimateDigest            string   `json:"estimate_digest"`
}

func usdStringPtr(v float64) *string {
	s := fmt.Sprintf("%.12f", v)
	return &s
}

func strPtr(s string) *string {
	return &s
}

// ComputeEstimateDigest computes the canonical SHA-256 hex digest of an
// OperatorCostEstimate excluding its EstimateDigest field.
func ComputeEstimateDigest(est OperatorCostEstimate) (string, error) {
	clone := est
	clone.EstimateDigest = ""
	raw, err := json.Marshal(clone)
	if err != nil {
		return "", fmt.Errorf("marshal operator cost estimate: %w", err)
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func finalizeEstimate(est OperatorCostEstimate) OperatorCostEstimate {
	digest, err := ComputeEstimateDigest(est)
	if err == nil {
		est.EstimateDigest = digest
	}
	return est
}

// toolCostProfile describes the deterministic arithmetic unit multipliers for
// an Operator action. Control-plane actions have zero external/LLM/STT units
// and resolve to exact "$0.000000000000".
type toolCostProfile struct {
	isProvenFree         bool
	externalCallsPerItem int
	externalCapability   string
	llmInputTokensPer    float64
	llmOutputTokensPer   float64
	llmSpendClass        string
	sttMinutesPerItem    float64
	boundedUpper         bool
}

func lookupToolCostProfile(toolKey string) toolCostProfile {
	key := strings.TrimSpace(toolKey)
	switch {
	// Proven-free control-plane and governance actions
	case strings.HasPrefix(key, "operator."),
		strings.HasSuffix(key, ".pause"),
		strings.HasSuffix(key, ".resume"),
		strings.HasSuffix(key, ".pause.24h"),
		strings.HasSuffix(key, ".pause_campaigns.24h"),
		strings.HasSuffix(key, ".suppress_episode.1h"),
		strings.HasSuffix(key, ".suppress_incident.1h"),
		strings.HasSuffix(key, ".revoke_suppression"),
		key == "feed_integrity.refresh_snapshot",
		key == "media_circulation.supply.disable_evaluator":
		return toolCostProfile{isProvenFree: true}

	// Source runs & backfills: external provider calls
	case key == "sources.run_once", key == "media_sources.run_once":
		return toolCostProfile{
			externalCallsPerItem: 2,
			externalCapability:   "youtube.channel_videos",
			boundedUpper:         true,
		}
	case key == "discovery.profile_sweep", key == "sources.backfill":
		return toolCostProfile{
			externalCallsPerItem: 4,
			externalCapability:   "youtube.channel_videos",
			llmInputTokensPer:    1200,
			llmOutputTokensPer:   300,
			llmSpendClass:        "llm",
			boundedUpper:         true,
		}

	// STT transcription recovery
	case strings.Contains(key, "request_transcript"), key == "media.batch_stt_recovery":
		return toolCostProfile{
			sttMinutesPerItem: 20.0,
			boundedUpper:      true,
		}

	// LLM metadata / chapter atomization / topic remap / story reclustering
	case strings.Contains(key, "request_llm_metadata"),
		strings.Contains(key, "atomization.execute"),
		key == "stories.recluster",
		key == "topics.remap_enrich":
		return toolCostProfile{
			llmInputTokensPer:  2500,
			llmOutputTokensPer: 600,
			llmSpendClass:      "llm",
			boundedUpper:       true,
		}

	default:
		// Any unrecognized expensive or future action defaults to unavailable
		// unless explicitly proven free or modeled above.
		return toolCostProfile{}
	}
}

func lookupLatestPriceBookRow(db *gorm.DB, spendClass string, asOf time.Time) (*models.AIPriceBook, error) {
	if db == nil {
		return nil, gorm.ErrRecordNotFound
	}
	var row models.AIPriceBook
	err := db.Where("spend_class = ? AND effective_from <= ?", spendClass, asOf).
		Order("effective_from DESC, id DESC").
		First(&row).Error
	if err != nil {
		return nil, err
	}
	return &row, nil
}

func lookupExternalMaxCostUSD(db *gorm.DB, tenantID, capability string) (float64, time.Time, bool) {
	if db == nil {
		return 0, time.Time{}, false
	}
	var policy models.ExternalProviderPolicy
	err := db.Where("tenant_id = ? AND capability = ?", tenantID, capability).First(&policy).Error
	if err != nil {
		return 0, time.Time{}, false
	}
	if !policy.Tier2PaidEnabled {
		// Paid tier disabled: proven $0 external cost.
		return 0, policy.UpdatedAt, true
	}
	parsed, parseErr := strconv.ParseFloat(strings.TrimSpace(policy.MaxCostPerCallUSD), 64)
	if parseErr != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
		return 0, time.Time{}, false
	}
	return parsed, policy.UpdatedAt, true
}

func computeBudgetUtilizationAfter(db *gorm.DB, tenantID string, additionalUSD float64) *float64 {
	if db == nil {
		return nil
	}
	var budget models.AISpendBudget
	err := db.Where("tenant_id = ? AND cap_usd IS NOT NULL AND cap_usd > 0", tenantID).
		Order("id ASC").
		First(&budget).Error
	if err != nil || budget.CapUSD == nil || *budget.CapUSD <= 0 {
		return nil
	}
	pct := ((budget.SpendUSD + budget.ReservedUSD + additionalUSD) / *budget.CapUSD) * 100.0
	pct = math.Round(pct*10.0) / 10.0
	return &pct
}

// EstimatePlanCost computes a deterministic, pure-arithmetic pre-flight cost
// estimate strictly in CMS Go code. If any required price-book row or policy is
// missing, estimation_basis is "unavailable" and unknown USD fields are nil
// (never "$0.00").
func EstimatePlanCost(db *gorm.DB, tenantID, toolKey string, targetIDs []string, now time.Time) OperatorCostEstimate {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	items := len(targetIDs)
	priceAsOf := ""
	profile := lookupToolCostProfile(toolKey)

	if profile.isProvenFree {
		est := OperatorCostEstimate{
			EstimationBasis:           EstimationBasisExact,
			UnavailableReason:         nil,
			EstimatedItemsAffected:    items,
			EstimatedExternalCalls:    0,
			EstimatedExternalUSD:      usdStringPtr(0),
			EstimatedLLMUSD:           usdStringPtr(0),
			EstimatedSTTMinutes:       0,
			EstimatedSTTUSD:           usdStringPtr(0),
			EstimatedTotalUSD:         usdStringPtr(0),
			BudgetUtilizationAfterPct: computeBudgetUtilizationAfter(db, tenantID, 0),
			PriceBookAsOf:             priceAsOf,
		}
		return finalizeEstimate(est)
	}

	if items == 0 {
		return finalizeEstimate(OperatorCostEstimate{
			EstimationBasis:        EstimationBasisUnavailable,
			UnavailableReason:      strPtr("target_count_missing"),
			EstimatedItemsAffected: 0,
			PriceBookAsOf:          priceAsOf,
		})
	}

	if profile.externalCallsPerItem == 0 && profile.llmInputTokensPer == 0 && profile.sttMinutesPerItem == 0 {
		return finalizeEstimate(OperatorCostEstimate{
			EstimationBasis:        EstimationBasisUnavailable,
			UnavailableReason:      strPtr("unmodeled_action_cost_profile"),
			EstimatedItemsAffected: items,
			PriceBookAsOf:          priceAsOf,
		})
	}

	var extUSD float64
	var llmUSD float64
	var sttUSD float64
	extCalls := profile.externalCallsPerItem * items
	sttMinutes := profile.sttMinutesPerItem * float64(items)
	latestPriceTime := time.Time{}

	if extCalls > 0 {
		perCall, updatedAt, ok := lookupExternalMaxCostUSD(db, tenantID, profile.externalCapability)
		if !ok {
			return finalizeEstimate(OperatorCostEstimate{
				EstimationBasis:        EstimationBasisUnavailable,
				UnavailableReason:      strPtr("missing_external_provider_policy:" + profile.externalCapability),
				EstimatedItemsAffected: items,
				EstimatedExternalCalls: extCalls,
				EstimatedSTTMinutes:    sttMinutes,
				PriceBookAsOf:          priceAsOf,
			})
		}
		extUSD = float64(extCalls) * perCall
		if updatedAt.After(latestPriceTime) {
			latestPriceTime = updatedAt
		}
	}

	if profile.llmInputTokensPer > 0 || profile.llmOutputTokensPer > 0 {
		row, err := lookupLatestPriceBookRow(db, profile.llmSpendClass, now)
		if err != nil {
			return finalizeEstimate(OperatorCostEstimate{
				EstimationBasis:        EstimationBasisUnavailable,
				UnavailableReason:      strPtr("missing_ai_price_book:" + profile.llmSpendClass),
				EstimatedItemsAffected: items,
				EstimatedExternalCalls: extCalls,
				EstimatedSTTMinutes:    sttMinutes,
				PriceBookAsOf:          priceAsOf,
			})
		}
		llmUSD = float64(items) * ((profile.llmInputTokensPer/1_000_000.0)*row.InputUSDPer1M + (profile.llmOutputTokensPer/1_000_000.0)*row.OutputUSDPer1M)
		if row.EffectiveFrom.After(latestPriceTime) {
			latestPriceTime = row.EffectiveFrom
		}
	}

	if sttMinutes > 0 {
		row, err := lookupLatestPriceBookRow(db, "stt", now)
		if err != nil {
			return finalizeEstimate(OperatorCostEstimate{
				EstimationBasis:        EstimationBasisUnavailable,
				UnavailableReason:      strPtr("missing_ai_price_book:stt"),
				EstimatedItemsAffected: items,
				EstimatedExternalCalls: extCalls,
				EstimatedSTTMinutes:    sttMinutes,
				PriceBookAsOf:          priceAsOf,
			})
		}
		sttUSD = sttMinutes * row.UnitUSD
		if row.EffectiveFrom.After(latestPriceTime) {
			latestPriceTime = row.EffectiveFrom
		}
	}

	if !latestPriceTime.IsZero() {
		priceAsOf = latestPriceTime.UTC().Truncate(time.Second).Format(time.RFC3339)
	}

	totalUSD := extUSD + llmUSD + sttUSD
	basis := EstimationBasisExact
	if profile.boundedUpper {
		basis = EstimationBasisBoundedUpper
	}

	est := OperatorCostEstimate{
		EstimationBasis:           basis,
		UnavailableReason:         nil,
		EstimatedItemsAffected:    items,
		EstimatedExternalCalls:    extCalls,
		EstimatedExternalUSD:      usdStringPtr(extUSD),
		EstimatedLLMUSD:           usdStringPtr(llmUSD),
		EstimatedSTTMinutes:       sttMinutes,
		EstimatedSTTUSD:           usdStringPtr(sttUSD),
		EstimatedTotalUSD:         usdStringPtr(totalUSD),
		BudgetUtilizationAfterPct: computeBudgetUtilizationAfter(db, tenantID, totalUSD),
		PriceBookAsOf:             priceAsOf,
	}
	return finalizeEstimate(est)
}

// VerifyPlanEstimateFresh checks both stored estimate integrity and freshness
// against a freshly computed estimate at approval time.
func VerifyPlanEstimateFresh(stored OperatorCostEstimate, fresh OperatorCostEstimate) error {
	expectedDigest, err := ComputeEstimateDigest(stored)
	if err != nil || stored.EstimateDigest == "" || stored.EstimateDigest != expectedDigest {
		return fmt.Errorf("%w: stored cost estimate digest mismatch", ErrInvalidContract)
	}
	if fresh.EstimateDigest == "" || fresh.EstimateDigest != stored.EstimateDigest {
		return ErrEstimateStale
	}
	return nil
}
