package supply

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"content-management-system/src/models"

	"gorm.io/datatypes"
	"gorm.io/gorm"
)

var errSourceRunBudgetExhausted = errors.New("tenant source-run rolling reservation budget is exhausted")

const (
	maxTenantReservedProviderCalls       = 160
	maxTenantReservedItems               = 1000
	maxTenantReservedBytes         int64 = 512 << 20
	maxTenantReservedWorkload            = 2048
	defaultRequestProviderCalls          = 20
	defaultRequestBytes            int64 = 64 << 20
	defaultPodsSourceRunItemLimit        = 10
	staleUnstartedReservationAge         = 15 * time.Minute
	staleVerificationReservationAge      = 2 * time.Minute
	staleRunningReservationAge           = 30 * time.Minute
)

// PodsSourceRunItemLimit is the tenant policy for metadata previews admitted
// by one media source run. It is deliberately independent from provider page
// size: providers may return more candidates, but only this many can become
// durable preview items in the current run.
func PodsSourceRunItemLimit(db *gorm.DB, tenantID string) int {
	if db == nil || tenantID == "" || !db.Migrator().HasTable(&models.MediaAcquisitionConfig{}) {
		return defaultPodsSourceRunItemLimit
	}
	var config models.MediaAcquisitionConfig
	if err := db.Select("pods_source_run_item_limit").Where("tenant_id=?", tenantID).First(&config).Error; err != nil {
		return defaultPodsSourceRunItemLimit
	}
	if config.PodsSourceRunItemLimit < 1 || config.PodsSourceRunItemLimit > 50 {
		return defaultPodsSourceRunItemLimit
	}
	return config.PodsSourceRunItemLimit
}

type sourceRunBudget struct {
	ProviderCalls int
	Items         int
	Bytes         int64
	Workload      int
}

func deriveSourceRunBudget(metadata datatypes.JSON, purpose string) (sourceRunBudget, error) {
	var value struct {
		MaxResults       *int   `json:"max_results"`
		MaxProviderCalls *int   `json:"max_provider_calls"`
		MaxBytes         *int64 `json:"max_bytes"`
	}
	if len(metadata) > 0 && json.Unmarshal(metadata, &value) != nil {
		return sourceRunBudget{}, fmt.Errorf("source-run budget metadata is invalid")
	}
	items := 50
	if value.MaxResults != nil {
		items = *value.MaxResults
	}
	providerCalls := defaultRequestProviderCalls
	if value.MaxProviderCalls != nil {
		providerCalls = *value.MaxProviderCalls
	}
	bytes := defaultRequestBytes
	if value.MaxBytes != nil {
		bytes = *value.MaxBytes
	}
	if purpose == "deferred_drain" {
		if value.MaxResults == nil {
			items = 1
		}
		if value.MaxProviderCalls == nil {
			providerCalls = 12
		}
		if value.MaxBytes == nil {
			bytes = 32 << 20
		}
	}
	if items < 0 || items > 1000 || providerCalls < 1 || providerCalls > 100 || bytes < 1 || bytes > 512<<20 {
		return sourceRunBudget{}, fmt.Errorf("source-run budget is outside its bounded contract")
	}
	return sourceRunBudget{ProviderCalls: providerCalls, Items: items, Bytes: bytes, Workload: items + providerCalls}, nil
}

func reserveSourceRunBudget(tx *gorm.DB, request *models.SourceRunRequest, budget sourceRunBudget) error {
	if tx == nil || request == nil || request.TenantID == "" {
		return fmt.Errorf("source-run budget reservation identity is incomplete")
	}
	if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "source-run-budget/v1/"+request.TenantID).Error; err != nil {
		return err
	}
	var totals struct {
		ProviderCalls int
		Items         int
		Bytes         int64
		Workload      int
	}
	if err := tx.Model(&models.SourceRunRequest{}).
		Select("COALESCE(SUM(reserved_provider_calls-consumed_provider_calls-released_provider_calls),0) provider_calls, COALESCE(SUM(reserved_items-consumed_items-released_items),0) items, COALESCE(SUM(reserved_bytes-consumed_bytes-released_bytes),0) bytes, COALESCE(SUM(reserved_workload-consumed_workload-released_workload),0) workload").
		Where("tenant_id=? AND budget_state='reserved'", request.TenantID).Scan(&totals).Error; err != nil {
		return err
	}
	if totals.ProviderCalls+budget.ProviderCalls > maxTenantReservedProviderCalls || totals.Items+budget.Items > maxTenantReservedItems || totals.Bytes+budget.Bytes > maxTenantReservedBytes || totals.Workload+budget.Workload > maxTenantReservedWorkload {
		return errSourceRunBudgetExhausted
	}
	request.ProviderCallCap, request.ItemCap, request.ByteCap, request.WorkloadCap = budget.ProviderCalls, budget.Items, budget.Bytes, budget.Workload
	request.ReservedProviderCalls, request.ReservedItems, request.ReservedBytes, request.ReservedWorkload = budget.ProviderCalls, budget.Items, budget.Bytes, budget.Workload
	request.BudgetState = "reserved"
	return nil
}

func settleSourceRunBudget(tx *gorm.DB, request models.SourceRunRequest, now time.Time) error {
	if request.BudgetState != "reserved" {
		return nil
	}
	var usage struct {
		ProviderCalls int
		Items         int
		Bytes         int64
	}
	if err := tx.Raw(`SELECT
		COUNT(*) FILTER (WHERE event_type='provider_request_started')::integer provider_calls,
		COALESCE(SUM(CASE WHEN event_type='provider_page' AND payload->>'accepted' ~ '^[0-9]+$' THEN (payload->>'accepted')::integer ELSE 0 END),0)::integer items,
		COALESCE(SUM(CASE WHEN event_type='provider_page' AND payload->>'observed_bytes' ~ '^[0-9]+$' THEN (payload->>'observed_bytes')::bigint ELSE 0 END),0)::bigint bytes
		FROM source_run_receipts WHERE tenant_id=? AND source_run_request_id=?`, request.TenantID, request.PublicID).Scan(&usage).Error; err != nil {
		return err
	}
	workload := usage.ProviderCalls + usage.Items
	state := "settled"
	if usage.ProviderCalls > request.ReservedProviderCalls || usage.Items > request.ReservedItems || usage.Bytes > request.ReservedBytes || workload > request.ReservedWorkload {
		state = "exceeded"
	}
	return tx.Model(&models.SourceRunRequest{}).Where("tenant_id=? AND public_id=? AND budget_state='reserved'", request.TenantID, request.PublicID).Updates(map[string]any{
		"consumed_provider_calls": usage.ProviderCalls, "consumed_items": usage.Items, "consumed_bytes": usage.Bytes, "consumed_workload": workload,
		"released_provider_calls": maxInt(request.ReservedProviderCalls-usage.ProviderCalls, 0), "released_items": maxInt(request.ReservedItems-usage.Items, 0),
		"released_bytes": maxInt64(request.ReservedBytes-usage.Bytes, 0), "released_workload": maxInt(request.ReservedWorkload-workload, 0),
		"budget_state": state, "budget_settled_at": now.UTC(),
	}).Error
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}
func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

// ReservedSourceRunSummary exposes one currently reserved source-run budget
// entry so operators can see exactly which sources hold rolling capacity.
type ReservedSourceRunSummary struct {
	RequestID             string     `json:"request_id"`
	SourceID              string     `json:"source_id"`
	SourceName            string     `json:"source_name"`
	SourceType            string     `json:"source_type"`
	State                 string     `json:"state"`
	ReservedProviderCalls int        `json:"reserved_provider_calls"`
	ReservedItems         int        `json:"reserved_items"`
	RequestedAt           time.Time  `json:"requested_at"`
	ExpiresAt             *time.Time `json:"expires_at,omitempty"`
	AgeSec                int64      `json:"age_sec"`
	Stale                 bool       `json:"stale"`
	StaleReason           string     `json:"stale_reason,omitempty"`
}

// SourceRunBudgetSnapshot is the live rolling-budget view for one tenant.
type SourceRunBudgetSnapshot struct {
	ReservedProviderCalls int                        `json:"reserved_provider_calls"`
	MaxProviderCalls      int                        `json:"max_provider_calls"`
	ReservedItems         int                        `json:"reserved_items"`
	MaxItems              int                        `json:"max_items"`
	ReservedBytes         int64                      `json:"reserved_bytes"`
	MaxBytes              int64                      `json:"max_bytes"`
	ReservedWorkload      int                        `json:"reserved_workload"`
	MaxWorkload           int                        `json:"max_workload"`
	ActiveCount           int                        `json:"active_count"`
	StaleCount            int                        `json:"stale_count"`
	UtilizationPct        float64                    `json:"utilization_pct"`
	Reservations          []ReservedSourceRunSummary `json:"reservations"`
}

// StaleBudgetSettlementResult reports how many stale reservations were settled.
type StaleBudgetSettlementResult struct {
	SettledCount          int                     `json:"settled_count"`
	ReleasedProviderCalls int                     `json:"released_provider_calls"`
	ReleasedItems         int                     `json:"released_items"`
	Budget                SourceRunBudgetSnapshot `json:"budget"`
}

func isTerminalRequestState(state string) bool {
	switch state {
	case "succeeded", "partial", "blocked", "failed", "cancelled", "expired":
		return true
	default:
		return false
	}
}

// ClassifyStaleReservation returns (stale, reason) for a reserved source-run request.
func ClassifyStaleReservation(state string, requestedAt time.Time, expiresAt, deadlineAt *time.Time, now time.Time) (bool, string) {
	if isTerminalRequestState(state) {
		return true, "terminal_request_still_reserved"
	}
	if expiresAt != nil && !expiresAt.After(now) {
		return true, "reservation_expired"
	}
	if deadlineAt != nil && !deadlineAt.After(now) {
		return true, "deadline_elapsed"
	}
	if (state == "requested" || state == "accepted") && now.Sub(requestedAt) > staleUnstartedReservationAge {
		return true, "unstarted_over_15m"
	}
	if state == string(RequestVerificationRequired) && now.Sub(requestedAt) > staleVerificationReservationAge {
		return true, "verification_required_stale"
	}
	if state == string(RequestRunning) && now.Sub(requestedAt) > staleRunningReservationAge {
		return true, "running_over_30m"
	}
	return false, ""
}

// InspectTenantSourceRunBudget returns live rolling reservation totals and the
// per-request breakdown for a tenant.
func InspectTenantSourceRunBudget(db *gorm.DB, tenantID string, now time.Time) (SourceRunBudgetSnapshot, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	snap := SourceRunBudgetSnapshot{
		MaxProviderCalls: maxTenantReservedProviderCalls,
		MaxItems:         maxTenantReservedItems,
		MaxBytes:         maxTenantReservedBytes,
		MaxWorkload:      maxTenantReservedWorkload,
		Reservations:     []ReservedSourceRunSummary{},
	}
	if db == nil || tenantID == "" || !db.Migrator().HasTable(&models.SourceRunRequest{}) {
		return snap, nil
	}

	type row struct {
		PublicID              string
		ContentSourceID       string
		SourceName            string
		SourceType            string
		State                 string
		ReservedProviderCalls int
		ConsumedProviderCalls int
		ReleasedProviderCalls int
		ReservedItems         int
		ConsumedItems         int
		ReleasedItems         int
		ReservedBytes         int64
		ConsumedBytes         int64
		ReleasedBytes         int64
		ReservedWorkload      int
		ConsumedWorkload      int
		ReleasedWorkload      int
		RequestedAt           time.Time
		ExpiresAt             *time.Time
		DeadlineAt            *time.Time
	}
	var rows []row
	err := db.Table("source_run_requests AS r").
		Select(`r.public_id, r.content_source_id, COALESCE(s.name, '') AS source_name, COALESCE(s.type, '') AS source_type,
			r.state, r.reserved_provider_calls, r.consumed_provider_calls, r.released_provider_calls,
			r.reserved_items, r.consumed_items, r.released_items,
			r.reserved_bytes, r.consumed_bytes, r.released_bytes,
			r.reserved_workload, r.consumed_workload, r.released_workload,
			r.requested_at, r.expires_at, r.deadline_at`).
		Joins("LEFT JOIN content_sources AS s ON s.public_id = r.content_source_id AND s.tenant_id = r.tenant_id").
		Where("r.tenant_id = ? AND r.budget_state = 'reserved'", tenantID).
		Order("r.requested_at ASC").
		Limit(50).
		Scan(&rows).Error
	if err != nil {
		return snap, err
	}

	for _, r := range rows {
		remCalls := maxInt(r.ReservedProviderCalls-r.ConsumedProviderCalls-r.ReleasedProviderCalls, 0)
		remItems := maxInt(r.ReservedItems-r.ConsumedItems-r.ReleasedItems, 0)
		remBytes := maxInt64(r.ReservedBytes-r.ConsumedBytes-r.ReleasedBytes, 0)
		remWork := maxInt(r.ReservedWorkload-r.ConsumedWorkload-r.ReleasedWorkload, 0)

		snap.ReservedProviderCalls += remCalls
		snap.ReservedItems += remItems
		snap.ReservedBytes += remBytes
		snap.ReservedWorkload += remWork

		stale, reason := ClassifyStaleReservation(r.State, r.RequestedAt, r.ExpiresAt, r.DeadlineAt, now)
		if stale {
			snap.StaleCount++
		} else {
			snap.ActiveCount++
		}
		ageSec := int64(now.Sub(r.RequestedAt).Seconds())
		if ageSec < 0 {
			ageSec = 0
		}
		snap.Reservations = append(snap.Reservations, ReservedSourceRunSummary{
			RequestID:             r.PublicID,
			SourceID:              r.ContentSourceID,
			SourceName:            r.SourceName,
			SourceType:            r.SourceType,
			State:                 r.State,
			ReservedProviderCalls: remCalls,
			ReservedItems:         remItems,
			RequestedAt:           r.RequestedAt,
			ExpiresAt:             r.ExpiresAt,
			AgeSec:                ageSec,
			Stale:                 stale,
			StaleReason:           reason,
		})
	}
	if snap.MaxProviderCalls > 0 {
		pct := float64(snap.ReservedProviderCalls) / float64(snap.MaxProviderCalls) * 100.0
		if pct > 100.0 {
			pct = 100.0
		}
		snap.UtilizationPct = float64(int(pct*10+0.5)) / 10.0
	}
	return snap, nil
}

// SettleStaleReservedBudgets safely settles stale source-run budget reservations
// for a tenant without touching active, in-flight runs.
func SettleStaleReservedBudgets(db *gorm.DB, tenantID string, now time.Time) (StaleBudgetSettlementResult, error) {
	if now.IsZero() {
		now = time.Now().UTC()
	}
	var result StaleBudgetSettlementResult
	if db == nil || tenantID == "" || !db.Migrator().HasTable(&models.SourceRunRequest{}) {
		return result, nil
	}

	err := db.Transaction(func(tx *gorm.DB) error {
		if err := tx.Exec("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", "source-run-budget/v1/"+tenantID).Error; err != nil {
			return err
		}
		var requests []models.SourceRunRequest
		if err := tx.Where("tenant_id = ? AND budget_state = 'reserved'", tenantID).Order("requested_at ASC").Find(&requests).Error; err != nil {
			return err
		}
		for _, req := range requests {
			stale, _ := ClassifyStaleReservation(req.State, req.RequestedAt, req.ExpiresAt, req.DeadlineAt, now)
			if !stale {
				continue
			}
			remCalls := maxInt(req.ReservedProviderCalls-req.ConsumedProviderCalls-req.ReleasedProviderCalls, 0)
			remItems := maxInt(req.ReservedItems-req.ConsumedItems-req.ReleasedItems, 0)
			if err := settleSourceRunBudget(tx, req, now); err != nil {
				return err
			}
			if req.State == string(RequestRequested) || req.State == string(RequestAccepted) {
				var startedUnits int64
				_ = tx.Model(&models.SourceRunExecutionUnit{}).
					Where("tenant_id = ? AND source_run_request_id = ? AND effect_started_at IS NOT NULL", tenantID, req.PublicID).
					Count(&startedUnits).Error
				if startedUnits == 0 {
					_ = tx.Model(&models.SourceRunRequest{}).
						Where("tenant_id = ? AND public_id = ? AND state = ?", tenantID, req.PublicID, req.State).
						Updates(map[string]any{"state": string(RequestExpired), "finished_at": now, "finalized_at": now, "evidence_state": "unknown"}).Error
				}
			}
			result.SettledCount++
			result.ReleasedProviderCalls += remCalls
			result.ReleasedItems += remItems
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	snap, err := InspectTenantSourceRunBudget(db, tenantID, now)
	if err != nil {
		return result, err
	}
	result.Budget = snap
	return result, nil
}
