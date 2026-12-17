package controllers

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	"content-management-system/src/models"
	"github.com/gin-gonic/gin"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

func parseNonNegativeDecimalUSD(raw string) (string, float64, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", 0, errors.New("decimal value is required")
	}
	v, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
		return "", 0, errors.New("must be a non-negative finite decimal")
	}
	return fmt.Sprintf("%.12f", v), v, nil
}

func isMissingExternalProviderTableErr(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "external_provider_policies") && strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "external_adapter_health_rollups") && strings.Contains(msg, "does not exist") ||
		strings.Contains(msg, "42p01")
}

func loadEffectiveExternalPolicies(db *gorm.DB, tenantID string) ([]models.ExternalProviderPolicy, bool, error) {
	var rows []models.ExternalProviderPolicy
	tableAvailable := true
	if err := db.Where("tenant_id = ?", tenantID).Find(&rows).Error; err != nil {
		if isMissingExternalProviderTableErr(err) {
			tableAvailable = false
		} else {
			return nil, false, err
		}
	}
	byCap := make(map[string]models.ExternalProviderPolicy, len(rows))
	for _, r := range rows {
		byCap[r.Capability] = r
	}
	out := make([]models.ExternalProviderPolicy, 0, len(models.SupportedExternalCapabilities))
	for _, capName := range models.SupportedExternalCapabilities {
		if existing, ok := byCap[capName]; ok {
			out = append(out, existing)
		} else {
			out = append(out, models.DefaultExternalProviderPolicy(tenantID, capName))
		}
	}
	return out, tableAvailable, nil
}

// InternalGetExternalProviderPolicies returns all effective capability policies
// and the tenant's class:external_data budget allowance snapshot for Aggregation.
func InternalGetExternalProviderPolicies(c *gin.Context) {
	tenantID := strings.TrimSpace(c.DefaultQuery("tenant_id", aiSpendTenant))
	if tenantID == "" || len(tenantID) > 64 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid tenant_id"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	policies, tableAvailable, err := loadEffectiveExternalPolicies(db, tenantID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load external provider policies"})
		return
	}
	allowance := CheckTenantSpendAllowance(db, tenantID, "external_data", 0, "external_provider_mesh", "")
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":    tenantID,
		"schema_ready": tableAvailable,
		"policies":     policies,
		"allowance":    allowance,
		"observed_at":  time.Now().UTC(),
		"capabilities": models.SupportedExternalCapabilities,
	})
}

type externalAdapterHealthInput struct {
	WindowStart        time.Time `json:"window_start"`
	Capability         string    `json:"capability"`
	AdapterID          string    `json:"adapter_id"`
	Tier               int16     `json:"tier"`
	CallsTotal         int64     `json:"calls_total"`
	CallsOK            int64     `json:"calls_ok"`
	CallsEmpty         int64     `json:"calls_empty"`
	CallsRateLimited   int64     `json:"calls_rate_limited"`
	CallsSchemaDrift   int64     `json:"calls_schema_drift"`
	CallsProviderErr   int64     `json:"calls_provider_err"`
	CallsBudgetBlocked int64     `json:"calls_budget_blocked"`
	CallsCached        int64     `json:"calls_cached"`
	P50LatencyMs       *int      `json:"p50_latency_ms"`
	P95LatencyMs       *int      `json:"p95_latency_ms"`
	SettledCostUSD     string    `json:"settled_cost_usd"`
	ReadyItemsYielded  int64     `json:"ready_items_yielded"`
}

// InternalReportExternalAdapterHealth ingests bounded hourly adapter health
// rollups emitted by Aggregation's External Provider Mesh.
func InternalReportExternalAdapterHealth(c *gin.Context) {
	var req struct {
		TenantID string                       `json:"tenant_id"`
		Rollups  []externalAdapterHealthInput `json:"rollups"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || len(req.Rollups) == 0 || len(req.Rollups) > 100 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "send 1..100 adapter health rollups"})
		return
	}
	tenantID := strings.TrimSpace(req.TenantID)
	if tenantID == "" {
		tenantID = aiSpendTenant
	}
	if len(tenantID) > 64 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid tenant_id"})
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	now := time.Now().UTC()
	accepted := 0
	for _, r := range req.Rollups {
		if !models.IsValidExternalCapability(r.Capability) ||
			strings.TrimSpace(r.AdapterID) == "" || len(r.AdapterID) > 160 ||
			r.Tier < 0 || r.Tier > 3 ||
			r.CallsTotal < 0 || r.CallsOK < 0 || r.CallsEmpty < 0 || r.CallsRateLimited < 0 ||
			r.CallsSchemaDrift < 0 || r.CallsProviderErr < 0 || r.CallsBudgetBlocked < 0 ||
			r.CallsCached < 0 || r.ReadyItemsYielded < 0 {
			continue
		}
		costRaw := r.SettledCostUSD
		if strings.TrimSpace(costRaw) == "" {
			costRaw = "0"
		}
		costNorm, _, err := parseNonNegativeDecimalUSD(costRaw)
		if err != nil {
			continue
		}
		windowStart := r.WindowStart.UTC().Truncate(time.Hour)
		if r.WindowStart.IsZero() {
			windowStart = now.Truncate(time.Hour)
		}
		row := models.ExternalAdapterHealthRollup{
			TenantID:           tenantID,
			WindowStart:        windowStart,
			Capability:         r.Capability,
			AdapterID:          strings.TrimSpace(r.AdapterID),
			Tier:               r.Tier,
			CallsTotal:         r.CallsTotal,
			CallsOK:            r.CallsOK,
			CallsEmpty:         r.CallsEmpty,
			CallsRateLimited:   r.CallsRateLimited,
			CallsSchemaDrift:   r.CallsSchemaDrift,
			CallsProviderErr:   r.CallsProviderErr,
			CallsBudgetBlocked: r.CallsBudgetBlocked,
			CallsCached:        r.CallsCached,
			P50LatencyMs:       r.P50LatencyMs,
			P95LatencyMs:       r.P95LatencyMs,
			SettledCostUSD:     costNorm,
			ReadyItemsYielded:  r.ReadyItemsYielded,
			UpdatedAt:          now,
		}
		err = db.Clauses(clause.OnConflict{
			Columns: []clause.Column{
				{Name: "tenant_id"},
				{Name: "window_start"},
				{Name: "capability"},
				{Name: "adapter_id"},
			},
			DoUpdates: clause.Assignments(map[string]any{
				"tier":                 r.Tier,
				"calls_total":          gorm.Expr("external_adapter_health_rollups.calls_total + EXCLUDED.calls_total"),
				"calls_ok":             gorm.Expr("external_adapter_health_rollups.calls_ok + EXCLUDED.calls_ok"),
				"calls_empty":          gorm.Expr("external_adapter_health_rollups.calls_empty + EXCLUDED.calls_empty"),
				"calls_rate_limited":   gorm.Expr("external_adapter_health_rollups.calls_rate_limited + EXCLUDED.calls_rate_limited"),
				"calls_schema_drift":   gorm.Expr("external_adapter_health_rollups.calls_schema_drift + EXCLUDED.calls_schema_drift"),
				"calls_provider_err":   gorm.Expr("external_adapter_health_rollups.calls_provider_err + EXCLUDED.calls_provider_err"),
				"calls_budget_blocked": gorm.Expr("external_adapter_health_rollups.calls_budget_blocked + EXCLUDED.calls_budget_blocked"),
				"calls_cached":         gorm.Expr("external_adapter_health_rollups.calls_cached + EXCLUDED.calls_cached"),
				"p50_latency_ms":       gorm.Expr("COALESCE(EXCLUDED.p50_latency_ms, external_adapter_health_rollups.p50_latency_ms)"),
				"p95_latency_ms":       gorm.Expr("COALESCE(EXCLUDED.p95_latency_ms, external_adapter_health_rollups.p95_latency_ms)"),
				"settled_cost_usd":     gorm.Expr("external_adapter_health_rollups.settled_cost_usd + EXCLUDED.settled_cost_usd"),
				"ready_items_yielded":  gorm.Expr("external_adapter_health_rollups.ready_items_yielded + EXCLUDED.ready_items_yielded"),
				"updated_at":           now,
			}),
		}).Create(&row).Error
		if err != nil {
			if isMissingExternalProviderTableErr(err) {
				c.JSON(http.StatusServiceUnavailable, gin.H{"error": "external_adapter_health_rollups schema not migrated yet", "code": "SCHEMA_NOT_READY"})
				return
			}
			continue
		}
		accepted++
	}
	c.JSON(http.StatusAccepted, gin.H{"accepted": accepted, "received": len(req.Rollups)})
}

// AdminListExternalProviderPolicies returns all capability policies for the admin's tenant.
func AdminListExternalProviderPolicies(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	policies, tableAvailable, err := loadEffectiveExternalPolicies(db, principal.TenantID)
	if err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load external provider policies"})
		return
	}
	allowance := CheckTenantSpendAllowance(db, principal.TenantID, "external_data", 0, "console_read", "")
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":    principal.TenantID,
		"schema_ready": tableAvailable,
		"capabilities": models.SupportedExternalCapabilities,
		"policies":     policies,
		"allowance":    allowance,
		"observed_at":  time.Now().UTC(),
	})
}

type updateExternalProviderPolicyRequest struct {
	ExpectedVersion      int64    `json:"expected_version"`
	Tier0Enabled         bool     `json:"tier0_enabled"`
	Tier1FreeEnabled     bool     `json:"tier1_free_enabled"`
	Tier2PaidEnabled     bool     `json:"tier2_paid_enabled"`
	Tier3OfficialEnabled bool     `json:"tier3_official_enabled"`
	PinnedAdapters       []string `json:"pinned_adapters"`
	MaxCostPerCallUSD    string   `json:"max_cost_per_call_usd"`
	DailyFreeSoftCap     int      `json:"daily_free_soft_cap"`
	RawCacheTTLSec       int      `json:"raw_cache_ttl_sec"`
	BreakerFailThreshold int      `json:"breaker_fail_threshold"`
	BreakerCooldownSec   int      `json:"breaker_cooldown_sec"`
}

func validateUpdateExternalProviderPolicy(req updateExternalProviderPolicyRequest) (string, datatypes.JSON, error) {
	if req.ExpectedVersion < 1 {
		return "", nil, errors.New("expected_version must be >= 1")
	}
	costNorm, _, err := parseNonNegativeDecimalUSD(req.MaxCostPerCallUSD)
	if err != nil {
		return "", nil, fmt.Errorf("max_cost_per_call_usd: %w", err)
	}
	if req.DailyFreeSoftCap < 0 || req.DailyFreeSoftCap > 10000 {
		return "", nil, errors.New("daily_free_soft_cap must be 0..10000")
	}
	if req.RawCacheTTLSec < 0 || req.RawCacheTTLSec > 86400 {
		return "", nil, errors.New("raw_cache_ttl_sec must be 0..86400")
	}
	if req.BreakerFailThreshold < 1 || req.BreakerFailThreshold > 100 {
		return "", nil, errors.New("breaker_fail_threshold must be 1..100")
	}
	if req.BreakerCooldownSec < 10 || req.BreakerCooldownSec > 86400 {
		return "", nil, errors.New("breaker_cooldown_sec must be 10..86400")
	}
	cleaned := make([]string, 0, len(req.PinnedAdapters))
	for _, a := range req.PinnedAdapters {
		trimmed := strings.TrimSpace(a)
		if trimmed != "" && len(trimmed) <= 160 {
			cleaned = append(cleaned, trimmed)
		}
	}
	pinnedJSON, _ := json.Marshal(cleaned)
	return costNorm, datatypes.JSON(pinnedJSON), nil
}

// AdminUpdateExternalProviderPolicy updates one capability's tier routing and
// cost guardrails using optimistic expected_version locking.
func AdminUpdateExternalProviderPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	capability := strings.TrimSpace(c.Param("capability"))
	if !models.IsValidExternalCapability(capability) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported capability", "code": "INVALID_CAPABILITY"})
		return
	}
	var req updateExternalProviderPolicyRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request body"})
		return
	}
	costNorm, pinnedJSON, err := validateUpdateExternalProviderPolicy(req)
	if err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": err.Error(), "code": "VALIDATION_ERROR"})
		return
	}

	db := c.MustGet("db").(*gorm.DB)
	now := time.Now().UTC()
	var updated models.ExternalProviderPolicy

	txErr := db.Transaction(func(tx *gorm.DB) error {
		var existing models.ExternalProviderPolicy
		err := tx.Clauses(clause.Locking{Strength: "UPDATE"}).
			Where("tenant_id = ? AND capability = ?", principal.TenantID, capability).
			First(&existing).Error
		if errors.Is(err, gorm.ErrRecordNotFound) {
			if req.ExpectedVersion != 1 {
				return errors.New("VERSION_CONFLICT")
			}
			updated = models.ExternalProviderPolicy{
				TenantID:             principal.TenantID,
				Capability:           capability,
				Tier0Enabled:         req.Tier0Enabled,
				Tier1FreeEnabled:     req.Tier1FreeEnabled,
				Tier2PaidEnabled:     req.Tier2PaidEnabled,
				Tier3OfficialEnabled: req.Tier3OfficialEnabled,
				PinnedAdapters:       pinnedJSON,
				MaxCostPerCallUSD:    costNorm,
				DailyFreeSoftCap:     req.DailyFreeSoftCap,
				RawCacheTTLSec:       req.RawCacheTTLSec,
				BreakerFailThreshold: req.BreakerFailThreshold,
				BreakerCooldownSec:   req.BreakerCooldownSec,
				Version:              2,
				UpdatedBy:            principal.UserID,
				CreatedAt:            now,
				UpdatedAt:            now,
			}
			return tx.Create(&updated).Error
		}
		if err != nil {
			return err
		}
		if existing.Version != req.ExpectedVersion {
			return errors.New("VERSION_CONFLICT")
		}
		existing.Tier0Enabled = req.Tier0Enabled
		existing.Tier1FreeEnabled = req.Tier1FreeEnabled
		existing.Tier2PaidEnabled = req.Tier2PaidEnabled
		existing.Tier3OfficialEnabled = req.Tier3OfficialEnabled
		existing.PinnedAdapters = pinnedJSON
		existing.MaxCostPerCallUSD = costNorm
		existing.DailyFreeSoftCap = req.DailyFreeSoftCap
		existing.RawCacheTTLSec = req.RawCacheTTLSec
		existing.BreakerFailThreshold = req.BreakerFailThreshold
		existing.BreakerCooldownSec = req.BreakerCooldownSec
		existing.Version = existing.Version + 1
		existing.UpdatedBy = principal.UserID
		existing.UpdatedAt = now
		if err := tx.Save(&existing).Error; err != nil {
			return err
		}
		updated = existing
		return nil
	})
	if txErr != nil {
		if txErr.Error() == "VERSION_CONFLICT" {
			c.JSON(http.StatusConflict, gin.H{"error": "policy was modified by another operator; reload before saving", "code": "VERSION_CONFLICT"})
			return
		}
		if isMissingExternalProviderTableErr(txErr) {
			c.JSON(http.StatusServiceUnavailable, gin.H{"error": "external_provider_policies schema not migrated yet", "code": "SCHEMA_NOT_READY"})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to update external provider policy"})
		return
	}
	notifyAggregationExternalPolicyChanged(principal.TenantID)
	c.JSON(http.StatusOK, updated)
}

func notifyAggregationExternalPolicyChanged(tenantID string) {
	base := strings.TrimRight(os.Getenv("AGGREGATION_BASE_URL"), "/")
	if base == "" {
		return
	}
	payload, _ := json.Marshal(map[string]string{"tenant_id": tenantID})
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, base+"/internal/external-providers/policy-changed", bytes.NewReader(payload))
		if err != nil {
			return
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+aggregationInternalServiceToken())
		resp, err := (&http.Client{Timeout: 2 * time.Second}).Do(req)
		if err == nil && resp != nil {
			_ = resp.Body.Close()
		}
	}()
}

type externalAdapterHealthView struct {
	models.ExternalAdapterHealthRollup
	ZeroYieldRate   float64  `json:"zero_yield_rate"`
	ErrorRate       float64  `json:"error_rate"`
	DriftRate       float64  `json:"drift_rate"`
	USDPerReadyItem *float64 `json:"usd_per_ready_item"`
}

func computeAdapterHealthView(r models.ExternalAdapterHealthRollup) externalAdapterHealthView {
	v := externalAdapterHealthView{ExternalAdapterHealthRollup: r}
	if r.CallsTotal > 0 {
		denom := float64(r.CallsTotal)
		v.ZeroYieldRate = float64(r.CallsEmpty) / denom
		v.ErrorRate = float64(r.CallsProviderErr+r.CallsRateLimited) / denom
		v.DriftRate = float64(r.CallsSchemaDrift) / denom
	}
	if r.ReadyItemsYielded > 0 {
		if cost, err := strconv.ParseFloat(r.SettledCostUSD, 64); err == nil && !math.IsNaN(cost) && !math.IsInf(cost, 0) {
			per := cost / float64(r.ReadyItemsYielded)
			v.USDPerReadyItem = &per
		}
	}
	return v
}

// AdminListExternalAdapterHealth returns bounded adapter health, latency, drift,
// and cost-per-usable-item rollups for Platform-Console.
func AdminListExternalAdapterHealth(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	hours, _ := strconv.Atoi(c.DefaultQuery("hours", "24"))
	if hours <= 0 {
		hours = 24
	}
	if hours > 720 {
		hours = 720
	}
	capability := strings.TrimSpace(c.Query("capability"))
	if capability != "" && !models.IsValidExternalCapability(capability) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unsupported capability", "code": "INVALID_CAPABILITY"})
		return
	}

	db := c.MustGet("db").(*gorm.DB)
	since := time.Now().UTC().Add(-time.Duration(hours) * time.Hour)
	q := db.Where("tenant_id = ? AND window_start >= ?", principal.TenantID, since)
	if capability != "" {
		q = q.Where("capability = ?", capability)
	}
	var rows []models.ExternalAdapterHealthRollup
	if err := q.Order("window_start DESC, calls_total DESC").Limit(500).Find(&rows).Error; err != nil {
		if isMissingExternalProviderTableErr(err) {
			c.JSON(http.StatusOK, gin.H{
				"tenant_id":    principal.TenantID,
				"schema_ready": false,
				"hours":        hours,
				"rollups":      []externalAdapterHealthView{},
				"observed_at":  time.Now().UTC(),
			})
			return
		}
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to load adapter health"})
		return
	}
	views := make([]externalAdapterHealthView, 0, len(rows))
	for _, r := range rows {
		views = append(views, computeAdapterHealthView(r))
	}
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":    principal.TenantID,
		"schema_ready": true,
		"hours":        hours,
		"rollups":      views,
		"observed_at":  time.Now().UTC(),
	})
}
