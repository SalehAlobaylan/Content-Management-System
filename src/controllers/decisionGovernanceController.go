package controllers

import (
	"content-management-system/src/models"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"gorm.io/datatypes"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
)

// DecisionCalibrationMetrics summarizes rolling human-only calibration quality.
type DecisionCalibrationMetrics struct {
	HumanSamples         int      `json:"human_samples"`
	ExcludedSelfGraded   int      `json:"excluded_self_graded"`
	BrierScore           *float64 `json:"brier_score"`
	ECE                  *float64 `json:"ece"`
	ShadowAgreement      *float64 `json:"shadow_agreement"`
	PrecisionAtThreshold *float64 `json:"precision_at_threshold"`
	RecallAtThreshold    *float64 `json:"recall_at_threshold"`
	CalibrationDegraded  bool     `json:"calibration_degraded"`
}

// ComputeDecisionCalibrationMetrics computes Brier score, 10-bin ECE, agreement,
// and precision/recall at >= 0.75 strictly over human-resolved observations.
// Rows with ExcludedSelfGraded == true are NEVER included in any accuracy metric.
func ComputeDecisionCalibrationMetrics(obs []models.DecisionCalibrationObservation) DecisionCalibrationMetrics {
	var m DecisionCalibrationMetrics
	type bin struct {
		count   int
		probSum float64
		accSum  float64
	}
	var bins [10]bin

	var brierSum float64
	var agreed int
	var tp, fp, fn int

	for _, o := range obs {
		if o.ExcludedSelfGraded {
			m.ExcludedSelfGraded++
			continue
		}
		if o.HumanLabel == nil || strings.TrimSpace(*o.HumanLabel) == "" {
			continue
		}
		p := o.PredictedProb
		if math.IsNaN(p) || math.IsInf(p, 0) {
			continue
		}
		if p < 0 {
			p = 0
		} else if p > 1 {
			p = 1
		}

		matched := strings.EqualFold(strings.TrimSpace(o.PredictedLabel), strings.TrimSpace(*o.HumanLabel))
		y := 0.0
		if matched {
			y = 1.0
			agreed++
		}
		diff := p - y
		brierSum += diff * diff
		m.HumanSamples++

		binIdx := int(math.Floor(p * 10.0))
		if binIdx < 0 {
			binIdx = 0
		}
		if binIdx >= 10 {
			binIdx = 9
		}
		bins[binIdx].count++
		bins[binIdx].probSum += p
		bins[binIdx].accSum += y

		// High-certainty threshold (>= 0.75) precision/recall relative to agreement.
		if p >= 0.75 {
			if matched {
				tp++
			} else {
				fp++
			}
		} else if matched {
			fn++
		}
	}

	if m.HumanSamples == 0 {
		return m
	}

	n := float64(m.HumanSamples)
	brier := math.Round((brierSum/n)*10000) / 10000
	agreement := math.Round((float64(agreed)/n)*10000) / 10000

	var eceSum float64
	for _, b := range bins {
		if b.count == 0 {
			continue
		}
		avgConf := b.probSum / float64(b.count)
		avgAcc := b.accSum / float64(b.count)
		eceSum += (float64(b.count) / n) * math.Abs(avgAcc-avgConf)
	}
	ece := math.Round(eceSum*10000) / 10000

	m.BrierScore = &brier
	m.ECE = &ece
	m.ShadowAgreement = &agreement
	if tp+fp > 0 {
		prec := math.Round((float64(tp)/float64(tp+fp))*10000) / 10000
		m.PrecisionAtThreshold = &prec
	}
	if tp+fn > 0 {
		rec := math.Round((float64(tp)/float64(tp+fn))*10000) / 10000
		m.RecallAtThreshold = &rec
	}
	m.CalibrationDegraded = m.HumanSamples >= models.DecisionDegradedMinSamples && brier > models.DecisionDegradedBrierAlert
	return m
}

// ValidateDecisionPolicyPromotion enforces the server-side Shadow -> Active calibration gate.
func ValidateDecisionPolicyPromotion(targetMode string, metrics DecisionCalibrationMetrics) (bool, string) {
	if targetMode != models.DecisionModeActive {
		return true, ""
	}
	if metrics.HumanSamples < models.DecisionMinCalibrationSamples {
		return false, fmt.Sprintf(
			"Promotion to active requires at least %d independent human-resolved calibration samples (currently %d).",
			models.DecisionMinCalibrationSamples, metrics.HumanSamples,
		)
	}
	if metrics.BrierScore == nil || *metrics.BrierScore > models.DecisionMaxActiveBrier {
		brier := 1.0
		if metrics.BrierScore != nil {
			brier = *metrics.BrierScore
		}
		return false, fmt.Sprintf(
			"Promotion to active requires Brier score <= %.2f (currently %.4f).",
			models.DecisionMaxActiveBrier, brier,
		)
	}
	return true, ""
}

// RecordDecisionHumanResolution joins an independent human resolution (or marks an
// autopilot-applied resolution with excluded_self_graded = true) against unresolved
// decision_calibration_observations. Best-effort; never blocks the caller.
func RecordDecisionHumanResolution(
	db *gorm.DB,
	tenantID, taskKey, subjectID, humanLabel, actorID string,
	resolvedByAutopilot bool,
) {
	if db == nil || strings.TrimSpace(subjectID) == "" || !models.IsRegisteredDecisionTask(taskKey) {
		return
	}
	now := time.Now().UTC()
	label := strings.TrimSpace(humanLabel)
	actor := strings.TrimSpace(actorID)
	_ = db.Model(&models.DecisionCalibrationObservation{}).
		Where("tenant_id = ? AND task_key = ? AND subject_id = ? AND resolved_at IS NULL", tenantID, taskKey, subjectID).
		Updates(map[string]interface{}{
			"human_label":          label,
			"human_actor_id":       actor,
			"excluded_self_graded": resolvedByAutopilot,
			"resolved_at":          now,
		}).Error
}

func loadEffectiveDecisionPolicies(db *gorm.DB, tenantID string) []models.DecisionTaskPolicy {
	var rows []models.DecisionTaskPolicy
	if db != nil {
		_ = db.Where("tenant_id = ?", tenantID).Find(&rows).Error
	}
	byKey := make(map[string]models.DecisionTaskPolicy, len(rows))
	for _, r := range rows {
		byKey[r.TaskKey] = r
	}
	out := make([]models.DecisionTaskPolicy, 0, len(models.DecisionRegisteredTasks))
	for _, key := range models.DecisionRegisteredTasks {
		if existing, ok := byKey[key]; ok {
			out = append(out, existing)
		} else {
			out = append(out, models.DefaultDecisionTaskPolicy(tenantID, key))
		}
	}
	return out
}

// InternalGetDecisionPolicies handles GET /internal/decision/policies.
func InternalGetDecisionPolicies(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	tenantID := strings.TrimSpace(c.Query("tenant_id"))
	if tenantID == "" {
		tenantID = "default"
	}
	c.JSON(http.StatusOK, gin.H{
		"tenant_id": tenantID,
		"policies":  loadEffectiveDecisionPolicies(db, tenantID),
	})
}

type ingestDecisionObservationInput struct {
	TenantID        string                 `json:"tenant_id"`
	TaskKey         string                 `json:"task_key"`
	TaskVersion     string                 `json:"task_version"`
	SubjectID       string                 `json:"subject_id"`
	BackendProvider string                 `json:"backend_provider"`
	BackendModel    string                 `json:"backend_model"`
	PredictedLabel  string                 `json:"predicted_label"`
	PredictedProb   float64                `json:"predicted_prob"`
	FullOutcome     map[string]interface{} `json:"full_outcome"`
}

// InternalIngestDecisionObservations handles POST /internal/decision/observations.
func InternalIngestDecisionObservations(c *gin.Context) {
	db := c.MustGet("db").(*gorm.DB)
	var req struct {
		Observations []ingestDecisionObservationInput `json:"observations"`
	}
	if err := c.ShouldBindJSON(&req); err != nil || len(req.Observations) == 0 || len(req.Observations) > 100 {
		c.JSON(http.StatusBadRequest, gin.H{"error": "send 1..100 decision observations"})
		return
	}

	now := time.Now().UTC()
	rows := make([]models.DecisionCalibrationObservation, 0, len(req.Observations))
	for _, in := range req.Observations {
		if !models.IsRegisteredDecisionTask(in.TaskKey) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "unregistered task_key: " + in.TaskKey})
			return
		}
		if math.IsNaN(in.PredictedProb) || math.IsInf(in.PredictedProb, 0) || in.PredictedProb < 0 || in.PredictedProb > 1 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "predicted_prob must be finite in [0, 1]"})
			return
		}
		if strings.TrimSpace(in.SubjectID) == "" || strings.TrimSpace(in.PredictedLabel) == "" {
			c.JSON(http.StatusBadRequest, gin.H{"error": "subject_id and predicted_label are required"})
			return
		}
		tenant := strings.TrimSpace(in.TenantID)
		if tenant == "" {
			tenant = "default"
		}
		version := strings.TrimSpace(in.TaskVersion)
		if version == "" {
			version = "v1"
		}
		rawOutcome, _ := json.Marshal(in.FullOutcome)
		if len(rawOutcome) == 0 || string(rawOutcome) == "null" {
			rawOutcome = []byte("{}")
		}
		rows = append(rows, models.DecisionCalibrationObservation{
			TenantID:        tenant,
			TaskKey:         in.TaskKey,
			TaskVersion:     version,
			SubjectID:       strings.TrimSpace(in.SubjectID),
			BackendProvider: strings.TrimSpace(in.BackendProvider),
			BackendModel:    strings.TrimSpace(in.BackendModel),
			PredictedLabel:  strings.TrimSpace(in.PredictedLabel),
			PredictedProb:   in.PredictedProb,
			FullOutcome:     datatypes.JSON(rawOutcome),
			ObservedAt:      now,
		})
	}

	if err := db.Create(&rows).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to persist decision observations"})
		return
	}
	c.JSON(http.StatusOK, gin.H{"accepted": len(rows)})
}

type decisionTaskSpendSummary struct {
	Calls30d          int64   `json:"calls_30d"`
	CachedCalls30d    int64   `json:"cached_calls_30d"`
	CostUSD30d        float64 `json:"cost_usd_30d"`
	AvoidedCostUSD30d float64 `json:"avoided_cost_usd_30d"`
	S2EscalationRate  float64 `json:"s2_escalation_rate"`
}

type decisionTaskPolicyView struct {
	Policy      models.DecisionTaskPolicy  `json:"policy"`
	Calibration DecisionCalibrationMetrics `json:"calibration"`
	Spend       decisionTaskSpendSummary   `json:"spend"`
	CanActivate bool                       `json:"can_activate"`
	GateReason  string                     `json:"gate_reason,omitempty"`
}

func loadCalibrationMetricsByTask(db *gorm.DB, tenantID string, windowDays int) map[string]DecisionCalibrationMetrics {
	since := time.Now().UTC().Add(-time.Duration(windowDays) * 24 * time.Hour)
	var obs []models.DecisionCalibrationObservation
	_ = db.Where("tenant_id = ? AND observed_at >= ?", tenantID, since).Find(&obs).Error

	grouped := make(map[string][]models.DecisionCalibrationObservation, len(models.DecisionRegisteredTasks))
	for _, o := range obs {
		grouped[o.TaskKey] = append(grouped[o.TaskKey], o)
	}
	out := make(map[string]DecisionCalibrationMetrics, len(models.DecisionRegisteredTasks))
	for _, key := range models.DecisionRegisteredTasks {
		out[key] = ComputeDecisionCalibrationMetrics(grouped[key])
	}
	return out
}

func loadDecisionSpendByTask(db *gorm.DB, tenantID string) map[string]decisionTaskSpendSummary {
	since := time.Now().UTC().Add(-30 * 24 * time.Hour)
	type row struct {
		Operation string  `gorm:"column:operation"`
		Calls     int64   `gorm:"column:calls"`
		Cached    int64   `gorm:"column:cached"`
		Cost      float64 `gorm:"column:cost"`
		Avoided   float64 `gorm:"column:avoided"`
	}
	var rows []row
	_ = db.Model(&models.AISpendEvent{}).
		Select("operation, COALESCE(SUM(event_count),0) AS calls, COALESCE(SUM(CASE WHEN cached THEN event_count ELSE 0 END),0) AS cached, COALESCE(SUM(cost_usd),0) AS cost, COALESCE(SUM(avoided_cost_estimated),0) AS avoided").
		Where("tenant_id = ? AND spend_class = ? AND occurred_at >= ?", tenantID, "decision_s1", since).
		Group("operation").
		Scan(&rows).Error

	out := make(map[string]decisionTaskSpendSummary, len(rows))
	for _, r := range rows {
		out[r.Operation] = decisionTaskSpendSummary{
			Calls30d:          r.Calls,
			CachedCalls30d:    r.Cached,
			CostUSD30d:        r.Cost,
			AvoidedCostUSD30d: r.Avoided,
		}
	}
	return out
}

// AdminListDecisionPolicies handles GET /admin/enrichment/decision/policies.
func AdminListDecisionPolicies(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	policies := loadEffectiveDecisionPolicies(db, principal.TenantID)
	calibByTask := loadCalibrationMetricsByTask(db, principal.TenantID, 30)
	spendByTask := loadDecisionSpendByTask(db, principal.TenantID)

	items := make([]decisionTaskPolicyView, 0, len(policies))
	degradedCount := 0
	for _, p := range policies {
		cal := calibByTask[p.TaskKey]
		if cal.CalibrationDegraded {
			degradedCount++
		}
		canAct, reason := ValidateDecisionPolicyPromotion(models.DecisionModeActive, cal)
		items = append(items, decisionTaskPolicyView{
			Policy:      p,
			Calibration: cal,
			Spend:       spendByTask[p.TaskKey],
			CanActivate: canAct,
			GateReason:  reason,
		})
	}
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":      principal.TenantID,
		"degraded_count": degradedCount,
		"min_samples":    models.DecisionMinCalibrationSamples,
		"max_brier":      models.DecisionMaxActiveBrier,
		"tasks":          items,
	})
}

type updateDecisionPolicyRequest struct {
	Mode              *string  `json:"mode"`
	BackendPreference *string  `json:"backend_preference"`
	S2CascadeLowP     *float64 `json:"s2_cascade_low_p"`
	S2CascadeHighP    *float64 `json:"s2_cascade_high_p"`
	DailyCapUSD       *float64 `json:"daily_cap_usd"`
	Version           *int64   `json:"version"`
}

// AdminUpdateDecisionPolicy handles PUT /admin/enrichment/decision/policies/:task_key.
func AdminUpdateDecisionPolicy(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	taskKey := strings.TrimSpace(c.Param("task_key"))
	if !models.IsRegisteredDecisionTask(taskKey) {
		c.JSON(http.StatusBadRequest, gin.H{"error": "unregistered decision task_key", "code": "UNKNOWN_TASK"})
		return
	}

	var req updateDecisionPolicyRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request: " + err.Error(), "code": "INVALID_REQUEST"})
		return
	}

	db := c.MustGet("db").(*gorm.DB)
	var current models.DecisionTaskPolicy
	err := db.Where("tenant_id = ? AND task_key = ?", principal.TenantID, taskKey).First(&current).Error
	if err != nil {
		current = models.DefaultDecisionTaskPolicy(principal.TenantID, taskKey)
	}

	if req.Version != nil && *req.Version != current.Version {
		c.JSON(http.StatusConflict, gin.H{
			"error":           "policy version conflict; refresh and retry",
			"code":            "VERSION_CONFLICT",
			"current_version": current.Version,
		})
		return
	}

	if req.Mode != nil {
		m := strings.TrimSpace(*req.Mode)
		if !models.IsValidDecisionMode(m) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "mode must be disabled, shadow, or active", "code": "INVALID_MODE"})
			return
		}
		if m == models.DecisionModeActive && current.Mode != models.DecisionModeActive {
			cal := loadCalibrationMetricsByTask(db, principal.TenantID, 30)[taskKey]
			if okPromo, reason := ValidateDecisionPolicyPromotion(m, cal); !okPromo {
				c.JSON(http.StatusConflict, gin.H{
					"error":       reason,
					"code":        "CALIBRATION_GATE_UNEARNED",
					"calibration": cal,
				})
				return
			}
		}
		current.Mode = m
	}

	if req.BackendPreference != nil {
		b := strings.TrimSpace(*req.BackendPreference)
		if !models.IsValidDecisionBackend(b) {
			c.JSON(http.StatusBadRequest, gin.H{"error": "backend_preference must be monid_jev or structured_llm", "code": "INVALID_BACKEND"})
			return
		}
		current.BackendPreference = b
	}

	if req.S2CascadeLowP != nil {
		current.S2CascadeLowP = *req.S2CascadeLowP
	}
	if req.S2CascadeHighP != nil {
		current.S2CascadeHighP = *req.S2CascadeHighP
	}
	if current.S2CascadeLowP < 0 || current.S2CascadeHighP > 1 || current.S2CascadeLowP > current.S2CascadeHighP {
		c.JSON(http.StatusBadRequest, gin.H{"error": "require 0 <= s2_cascade_low_p <= s2_cascade_high_p <= 1", "code": "INVALID_THRESHOLDS"})
		return
	}
	if req.DailyCapUSD != nil {
		if *req.DailyCapUSD < 0 {
			c.JSON(http.StatusBadRequest, gin.H{"error": "daily_cap_usd must be >= 0", "code": "INVALID_CAP"})
			return
		}
		current.DailyCapUSD = req.DailyCapUSD
	}

	current.TenantID = principal.TenantID
	current.TaskKey = taskKey
	current.Version++
	actor := principal.Email
	current.UpdatedBy = &actor
	current.UpdatedAt = time.Now().UTC()
	current.ID = 0

	if err := db.Clauses(clause.OnConflict{
		Columns: []clause.Column{{Name: "tenant_id"}, {Name: "task_key"}},
		DoUpdates: clause.AssignmentColumns([]string{
			"mode", "backend_preference", "s2_cascade_low_p", "s2_cascade_high_p",
			"daily_cap_usd", "version", "updated_by", "updated_at",
		}),
	}).Create(&current).Error; err != nil {
		c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to save decision policy"})
		return
	}

	c.JSON(http.StatusOK, gin.H{"policy": current})
}

// AdminGetDecisionCalibration handles GET /admin/enrichment/decision/calibration.
func AdminGetDecisionCalibration(c *gin.Context) {
	principal, ok := requireAdminPrincipal(c)
	if !ok {
		return
	}
	db := c.MustGet("db").(*gorm.DB)
	calib30d := loadCalibrationMetricsByTask(db, principal.TenantID, 30)
	calib7d := loadCalibrationMetricsByTask(db, principal.TenantID, 7)

	degradedTasks := []string{}
	for _, key := range models.DecisionRegisteredTasks {
		if calib7d[key].CalibrationDegraded || calib30d[key].CalibrationDegraded {
			degradedTasks = append(degradedTasks, key)
		}
	}
	c.JSON(http.StatusOK, gin.H{
		"tenant_id":      principal.TenantID,
		"window_30d":     calib30d,
		"window_7d":      calib7d,
		"degraded_tasks": degradedTasks,
	})
}
