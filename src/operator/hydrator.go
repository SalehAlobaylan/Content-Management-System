package operator

import (
	"sort"
	"strings"
)

const (
	// DefaultMaxHydratedCollectors is the code-default cap K for progressive
	// discover -> inspect hydration (Plan 06 §2.1).
	DefaultMaxHydratedCollectors = 4
	// DefaultPacketTokenBudget caps total collector schema/evidence tokens in a
	// hydrated DecisionPacket.
	DefaultPacketTokenBudget = 3200
)

// HydrationRequest captures the inputs to CMS-side progressive collector
// selection. Snapshot is checked FIRST so unauthorized collectors are never
// ranked, serialized, or leaked.
type HydrationRequest struct {
	Question            string
	RouteDomain         string
	Snapshot            AccessSnapshot
	DisabledCollectors  map[string]bool
	MaxCollectors       int
	MaxTokenBudget      int
	OptionalQueryScores map[string]float64 // optional Qwen3 cosine similarity when Enrichment /v1/embed/query is healthy
}

// HydrationResult records the selected collectors and token-savings telemetry
// persisted on OperatorInvestigation.
type HydrationResult struct {
	Selected                  []OperatorCollectorDescriptor `json:"selected"`
	SelectedKeys              []string                      `json:"selected_keys"`
	PacketTokenEstimate       int                           `json:"packet_token_estimate"`
	FullRegistryTokenEstimate int                           `json:"full_registry_token_estimate"`
	TokenReductionRatio       float64                       `json:"token_reduction_ratio"`
	FilteredOutByRBAC         int                           `json:"filtered_out_by_rbac"`
}

func collectorPermitted(snapshot AccessSnapshot, desc OperatorCollectorDescriptor) bool {
	if len(desc.RequiredPermissions) == 0 {
		return true
	}
	for _, perm := range desc.RequiredPermissions {
		if !snapshot.HasPermission(perm) {
			return false
		}
	}
	return true
}

func scoreCollector(questionLower string, desc OperatorCollectorDescriptor, optionalScores map[string]float64) float64 {
	var score float64
	if strings.Contains(questionLower, strings.ToLower(strings.ReplaceAll(desc.Domain, "_", " "))) ||
		strings.Contains(questionLower, strings.ToLower(desc.Domain)) {
		score += 3.0
	}
	for _, kw := range desc.KeywordsEN {
		kwLower := strings.ToLower(strings.TrimSpace(kw))
		if kwLower != "" && strings.Contains(questionLower, kwLower) {
			if strings.Contains(kwLower, " ") {
				score += 2.5
			} else {
				score += 1.5
			}
		}
	}
	for _, kw := range desc.KeywordsAR {
		kwTrim := strings.TrimSpace(kw)
		if kwTrim != "" && strings.Contains(questionLower, kwTrim) {
			if strings.Contains(kwTrim, " ") {
				score += 2.5
			} else {
				score += 1.5
			}
		}
	}
	if optionalScores != nil {
		if sim, ok := optionalScores[desc.Key]; ok && sim > 0 {
			score += sim * 4.0
		}
	}
	return score
}

// HydrateCollectors performs RBAC-first progressive collector selection
// (discover -> inspect) strictly inside CMS Go code.
func HydrateCollectors(req HydrationRequest, registry []OperatorCollectorDescriptor) HydrationResult {
	if len(registry) == 0 {
		registry = DefaultCollectorRegistry()
	}
	maxK := req.MaxCollectors
	if maxK <= 0 {
		maxK = DefaultMaxHydratedCollectors
	}
	maxTokens := req.MaxTokenBudget
	if maxTokens <= 0 {
		maxTokens = DefaultPacketTokenBudget
	}

	fullTokens := 0
	permitted := make([]OperatorCollectorDescriptor, 0, len(registry))
	filteredRBAC := 0

	for _, desc := range registry {
		fullTokens += desc.MaxTokenBudget
		if !collectorPermitted(req.Snapshot, desc) {
			filteredRBAC++
			continue
		}
		if req.DisabledCollectors != nil && req.DisabledCollectors[desc.Key] {
			continue
		}
		permitted = append(permitted, desc)
	}

	if len(permitted) == 0 {
		return HydrationResult{
			Selected:                  []OperatorCollectorDescriptor{},
			SelectedKeys:              []string{},
			PacketTokenEstimate:       0,
			FullRegistryTokenEstimate: fullTokens,
			TokenReductionRatio:       1.0,
			FilteredOutByRBAC:         filteredRBAC,
		}
	}

	questionLower := strings.ToLower(strings.TrimSpace(req.Question))
	routeDomain := strings.TrimSpace(req.RouteDomain)

	type scoredDesc struct {
		desc         OperatorCollectorDescriptor
		isRouteMatch bool
		score        float64
	}

	candidates := make([]scoredDesc, 0, len(permitted))
	for _, desc := range permitted {
		isRoute := routeDomain != "" && desc.Domain == routeDomain
		score := scoreCollector(questionLower, desc, req.OptionalQueryScores)
		candidates = append(candidates, scoredDesc{
			desc:         desc,
			isRouteMatch: isRoute,
			score:        score,
		})
	}

	sort.SliceStable(candidates, func(i, j int) bool {
		if candidates[i].isRouteMatch != candidates[j].isRouteMatch {
			return candidates[i].isRouteMatch
		}
		if candidates[i].score != candidates[j].score {
			return candidates[i].score > candidates[j].score
		}
		return candidates[i].desc.Key < candidates[j].desc.Key
	})

	selected := make([]OperatorCollectorDescriptor, 0, maxK)
	selectedKeys := make([]string, 0, maxK)
	usedTokens := 0

	for _, c := range candidates {
		if len(selected) >= maxK {
			break
		}
		// Only include non-route collectors if they scored > 0, unless nothing
		// has been selected yet (fallback to top-1 permitted collector).
		if !c.isRouteMatch && c.score <= 0 && len(selected) > 0 {
			continue
		}
		if len(selected) > 0 && usedTokens+c.desc.MaxTokenBudget > maxTokens {
			continue
		}
		selected = append(selected, c.desc)
		selectedKeys = append(selectedKeys, c.desc.Key)
		usedTokens += c.desc.MaxTokenBudget
	}

	reduction := 0.0
	if fullTokens > 0 {
		reduction = 1.0 - (float64(usedTokens) / float64(fullTokens))
		if reduction < 0 {
			reduction = 0
		}
	}

	return HydrationResult{
		Selected:                  selected,
		SelectedKeys:              selectedKeys,
		PacketTokenEstimate:       usedTokens,
		FullRegistryTokenEstimate: fullTokens,
		TokenReductionRatio:       reduction,
		FilteredOutByRBAC:         filteredRBAC,
	}
}
