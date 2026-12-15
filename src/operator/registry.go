package operator

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
)

// OperatorCollectorDescriptor is the code-owned metadata for an evidence
// collector registered with Wahb Operator. No dynamic DB-injected code is
// permitted; progressive hydration filters strictly by RequiredPermissions
// before ranking or serialization.
type OperatorCollectorDescriptor struct {
	Key                 string   `json:"key"`
	Domain              string   `json:"domain"`
	RequiredPermissions []string `json:"required_permissions"`
	KeywordsEN          []string `json:"keywords_en"`
	KeywordsAR          []string `json:"keywords_ar"`
	SchemaFingerprint   string   `json:"schema_fingerprint"`
	MaxTokenBudget      int      `json:"max_token_budget"`
}

func collectorSchemaFingerprint(key string, fields string) string {
	sum := sha256.Sum256([]byte("wahb-operator-collector-schema/v1:" + key + ":" + fields))
	return hex.EncodeToString(sum[:])
}

// DefaultCollectorRegistry returns the canonical code-owned evidence collector
// descriptors spanning all active Wahb operational domains.
func DefaultCollectorRegistry() []OperatorCollectorDescriptor {
	return []OperatorCollectorDescriptor{
		{
			Key:                 "external_providers.adapter_health",
			Domain:              "ai_economics",
			RequiredPermissions: []string{"economics:read"},
			KeywordsEN:          []string{"external", "adapter", "monid", "provider", "zero items", "0 items", "rate limit", "429", "quota", "schema drift", "fallback", "tier0", "tier1", "tier2", "provenance"},
			KeywordsAR:          []string{"مزود خارجي", "محول", "صفر عناصر", "حد الطلبات", "حصة", "انجراف المخطط", "بديل", "مصدر خارجي"},
			SchemaFingerprint:   collectorSchemaFingerprint("external_providers.adapter_health", "capability,adapter_id,tier,provenance_code,calls_total,calls_empty,calls_rate_limited,settled_cost_usd,deep_link"),
			MaxTokenBudget:      650,
		},
		{
			Key:                 "ai_economics.spend_and_budgets",
			Domain:              "ai_economics",
			RequiredPermissions: []string{"economics:read"},
			KeywordsEN:          []string{"spend", "budget", "cost", "usd", "price book", "llm", "tokens", "invoice", "economics", "over pace", "cap", "decision_s1"},
			KeywordsAR:          []string{"إنفاق", "ميزانية", "تكلفة", "دولار", "أسعار", "رموز", "اقتصاديات", "سقف"},
			SchemaFingerprint:   collectorSchemaFingerprint("ai_economics.spend_and_budgets", "verdict,spend_usd,cap_usd,utilization_pct,by_spend_class,price_book_as_of"),
			MaxTokenBudget:      750,
		},
		{
			Key:                 "news_circulation.slide_health",
			Domain:              "news_circulation",
			RequiredPermissions: []string{"news:read"},
			KeywordsEN:          []string{"news", "story", "slide", "cluster", "headline", "circulation", "article", "featured", "related"},
			KeywordsAR:          []string{"أخبار", "قصة", "شريحة", "عنقود", "عنوان", "تداول الأخبار", "مقال"},
			SchemaFingerprint:   collectorSchemaFingerprint("news_circulation.slide_health", "slides_ready,clusters_active,stale_stories,lead_diversity"),
			MaxTokenBudget:      700,
		},
		{
			Key:                 "media_circulation.supply_continuity",
			Domain:              "media_circulation",
			RequiredPermissions: []string{"media:read"},
			KeywordsEN:          []string{"pods", "supply", "episode", "continuity", "lease", "admission", "playback", "circulation", "audio", "podcast"},
			KeywordsAR:          []string{"بودكاست", "توريد", "حلقة", "استمرارية", "تشغيل", "صوت", "تداول الوسائط"},
			SchemaFingerprint:   collectorSchemaFingerprint("media_circulation.supply_continuity", "episodes_ready,missed_admissions,active_leases,playback_failures"),
			MaxTokenBudget:      800,
		},
		{
			Key:                 "atomization.chapter_pipeline",
			Domain:              "atomization",
			RequiredPermissions: []string{"media:read"},
			KeywordsEN:          []string{"atomization", "chapter", "hook", "transcript", "long media", "2400", "270", "merge", "outlier", "prescreen"},
			KeywordsAR:          []string{"تجزئة", "فصل", "فصول", "نص", "تفريغ", "مقطع", "خطاف"},
			SchemaFingerprint:   collectorSchemaFingerprint("atomization.chapter_pipeline", "parents_pending,chapters_ready,short_merges,review_queue"),
			MaxTokenBudget:      700,
		},
		{
			Key:                 "feed_integrity.snapshot_guards",
			Domain:              "feed_integrity",
			RequiredPermissions: []string{"feeds:read"},
			KeywordsEN:          []string{"feed", "integrity", "empty feed", "stale feed", "duplicate", "cursor", "visibility", "guard"},
			KeywordsAR:          []string{"خلاصة", "سلامة الخلاصة", "تكرار", "مؤشر", "ظهور"},
			SchemaFingerprint:   collectorSchemaFingerprint("feed_integrity.snapshot_guards", "pods_status,news_status,suppressed_episodes,snapshot_age_sec"),
			MaxTokenBudget:      650,
		},
		{
			Key:                 "real_experience.probe_telemetry",
			Domain:              "real_experience",
			RequiredPermissions: []string{"feeds:read"},
			KeywordsEN:          []string{"real experience", "ux", "latency", "p95", "buffering", "playback error", "probe", "incident"},
			KeywordsAR:          []string{"تجربة المستخدم", "زمن الاستجابة", "تقطع", "حادث", "فحص"},
			SchemaFingerprint:   collectorSchemaFingerprint("real_experience.probe_telemetry", "open_incidents,p95_ttfb_ms,playback_success_rate"),
			MaxTokenBudget:      600,
		},
		{
			Key:                 "sources.ingestion_health",
			Domain:              "sources",
			RequiredPermissions: []string{"sources:read"},
			KeywordsEN:          []string{"source", "rss", "youtube", "reddit", "spotify", "x", "telegram", "fetch", "backfill", "ingest", "scrape"},
			KeywordsAR:          []string{"مصدر", "مصادر", "يوتيوب", "ريديت", "سبوتيفاي", "تليجرام", "جلب", "سحب"},
			SchemaFingerprint:   collectorSchemaFingerprint("sources.ingestion_health", "active_sources,failing_sources,zero_yield_sources,last_run_at"),
			MaxTokenBudget:      700,
		},
		{
			Key:                 "redundancy.dedupe_hygiene",
			Domain:              "redundancy",
			RequiredPermissions: []string{"content:read"},
			KeywordsEN:          []string{"redundancy", "duplicate", "dedupe", "canonical", "pair", "hygiene", "near duplicate"},
			KeywordsAR:          []string{"تكرار", "مكرر", "تنظيف", "أصلي", "أزواج مكررة"},
			SchemaFingerprint:   collectorSchemaFingerprint("redundancy.dedupe_hygiene", "open_pairs,confirmed_duplicates,hygiene_score"),
			MaxTokenBudget:      550,
		},
		{
			Key:                 "pipeline.queue_workers",
			Domain:              "pipeline",
			RequiredPermissions: []string{"pipeline:read"},
			KeywordsEN:          []string{"pipeline", "queue", "bullmq", "worker", "failed job", "retry", "backlog", "stuck", "dlq"},
			KeywordsAR:          []string{"خط المعالجة", "طابور", "عامل", "مهمة فاشلة", "إعادة المحاولة", "تراكم"},
			SchemaFingerprint:   collectorSchemaFingerprint("pipeline.queue_workers", "queues,failed_count,waiting_count,oldest_job_age_sec"),
			MaxTokenBudget:      650,
		},
		{
			Key:                 "enrichment.model_lanes",
			Domain:              "enrichment",
			RequiredPermissions: []string{"pipeline:read"},
			KeywordsEN:          []string{"enrichment", "embedding", "qwen", "reranker", "whisper", "deepgram", "transcription", "stt", "clip", "calibration", "brier"},
			KeywordsAR:          []string{"إثراء", "تضمين", "ترتيب", "تفريغ صوتي", "معايرة"},
			SchemaFingerprint:   collectorSchemaFingerprint("enrichment.model_lanes", "lane_utilization,llm_errors,stt_backlog,calibration_status"),
			MaxTokenBudget:      650,
		},
		{
			Key:                 "retention.storage_custody",
			Domain:              "retention",
			RequiredPermissions: []string{"retention:read"},
			KeywordsEN:          []string{"retention", "archive", "compaction", "storage", "ttl", "expiry", "custody", "disk"},
			KeywordsAR:          []string{"الاحتفاظ", "أرشفة", "ضغط", "تخزين", "انتهاء الصلاحية"},
			SchemaFingerprint:   collectorSchemaFingerprint("retention.storage_custody", "expiring_items,storage_gb,compaction_pending"),
			MaxTokenBudget:      550,
		},
		{
			Key:                 "topics_preferences.interest_graph",
			Domain:              "topics_preferences",
			RequiredPermissions: []string{"topics:read"},
			KeywordsEN:          []string{"topic", "preference", "trending", "social pulse", "interest", "remap", "proposal", "demand"},
			KeywordsAR:          []string{"موضوع", "مواضيع", "تفضيلات", "رائج", "نبض اجتماعي", "اهتمامات"},
			SchemaFingerprint:   collectorSchemaFingerprint("topics_preferences.interest_graph", "active_topics,trending_topics,pending_proposals,social_pulse_clusters"),
			MaxTokenBudget:      600,
		},
		{
			Key:                 "system_health.service_readiness",
			Domain:              "system_health",
			RequiredPermissions: []string{"system:read"},
			KeywordsEN:          []string{"health", "service", "down", "uptime", "postgres", "neon", "redis", "crash", "outage", "status"},
			KeywordsAR:          []string{"صحة النظام", "خدمة", "توقف", "حالة", "قاعدة بيانات", "ريديس"},
			SchemaFingerprint:   collectorSchemaFingerprint("system_health.service_readiness", "services,degraded_count,active_incidents"),
			MaxTokenBudget:      600,
		},
		{
			Key:                 "moderation.safety_queue",
			Domain:              "moderation",
			RequiredPermissions: []string{"moderation:read"},
			KeywordsEN:          []string{"moderation", "report", "flag", "safety", "blocked", "policy", "spam", "abuse"},
			KeywordsAR:          []string{"إشراف", "بلاغ", "محتوى مخالف", "سلامة", "حظر"},
			SchemaFingerprint:   collectorSchemaFingerprint("moderation.safety_queue", "open_reports,escalated_count,sla_breaches"),
			MaxTokenBudget:      550,
		},
	}
}

// LookupCollector finds a collector descriptor by key.
func LookupCollector(key string) (OperatorCollectorDescriptor, bool) {
	trimmed := strings.TrimSpace(key)
	for _, d := range DefaultCollectorRegistry() {
		if d.Key == trimmed {
			return d, true
		}
	}
	return OperatorCollectorDescriptor{}, false
}
