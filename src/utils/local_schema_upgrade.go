package utils

import (
	"fmt"
	"os"

	"gorm.io/gorm"
)

const (
	PreservesExpiredProcessingHistory = "preserves_expired_processing_history"
	RequiresOwnerReconciliation       = "requires_owner_reconciliation"
	// Future timestamped migrations must choose a policy in the authoring tests.
	LocalMigrationPolicyBaseline = "20261002150000"
)

type LocalMigration struct{ Version, Checksum string }
type LocalMigrationPolicy struct{ Checksum, WorkScope string }

// Maintainer policy, not an operator setting. Each entry records review of the
// exact canonical SQL bytes; it does not approve execution or destructive SQL.
var localMigrationPolicies = map[string]LocalMigrationPolicy{
	// Catalog changes preserve processing history. The older workload migration
	// retains conservative owner reconciliation rather than relaxed qualification.
	"20261020010000_workload_governor.sql":      {"739b6f0ed8cd197164cdb5394dbaa0226758ec3f0d61b91f776c7a5ccae9d786", RequiresOwnerReconciliation},
	"20261102010000_reference_catalog.sql":      {"ac99195e0500767fb4affcfe137ba32c93a6f219f0ca744c48510d800e601de9", PreservesExpiredProcessingHistory},
	"20261102020000_reference_source_types.sql": {"88981ba5090ab183d5842bb63f1ddd31c1cc14f37de95e5cd8f5e134286f7c99", PreservesExpiredProcessingHistory},
	"20261103010000_news_source_activation.sql": {"858fc867e8af3add104ed70d63337979a3f4b50f7e0cfc92f631e26137117b41", PreservesExpiredProcessingHistory},
	// Redundancy tables/indexes only; no processing attempt/history is changed.
	"20261019010000_redundancy_hygiene_completion.sql":                    {"8f5fa8bc2f235312ef7b19d52cce586d45af2e0f654b83fa64c17d9ef266773b", PreservesExpiredProcessingHistory},
	"20261018020000_supply_owner_recovery.sql":                            {"bbfe3d0612715cd63e7fc872e728877fa6b64c80cfb185ac33e0b90dcd1b94ab", PreservesExpiredProcessingHistory},
	"20261018030000_supply_consumer_evidence.sql":                         {"7e632a9404f76bc65978906a8684d4c268479f61627cdd6de54f6b6071f47e5f", PreservesExpiredProcessingHistory},
	"20261017030000_ai_provider_cache_pricing.sql":                        {"812a7e11267e685b4a68d975a5e22c80ccf0a69ec73c882c15f4b97fcdb37ff6", PreservesExpiredProcessingHistory},
	"20261018010000_source_run_completion_evidence.sql":                   {"1c93760e49dec17db07210098c351de4c7283bbc130f368de7f43bf5130b3536", PreservesExpiredProcessingHistory},
	"20261017020000_economics_resumable_projection.sql":                   {"eabb4063cb1481c98545971263a3ede56788eb60839c8abb0f41055d0944c788", PreservesExpiredProcessingHistory},
	"20261017010000_economics_signed_invoices.sql":                        {"966d4d8983cb4d69d52f53e399376fe5371f9d0223a324392fb67cc2f3101f4c", PreservesExpiredProcessingHistory},
	"20261016010000_platform_user_economics.sql":                          {"92eaab9cdae375fca0ec3f77fe998a3e5d375abdfd3b08c9d8cd8602d262dcd1", PreservesExpiredProcessingHistory},
	"20261013020000_real_experience_native.sql":                           {"59a2e665875bf83309d7535ee594e96340badde906f5715fc5f2ad1d675ee79b", PreservesExpiredProcessingHistory},
	"20261013010000_real_experience_completion.sql":                       {"35d5d5a994bc2371e0af9d14f627fedb97f139a1ea5ea05c32819a12d1cd0cc0", PreservesExpiredProcessingHistory},
	"20261012030000_ai_spend_review_completion.sql":                       {"72cec9bed2ad708381290d549e668d1f8fe867af57d10921e4a9469a99fa13de", PreservesExpiredProcessingHistory},
	"20261012020000_ai_spend_human_provenance.sql":                        {"d1a750624f4cbfc17fb7a7258eb4ba23a60b82c729233f969362c9bb03609e22", PreservesExpiredProcessingHistory},
	"20261012010000_ai_spend_completion.sql":                              {"4c00082a0b32f672ad0938ebcd37afc1a92a19a360b602bedc6e2c1c6d095ec6", PreservesExpiredProcessingHistory},
	"20261006110000_content_news_type_compatibility.sql":                  {"1699d4583e0b456f4f523315e430db295d1567bc6599ccd59f34a4c6707a80c3", RequiresOwnerReconciliation},
	"20261006100000_pods_reset_campaign_reference_compatibility.sql":      {"87c74c94f426274a3a7e04d8749575277a7f660d145753a895c7a72428a237a2", RequiresOwnerReconciliation},
	"20260929100000_content_reset_campaign_foundation.sql":                {"714c3ccedf74b27c54329ecb6a89c6cc5732d27d2f750daed20c350ad73ea9a6", PreservesExpiredProcessingHistory},
	"20260929110000_news_generation_item_membership.sql":                  {"2c6b58248932471bba5c447ea6b71133f6f599e16b6be581bdcfeacd7af5cd10", PreservesExpiredProcessingHistory},
	"20260929120000_source_item_instance_registry.sql":                    {"83b708527570382bd73aec9baa53bdc147859fe248c9d920bc31db76b97e21f2", PreservesExpiredProcessingHistory},
	"20260929130000_content_reset_feed_views.sql":                         {"045b9a4e1563e48478380736192b9624f7c48ad92ffed62dd550a3708b2a6e1c", PreservesExpiredProcessingHistory},
	"20260929140000_source_observation_request_scope.sql":                 {"e9dd5ec7368ec81d7c26bf424f087d100ad5cdb16ae1c3fec49a0592f8286ece", PreservesExpiredProcessingHistory},
	"20260929150000_source_observation_materialization.sql":               {"007b863d3d5f73a52479a43e9591837a769496ef14c595e99e0838965c696f27", PreservesExpiredProcessingHistory},
	"20260929160000_content_reset_execution_coordinator.sql":              {"6612ed4f267b0585e54b89db615007ed6023b1121987b2270d4362fcc03dce5d", PreservesExpiredProcessingHistory},
	"20260929170000_source_item_staged_instances.sql":                     {"dbb683a45e7d530feb119de6fe0ff756bd17a6206e44504ff419c18d73d1d52c", PreservesExpiredProcessingHistory},
	"20260929180000_content_reset_staging_membership_fence.sql":           {"6710922be21435e95e7e6b9632f0d7600cf49512069908511dd1e410345e9aa9", PreservesExpiredProcessingHistory},
	"20260929190000_content_reset_replay_branches.sql":                    {"d8a8a3422ca502b60f8981f16274a732fdd184a23e20af95d20e9998fbbe4894", PreservesExpiredProcessingHistory},
	"20260929200000_content_reset_provider_slot_release.sql":              {"f0348c1ff5f17662a4d5b988ce6ea271004bdbd8afd20414e86183ae766fd9bc", PreservesExpiredProcessingHistory},
	"20261002100000_content_reset_async_steps.sql":                        {"014f60808742300cb0fcfeff7907449a0d50bfc60002bddee3c26f13fbbd7126", PreservesExpiredProcessingHistory},
	"20261002110000_content_reset_workflow.sql":                           {"f143ed0a72b6df6db5716d934d889f91d28309cea1a7ae5ea266d90286d2fc3d", PreservesExpiredProcessingHistory},
	"20261002120000_content_reset_replay_reuse.sql":                       {"8095e0c72ced5627d38c3fd51428daf3b7ef826021bf6c3228280dd3009b64af", PreservesExpiredProcessingHistory},
	"20261002130000_content_reset_proven_retry.sql":                       {"f31eee65e88385a29700cd79cea87120cfb839d44ee4ef88ddc78659a16f8e20", PreservesExpiredProcessingHistory},
	"20261002140000_content_reset_news_projections.sql":                   {"bffb3a2eb54bb8ea9bd0c3a7c24c325af20e3e5e799ab05f323b54253fb4edd5", PreservesExpiredProcessingHistory},
	"20261002150000_content_reset_completion.sql":                         {"dac6dd7b57cd597209b11b203ba947e15030f41bf56c7ecd6365d8a372d2b663", PreservesExpiredProcessingHistory},
	"20261110010000_news_content_delete_reviews.sql":                      {"4db0a42776fd8e21295b0fc21280b5ecf5bd71eee214344867632ad20c7d6734", PreservesExpiredProcessingHistory},
	"20261110020000_ops_episode_handoffs.sql":                             {"7eace33cf905b8518a94f98d4ccfadf5a829fd9b37e89deea7ab37a41d05a556", PreservesExpiredProcessingHistory},
	"20261215010000_external_provider_mesh_and_data_economics.sql":        {"57c7b38254faa2f647b6cbbad39d5c16212980cc96b412154e89c20c00c016b4", PreservesExpiredProcessingHistory},
	"20261215020000_discovery_multi_platform_outlier_backfill.sql":        {"604acc2aa8d4849be0906e3049c0af5aca820d43c3378825a155cda86c15fd1d", PreservesExpiredProcessingHistory},
	"20261215030000_pods_outlier_prior_and_chapter_hooks.sql":             {"2167feb352a620e08ebdeefca5b58e0bdcf094277d017404786cfba8d0f27ec3", PreservesExpiredProcessingHistory},
	"20261215040000_system_one_decision_governance.sql":                   {"4885a33d249697db94af3150ead6c2657a30c8400d62cccf9f879cf56689e52b", PreservesExpiredProcessingHistory},
	"20261215050000_social_pulse_and_dynamic_trending.sql":                {"2f9ce082664450da5789ccd2e93671e5e203e657c6e02d452bb6db2f99dab9f5", PreservesExpiredProcessingHistory},
	"20261215060000_operator_progressive_registry_and_estimates.sql":      {"27b299e44779e4c7f0c84a156dec9b873e0dd3d58655c5816ad386cf60a4665f", PreservesExpiredProcessingHistory},
	"20261215070000_content_sources_allow_reddit.sql":                     {"75ac118c2559caf40475503b2d3dfc11ab64e09751867145961d79909186eca2", PreservesExpiredProcessingHistory},
	"20261215080000_content_items_allow_all_sources.sql":                  {"c9e7228ceb082a36c86e6aca9c85965ffda01d7d32b835560190febff557756c", PreservesExpiredProcessingHistory},
	"20261216010000_short_form_source_foundation_and_intake_policies.sql": {"98da932da676f4bb12b0d8b273c7e4ae632f952a255e41eaeceb59956bb1d9d4", PreservesExpiredProcessingHistory},
	"20261216020000_news_dispatches_and_companion_audio.sql":              {"9f1fa82bd759aca3f887b2df2a7e43466c44bb6c94dfe339d06bbf64e50648ff", PreservesExpiredProcessingHistory},
	"20261216030000_carousel_articles_and_slide_gallery.sql":              {"bee2b7509abb138d88093693d285dcf3ea9ddcca04a32485492a31e8e9aaa051", PreservesExpiredProcessingHistory},
	"20261216040000_story_perspectives_and_shared_audio.sql":              {"c2ffff8771fc42567dfa1dd2fb48f0d9b1e92d4cc3982a4db56153b0b2b6860d", PreservesExpiredProcessingHistory},
	"20261216050000_short_form_pods_and_clip_hook_anchors.sql":            {"01523aace41270d9832c21f9122ae3a669b040ac0a76abb55b1bc56f682e2b17", PreservesExpiredProcessingHistory},
	"20261216060000_short_form_series_stitching.sql":                      {"32b9e6650ada1329eb0fb813d67033e84b5dfe191f413766abe5f924bf07b56c", PreservesExpiredProcessingHistory},
	"20261216070000_creator_digest_and_normalization_modes.sql":           {"96b7992043735070b72457fa4bdd7cd51b55d5f91bf043c63d2d2bef27d9558d", PreservesExpiredProcessingHistory},
}

func QualifiedLocalSchemaMigration(version, checksum string) bool {
	policy, ok := localMigrationPolicies[version]
	return ok && policy.Checksum == checksum && policy.WorkScope == PreservesExpiredProcessingHistory
}

// Installing these two exact definitions does not execute their embedded DELETE.
// Processing compatibility alone never grants this destructive-SQL exception.
func QualifiedDeletionDefinitions(version, checksum string) bool {
	switch version {
	case "20260929100000_content_reset_campaign_foundation.sql":
		return checksum == "714c3ccedf74b27c54329ecb6a89c6cc5732d27d2f750daed20c350ad73ea9a6"
	case "20260929110000_news_generation_item_membership.sql":
		return checksum == "2c6b58248932471bba5c447ea6b71133f6f599e16b6be581bdcfeacd7af5cd10"
	}
	return false
}

func ValidateLocalMigrationPolicy(version, checksum string) error {
	policy, exists := localMigrationPolicies[version]
	if !exists {
		if len(version) >= 14 && version[:14] > LocalMigrationPolicyBaseline {
			return fmt.Errorf("%s needs a tested local migration policy: add its exact SHA-256 and choose %s or %s in src/utils/local_schema_upgrade.go", version, PreservesExpiredProcessingHistory, RequiresOwnerReconciliation)
		}
		return nil
	}
	if policy.Checksum != checksum {
		return fmt.Errorf("%s changed after its local policy review; verify the SQL and its tests before updating the policy checksum", version)
	}
	if policy.WorkScope != PreservesExpiredProcessingHistory && policy.WorkScope != RequiresOwnerReconciliation {
		return fmt.Errorf("%s has an invalid local migration work classification", version)
	}
	return nil
}

func migrationPolicyBlocker(migrations []LocalMigration) *MigrationWorkBlocker {
	for _, migration := range migrations {
		policy, ok := localMigrationPolicies[migration.Version]
		if !ok || policy.Checksum != migration.Checksum || (policy.WorkScope != PreservesExpiredProcessingHistory && policy.WorkScope != RequiresOwnerReconciliation) {
			return &MigrationWorkBlocker{Reason: "migration_not_reviewed", Migration: migration.Version}
		}
		if policy.WorkScope == RequiresOwnerReconciliation {
			return &MigrationWorkBlocker{Reason: "owner_reconciliation_required", Migration: migration.Version}
		}
	}
	return nil
}

// Preview and execution share this exact predicate. Unknown effects are never
// settled: only compatible, checksum-bound SQL can retain expired history.
func CheckLocalMigrationWork(tx *gorm.DB, migrations []LocalMigration) error {
	policyBlocker := migrationPolicyBlocker(migrations)
	compatible := len(migrations) > 0 && policyBlocker == nil
	return checkLocalMigrationWork(tx, compatible, policyBlocker)
}

func CheckQualifiedLocalSchemaWork(tx *gorm.DB) error {
	return checkLocalMigrationWork(tx, true, nil)
}

func checkLocalMigrationWork(tx *gorm.DB, compatible bool, policyBlocker *MigrationWorkBlocker) error {
	probes := append([]MigrationInflightProbe{{"lifecycle_operation_claims", "SELECT count(*) FROM lifecycle_operation_claims WHERE state='active'"}}, CMSMigrationInflightQueries...)
	for _, probe := range probes {
		var exists bool
		if err := tx.Raw("SELECT to_regclass(?) IS NOT NULL", "public."+probe.Subject).Scan(&exists).Error; err != nil {
			return err
		}
		if !exists {
			continue
		}
		query := probe.Query
		if compatible {
			query = localSchemaWorkQuery(probe)
		}
		var count int64
		if err := tx.Raw(query).Scan(&count).Error; err != nil {
			return fmt.Errorf("migration work %s is unknown: %w", probe.Subject, err)
		}
		if count > 0 {
			live := probe.Subject == "lifecycle_operation_claims" || probe.Subject == "pipeline_stage_leases"
			if probe.Subject == "content_stage_attempts" || probe.Subject == "pipeline_repair_requests" {
				live = compatible // The compatible predicate already checks live claims.
				if !compatible {
					liveQuery := localSchemaWorkQuery(probe)
					var liveCount int64
					if err := tx.Raw(liveQuery).Scan(&liveCount).Error; err != nil {
						return fmt.Errorf("migration live work %s is unknown: %w", probe.Subject, err)
					}
					live = liveCount > 0
				}
			}
			blocker := MigrationWorkBlocker{Reason: "owner_reconciliation_required", Subject: probe.Subject}
			if policyBlocker != nil {
				blocker = *policyBlocker
				blocker.Subject = probe.Subject
			}
			if live {
				blocker.Reason = "live_work"
				blocker.Migration = ""
			}
			return &MigrationWorkBlockedError{Blocker: blocker}
		}
	}
	return nil
}

// One predicate per retained-history owner, shared by both classifications.
func localSchemaWorkQuery(probe MigrationInflightProbe) string {
	switch probe.Subject {
	case "content_stage_attempts":
		return "SELECT count(*) FROM content_stage_attempts WHERE state IN ('claimed','running','verifying','uncertain','reconciling') AND (lease_expires_at IS NULL OR lease_expires_at > now())"
	case "pipeline_repair_requests":
		return "SELECT count(*) FROM pipeline_repair_requests WHERE state IN ('claimed','running','verifying') OR (state='uncertain' AND claim_expires_at > now())"
	}
	return probe.Query
}

func CheckLocalSchemaPreparationAuthority(tx *gorm.DB, migrations ...LocalMigration) error {
	if err := CheckLocalPreparationIdentity(tx); err != nil {
		return err
	}
	if os.Getenv("WAHB_LOCAL_PREPARATION") != "1" {
		return fmt.Errorf("qualified schema upgrade requires managed offline owner execution")
	}
	return CheckLocalMigrationWork(tx, migrations)
}

func CheckLocalSchemaMigrationAuthority(tx *gorm.DB, version, checksum string) error {
	if QualifiedLocalSchemaMigration(version, checksum) {
		// Hold historical work stable until commit; never force-complete its effects.
		for _, table := range []string{"content_stage_attempts", "pipeline_repair_requests", "pipeline_stage_leases"} {
			var exists bool
			if err := tx.Raw("SELECT to_regclass(?) IS NOT NULL", "public."+table).Scan(&exists).Error; err != nil {
				return err
			}
			if exists {
				if err := tx.Exec("LOCK TABLE " + table + " IN SHARE MODE").Error; err != nil {
					return err
				}
			}
		}
	}
	return CheckLocalSchemaPreparationAuthority(tx, LocalMigration{version, checksum})
}
