package routes

import (
	"content-management-system/src/controllers"
	"content-management-system/src/economics"
	"content-management-system/src/utils"
	"net/http"

	"github.com/gin-gonic/gin"
	"gorm.io/gorm"
)

// Literal routes retain their capability-policy identity, while shared
// transition handlers receive the state selected by that route.
func withTransitionState(state string, handler gin.HandlerFunc) gin.HandlerFunc {
	return func(c *gin.Context) {
		c.Params = append(c.Params, gin.Param{Key: "state", Value: state})
		handler(c)
	}
}

// SetupInternalRoutes registers service-to-service routes from the capability
// matrix in utils.InternalRoutePolicies. A route cannot be added here without
// declaring its owning machine principal and capability first.
func SetupInternalRoutes(router *gin.Engine, db *gorm.DB) {
	internal := router.Group("/internal")
	internal.Use(utils.InternalAuthMiddleware())
	internal.Use(controllers.PodsResetWriteFenceMiddleware(db))
	route := func(method, path string, handler gin.HandlerFunc) {
		policy := utils.MustInternalRoutePolicy(method, path)
		internal.Handle(method, path, utils.RequireInternalRoutePolicy(policy), handler)
	}

	route(http.MethodPost, "/source-suggestions", controllers.InternalCreateSourceSuggestions)
	route(http.MethodGet, "/database-migration/quiescence", controllers.InternalGetDatabaseMigrationQuiescence)
	route(http.MethodPost, "/database-migration/quiesce", controllers.InternalQuiesceDatabaseMigrationOwner)
	route(http.MethodPost, "/database-migration/resume", controllers.InternalResumeDatabaseMigrationOwner)
	route(http.MethodGet, "/discovery/config", controllers.InternalGetDiscoveryConfig)
	route(http.MethodGet, "/discovery/profiles", controllers.InternalListEnabledProfiles)
	route(http.MethodGet, "/circulation/policy", controllers.InternalGetCirculationPolicy)
	route(http.MethodPost, "/circulation/claim-sources", controllers.InternalClaimCirculationSources)
	route(http.MethodPost, "/circulation/source-runs", controllers.InternalReportSourceRun)
	route(http.MethodPost, "/source-run-requests/:id/accepted", controllers.InternalAcceptSourceRunRequest)
	route(http.MethodPost, "/source-run-receipts", controllers.InternalCreateSourceRunReceipt)
	route(http.MethodPost, "/source-run-receipts/retain", controllers.InternalRetainSourceRunReceipt)
	route(http.MethodPost, "/source-run-receipts/delivered", controllers.InternalMarkSourceRunReceiptDelivered)
	route(http.MethodPost, "/source-runs/claim", controllers.InternalClaimNextSourceRun)
	route(http.MethodPost, "/pipeline-repairs/claim", controllers.InternalClaimPipelineRepair)
	route(http.MethodPost, "/pipeline-repairs/:id/begin", controllers.InternalBeginPipelineRepair)
	route(http.MethodPost, "/pipeline-repairs/:id/heartbeat", controllers.InternalHeartbeatPipelineRepair)
	route(http.MethodPost, "/pipeline-repairs/:id/terminal", controllers.InternalCompletePipelineRepair)
	route(http.MethodPost, "/artifact-coverage/media/claim", controllers.InternalClaimMediaArtifactCoverage)
	route(http.MethodPost, "/artifact-coverage/media/:id/begin", controllers.InternalBeginMediaArtifactCoverage)
	route(http.MethodPost, "/artifact-coverage/media/:id/heartbeat", controllers.InternalHeartbeatMediaArtifactCoverage)
	route(http.MethodPost, "/artifact-coverage/media/:id/accepted", controllers.InternalAcceptMediaArtifactCoverage)
	route(http.MethodPost, "/artifact-coverage/media/:id/uncertain", controllers.InternalUncertainMediaArtifactCoverage)
	route(http.MethodPost, "/content-stages/news/claim", controllers.InternalClaimNewsContentStage)
	route(http.MethodPost, "/content-stages/pods/claim", controllers.InternalClaimPodsContentStage)
	route(http.MethodPost, "/content-stages/media/claim", controllers.InternalClaimMediaContentStage)
	route(http.MethodPost, "/content-stages/:id/begin", controllers.InternalBeginContentStage)
	route(http.MethodPost, "/content-stages/:id/heartbeat", controllers.InternalHeartbeatContentStage)
	route(http.MethodPost, "/content-stages/:id/checkpoint", controllers.InternalCheckpointContentStage)
	route(http.MethodPost, "/content-stages/:id/accepted", controllers.InternalAcceptContentStage)
	route(http.MethodPost, "/content-stages/:id/deferred", controllers.InternalDeferContentStage)
	route(http.MethodPost, "/content-stages/:id/uncertain", controllers.InternalUncertainContentStage)
	route(http.MethodPost, "/content-stages/:id/failed", controllers.InternalFailContentStage)
	route(http.MethodPost, "/content-stages/:id/atomization-not-required", controllers.InternalSettleAtomizationNotRequired)
	route(http.MethodGet, "/content-stages/items/:id/trace", controllers.InternalGetContentStageTrace)
	route(http.MethodPut, "/pipeline-lanes/:lane/snapshot", controllers.InternalPutPipelineLaneSnapshot)
	route(http.MethodPost, "/atomization-work/claim", controllers.InternalClaimAtomizationWork)
	route(http.MethodPost, "/atomization-work/:id/begin", controllers.InternalBeginAtomizationWork)
	route(http.MethodPost, "/atomization-work/:id/heartbeat", controllers.InternalHeartbeatAtomizationWork)
	route(http.MethodPost, "/atomization-work/:id/defer", controllers.InternalDeferAtomizationWork)
	route(http.MethodPost, "/atomization-work/:id/checkpoint", controllers.InternalCheckpointAtomizationWork)
	route(http.MethodGet, "/pipeline-repairs/:id/cancellation", controllers.InternalObservePipelineRepairCancellation)
	route(http.MethodPost, "/media-supply-actions/unit-adoptions/claim", controllers.InternalClaimUnitAdoptionAction)
	route(http.MethodPost, "/media-supply-actions/unit-adoptions/:action/prepare", controllers.InternalPrepareUnitAdoption)
	route(http.MethodPost, "/media-supply-actions/unit-adoptions/:action/acknowledge", controllers.InternalAcknowledgeUnitAdoption)
	route(http.MethodPost, "/media-supply-actions/receipt-redeliveries/claim", controllers.InternalClaimReceiptRedeliveryAction)
	route(http.MethodPost, "/media-supply-actions/receipt-redeliveries/:action/prepare", controllers.InternalPrepareReceiptRedelivery)
	route(http.MethodPost, "/media-supply-actions/receipt-redeliveries/:action/complete", controllers.InternalCompleteReceiptRedelivery)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units", controllers.InternalAuthorizeSourceRunUnit)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/accepted", controllers.InternalAcceptSourceRunUnit)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/begin", controllers.InternalBeginSourceRunUnit)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/heartbeat", controllers.InternalHeartbeatSourceRunUnit)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/freeze", controllers.InternalFreezeSourceRunPage)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/upstream-observations", controllers.InternalRecordSourceRunUpstreamObservations)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/upstream-observations/:observation/disposition", controllers.InternalRecordSourceRunUpstreamObservationDisposition)
	route(http.MethodPost, "/source-runs/:request/attempts/:attempt/units/:unit/content-reset-grants", controllers.InternalContentResetDiscontinued)
	route(http.MethodPost, "/source-runs/:request/seal", controllers.InternalSealSourceRunManifest)
	route(http.MethodPost, "/source-run-verification-tasks/claim", controllers.InternalClaimSourceRunVerification)
	route(http.MethodPost, "/source-run-verification-tasks/claim-next", controllers.InternalClaimNextSourceRunVerification)
	route(http.MethodPost, "/source-run-verification-tasks/:task/heartbeat", controllers.InternalHeartbeatSourceRunVerification)
	route(http.MethodPost, "/source-run-verification-tasks/:task/terminal", controllers.InternalCompleteSourceRunVerification)
	route(http.MethodPost, "/source-run-verification-tasks/:task/observe", controllers.InternalObserveSourceRunVerification)

	route(http.MethodGet, "/intel/corpus-citations", controllers.InternalGetCorpusCitations)
	route(http.MethodGet, "/intel/approved-source-pages", controllers.InternalGetApprovedSourcePages)
	route(http.MethodGet, "/intel/approved-telegram-channels", controllers.InternalGetApprovedTelegramChannels)
	route(http.MethodGet, "/intel/approved-twitter-handles", controllers.InternalGetApprovedTwitterHandles)
	route(http.MethodGet, "/intel/approved-youtube-channels", controllers.InternalGetApprovedYouTubeChannels)
	route(http.MethodGet, "/intel/approved-podcast-feeds", controllers.InternalGetApprovedPodcastFeeds)
	route(http.MethodPost, "/intel/candidates", controllers.InternalUpsertCandidates)
	route(http.MethodGet, "/intel/candidates", controllers.InternalListCandidates)

	route(http.MethodGet, "/content-items", controllers.InternalListContentItems)
	route(http.MethodPost, "/redundancy/precheck", controllers.InternalRedundancyPrecheck)
	route(http.MethodGet, "/content-items/:id", controllers.InternalGetContentItem)
	route(http.MethodGet, "/atomization/candidates", controllers.InternalListAtomizationCandidates)
	route(http.MethodPost, "/atomization/repair-leaks", controllers.InternalRepairMediaAtomizationLeaks)
	route(http.MethodGet, "/content-items/:id/atomization", controllers.InternalGetAtomizationInput)
	route(http.MethodPost, "/content-items", controllers.InternalCreateContentItem)
	route(http.MethodPost, "/pods-reset/authorize-object-deletion", controllers.InternalAuthorizePodsResetObjectDeletion)
	route(http.MethodPut, "/content-items/:id", controllers.InternalUpdateContentItem)
	route(http.MethodPatch, "/content-items/:id/enrichment-metadata", controllers.InternalMergeEnrichmentMetadata)
	route(http.MethodPatch, "/content-items/:id/status", controllers.InternalUpdateContentStatus)
	route(http.MethodPatch, "/content-items/:id/artifacts", controllers.InternalUpdateContentArtifacts)
	route(http.MethodPut, "/content-items/:id/upstream-signal", controllers.InternalUpsertMediaUpstreamSignal)
	route(http.MethodPatch, "/content-items/:id/embedding", controllers.InternalUpdateContentEmbedding)
	route(http.MethodPatch, "/content-items/:id/topic-tags", controllers.InternalUpdateContentTopicTags)
	route(http.MethodPatch, "/content-items/:id/image-embedding", controllers.InternalUpdateContentImageEmbedding)
	route(http.MethodPatch, "/content-items/:id/transcript", controllers.InternalLinkTranscript)
	route(http.MethodPost, "/content-items/:id/atomization/plan", controllers.InternalSaveAtomizationPlan)
	route(http.MethodPost, "/content-items/:id/atomization/children", controllers.InternalCreateAtomizedChildren)
	route(http.MethodPost, "/content-items/:id/atomization/runs", controllers.InternalReportAtomizationRun)
	route(http.MethodPost, "/artifact-manifests", controllers.InternalCreateArtifactManifest)
	route(http.MethodGet, "/artifact-manifests", controllers.InternalGetArtifactManifest)
	route(http.MethodGet, "/artifact-manifests/:id", controllers.InternalGetArtifactManifest)
	for _, state := range []string{"uploaded", "verified", "active", "cleanup-eligible", "deleted", "uncertain", "failed"} {
		route(http.MethodPost, "/artifact-manifests/:id/"+state, controllers.InternalTransitionArtifactManifest)
	}
	route(http.MethodPost, "/transcription-generations", controllers.InternalCreateTranscriptionGeneration)
	route(http.MethodPost, "/transcription-segments/claim", controllers.InternalClaimTranscriptionSegment)
	for _, state := range []string{"running", "verifying", "verified", "deferred", "uncertain", "failed"} {
		route(http.MethodPost, "/transcription-segments/:id/"+state, withTransitionState(state, controllers.InternalTransitionTranscriptionSegment))
	}
	route(http.MethodPost, "/transcription-segments/:id/heartbeat", controllers.InternalHeartbeatTranscriptionSegment)
	route(http.MethodPost, "/transcription-generations/:id/finalize", controllers.InternalFinalizeTranscriptionGeneration)
	route(http.MethodPost, "/atomization-generations", controllers.InternalCreateAtomizationGeneration)
	route(http.MethodPost, "/atomization-chapter-units/claim", controllers.InternalClaimAtomizationChapterUnit)
	for _, state := range []string{"running", "verifying", "verified", "deferred", "uncertain", "failed"} {
		route(http.MethodPost, "/atomization-chapter-units/:id/"+state, withTransitionState(state, controllers.InternalTransitionAtomizationChapterUnit))
	}
	route(http.MethodPost, "/atomization-chapter-units/:id/heartbeat", controllers.InternalHeartbeatAtomizationChapterUnit)
	route(http.MethodGet, "/atomization-generations/:id/units", controllers.InternalListAtomizationChapterUnits)
	route(http.MethodPost, "/atomization-generations/:id/finalize", controllers.InternalFinalizeAtomizationGeneration)
	route(http.MethodPost, "/content-items/:id/request-stt", controllers.InternalRequestSTT)
	route(http.MethodPatch, "/transcription-jobs/:id", controllers.InternalUpdateTranscriptionJob)
	route(http.MethodPost, "/transcription-jobs/:id/complete", controllers.InternalCompleteTranscriptionJob)

	route(http.MethodGet, "/content-items/:id/embeddings", controllers.InternalGetContentEmbeddings)
	route(http.MethodPost, "/content-items/knn", controllers.InternalKNNDense)
	route(http.MethodPost, "/content-items/knn-sparse", controllers.InternalKNNSparse)
	route(http.MethodPost, "/content-items/batch-text", controllers.InternalBatchText)
	route(http.MethodGet, "/content-items/missing-embedding", controllers.InternalListMissingEmbedding)
	route(http.MethodPost, "/content-items/reconcile-artifact-complete", controllers.InternalReconcileArtifactCompleteStatuses)
	route(http.MethodPost, "/transcripts", controllers.InternalCreateTranscript)
	route(http.MethodGet, "/economics/collection", economics.InternalCollection)
	route(http.MethodPost, "/economics/usage", economics.InternalUsage)
	route(http.MethodPost, "/ai-spend/events", controllers.InternalIngestAISpendEvents)
	route(http.MethodGet, "/ai-spend/allowance", controllers.InternalGetAISpendAllowance)
	route(http.MethodGet, "/external-providers/policy", controllers.InternalGetExternalProviderPolicies)
	route(http.MethodPost, "/external-providers/health", controllers.InternalReportExternalAdapterHealth)
	route(http.MethodGet, "/decision/policies", controllers.InternalGetDecisionPolicies)
	route(http.MethodPost, "/decision/observations", controllers.InternalIngestDecisionObservations)
	route(http.MethodGet, "/social-pulse/policy", controllers.InternalGetSocialPulsePolicy)
	route(http.MethodPost, "/social-pulse/signals", controllers.InternalIngestSocialPulseSignals)
	route(http.MethodGet, "/short-form/policy", controllers.InternalGetShortFormPolicy)
	route(http.MethodPost, "/short-form/decisions", controllers.InternalCreateShortFormDecision)
	route(http.MethodGet, "/short-form/perspectives-policy", controllers.InternalGetStoryPerspectivesPolicy)
	route(http.MethodPost, "/content-items/:id/clip-anchors", controllers.InternalUpsertClipAnchor)
	route(http.MethodGet, "/content-items/:id/clip-anchors", controllers.InternalListClipAnchors)
	route(http.MethodPost, "/short-form/series/parts", controllers.InternalUpsertSeriesPart)
	route(http.MethodGet, "/short-form/series/ready", controllers.InternalListReadySeriesBuffers)
	route(http.MethodPost, "/short-form/series/:id/complete", controllers.InternalCompleteSeriesBuffer)
	route(http.MethodPost, "/short-form/series/:id/fail", controllers.InternalFailSeriesBuffer)
	route(http.MethodGet, "/transcription-jobs/:id/spend-context", controllers.InternalGetSTTSpendContext)
	route(http.MethodPut, "/auth/suspensions/:user_id", controllers.InternalSyncAuthSuspension)
	route(http.MethodDelete, "/auth/users/:user_id/product-data", controllers.InternalDeleteUserProductData)

	route(http.MethodGet, "/storage/policies", controllers.InternalListStoragePolicies)
	route(http.MethodGet, "/storage/candidates", controllers.InternalListStorageCandidates)
	route(http.MethodPost, "/storage/operation-sagas", controllers.InternalStartStorageOperationSaga)
	route(http.MethodPost, "/storage/operation-sagas/:id/object-applied", controllers.InternalMarkStorageSagaObjectApplied)
	route(http.MethodPost, "/storage/archive", controllers.InternalArchiveItems)
	route(http.MethodPost, "/storage/move-to-cold", controllers.InternalMoveItemsToCold)
	route(http.MethodPost, "/storage/sweep-runs", controllers.InternalCreateSweepRun)
	route(http.MethodPost, "/storage/artifact-events", controllers.InternalRecordStorageArtifactEvent)
	route(http.MethodPost, "/storage/op-metrics", controllers.InternalWriteOpMetrics)
	route(http.MethodGet, "/storage/op-budget", controllers.InternalGetStorageOpBudget)

	route(http.MethodGet, "/quality/profiles/resolve", controllers.InternalResolveQualityProfile)
	route(http.MethodGet, "/quality/profiles/:id", controllers.InternalGetQualityProfile)
	route(http.MethodGet, "/media-delivery/policies/resolve", controllers.InternalResolveMediaDeliveryPolicy)
	route(http.MethodPost, "/media-rendition-generations", controllers.InternalCreateMediaRenditionGeneration)
	route(http.MethodGet, "/media-rendition-generations/:id", controllers.InternalGetMediaRenditionGeneration)
	for _, state := range []string{"running", "verifying", "failed", "uncertain"} {
		transitionState := state
		route(http.MethodPost, "/media-rendition-generations/:id/"+transitionState, func(c *gin.Context) {
			// These are deliberately separate literal routes so capability policy
			// remains exact. Pass the literal state explicitly because Gin only
			// populates c.Param for named route segments.
			c.Set("media_rendition_generation_state", transitionState)
			controllers.InternalTransitionMediaRenditionGeneration(c)
		})
	}
	route(http.MethodPost, "/media-rendition-generations/:id/activate", controllers.InternalActivateMediaRenditionGeneration)
	route(http.MethodPost, "/media-hls-packages", controllers.InternalCreateMediaHLSPackage)
	route(http.MethodPost, "/media-hls-packages/:id/verify", controllers.InternalVerifyMediaHLSPackage)
	route(http.MethodPost, "/media-hls-access-points", controllers.InternalCreateMediaHLSAccessPoint)
	route(http.MethodPatch, "/content-items/:id/quality", controllers.InternalUpdateContentItemQuality)
}
