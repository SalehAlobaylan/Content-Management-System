package controllers

import (
	"content-management-system/src/models"
	"testing"
	"time"
)

func TestEvaluateSeriesBufferReadiness_DeclaredCompleteAndDurationBounds(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(24 * time.Hour)
	declared3 := 3

	parts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "creator_a", DurationMs: 100_000},
		{PartOrdinal: 2, CreatorHandle: "creator_a", DurationMs: 100_000},
		{PartOrdinal: 3, CreatorHandle: "creator_a", DurationMs: 100_000},
	}

	totalSec, state := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeStitchedSeries,
		parts,
		&declared3,
		false,
		nil,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	// 300s audio + 2 * 0.5s chimes = 301s
	if totalSec != 301 {
		t.Fatalf("expected totalDurationSec=301, got %d", totalSec)
	}
	if state != models.SeriesBufferStateReadyToStitch {
		t.Fatalf("expected ready_to_stitch, got %s", state)
	}
}

func TestEvaluateSeriesBufferReadiness_ExplicitFinalClosesImmediately(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(24 * time.Hour)

	parts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "creator_a", DurationMs: 150_000},
		{PartOrdinal: 2, CreatorHandle: "creator_a", DurationMs: 150_000},
	}

	totalSec, state := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeStitchedSeries,
		parts,
		nil,
		true,
		nil,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	if totalSec != 301 {
		t.Fatalf("expected totalDurationSec=301, got %d", totalSec)
	}
	if state != models.SeriesBufferStateReadyToStitch {
		t.Fatalf("expected ready_to_stitch on is_explicit_final=true, got %s", state)
	}
}

func TestEvaluateSeriesBufferReadiness_RejectsLowCohesionAntiFrankenstein(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(24 * time.Hour)
	declared3 := 3
	lowCohesion := 0.31

	parts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "creator_a", DurationMs: 100_000},
		{PartOrdinal: 2, CreatorHandle: "creator_a", DurationMs: 100_000},
		{PartOrdinal: 3, CreatorHandle: "creator_a", DurationMs: 100_000},
	}

	_, state := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeStitchedSeries,
		parts,
		&declared3,
		false,
		&lowCohesion,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	if state != models.SeriesBufferStateExpiredInsufficient {
		t.Fatalf("expected expired_insufficient for cohesion=0.31, got %s", state)
	}
}

func TestEvaluateSeriesBufferReadiness_ExpiresWhenUnder270Seconds(t *testing.T) {
	now := time.Now().UTC()
	past := now.Add(-1 * time.Hour)

	parts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "creator_a", DurationMs: 90_000},
		{PartOrdinal: 2, CreatorHandle: "creator_a", DurationMs: 90_000},
	}

	totalSec, state := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeStitchedSeries,
		parts,
		nil,
		false,
		nil,
		seriesDefaultCohesionFloor,
		past,
		now,
	)
	if totalSec != 181 {
		t.Fatalf("expected totalDurationSec=181, got %d", totalSec)
	}
	if state != models.SeriesBufferStateExpiredInsufficient {
		t.Fatalf("expected expired_insufficient when combined < 270s after window close, got %s", state)
	}
}

func TestEvaluateSeriesBufferReadiness_MultiVoiceBoundsAndCreatorDiversity(t *testing.T) {
	now := time.Now().UTC()
	future := now.Add(12 * time.Hour)

	// Valid: 3 distinct creators, each <= 120_000ms, total = 301s
	validParts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "alice", DurationMs: 100_000},
		{PartOrdinal: 2, CreatorHandle: "bob", DurationMs: 100_000},
		{PartOrdinal: 3, CreatorHandle: "carol", DurationMs: 100_000},
	}
	totalSec, state := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeMultiVoiceBriefing,
		validParts,
		nil,
		false,
		nil,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	if totalSec != 301 {
		t.Fatalf("expected totalDurationSec=301, got %d", totalSec)
	}
	if state != models.SeriesBufferStateReadyToStitch {
		t.Fatalf("expected ready_to_stitch for diverse multi_voice_briefing, got %s", state)
	}

	// Invalid: duplicate creators (only 2 distinct creators < 3) stays collecting
	dupCreatorParts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "alice", DurationMs: 100_000},
		{PartOrdinal: 2, CreatorHandle: "alice", DurationMs: 100_000},
		{PartOrdinal: 3, CreatorHandle: "bob", DurationMs: 100_000},
	}
	_, dupState := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeMultiVoiceBriefing,
		dupCreatorParts,
		nil,
		false,
		nil,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	if dupState == models.SeriesBufferStateReadyToStitch {
		t.Fatalf("expected duplicate-creator multi_voice_briefing not to be ready_to_stitch")
	}

	// Invalid: single take > 120_000ms stays collecting
	overCapParts := []models.ShortFormSeriesPart{
		{PartOrdinal: 1, CreatorHandle: "alice", DurationMs: 150_000},
		{PartOrdinal: 2, CreatorHandle: "bob", DurationMs: 100_000},
		{PartOrdinal: 3, CreatorHandle: "carol", DurationMs: 100_000},
	}
	_, capState := evaluateSeriesBufferReadiness(
		models.SeriesSynthesisModeMultiVoiceBriefing,
		overCapParts,
		nil,
		false,
		nil,
		seriesDefaultCohesionFloor,
		future,
		now,
	)
	if capState == models.SeriesBufferStateReadyToStitch {
		t.Fatalf("expected over-120s take multi_voice_briefing not to be ready_to_stitch")
	}
}
