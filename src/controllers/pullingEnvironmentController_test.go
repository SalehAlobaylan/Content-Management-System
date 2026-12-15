package controllers

import (
	"testing"
	"time"

	"content-management-system/src/models"
	"content-management-system/src/supply"
)

func TestPullingEnvironmentRouteResolutionAllTypes(t *testing.T) {
	// 1. Reddit with Monid Tier 1 Free enabled and no OAuth -> monid_t1_free
	redditPol := &models.ExternalProviderPolicy{
		Capability:       "reddit.subreddit_posts",
		Tier1FreeEnabled: true,
		Tier2PaidEnabled: false,
	}
	rMonid := ResolvePullingRoute("REDDIT", remoteProviderCapability{
		MonidCapability:  "reddit.subreddit_posts",
		OfficialAPIReady: false,
	}, redditPol, true)
	if !rMonid.Ready || rMonid.PrimaryOriginCode != "monid_t1_free" {
		t.Fatalf("expected Reddit with Monid T1 to resolve monid_t1_free, got ready=%v code=%q", rMonid.Ready, rMonid.PrimaryOriginCode)
	}

	// 2. Reddit with Monid key missing and no OAuth -> not_configured
	rOff := ResolvePullingRoute("REDDIT", remoteProviderCapability{
		MonidCapability:  "reddit.subreddit_posts",
		OfficialAPIReady: false,
	}, redditPol, false)
	if rOff.Ready || rOff.PrimaryOriginCode != "not_configured" || rOff.BlockerReason != "monid_key_missing" {
		t.Fatalf("expected Reddit without Monid key to be not_configured, got %+v", rOff)
	}

	// 3. YouTube with official API + Monid Tier 1 fallback
	ytPol := &models.ExternalProviderPolicy{
		Capability:       "youtube.channel_videos",
		Tier1FreeEnabled: true,
	}
	yt := ResolvePullingRoute("YOUTUBE", remoteProviderCapability{
		NativeReady:      true,
		OfficialAPIReady: true,
		MonidCapability:  "youtube.channel_videos",
	}, ytPol, true)
	if !yt.Ready || yt.PrimaryOriginCode != "official_api" || len(yt.FallbackChain) < 3 {
		t.Fatalf("expected YouTube official_api with 3-step fallback chain, got %+v", yt)
	}

	// 4. RSS -> native
	rss := ResolvePullingRoute("RSS", remoteProviderCapability{NativeReady: true}, nil, true)
	if !rss.Ready || rss.PrimaryOriginCode != "native" {
		t.Fatalf("expected RSS native, got %+v", rss)
	}
}

func TestPullingEnvironmentStaleReservationClassification(t *testing.T) {
	now := time.Date(2026, time.December, 14, 14, 0, 0, 0, time.UTC)
	past := now.Add(-2 * time.Minute)
	future := now.Add(10 * time.Minute)

	// Terminal request still holding budget -> stale
	if stale, reason := supply.ClassifyStaleReservation("failed", now.Add(-1*time.Minute), &future, &future, now); !stale || reason != "terminal_request_still_reserved" {
		t.Fatalf("expected terminal reservation stale, got stale=%v reason=%q", stale, reason)
	}
	// Expired reservation -> stale
	if stale, reason := supply.ClassifyStaleReservation("requested", now.Add(-5*time.Minute), &past, &future, now); !stale || reason != "reservation_expired" {
		t.Fatalf("expected expired reservation stale, got stale=%v reason=%q", stale, reason)
	}
	// Unstarted > 15m -> stale
	if stale, reason := supply.ClassifyStaleReservation("accepted", now.Add(-20*time.Minute), &future, &future, now); !stale || reason != "unstarted_over_15m" {
		t.Fatalf("expected unstarted > 15m stale, got stale=%v reason=%q", stale, reason)
	}
	// Fresh running request -> NOT stale
	if stale, _ := supply.ClassifyStaleReservation("running", now.Add(-2*time.Minute), &future, &future, now); stale {
		t.Fatalf("expected active running request NOT to be stale")
	}
	// Aged verification_required (> 2m) -> stale
	if stale, reason := supply.ClassifyStaleReservation("verification_required", now.Add(-3*time.Minute), nil, nil, now); !stale || reason != "verification_required_stale" {
		t.Fatalf("expected verification_required > 2m stale, got stale=%v reason=%q", stale, reason)
	}
	// Fresh verification_required (<= 2m) -> NOT stale
	if stale, _ := supply.ClassifyStaleReservation("verification_required", now.Add(-30*time.Second), nil, nil, now); stale {
		t.Fatalf("expected fresh verification_required NOT to be stale")
	}
	// Orphaned running (> 30m) -> stale
	if stale, reason := supply.ClassifyStaleReservation("running", now.Add(-45*time.Minute), nil, nil, now); !stale || reason != "running_over_30m" {
		t.Fatalf("expected running > 30m stale, got stale=%v reason=%q", stale, reason)
	}
	// Running aged 5m -> NOT stale
	if stale, _ := supply.ClassifyStaleReservation("running", now.Add(-5*time.Minute), nil, nil, now); stale {
		t.Fatalf("expected 5m running request NOT to be stale")
	}
}

func TestSourceLookupKeysRedditSubreddit(t *testing.T) {
	keys := sourceLookupKeys("https://www.reddit.com/r/LocalLLaMA", "r/LocalLLaMA (AI & LLMs)")
	found := false
	for _, k := range keys {
		if k == "r/localllama" {
			found = true
			break
		}
	}
	if !found {
		t.Fatalf("expected sourceLookupKeys to include r/localllama, got %v", keys)
	}
}
