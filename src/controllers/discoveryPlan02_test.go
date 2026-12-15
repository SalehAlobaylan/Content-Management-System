package controllers

import (
	"errors"
	"testing"

	"content-management-system/src/models"
	"gorm.io/datatypes"
)

func TestDiscoveryPlan02SafeDefaults(t *testing.T) {
	cfg := models.DefaultDiscoveryConfig("default")
	if cfg.RedditDiscoveryEnabled || cfg.SpotifyDiscoveryEnabled || cfg.ShortFormBridgeEnabled {
		t.Fatalf("new Plan 02 contributors must default false: %+v", cfg)
	}
	if cfg.MediaInitialBackfillStrategy != "newest_only" {
		t.Fatalf("expected newest_only default, got %q", cfg.MediaInitialBackfillStrategy)
	}
	if cfg.OutlierMinSampleSize != 5 || cfg.OutlierMinMultiplier != 2.0 || cfg.WeightOutlier != 0.0 {
		t.Fatalf("unexpected outlier defaults: %+v", cfg)
	}
}

func TestValidateSuggestionApprovableQuarantinesShortFormAndUnacquirableSpotify(t *testing.T) {
	for _, badType := range []models.SourceType{"TIKTOK", "INSTAGRAM"} {
		err := validateSuggestionApprovable(&models.SourceSuggestion{Type: badType})
		if !errors.Is(err, errSuggestionNotApprovable) {
			t.Fatalf("expected errSuggestionNotApprovable for %s, got %v", badType, err)
		}
	}

	unacquirable := &models.SourceSuggestion{
		Type:   models.SourceTypePodcast,
		Health: datatypes.JSON(`{"playback_acquirable":false,"spotify_show_id":"abc"}`),
	}
	if err := validateSuggestionApprovable(unacquirable); !errors.Is(err, errSuggestionNotApprovable) {
		t.Fatalf("expected errSuggestionNotApprovable for unacquirable spotify show, got %v", err)
	}

	for _, okType := range []models.SourceType{models.SourceTypeYouTube, models.SourceTypePodcast, models.SourceTypeRSS, models.SourceTypeReddit} {
		okSug := &models.SourceSuggestion{
			Type:   okType,
			Health: datatypes.JSON(`{"playback_acquirable":true}`),
		}
		if err := validateSuggestionApprovable(okSug); err != nil {
			t.Fatalf("expected %s suggestion to be approvable, got %v", okType, err)
		}
	}
}

func TestBuildMediaInitialBackfillSettingsRespectsMaxEpisodesCap(t *testing.T) {
	cfg := models.DefaultDiscoveryConfig("default")
	cfg.MediaInitialMaxEpisodes = 5
	cfg.MediaInitialBackfillStrategy = "hybrid_outlier"
	cfg.MediaInitialNewestCount = 4
	cfg.MediaInitialOutlierCount = 4 // exceeds cap 5, must clamp to 1

	settings := buildMediaInitialBackfillSettings(cfg)
	if settings["max_results"] != 5 {
		t.Fatalf("expected max_results=5, got %v", settings["max_results"])
	}
	if settings["initial_backfill_strategy"] != "hybrid_outlier" {
		t.Fatalf("expected hybrid_outlier, got %v", settings["initial_backfill_strategy"])
	}
	newest := settings["initial_newest_count"].(int)
	outlier := settings["initial_outlier_count"].(int)
	if newest+outlier > 5 {
		t.Fatalf("newest(%d)+outlier(%d) exceeded MediaInitialMaxEpisodes(5)", newest, outlier)
	}
}

func TestCompositeScoreWithOutlier(t *testing.T) {
	cfg := models.DefaultDiscoveryConfig("default")
	base := compositeScore(cfg, 10, 5, 0.5, 0.2, 0.8, 1.0)
	if got := compositeScoreWithOutlier(cfg, 10, 5, 0.5, 0.2, 0.8, 1.0, 0.75); got != base {
		t.Fatalf("expected zero lift when WeightOutlier=0, got %v vs %v", got, base)
	}
	cfg.WeightOutlier = 0.20
	lifted := compositeScoreWithOutlier(cfg, 10, 5, 0.5, 0.2, 0.8, 1.0, 0.5)
	if lifted <= base {
		t.Fatalf("expected positive outlier lift, got %v <= %v", lifted, base)
	}
	// Small sample (< 5) yields 0 outlier score
	if s := outlierScoreFromHealth(datatypes.JSON(`{"outlier_hit_rate":0.8,"outlier_sample_size":3}`)); s != 0 {
		t.Fatalf("expected 0 outlier score for sample_size < 5, got %v", s)
	}
	if s := outlierScoreFromHealth(datatypes.JSON(`{"outlier_hit_rate":0.6,"breakout_ratio":2.5,"outlier_sample_size":10}`)); s <= 0 {
		t.Fatalf("expected positive outlier score for sample_size >= 5, got %v", s)
	}
}
