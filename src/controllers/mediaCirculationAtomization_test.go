package controllers

import (
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

// One pull matching several thin buckets must split its allowed_intake across
// them, not count the full amount as predicted supply in every bucket.
func TestAddPredictedIntakeShare(t *testing.T) {
	out := map[string]mediaCircBucketYield{}
	addPredictedIntakeShare(out, []string{"5m", "10m"}, 10)
	if out["5m"].Predicted != 5 || out["10m"].Predicted != 5 {
		t.Errorf("even split = %d/%d, want 5/5", out["5m"].Predicted, out["10m"].Predicted)
	}

	out = map[string]mediaCircBucketYield{}
	addPredictedIntakeShare(out, []string{"15m", "20m"}, 11)
	if out["15m"].Predicted != 6 || out["20m"].Predicted != 5 {
		t.Errorf("remainder split = %d/%d, want 6/5", out["15m"].Predicted, out["20m"].Predicted)
	}

	out = map[string]mediaCircBucketYield{}
	addPredictedIntakeShare(out, nil, 10)
	addPredictedIntakeShare(out, []string{"5m"}, 0)
	if out["5m"].Predicted != 0 {
		t.Errorf("no-op inputs should not add predicted intake, got %v", out)
	}
}

// durationBucketSQLExpr must stay the SQL mirror of durationBucketLabel; pin
// the Go rule on the boundary values the SQL is written against (nearest of
// 5/10/15/20/30/40, ties resolved to the smaller bucket).
func TestDurationBucketLabelBoundaries(t *testing.T) {
	cases := []struct {
		seconds int
		want    string
	}{
		{271, "5m"},       // 4:31 rounds to 5
		{16 * 60, "15m"},  // 16m nearer 15 than 20
		{26 * 60, "30m"},  // 26m nearer 30 than 20
		{35 * 60, "30m"},  // tie 30/40 resolves to the smaller bucket
		{150 * 60, "40m"}, // clamps to the largest bucket
	}
	for _, tc := range cases {
		if got := durationBucketLabel(tc.seconds * 1000); got != tc.want {
			t.Errorf("durationBucketLabel(%ds) = %s, want %s", tc.seconds, got, tc.want)
		}
	}
}

func TestComputeMediaCircAtomizationBacklogFiltersIneligibleParents(t *testing.T) {
	sqlDB, mock, err := sqlmock.New()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sqlDB.Close() })

	db, err := gorm.Open(postgres.New(postgres.Config{Conn: sqlDB}), &gorm.Config{})
	if err != nil {
		t.Fatal(err)
	}

	mock.ExpectQuery(`SELECT count\(\*\) FROM "media_atomization_runs" WHERE tenant_id = \$1 AND status = \$2`).
		WithArgs("default", "queued").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(2))
	mock.ExpectQuery(`SELECT count\(\*\) FROM "media_atomization_runs" WHERE tenant_id = \$1 AND status = \$2`).
		WithArgs("default", "running").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(`SELECT count\(\*\) FROM INFORMATION_SCHEMA.columns`).
		WithArgs("content_items", "storage_state").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(`SELECT count\(\*\) FROM information_schema.tables`).
		WithArgs("media_circulation_overrides", "BASE TABLE").
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(`SELECT count\(\*\) FROM "content_items" WHERE .*status = \$5.*COALESCE\(media_url, ''\) <> ''.*retired_payload_at IS NULL.*storage_state IS NULL OR storage_state NOT IN.*transcript_id IS NULL.*NOT EXISTS \(SELECT 1 FROM media_circulation_overrides`).
		WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(4))

	backlog := computeMediaCircAtomizationBacklog(db, "default")
	if backlog.PendingRuns != 2 || backlog.RunningRuns != 1 || backlog.TranscriptWaitCount != 4 || backlog.BacklogDepth != 7 {
		t.Fatalf("unexpected backlog counts: %+v", backlog)
	}
	if backlog.IntakeDampeningFactor != 1 {
		t.Fatalf("expected dampening factor 1 for depth 7, got %v", backlog.IntakeDampeningFactor)
	}
	if err := mock.ExpectationsWereMet(); err != nil {
		t.Fatal(err)
	}
}

func TestResolveAtomizedChapterFileSizeBytes(t *testing.T) {
	explicit := atomizationChapterRequest{
		FileSizeBytes: 12_345_678,
		MediaRenditions: []map[string]interface{}{
			{"size_bytes": float64(999)},
		},
	}
	if got := resolveAtomizedChapterFileSizeBytes(explicit); got != 12_345_678 {
		t.Fatalf("expected explicit FileSizeBytes 12345678, got %d", got)
	}

	fromRenditions := atomizationChapterRequest{
		MediaRenditions: []map[string]interface{}{
			{"size_bytes": float64(4_000_000)},
			{"size_bytes": int64(1_500_000)},
			{"size_bytes": int(250_000)},
			{"size_bytes": float64(-10)},
			{"size_bytes": "invalid"},
		},
	}
	if got := resolveAtomizedChapterFileSizeBytes(fromRenditions); got != 5_750_000 {
		t.Fatalf("expected rendition fallback sum 5750000, got %d", got)
	}

	empty := atomizationChapterRequest{}
	if got := resolveAtomizedChapterFileSizeBytes(empty); got != 0 {
		t.Fatalf("expected 0 when no byte sizes present, got %d", got)
	}
}
