package controllers

import (
	"content-management-system/src/models"
	"testing"
)

func TestItemHoldsPurgeableStorage(t *testing.T) {
	mediaPath := "content/123/processed.mp4"
	thumbPath := "content/123/thumbnail.jpg"

	cases := []struct {
		name           string
		item           models.ContentItem
		preserveThumbs bool
		want           bool
	}{
		{
			name:           "empty awaiting download item",
			item:           models.ContentItem{StorageState: models.StorageStateHot},
			preserveThumbs: true,
			want:           false,
		},
		{
			name:           "item with file size",
			item:           models.ContentItem{StorageState: models.StorageStateHot, FileSizeBytes: 1024},
			preserveThumbs: true,
			want:           true,
		},
		{
			name:           "item with playback url only",
			item:           models.ContentItem{StorageState: models.StorageStateHot, PlaybackURL: &mediaPath},
			preserveThumbs: true,
			want:           true,
		},
		{
			name:           "already recoverable deleted",
			item:           models.ContentItem{StorageState: models.StorageStateRecoverableDeleted, FileSizeBytes: 2048, MediaURL: &mediaPath},
			preserveThumbs: true,
			want:           false,
		},
		{
			name:           "thumbnail only when preserving thumbnails",
			item:           models.ContentItem{StorageState: models.StorageStateHot, ThumbnailURL: &thumbPath},
			preserveThumbs: true,
			want:           false,
		},
		{
			name:           "thumbnail only when not preserving thumbnails",
			item:           models.ContentItem{StorageState: models.StorageStateHot, ThumbnailURL: &thumbPath},
			preserveThumbs: false,
			want:           true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := itemHoldsPurgeableStorage(tc.item, tc.preserveThumbs)
			if got != tc.want {
				t.Fatalf("itemHoldsPurgeableStorage() = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNormalizeArchiveMode(t *testing.T) {
	cases := []struct {
		raw     string
		want    string
		wantErr bool
	}{
		{"", archiveModeAll, false},
		{"archive_all", archiveModeAll, false},
		{"  ARCHIVE_ALL  ", archiveModeAll, false},
		{"reclaim_parent_media_only", archiveModeReclaimParentMediaOnly, false},
		{"unknown_mode", "", true},
	}

	for _, tc := range cases {
		got, err := normalizeArchiveMode(tc.raw)
		if (err != nil) != tc.wantErr {
			t.Fatalf("normalizeArchiveMode(%q) err=%v, wantErr=%v", tc.raw, err, tc.wantErr)
		}
		if got != tc.want {
			t.Fatalf("normalizeArchiveMode(%q) = %q, want %q", tc.raw, got, tc.want)
		}
	}
}

func TestSummarizeStorageFootprint(t *testing.T) {
	mediaPath := "content/1/processed.mp4"
	items := []models.ContentItem{
		{StorageState: models.StorageStateHot, FileSizeBytes: 1000, MediaURL: &mediaPath},
		{StorageState: models.StorageStateRecoverableDeleted, FileSizeBytes: 5000, MediaURL: &mediaPath},
		{StorageState: models.StorageStateHot, FileSizeBytes: 2500},
		{StorageState: models.StorageStateHot, FileSizeBytes: 0},
	}

	bytes, count := summarizeStorageFootprint(items, true)
	if bytes != 3500 || count != 2 {
		t.Fatalf("summarizeStorageFootprint() = (%d, %d), want (3500, 2)", bytes, count)
	}
}
