package controllers

import (
	"bytes"
	"content-management-system/src/models"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"gorm.io/datatypes"
	"gorm.io/gorm"
)

func TestEditorialLeadPriorityDispatchRules(t *testing.T) {
	article := models.ContentItem{Format: strPtr(string(models.ContentFormatArticle))}
	emptyFmt := models.ContentItem{}
	officialDispatch := models.ContentItem{
		Format:                   strPtr(string(models.ContentFormatDispatch)),
		IsVerifiedOfficialSource: true,
	}
	standardDispatch := models.ContentItem{
		Format:                   strPtr(string(models.ContentFormatDispatch)),
		IsVerifiedOfficialSource: false,
	}
	carousel := models.ContentItem{Format: strPtr(string(models.ContentFormatCarousel))}
	tweet := models.ContentItem{Format: strPtr(string(models.ContentFormatTweet))}
	reaction := models.ContentItem{Format: strPtr(string(models.ContentFormatReaction))}
	comment := models.ContentItem{Format: strPtr(string(models.ContentFormatComment))}

	if got := editorialLeadPriority(article); got != 0 {
		t.Fatalf("expected ARTICLE priority 0, got %d", got)
	}
	if got := editorialLeadPriority(emptyFmt); got != 0 {
		t.Fatalf("expected empty format priority 0, got %d", got)
	}
	if got := editorialLeadPriority(officialDispatch); got != 0 {
		t.Fatalf("expected verified official DISPATCH priority 0, got %d", got)
	}
	if got := editorialLeadPriority(standardDispatch); got != 1 {
		t.Fatalf("expected standard DISPATCH priority 1, got %d", got)
	}
	if got := editorialLeadPriority(carousel); got != 1 {
		t.Fatalf("expected CAROUSEL priority 1, got %d", got)
	}
	if got := editorialLeadPriority(tweet); got != 1 {
		t.Fatalf("expected TWEET priority 1, got %d", got)
	}
	if got := editorialLeadPriority(reaction); got != 2 {
		t.Fatalf("expected REACTION priority 2, got %d", got)
	}
	if got := editorialLeadPriority(comment); got != 2 {
		t.Fatalf("expected COMMENT priority 2, got %d", got)
	}

	// Regression: verified official DISPATCH with higher engagement beats ARTICLE,
	// while regular DISPATCH loses to ARTICLE even with higher engagement.
	articleLow := models.ContentItem{
		Format:    strPtr(string(models.ContentFormatArticle)),
		LikeCount: 1,
	}
	standardDispatchHigh := models.ContentItem{
		Format:                   strPtr(string(models.ContentFormatDispatch)),
		IsVerifiedOfficialSource: false,
		LikeCount:                500,
	}
	if winner := topMember([]models.ContentItem{standardDispatchHigh, articleLow}); winner.Format == nil || *winner.Format != string(models.ContentFormatArticle) {
		t.Fatalf("expected ARTICLE to outrank non-official DISPATCH regardless of likes")
	}

	officialDispatchHigh := models.ContentItem{
		Format:                   strPtr(string(models.ContentFormatDispatch)),
		IsVerifiedOfficialSource: true,
		LikeCount:                500,
	}
	if winner := topMember([]models.ContentItem{articleLow, officialDispatchHigh}); winner.Format == nil || *winner.Format != string(models.ContentFormatDispatch) {
		t.Fatalf("expected verified official DISPATCH with higher engagement to share priority 0 and win tie-break")
	}
}

func TestContentItemResponseIncludesDispatchFields(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	dur := 78
	audioURL := "/media/short-form/audio/clip.m4a"
	provenance := datatypes.JSON(`{"platform":"TIKTOK","creator_handle":"sama_gov","is_verbatim_transcript":false,"quote_verified":true,"verbatim_pull_quote":"قرار الفائدة الجديد"}`)

	item := models.ContentItem{
		PublicID:                  uuid.New(),
		Type:                      models.ContentTypeNews,
		Format:                    strPtr(string(models.ContentFormatDispatch)),
		Source:                    models.SourceTypeTikTok,
		Title:                     strPtr("ملخص القرار الرسمي"),
		SourceProvenance:          provenance,
		CompanionAudioURL:         &audioURL,
		CompanionAudioDurationSec: &dur,
		IsVerifiedOfficialSource:  true,
		CreatedAt:                 now,
		PublishedAt:               &now,
	}

	resp := mapToContentItemResponse(item, false, true)
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("failed to marshal ContentItemResponse: %v", err)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("failed to unmarshal ContentItemResponse: %v", err)
	}

	if decoded["format"] != string(models.ContentFormatDispatch) {
		t.Fatalf("expected format=DISPATCH, got %v", decoded["format"])
	}
	if decoded["companion_audio_url"] != audioURL {
		t.Fatalf("expected companion_audio_url=%s, got %v", audioURL, decoded["companion_audio_url"])
	}
	if decoded["companion_audio_duration_sec"] != float64(dur) {
		t.Fatalf("expected companion_audio_duration_sec=%d, got %v", dur, decoded["companion_audio_duration_sec"])
	}
	if decoded["is_verified_official_source"] != true {
		t.Fatalf("expected is_verified_official_source=true, got %v", decoded["is_verified_official_source"])
	}
	prov, ok := decoded["source_provenance"].(map[string]interface{})
	if !ok || prov["creator_handle"] != "sama_gov" || prov["is_verbatim_transcript"] != false {
		t.Fatalf("expected source_provenance with creator_handle=sama_gov and is_verbatim_transcript=false, got %v", decoded["source_provenance"])
	}
}

func TestAdminContentItemResponseIncludesDispatchFields(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	dur := 64
	audioURL := "/media/short-form/audio/official.m4a"
	provenance := datatypes.JSON(`{"platform":"INSTAGRAM","creator_handle":"ministry_news","is_verbatim_transcript":false}`)

	item := models.ContentItem{
		PublicID:                  uuid.New(),
		Type:                      models.ContentTypeNews,
		Format:                    strPtr(string(models.ContentFormatDispatch)),
		Source:                    models.SourceTypeInstagram,
		Status:                    models.ContentStatusReady,
		Title:                     strPtr("بيان رسمي عاجل"),
		SourceProvenance:          provenance,
		CompanionAudioURL:         &audioURL,
		CompanionAudioDurationSec: &dur,
		IsVerifiedOfficialSource:  true,
		CreatedAt:                 now,
		UpdatedAt:                 now,
		PublishedAt:               &now,
	}

	resp := mapAdminContentItemResponse(item)
	raw, err := json.Marshal(resp)
	if err != nil {
		t.Fatalf("failed to marshal adminContentItemResponse: %v", err)
	}

	var decoded map[string]interface{}
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatalf("failed to unmarshal adminContentItemResponse: %v", err)
	}

	if decoded["format"] != string(models.ContentFormatDispatch) {
		t.Fatalf("expected format=DISPATCH, got %v", decoded["format"])
	}
	if decoded["source"] != string(models.SourceTypeInstagram) {
		t.Fatalf("expected source=INSTAGRAM, got %v", decoded["source"])
	}
	if decoded["companion_audio_url"] != audioURL {
		t.Fatalf("expected companion_audio_url=%s, got %v", audioURL, decoded["companion_audio_url"])
	}
	if decoded["companion_audio_duration_sec"] != float64(dur) {
		t.Fatalf("expected companion_audio_duration_sec=%d, got %v", dur, decoded["companion_audio_duration_sec"])
	}
	if decoded["is_verified_official_source"] != true {
		t.Fatalf("expected is_verified_official_source=true, got %v", decoded["is_verified_official_source"])
	}
	prov, ok := decoded["source_provenance"].(map[string]interface{})
	if !ok || prov["platform"] != "INSTAGRAM" || prov["creator_handle"] != "ministry_news" {
		t.Fatalf("expected source_provenance in adminContentItemResponse, got %v", decoded["source_provenance"])
	}
}

func TestContentItemAndAdminResponseIncludeSlideGallery(t *testing.T) {
	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	gallery := datatypes.JSON(`[{"index":0,"image_url":"/media/short-form/slides/0.webp","alt_text":"Slide 0","ocr_confidence":0.93}]`)
	item := models.ContentItem{
		PublicID:     uuid.New(),
		Type:         models.ContentTypeNews,
		Format:       strPtr(string(models.ContentFormatCarousel)),
		Source:       models.SourceTypeInstagram,
		Status:       models.ContentStatusReady,
		Title:        strPtr("أبرز 5 أرقام تقنية"),
		SlideGallery: gallery,
		CreatedAt:    now,
		UpdatedAt:    now,
		PublishedAt:  &now,
	}

	pubRaw, err := json.Marshal(mapToContentItemResponse(item, false, false))
	if err != nil {
		t.Fatalf("failed to marshal ContentItemResponse: %v", err)
	}
	var pub map[string]interface{}
	if err := json.Unmarshal(pubRaw, &pub); err != nil {
		t.Fatalf("failed to unmarshal ContentItemResponse: %v", err)
	}
	if pub["format"] != string(models.ContentFormatCarousel) {
		t.Fatalf("expected format=CAROUSEL, got %v", pub["format"])
	}
	if slides, ok := pub["slide_gallery"].([]interface{}); !ok || len(slides) != 1 {
		t.Fatalf("expected 1 slide in public slide_gallery, got %v", pub["slide_gallery"])
	}

	admRaw, err := json.Marshal(mapAdminContentItemResponse(item))
	if err != nil {
		t.Fatalf("failed to marshal adminContentItemResponse: %v", err)
	}
	var adm map[string]interface{}
	if err := json.Unmarshal(admRaw, &adm); err != nil {
		t.Fatalf("failed to unmarshal adminContentItemResponse: %v", err)
	}
	if slides, ok := adm["slide_gallery"].([]interface{}); !ok || len(slides) != 1 {
		t.Fatalf("expected 1 slide in admin slide_gallery, got %v", adm["slide_gallery"])
	}
}

func TestInternalCreateShortFormDecisionDecidedByValidation(t *testing.T) {
	if !validShortFormDecidedBy["ocr_gate"] {
		t.Fatalf("expected ocr_gate to be allowed in validShortFormDecidedBy")
	}
	if validShortFormDecidedBy["unknown_gate"] {
		t.Fatalf("expected unknown_gate to be rejected")
	}

	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Set("db", (*gorm.DB)(nil))
	body := `{"source_id":"` + uuid.New().String() + `","platform":"INSTAGRAM","external_id":"ig-1","route_class":"visual_noise_drop","decided_by":"not_a_valid_gate"}`
	c.Request = httptest.NewRequest(http.MethodPost, "/internal/short-form/decisions", bytes.NewBufferString(body))
	c.Request.Header.Set("Content-Type", "application/json")

	InternalCreateShortFormDecision(c)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for invalid decided_by, got %d (%s)", rec.Code, rec.Body.String())
	}
}

func TestValidateSlideGallery(t *testing.T) {
	httpsSlide := strings.Join([]string{"https:", "", "cdn.test", "slides", "0.webp"}, "/")
	httpSlide := strings.Join([]string{"http:", "", "storage.test", "wahb", "1.webp"}, "/")
	valid := []map[string]interface{}{
		{"index": 0, "image_url": httpsSlide},
		{"index": 1, "image_url": httpSlide},
	}
	if err := validateSlideGallery(valid); err != nil {
		t.Fatalf("expected valid slide_gallery to pass, got %v", err)
	}

	badSchemes := []string{"javascript:alert(1)", "data:image/png;base64,AAA", "", "/relative/path.png"}
	for _, bad := range badSchemes {
		err := validateSlideGallery([]map[string]interface{}{{"index": 0, "image_url": bad}})
		if err == nil {
			t.Fatalf("expected image_url %q to be rejected", bad)
		}
	}

	tooMany := make([]map[string]interface{}, 13)
	for i := range tooMany {
		tooMany[i] = map[string]interface{}{"index": i, "image_url": httpsSlide}
	}
	if err := validateSlideGallery(tooMany); err == nil {
		t.Fatalf("expected > 12 slides in slide_gallery to be rejected")
	}

	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Set("db", (*gorm.DB)(nil))
	payload := map[string]interface{}{
		"idempotency_key": "ig:bad-gallery-1",
		"type":            "NEWS",
		"format":          "CAROUSEL",
		"source":          "INSTAGRAM",
		"status":          "PROCESSING",
		"title":           "Bad gallery",
		"original_url":    httpsSlide,
		"source_name":     "Test Source",
		"slide_gallery": []map[string]interface{}{
			{"index": 0, "image_url": "javascript:alert(1)"},
		},
	}
	raw, _ := json.Marshal(payload)
	c.Request = httptest.NewRequest(http.MethodPost, "/internal/content-items", bytes.NewReader(raw))
	c.Request.Header.Set("Content-Type", "application/json")
	InternalCreateContentItem(c)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected HTTP 400 for invalid slide_gallery, got %d (%s)", rec.Code, rec.Body.String())
	}
}
