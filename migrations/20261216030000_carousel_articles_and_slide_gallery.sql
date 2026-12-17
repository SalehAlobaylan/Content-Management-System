-- Plan 03: Carousel & Photo-Slide OCR -> Native Readable Articles (format = CAROUSEL)
-- Adds slide_gallery JSONB on content_items and tenant-level carousel OCR policy knobs.

ALTER TABLE content_items
    ADD COLUMN IF NOT EXISTS slide_gallery JSONB;

ALTER TABLE short_form_intake_policies
    ADD COLUMN IF NOT EXISTS enable_carousel_ocr BOOLEAN NOT NULL DEFAULT true,
    ADD COLUMN IF NOT EXISTS min_carousel_ocr_confidence DOUBLE PRECISION NOT NULL DEFAULT 0.55
        CHECK (min_carousel_ocr_confidence >= 0.0 AND min_carousel_ocr_confidence <= 1.0),
    ADD COLUMN IF NOT EXISTS min_carousel_word_count INTEGER NOT NULL DEFAULT 25
        CHECK (min_carousel_word_count >= 0),
    ADD COLUMN IF NOT EXISTS max_carousel_slides INTEGER NOT NULL DEFAULT 12
        CHECK (max_carousel_slides >= 2 AND max_carousel_slides <= 12);
