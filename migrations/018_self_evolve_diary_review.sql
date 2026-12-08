-- 018_self_evolve_diary_review.sql
-- Opt-in daily scheduled diary reflection settings and per-day review tracking.

ALTER TABLE self_evolve_settings
    ADD COLUMN IF NOT EXISTS diary_review_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS diary_review_time TEXT NOT NULL DEFAULT '04:00',
    ADD COLUMN IF NOT EXISTS last_diary_review_date TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS last_diary_review_status TEXT NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS last_diary_review_note TEXT NOT NULL DEFAULT '';
