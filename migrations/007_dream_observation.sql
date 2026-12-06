-- Queue transactions can assign processed_at before a dream poll and commit
-- afterwards. Track first visibility to dreaming independently of that time.
BEGIN;
ALTER TABLE signals ADD COLUMN dream_observed_ns BIGINT;
-- Existing completed signals continue from the pre-migration watermark.
UPDATE signals SET dream_observed_ns = 0 WHERE processed_at IS NOT NULL;
CREATE INDEX idx_signals_dream_observed ON signals (dream_observed_ns)
    WHERE processed_at IS NOT NULL;
COMMIT;
