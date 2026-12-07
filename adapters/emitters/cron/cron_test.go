package cron

import (
	"testing"
	"time"
)

func TestScheduledMemoryJobKinds(t *testing.T) {
	for name, want := range map[string]string{"dream_cycle": "cron.dream_cycle", "cron.dream_cycle": "cron.dream_cycle", "info_crawl": "cron.info_crawl", "cron.info_crawl": "cron.info_crawl", "custom": "custom"} {
		sig, err := BuildSignal(Job{Name: name, Interval: time.Hour}, time.Unix(0, 0))
		if err != nil || sig.Kind != want || sig.Source != "cron" || sig.EventID != name+":0" {
			t.Errorf("%s: %+v, %v", name, sig, err)
		}
	}
}
