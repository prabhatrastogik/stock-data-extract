package scheduler

import (
	"testing"
	"time"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
)

func schedulerCfg(schedule, backfillSchedule string) *config.Config {
	return &config.Config{
		Extraction: config.ExtractionConfig{
			Equity: config.AssetConfig{
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
			Futures: config.AssetConfig{
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
			Options: config.OptionsConfig{
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
		},
		Kite: config.KiteConfig{
			ChunkDays: map[string]int{"day": 365},
		},
		Cron: config.CronConfig{
			Schedule:         schedule,
			BackfillSchedule: backfillSchedule,
		},
	}
}

func mustNew(t *testing.T, cfg *config.Config) *Scheduler {
	t.Helper()
	s, err := New(nil, nil, cfg)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestScheduler_SchedulesInConfiguredTimezone(t *testing.T) {
	cfg := schedulerCfg("0 8 * * *", "")
	cfg.Cron.Timezone = "Asia/Kolkata"
	s := mustNew(t, cfg)
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer s.Stop()

	next := s.cron.Entries()[0].Next.UTC()
	if next.Hour() != 2 || next.Minute() != 30 {
		t.Errorf("08:00 IST should fire at 02:30 UTC, got %s", next.Format(time.RFC3339))
	}
}

func TestScheduler_InvalidTimezone(t *testing.T) {
	cfg := schedulerCfg("0 8 * * *", "")
	cfg.Cron.Timezone = "Mars/Olympus"
	if _, err := New(nil, nil, cfg); err == nil {
		t.Fatal("New must error for an unknown timezone")
	}
}

func TestScheduler_InvalidIncrementalSchedule(t *testing.T) {
	s := mustNew(t, schedulerCfg("not-a-cron", ""))
	if err := s.Start(); err == nil {
		t.Fatal("Start must error for invalid incremental cron expression")
	}
}

func TestScheduler_InvalidBackfillSchedule(t *testing.T) {
	s := mustNew(t, schedulerCfg("0 3 * * 2-6", "bad-cron"))
	if err := s.Start(); err == nil {
		defer s.Stop()
		t.Fatal("Start must error for invalid backfill cron expression")
	}
}

func TestScheduler_ValidIncrementalOnly(t *testing.T) {
	s := mustNew(t, schedulerCfg("0 3 * * 2-6", ""))
	if err := s.Start(); err != nil {
		t.Fatalf("Start with valid incremental schedule: %v", err)
	}
	s.Stop()
}

func TestScheduler_BothSchedulesValid(t *testing.T) {
	s := mustNew(t, schedulerCfg("0 3 * * 2-6", "0 5 * * 6"))
	if err := s.Start(); err != nil {
		t.Fatalf("Start with both schedules: %v", err)
	}
	s.Stop()
}

func TestScheduler_StopIdempotent(t *testing.T) {
	s := mustNew(t, schedulerCfg("0 3 * * 2-6", ""))
	if err := s.Start(); err != nil {
		t.Fatalf("Start: %v", err)
	}
	s.Stop()
	s.Stop() // second Stop must not panic
}
