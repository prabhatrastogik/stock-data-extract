package scheduler

import (
	"context"
	"log"
	"sync"
	"time"

	"github.com/robfig/cron/v3"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
	"github.com/prabhatrastogik/stock-data-extract/internal/extractor"
)

type Scheduler struct {
	cron        *cron.Cron
	incremental *extractor.IncrementalExtractor
	backfiller  *extractor.Backfiller
	cfg         *config.Config
	cancel      context.CancelFunc
	now         func() time.Time

	// runMu serialises the two jobs: both read-modify-write the same Parquet
	// files, so running them concurrently could lose rows.
	runMu sync.Mutex
}

func New(inc *extractor.IncrementalExtractor, bf *extractor.Backfiller, cfg *config.Config) (*Scheduler, error) {
	loc, err := cfg.Cron.Location()
	if err != nil {
		return nil, err
	}
	c := cron.New(
		cron.WithLocation(loc),
		// A job still running at its next tick is skipped rather than overlapped.
		cron.WithChain(cron.SkipIfStillRunning(cron.DefaultLogger)),
	)
	return &Scheduler{cron: c, incremental: inc, backfiller: bf, cfg: cfg, now: time.Now}, nil
}

func (s *Scheduler) Start() error {
	ctx, cancel := context.WithCancel(context.Background())
	s.cancel = cancel

	if _, err := s.cron.AddFunc(s.cfg.Cron.Schedule, func() { s.runIncremental(ctx) }); err != nil {
		cancel()
		return err
	}
	if s.cfg.Cron.BackfillSchedule != "" {
		if _, err := s.cron.AddFunc(s.cfg.Cron.BackfillSchedule, func() { s.runWeeklyBackfill(ctx) }); err != nil {
			cancel()
			return err
		}
	}
	s.cron.Start()
	return nil
}

// Stop cancels any running job and waits for it to return. Jobs stop at the
// next API call; progress up to the last completed chunk is checkpointed.
func (s *Scheduler) Stop() {
	if s.cancel != nil {
		s.cancel()
	}
	<-s.cron.Stop().Done()
}

func (s *Scheduler) runIncremental(ctx context.Context) {
	s.runMu.Lock()
	defer s.runMu.Unlock()

	log.Println("[scheduler] starting incremental extraction")
	if err := s.incremental.Run(ctx); err != nil {
		log.Printf("[scheduler] incremental failed: %v", err)
	} else {
		log.Println("[scheduler] incremental completed")
	}
}

func (s *Scheduler) runWeeklyBackfill(ctx context.Context) {
	s.runMu.Lock()
	defer s.runMu.Unlock()

	log.Println("[scheduler] starting weekly catch-up backfill")
	end := extractor.LastTradingDay(extractor.MarketDate(s.now()))

	cfg := s.cfg.Extraction
	type job struct {
		assetType  string
		intervals  []string
		startDates map[string]string
	}
	jobs := []job{}
	if !cfg.Equity.Disabled {
		jobs = append(jobs, job{"equity", cfg.Equity.Intervals, cfg.Equity.BackfillFrom})
	}
	if !cfg.Futures.Disabled {
		jobs = append(jobs, job{"futures", cfg.Futures.Intervals, cfg.Futures.BackfillFrom})
	}
	if !cfg.Options.Disabled {
		jobs = append(jobs, job{"options", cfg.Options.Intervals, cfg.Options.BackfillFrom})
	}

	for _, j := range jobs {
		for _, interval := range j.intervals {
			// config.Load validates that every interval has a parseable start date.
			start, _ := time.Parse("2006-01-02", j.startDates[interval])
			bcfg := extractor.BackfillConfig{
				Type:      j.assetType,
				Interval:  interval,
				StartDate: start,
				EndDate:   end,
			}
			log.Printf("[scheduler] backfill: type=%s interval=%s", j.assetType, interval)
			if err := s.backfiller.Run(ctx, bcfg); err != nil {
				log.Printf("[scheduler] backfill %s/%s failed: %v", j.assetType, interval, err)
				if ctx.Err() != nil {
					return
				}
			}
		}
	}

	log.Println("[scheduler] weekly catch-up backfill complete")
}
