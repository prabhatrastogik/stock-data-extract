package extractor

import (
	"context"
	"errors"
	"fmt"
	"time"
)

type BackfillConfig struct {
	Type      string // "equity", "futures", "options"
	Interval  string // "day" or "15min"
	StartDate time.Time
	EndDate   time.Time
	// FromStart ignores existing checkpoints and re-fetches from StartDate.
	// Writes are idempotent, so this is the repair path for series whose
	// checkpoints are known or suspected to cover holes.
	FromStart bool
}

type Backfiller struct {
	Deps
	sess *session
}

func NewBackfiller(d Deps) *Backfiller {
	return &Backfiller{Deps: d, sess: &session{provider: d.Provider, refresh: d.Refresh}}
}

func (b *Backfiller) Run(ctx context.Context, cfg BackfillConfig) error {
	switch cfg.Type {
	case "equity", "futures", "options":
	default:
		return fmt.Errorf("unknown backfill type %q", cfg.Type)
	}
	if err := b.sess.ensure(ctx, "backfill"); err != nil {
		return err
	}

	switch cfg.Type {
	case "equity":
		return b.runEquity(ctx, cfg)
	case "futures":
		return b.runFutures(ctx, cfg)
	default:
		return b.runOptions(ctx, cfg)
	}
}

func (b *Backfiller) runEquity(ctx context.Context, cfg BackfillConfig) error {
	// fno_only cross-references NSE EQ against NFO FUT names, so NFO instruments
	// must be in the DB before the equity loop runs.
	if b.Cfg.Extraction.Equity.FnOOnly {
		for _, ex := range b.Cfg.Extraction.Futures.Exchanges {
			if err := b.ensureInstruments(ctx, ex); err != nil {
				return err
			}
		}
	}
	var errs []error
	for _, exchange := range b.Cfg.Extraction.Equity.Exchanges {
		if err := b.ensureInstruments(ctx, exchange); err != nil {
			return err
		}
		list, err := b.equitySeries(exchange, cfg.Interval)
		if err != nil {
			return err
		}
		if err := b.runSeries(ctx, b.sess, "backfill equity", list, cfg.StartDate, cfg.EndDate, false, cfg.FromStart); err != nil {
			if fatal(err) {
				return err
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *Backfiller) runFutures(ctx context.Context, cfg BackfillConfig) error {
	var errs []error
	for _, exchange := range b.Cfg.Extraction.Futures.Exchanges {
		if err := b.ensureInstruments(ctx, exchange); err != nil {
			return err
		}
		list, err := b.futuresSeries(exchange, cfg.Interval)
		if err != nil {
			return err
		}
		if err := b.runSeries(ctx, b.sess, "backfill futures", list, cfg.StartDate, cfg.EndDate, false, cfg.FromStart); err != nil {
			if fatal(err) {
				return err
			}
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (b *Backfiller) runOptions(ctx context.Context, cfg BackfillConfig) error {
	for _, exchange := range b.Cfg.Extraction.Options.Exchanges {
		if err := b.ensureInstruments(ctx, exchange); err != nil {
			return err
		}
	}
	return b.runOptionsUnderlyings(ctx, b.sess, "backfill options", cfg.Interval, cfg.StartDate, cfg.EndDate, false, cfg.FromStart)
}

// chunkDateRange splits [from, to] into slices of at most maxDays each.
func chunkDateRange(from, to time.Time, maxDays int) [][2]time.Time {
	var chunks [][2]time.Time
	for cursor := from; !cursor.After(to); {
		end := cursor.AddDate(0, 0, maxDays-1)
		if end.After(to) {
			end = to
		}
		chunks = append(chunks, [2]time.Time{cursor, end})
		cursor = end.AddDate(0, 0, 1)
	}
	return chunks
}

// splitByPeriod subdivides a date range so each sub-range falls within one year (daily)
// or one month (15min). This ensures each AppendCandles call targets the correct key.
func splitByPeriod(from, to time.Time, interval string) [][2]time.Time {
	if interval == "day" {
		return splitByYear(from, to)
	}
	return splitByMonth(from, to)
}

func splitByYear(from, to time.Time) [][2]time.Time {
	var out [][2]time.Time
	for cursor := from; !cursor.After(to); {
		yearEnd := time.Date(cursor.Year(), 12, 31, 0, 0, 0, 0, cursor.Location())
		if yearEnd.After(to) {
			yearEnd = to
		}
		out = append(out, [2]time.Time{cursor, yearEnd})
		cursor = time.Date(cursor.Year()+1, 1, 1, 0, 0, 0, 0, cursor.Location())
	}
	return out
}

func splitByMonth(from, to time.Time) [][2]time.Time {
	var out [][2]time.Time
	for cursor := from; !cursor.After(to); {
		// last day of current month
		monthEnd := time.Date(cursor.Year(), cursor.Month()+1, 0, 0, 0, 0, 0, cursor.Location())
		if monthEnd.After(to) {
			monthEnd = to
		}
		out = append(out, [2]time.Time{cursor, monthEnd})
		cursor = time.Date(cursor.Year(), cursor.Month()+1, 1, 0, 0, 0, 0, cursor.Location())
	}
	return out
}
