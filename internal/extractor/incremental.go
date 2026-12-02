package extractor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
)

type IncrementalExtractor struct {
	Deps
	sess *session
}

func NewIncrementalExtractor(d Deps) *IncrementalExtractor {
	return &IncrementalExtractor{Deps: d, sess: &session{provider: d.Provider, refresh: d.Refresh}}
}

// Run performs one incremental pass up to the last trading day. Series with a
// checkpoint catch up from it, so missed days are filled automatically; see
// runSeries for series that have never been backfilled.
func (e *IncrementalExtractor) Run(ctx context.Context) error {
	log.Println("[incremental] starting run")

	if err := e.sess.ensure(ctx, "incremental"); err != nil {
		return err
	}

	today := MarketDate(e.now())
	yesterday := LastTradingDay(today)

	if err := e.fetchAndStoreInstruments(ctx, today); err != nil {
		return fmt.Errorf("instruments snapshot: %w", err)
	}

	var errs []error
	collect := func(err error) error {
		if err == nil {
			return nil
		}
		if fatal(err) {
			return err
		}
		errs = append(errs, err)
		return nil
	}

	ext := e.Cfg.Extraction
	if ext.Equity.Disabled {
		log.Println("[incremental] equity disabled — skipping")
	} else {
		for _, exchange := range ext.Equity.Exchanges {
			for _, interval := range ext.Equity.Intervals {
				list, err := e.equitySeries(exchange, interval)
				if err != nil {
					return err
				}
				log.Printf("[incremental] equity %s %s: %d symbols up to %s", exchange, interval, len(list), yesterday.Format("2006-01-02"))
				if err := collect(e.runSeries(ctx, e.sess, "incremental equity", list, yesterday, yesterday, true, false)); err != nil {
					return err
				}
			}
		}
	}

	if ext.Futures.Disabled {
		log.Println("[incremental] futures disabled — skipping")
	} else {
		for _, exchange := range ext.Futures.Exchanges {
			for _, interval := range ext.Futures.Intervals {
				list, err := e.futuresSeries(exchange, interval)
				if err != nil {
					return err
				}
				log.Printf("[incremental] futures %s %s: %d contracts up to %s", exchange, interval, len(list), yesterday.Format("2006-01-02"))
				if err := collect(e.runSeries(ctx, e.sess, "incremental futures", list, yesterday, yesterday, true, false)); err != nil {
					return err
				}
			}
		}
	}

	if ext.Options.Disabled {
		log.Println("[incremental] options disabled — skipping")
	} else {
		for _, interval := range ext.Options.Intervals {
			if err := collect(e.runOptionsUnderlyings(ctx, e.sess, "incremental options", interval, yesterday, yesterday, true, false)); err != nil {
				return err
			}
		}
	}

	if err := errors.Join(errs...); err != nil {
		log.Printf("[incremental] run finished with failures: %v", err)
		return err
	}
	log.Println("[incremental] run complete")
	return nil
}

func (e *IncrementalExtractor) fetchAndStoreInstruments(ctx context.Context, today time.Time) error {
	log.Println("[incremental] fetching instruments snapshot")

	var allInsts []pq.InstrumentRecord
	for _, exchange := range e.Cfg.AllExchanges() {
		insts, err := e.Provider.Instruments(ctx, exchange)
		if err != nil {
			return fmt.Errorf("fetch %s instruments: %w", exchange, err)
		}
		allInsts = append(allInsts, instrumentsToParquet(insts)...)
	}

	if err := e.DB.UpsertInstruments(today, allInsts); err != nil {
		return fmt.Errorf("upsert instruments: %w", err)
	}

	key := pq.InstrumentsSnapshotKey(today)
	if err := pq.WriteInstruments(ctx, e.Store, key, allInsts); err != nil {
		return fmt.Errorf("write instruments snapshot: %w", err)
	}
	log.Printf("[incremental] instruments snapshot written: %d records", len(allInsts))

	cutoff := today.AddDate(0, 0, -e.Cfg.InstrumentsRetentionDays)
	if n, err := e.DB.PruneInstruments(cutoff); err != nil {
		return err
	} else if n > 0 {
		log.Printf("[incremental] pruned %d instrument rows older than %s", n, cutoff.Format("2006-01-02"))
	}
	return nil
}
