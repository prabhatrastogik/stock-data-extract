package extractor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"time"

	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
)

// optionPasses is how many times a period is attempted for contracts that
// failed with a transient error, on top of the provider's own retries.
const optionPasses = 2

// runOptionsUnderlyings extracts every configured underlying. Checkpoints are
// per underlying, with the same rules as runSeries: in incremental mode an
// underlying without a checkpoint fetches only end and does not create one.
func (d *Deps) runOptionsUnderlyings(ctx context.Context, sess *session, tag, interval string, start, end time.Time, incremental, fromStart bool) error {
	failed := 0
	underlyings := d.Cfg.Extraction.Options.Underlyings
	for _, underlying := range underlyings {
		from, advance := start, true
		last, found, err := d.DB.GetOptionsLastDate(underlying, interval)
		if err != nil {
			return err
		}
		switch {
		case found && !fromStart:
			from = last.AddDate(0, 0, 1)
		case incremental:
			from, advance = end, false
		}
		if from.After(end) {
			continue
		}

		if err := d.extractUnderlying(ctx, sess, tag, underlying, interval, from, end, advance); err != nil {
			if fatal(err) {
				return fmt.Errorf("%s %s: %w", tag, underlying, err)
			}
			log.Printf("[%s] %s %s: %v (will retry next run)", tag, underlying, interval, err)
			failed++
		}
	}
	if failed > 0 {
		return fmt.Errorf("%s: %d of %d underlyings incomplete", tag, failed, len(underlyings))
	}
	return nil
}

func (d *Deps) extractUnderlying(ctx context.Context, sess *session, tag, underlying, interval string, from, to time.Time, advance bool) error {
	var contracts []pq.InstrumentRecord
	for _, exchange := range d.Cfg.Extraction.Options.Exchanges {
		c, err := d.DB.LatestOptionContracts(exchange, underlying)
		if err != nil {
			return err
		}
		contracts = append(contracts, c...)
	}
	if len(contracts) == 0 {
		return fmt.Errorf("no option contracts found for %s — check the underlying name", underlying)
	}

	log.Printf("[%s] %s %s: %d contracts, %s → %s", tag, underlying, interval, len(contracts), from.Format("2006-01-02"), to.Format("2006-01-02"))

	for _, chunk := range chunkDateRange(from, to, d.chunkDays(interval)) {
		for _, sc := range splitByPeriod(chunk[0], chunk[1], interval) {
			if err := d.extractOptionPeriod(ctx, sess, tag, underlying, interval, contracts, sc[0], sc[1]); err != nil {
				return err
			}
		}
		if advance {
			if err := d.DB.SetOptionsLastDate(underlying, interval, chunk[1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// extractOptionPeriod fetches one partition period for every contract and writes
// the results in a single AppendOptionCandles call. Contracts the provider
// rejects as bad requests are skipped (they will never succeed and must not
// stall the underlying). Transiently failing contracts get another pass; if any
// still fail, what was fetched is written and an error is returned so the
// checkpoint is not advanced.
func (d *Deps) extractOptionPeriod(ctx context.Context, sess *session, tag, underlying, interval string, contracts []pq.InstrumentRecord, from, to time.Time) error {
	var records []pq.OptionCandleRecord
	pending := contracts
	var lastErr error

	for pass := 0; pass < optionPasses && len(pending) > 0; pass++ {
		var retry []pq.InstrumentRecord
		for _, c := range pending {
			if err := ctx.Err(); err != nil {
				return err
			}
			token := strconv.FormatInt(c.Token, 10)
			candles, err := sess.historical(ctx, token, interval, from, endOfDay(to, interval), true)
			switch {
			case err == nil:
			case fatal(err):
				return err
			case errors.Is(err, provider.ErrBadRequest):
				log.Printf("[%s] %s %s: rejected by provider, skipping: %v", tag, underlying, c.TradingSymbol, err)
				continue
			default:
				lastErr = err
				retry = append(retry, c)
				continue
			}
			for _, candle := range candles {
				records = append(records, pq.OptionCandleRecord{
					Timestamp:  candle.Time.UnixMicro(),
					Expiry:     c.Expiry,
					Strike:     c.Strike,
					OptionType: c.InstrumentType,
					Open:       candle.Open,
					High:       candle.High,
					Low:        candle.Low,
					Close:      candle.Close,
					Volume:     candle.Volume,
					OI:         candle.OI,
				})
			}
		}
		pending = retry
	}

	if len(records) > 0 {
		key := optionsKey(underlying, from, interval)
		if err := pq.AppendOptionCandles(ctx, d.Store, key, records); err != nil {
			return fmt.Errorf("write %s: %w", key, err)
		}
	}
	if len(pending) > 0 {
		return fmt.Errorf("%d contracts failed for %s..%s (last error: %w)", len(pending), from.Format("2006-01-02"), to.Format("2006-01-02"), lastErr)
	}
	return nil
}

func optionsKey(underlying string, t time.Time, interval string) string {
	if interval == "day" {
		return pq.OptionsDayKey(underlying, fmt.Sprintf("%d", t.Year()))
	}
	return pq.Options15MinKey(underlying, t.Format("2006-01"))
}
