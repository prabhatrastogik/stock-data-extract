package extractor

import (
	"bytes"
	"context"
	"fmt"
	"path"
	"sort"
	"sync"
	"time"

	goparquet "github.com/parquet-go/parquet-go"

	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
)

// VerifyResult describes one checkpointed series whose stored data does not
// match what its checkpoint promises.
type VerifyResult struct {
	Series     string      // R2 prefix, e.g. "NSE/EQ/RELIANCE/day"
	Checkpoint time.Time   // last_date in SQLite
	First      time.Time   // earliest day present in R2; zero if no data
	Missing    []time.Time // trading days in [First, Checkpoint] absent from R2
	LateStart  bool        // history starts after other series of the same type do
}

// verifyTarget is one series to check: where its files live and its checkpoint.
type verifyTarget struct {
	prefix     string
	checkpoint time.Time
	options    bool
}

// Verify checks every checkpointed series of assetType at interval against
// the data in R2. A "trading day" is any day on which at least one series of
// that type has data, so days with no data anywhere (holidays) are not flagged.
// Only series with a problem are returned.
func Verify(ctx context.Context, d Deps, assetType, interval string) ([]VerifyResult, error) {
	targets, err := verifyTargets(d, assetType, interval)
	if err != nil {
		return nil, err
	}

	days := make([]map[time.Time]bool, len(targets))
	errs := make([]error, len(targets))
	var wg sync.WaitGroup
	sem := make(chan struct{}, 8)
	for i, tg := range targets {
		wg.Add(1)
		go func(i int, tg verifyTarget) {
			defer wg.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			days[i], errs[i] = seriesDays(ctx, d, tg)
		}(i, tg)
	}
	wg.Wait()
	for _, err := range errs {
		if err != nil {
			return nil, err
		}
	}

	calendar := map[time.Time]bool{}
	for _, ds := range days {
		for day := range ds {
			calendar[day] = true
		}
	}
	var calendarFirst time.Time
	for day := range calendar {
		if calendarFirst.IsZero() || day.Before(calendarFirst) {
			calendarFirst = day
		}
	}

	var out []VerifyResult
	for i, tg := range targets {
		r := VerifyResult{Series: tg.prefix, Checkpoint: tg.checkpoint}
		for day := range days[i] {
			if r.First.IsZero() || day.Before(r.First) {
				r.First = day
			}
		}
		if !r.First.IsZero() {
			for day := range calendar {
				if !day.Before(r.First) && !day.After(tg.checkpoint) && !days[i][day] {
					r.Missing = append(r.Missing, day)
				}
			}
			sort.Slice(r.Missing, func(a, b int) bool { return r.Missing[a].Before(r.Missing[b]) })
			// Futures contracts are listed throughout the period, so a late first
			// day is normal for them.
			r.LateStart = assetType != "futures" && r.First.After(calendarFirst)
		}
		if r.First.IsZero() || len(r.Missing) > 0 || r.LateStart {
			out = append(out, r)
		}
	}
	return out, nil
}

func verifyTargets(d Deps, assetType, interval string) ([]verifyTarget, error) {
	// Any date works: only the directory part of the key is used.
	probe := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	var out []verifyTarget
	switch assetType {
	case "equity", "futures":
		exchanges, key := d.Cfg.Extraction.Equity.Exchanges, equityKey
		if assetType == "futures" {
			exchanges, key = d.Cfg.Extraction.Futures.Exchanges, futuresKey
		}
		for _, ex := range exchanges {
			cps, err := d.DB.LastDates(ex, interval)
			if err != nil {
				return nil, err
			}
			for sym, cp := range cps {
				out = append(out, verifyTarget{prefix: path.Dir(key(sym, probe, interval)), checkpoint: cp})
			}
		}
	case "options":
		cps, err := d.DB.OptionsLastDates(interval)
		if err != nil {
			return nil, err
		}
		for u, cp := range cps {
			out = append(out, verifyTarget{prefix: path.Dir(optionsKey(u, probe, interval)), checkpoint: cp, options: true})
		}
	default:
		return nil, fmt.Errorf("unknown type %q", assetType)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].prefix < out[j].prefix })
	return out, nil
}

// seriesDays returns the set of IST trading days with at least one candle.
func seriesDays(ctx context.Context, d Deps, tg verifyTarget) (map[time.Time]bool, error) {
	keys, err := d.Store.List(ctx, tg.prefix+"/")
	if err != nil {
		return nil, err
	}
	out := map[time.Time]bool{}
	for _, key := range keys {
		data, err := d.Store.Download(ctx, key)
		if err != nil {
			return nil, err
		}
		if data == nil {
			continue
		}
		add := func(us int64) { out[MarketDate(time.UnixMicro(us))] = true }
		r := bytes.NewReader(data)
		if tg.options {
			recs, err := goparquet.Read[pq.OptionCandleRecord](r, int64(len(data)))
			if err != nil {
				return nil, fmt.Errorf("parse %s: %w", key, err)
			}
			for _, rec := range recs {
				add(rec.Timestamp)
			}
		} else {
			recs, err := goparquet.Read[pq.CandleRecord](r, int64(len(data)))
			if err != nil {
				return nil, fmt.Errorf("parse %s: %w", key, err)
			}
			for _, rec := range recs {
				add(rec.Timestamp)
			}
		}
	}
	return out, nil
}
