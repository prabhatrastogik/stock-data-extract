package extractor

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
	r2client "github.com/prabhatrastogik/stock-data-extract/internal/storage/r2"
	"github.com/prabhatrastogik/stock-data-extract/internal/storage/sqlite"
)

// IST is the market timezone. A fixed zone avoids depending on tzdata.
var IST = time.FixedZone("IST", 5*3600+30*60)

// Refresher obtains a fresh access token, e.g. by automated browser login.
type Refresher func(ctx context.Context) (string, error)

// Deps are the collaborators shared by the incremental extractor and backfiller.
type Deps struct {
	Provider provider.RefreshableProvider
	Store    r2client.BlobStore
	DB       *sqlite.DB
	Cfg      *config.Config
	Refresh  Refresher        // nil disables automatic token refresh
	Now      func() time.Time // nil means time.Now; overridden in tests
}

func (d *Deps) now() time.Time {
	if d.Now != nil {
		return d.Now()
	}
	return time.Now()
}

// MarketDate returns t's calendar date in IST as a UTC-midnight time.Time.
// All dates in this package use that representation: Kite interprets the
// formatted wall-clock value as IST, and R2 partition keys use its year/month.
func MarketDate(t time.Time) time.Time {
	y, m, d := t.In(IST).Date()
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

// LastTradingDay returns yesterday, skipping weekends (Saturday→Friday, Sunday→Friday).
// Exported so scheduler and cmd can use it without duplicating the logic.
func LastTradingDay(today time.Time) time.Time {
	yesterday := today.AddDate(0, 0, -1)
	switch yesterday.Weekday() {
	case time.Saturday:
		return yesterday.AddDate(0, 0, -1)
	case time.Sunday:
		return yesterday.AddDate(0, 0, -2)
	}
	return yesterday
}

// endOfDay returns the inclusive upper bound to request for day.
// For daily candles the date alone is enough (Kite compares dates).
// For intraday, midnight would exclude that day's session entirely,
// so extend to the last second of the day.
func endOfDay(day time.Time, interval string) time.Time {
	if interval == "day" {
		return day
	}
	return day.Add(24*time.Hour - time.Second)
}

// fatal reports whether err must abort the whole run rather than just the
// current series: cancellation, or a session that could not be refreshed.
func fatal(err error) bool {
	return errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, provider.ErrAuth)
}

// session wraps the provider with token validation and transparent refresh.
// Kite tokens expire at 6 AM IST, so long runs can outlive the token they
// started with; on an auth error the session refreshes once and retries.
type session struct {
	provider provider.RefreshableProvider
	refresh  Refresher
	mu       sync.Mutex
}

// ensure validates the current token and refreshes it if invalid.
func (s *session) ensure(ctx context.Context, tag string) error {
	err := s.provider.ValidateToken(ctx)
	if err == nil {
		return nil
	}
	log.Printf("[%s] token validation failed: %v", tag, err)
	if s.refresh == nil {
		return fmt.Errorf("access token invalid and auto-refresh not configured — run token-refresh: %w", err)
	}
	return s.renew(ctx, tag)
}

func (s *session) renew(ctx context.Context, tag string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	log.Printf("[%s] refreshing access token...", tag)
	token, err := s.refresh(ctx)
	if err != nil {
		return fmt.Errorf("%w: auto-refresh failed: %v", provider.ErrAuth, err)
	}
	s.provider.SetAccessToken(token)
	log.Printf("[%s] token refreshed", tag)
	return nil
}

func (s *session) historical(ctx context.Context, token, interval string, from, to time.Time, oi bool) ([]provider.Candle, error) {
	candles, err := s.provider.Historical(ctx, token, interval, from, to, false, oi)
	if errors.Is(err, provider.ErrAuth) && s.refresh != nil {
		if rerr := s.renew(ctx, "session"); rerr != nil {
			return nil, rerr
		}
		candles, err = s.provider.Historical(ctx, token, interval, from, to, false, oi)
	}
	return candles, err
}

// series is one checkpointed candle series: a single equity symbol or futures
// contract at a single interval.
type series struct {
	exchange string // checkpoint namespace
	symbol   string // sanitized tradingsymbol
	token    string
	interval string
	oi       bool
	key      func(symbol string, t time.Time, interval string) string
}

// extractSeries fetches [from, to] in chunks, writing each period's Parquet file.
// When advance is true the checkpoint moves to the end of each chunk once the
// whole chunk is written. It stops at the first failure, so the checkpoint can
// never move past a hole: every day up to the checkpoint has been fetched.
func (d *Deps) extractSeries(ctx context.Context, sess *session, s series, from, to time.Time, advance bool) error {
	for _, chunk := range chunkDateRange(from, to, d.chunkDays(s.interval)) {
		for _, sc := range splitByPeriod(chunk[0], chunk[1], s.interval) {
			if err := ctx.Err(); err != nil {
				return err
			}
			candles, err := sess.historical(ctx, s.token, s.interval, sc[0], endOfDay(sc[1], s.interval), s.oi)
			if err != nil {
				return fmt.Errorf("fetch %s..%s: %w", sc[0].Format("2006-01-02"), sc[1].Format("2006-01-02"), err)
			}
			if len(candles) == 0 {
				continue
			}
			key := s.key(s.symbol, sc[0], s.interval)
			if err := pq.AppendCandles(ctx, d.Store, key, candlesToRecords(candles)); err != nil {
				return fmt.Errorf("write %s: %w", key, err)
			}
		}
		if advance {
			if err := d.DB.SetLastDate(s.exchange, s.symbol, s.interval, chunk[1]); err != nil {
				return err
			}
		}
	}
	return nil
}

// runSeries extracts every series in list. In backfill mode each series starts
// from its checkpoint (or start) and runs to end. In incremental mode a series
// with a checkpoint catches up from it to end; one without a checkpoint fetches
// only end and leaves the checkpoint unset, since only a backfill can establish
// that history from backfill_from onward is complete.
func (d *Deps) runSeries(ctx context.Context, sess *session, tag string, list []series, start, end time.Time, incremental, fromStart bool) error {
	failed := 0
	for _, s := range list {
		from, advance := start, true
		last, found, err := d.DB.GetLastDate(s.exchange, s.symbol, s.interval)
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

		if err := d.extractSeries(ctx, sess, s, from, end, advance); err != nil {
			if fatal(err) {
				return fmt.Errorf("%s %s: %w", tag, s.symbol, err)
			}
			log.Printf("[%s] %s %s: %v (will retry next run)", tag, s.symbol, s.interval, err)
			failed++
			continue
		}
		if !incremental {
			log.Printf("[%s] done: %s %s", tag, s.symbol, s.interval)
		}
	}
	if failed > 0 {
		return fmt.Errorf("%s: %d of %d series incomplete", tag, failed, len(list))
	}
	return nil
}

func (d *Deps) chunkDays(interval string) int {
	if n := d.Cfg.Kite.ChunkDays[interval]; n > 0 {
		return n
	}
	return 60
}

// equitySeries lists the equity series to extract for exchange, applying the
// fno_only and include_indices filters. Instruments must already be in the DB.
func (d *Deps) equitySeries(exchange, interval string) ([]series, error) {
	insts, err := equityInstrumentsFromDB(d.DB, d.Cfg, exchange)
	if err != nil {
		return nil, err
	}
	out := make([]series, len(insts))
	for i, inst := range insts {
		out[i] = series{exchange: exchange, symbol: inst.TradingSymbol, token: inst.Token, interval: interval, key: equityKey}
	}
	return out, nil
}

// futuresSeries lists every futures contract in the latest snapshot for exchange.
func (d *Deps) futuresSeries(exchange, interval string) ([]series, error) {
	recs, err := d.DB.LatestInstruments(exchange, "FUT")
	if err != nil {
		return nil, err
	}
	out := make([]series, len(recs))
	for i, r := range recs {
		out[i] = series{exchange: exchange, symbol: sanitizeSymbol(r.TradingSymbol), token: strconv.FormatInt(r.Token, 10), interval: interval, oi: true, key: futuresKey}
	}
	return out, nil
}

// ensureInstruments loads an instrument snapshot for exchange from the provider
// when the DB has none yet (e.g. a backfill before the first incremental run).
func (d *Deps) ensureInstruments(ctx context.Context, exchange string) error {
	ok, err := d.DB.HasInstruments(exchange)
	if err != nil || ok {
		return err
	}
	log.Printf("[instruments] none in DB for %s, fetching from provider...", exchange)
	insts, err := d.Provider.Instruments(ctx, exchange)
	if err != nil {
		return fmt.Errorf("fetch instruments %s: %w", exchange, err)
	}
	return d.DB.UpsertInstruments(MarketDate(d.now()), instrumentsToParquet(insts))
}

func equityKey(symbol string, t time.Time, interval string) string {
	if interval == "day" {
		return pq.EquityDayKey(symbol, fmt.Sprintf("%d", t.Year()))
	}
	return pq.Equity15MinKey(symbol, t.Format("2006-01"))
}

func futuresKey(symbol string, t time.Time, interval string) string {
	if interval == "day" {
		return pq.FuturesDayKey(symbol, fmt.Sprintf("%d", t.Year()))
	}
	return pq.Futures15MinKey(symbol, t.Format("2006-01"))
}

func candlesToRecords(candles []provider.Candle) []pq.CandleRecord {
	out := make([]pq.CandleRecord, len(candles))
	for i, c := range candles {
		out[i] = pq.CandleRecord{
			Timestamp: c.Time.UnixMicro(),
			Open:      c.Open,
			High:      c.High,
			Low:       c.Low,
			Close:     c.Close,
			Volume:    c.Volume,
			OI:        c.OI,
		}
	}
	return out
}

// sanitizeSymbol replaces characters that are unsafe in R2 object keys and SQLite
// state keys. NSE index tradingsymbols contain spaces (e.g. "NIFTY 50"); these are
// normalised to hyphens so keys are well-formed without percent-encoding.
func sanitizeSymbol(s string) string {
	return strings.ReplaceAll(s, " ", "-")
}

// equityInstrumentsFromDB returns the equity instruments to extract for exchange,
// applying fno_only and include_indices filters from config.
func equityInstrumentsFromDB(db *sqlite.DB, cfg *config.Config, exchange string) ([]struct {
	TradingSymbol string
	Token         string
}, error) {
	var recs []pq.InstrumentRecord
	var err error

	if cfg.Extraction.Equity.FnOOnly {
		recs, err = db.FnOEquityInstruments(exchange, cfg.Extraction.Futures.Exchanges)
	} else {
		recs, err = db.LatestInstruments(exchange, "EQ")
	}
	if err != nil {
		return nil, err
	}

	if cfg.Extraction.Equity.IncludeIndices {
		// Kite stores NSE index instruments with instrument_type="EQ" and segment="INDICES",
		// so we must filter by segment, not instrument_type.
		idxRecs, err := db.LatestInstrumentsBySegment(exchange, "INDICES")
		if err != nil {
			return nil, err
		}
		if len(cfg.Extraction.Equity.Indices) > 0 {
			// Build a set of allowed symbols (normalise both sides: spaces → hyphens).
			allowed := make(map[string]struct{}, len(cfg.Extraction.Equity.Indices))
			for _, s := range cfg.Extraction.Equity.Indices {
				allowed[sanitizeSymbol(s)] = struct{}{}
			}
			filtered := idxRecs[:0]
			for _, r := range idxRecs {
				if _, ok := allowed[sanitizeSymbol(r.TradingSymbol)]; ok {
					filtered = append(filtered, r)
				}
			}
			idxRecs = filtered
		}
		recs = append(recs, idxRecs...)
	}

	out := make([]struct {
		TradingSymbol string
		Token         string
	}, len(recs))
	for i, r := range recs {
		out[i].TradingSymbol = sanitizeSymbol(r.TradingSymbol)
		out[i].Token = fmt.Sprintf("%d", r.Token)
	}
	return out, nil
}

func instrumentsToParquet(insts []provider.Instrument) []pq.InstrumentRecord {
	out := make([]pq.InstrumentRecord, len(insts))
	for i, inst := range insts {
		expiry := ""
		if !inst.Expiry.IsZero() {
			expiry = inst.Expiry.Format("2006-01-02")
		}
		token, err := strconv.ParseInt(inst.Token, 10, 64)
		if err != nil {
			log.Printf("[instrumentsToParquet] invalid token %q: %v", inst.Token, err)
		}
		out[i] = pq.InstrumentRecord{
			Token:          token,
			ExchangeToken:  int64(inst.ExchangeToken),
			TradingSymbol:  inst.TradingSymbol,
			Name:           inst.Name,
			Exchange:       inst.Exchange,
			InstrumentType: inst.InstrumentType,
			Segment:        inst.Segment,
			Expiry:         expiry,
			Strike:         inst.Strike,
			LotSize:        int64(inst.LotSize),
			TickSize:       inst.TickSize,
		}
	}
	return out
}
