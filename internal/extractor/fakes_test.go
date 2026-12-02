package extractor

import (
	"bytes"
	"context"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	goparquet "github.com/parquet-go/parquet-go"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
	"github.com/prabhatrastogik/stock-data-extract/internal/storage/sqlite"
)

func date(y int, m time.Month, d int) time.Time {
	return time.Date(y, m, d, 0, 0, 0, 0, time.UTC)
}

type historicalCall struct {
	token    string
	interval string
	from, to time.Time
}

// fakeProvider behaves like Kite: it returns one candle per weekday in
// [from, to] (00:00 IST for daily, 09:15 IST for 15min). failFn lets a test
// fail specific requests.
type fakeProvider struct {
	mu              sync.Mutex
	instruments     map[string][]provider.Instrument
	failFn          func(token string, from, to time.Time) error
	validateErr     error
	historicalCalls []historicalCall
	accessTokens    []string
}

func (f *fakeProvider) Instruments(_ context.Context, exchange string) ([]provider.Instrument, error) {
	return f.instruments[exchange], nil
}

func (f *fakeProvider) Historical(_ context.Context, token, interval string, from, to time.Time, _, _ bool) ([]provider.Candle, error) {
	f.mu.Lock()
	f.historicalCalls = append(f.historicalCalls, historicalCall{token, interval, from, to})
	fail := f.failFn
	f.mu.Unlock()
	if fail != nil {
		if err := fail(token, from, to); err != nil {
			return nil, err
		}
	}
	var out []provider.Candle
	for d := from; !d.After(to); d = d.AddDate(0, 0, 1) {
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			continue
		}
		y, m, day := d.Date()
		ts := time.Date(y, m, day, 0, 0, 0, 0, IST)
		if interval != "day" {
			// Kite reads from/to as IST wall-clock times: a bar is returned only
			// if its wall-clock start falls within [from, to].
			if time.Date(y, m, day, 9, 15, 0, 0, time.UTC).After(to) {
				continue
			}
			ts = time.Date(y, m, day, 9, 15, 0, 0, IST)
		}
		out = append(out, provider.Candle{Time: ts, Open: 100, High: 110, Low: 90, Close: 105, Volume: 10, OI: 1})
	}
	return out, nil
}

func (f *fakeProvider) ValidateToken(_ context.Context) error { return f.validateErr }

func (f *fakeProvider) SetAccessToken(t string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.accessTokens = append(f.accessTokens, t)
}

func (f *fakeProvider) calledTokens() map[string]int {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make(map[string]int)
	for _, c := range f.historicalCalls {
		out[c.token]++
	}
	return out
}

type fakeBlobStore struct {
	mu   sync.Mutex
	data map[string][]byte
}

func newFakeBlob() *fakeBlobStore { return &fakeBlobStore{data: make(map[string][]byte)} }

func (f *fakeBlobStore) Upload(_ context.Context, key string, data []byte, _ string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.data[key] = append([]byte(nil), data...)
	return nil
}

func (f *fakeBlobStore) Download(_ context.Context, key string) ([]byte, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.data[key]
	if !ok {
		return nil, nil
	}
	return append([]byte(nil), d...), nil
}

func (f *fakeBlobStore) List(_ context.Context, prefix string) ([]string, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	var out []string
	for k := range f.data {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	sort.Strings(out)
	return out, nil
}

// candleDays returns the sorted IST dates present in the candle file at key.
func candleDays(t *testing.T, blob *fakeBlobStore, key string) []string {
	t.Helper()
	data, _ := blob.Download(context.Background(), key)
	if data == nil {
		return nil
	}
	recs, err := goparquet.Read[pq.CandleRecord](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return uniqueDays(func(yield func(int64)) {
		for _, r := range recs {
			yield(r.Timestamp)
		}
	})
}

// optionRecords returns the records in the options file at key.
func optionRecords(t *testing.T, blob *fakeBlobStore, key string) []pq.OptionCandleRecord {
	t.Helper()
	data, _ := blob.Download(context.Background(), key)
	if data == nil {
		return nil
	}
	recs, err := goparquet.Read[pq.OptionCandleRecord](bytes.NewReader(data), int64(len(data)))
	if err != nil {
		t.Fatalf("read %s: %v", key, err)
	}
	return recs
}

func uniqueDays(each func(func(int64))) []string {
	seen := map[string]bool{}
	each(func(us int64) { seen[time.UnixMicro(us).In(IST).Format("2006-01-02")] = true })
	out := make([]string, 0, len(seen))
	for d := range seen {
		out = append(out, d)
	}
	sort.Strings(out)
	return out
}

func openTestDB(t *testing.T) *sqlite.DB {
	t.Helper()
	db, err := sqlite.Open(":memory:")
	if err != nil {
		t.Fatalf("open test db: %v", err)
	}
	t.Cleanup(func() { _ = db.Close() })
	return db
}

func testCfg() *config.Config {
	return &config.Config{
		Extraction: config.ExtractionConfig{
			Equity: config.AssetConfig{
				Exchanges:    []string{"NSE"},
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
			Futures: config.AssetConfig{
				Disabled:     true,
				Exchanges:    []string{"NFO"},
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
			Options: config.OptionsConfig{
				Disabled:     true,
				Exchanges:    []string{"NFO"},
				Underlyings:  []string{"NIFTY"},
				Intervals:    []string{"day"},
				BackfillFrom: map[string]string{"day": "2024-01-01"},
			},
		},
		Kite:                     config.KiteConfig{ChunkDays: map[string]int{"day": 365, "15min": 60}},
		InstrumentsRetentionDays: 365,
	}
}

// equityInstruments is the NSE instrument list served by the fake provider.
var equityInstruments = []provider.Instrument{
	{Token: "12345", ExchangeToken: 1, TradingSymbol: "RELIANCE", Exchange: "NSE", InstrumentType: "EQ", Segment: "NSE"},
}

func seedEquityInstrument(t *testing.T, db *sqlite.DB) {
	t.Helper()
	if err := db.UpsertInstruments(date(2024, 1, 1), instrumentsToParquet(equityInstruments)); err != nil {
		t.Fatalf("seed instruments: %v", err)
	}
}

// fixedNow returns a clock pinned to 08:00 IST on the given date.
func fixedNow(d time.Time) func() time.Time {
	return func() time.Time {
		y, m, day := d.Date()
		return time.Date(y, m, day, 8, 0, 0, 0, IST)
	}
}

func mustLastDate(t *testing.T, db *sqlite.DB, symbol, interval string) (time.Time, bool) {
	t.Helper()
	last, found, err := db.GetLastDate("NSE", symbol, interval)
	if err != nil {
		t.Fatalf("GetLastDate: %v", err)
	}
	return last, found
}

func keys(m map[string][]byte) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}
