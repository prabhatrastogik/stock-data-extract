//go:build e2e

// End-to-end tests: real Kite client, S3 client, SQLite file and Chrome login,
// against the fake Kite server and a local S3-compatible store. Only the
// clock is simulated. Run with:
//
//	E2E_S3_ENDPOINT=http://127.0.0.1:18333 go test -tags e2e ./internal/e2e/ -v
package e2e

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	goparquet "github.com/parquet-go/parquet-go"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
	"github.com/prabhatrastogik/stock-data-extract/internal/e2e/fakekite"
	"github.com/prabhatrastogik/stock-data-extract/internal/extractor"
	kiteprovider "github.com/prabhatrastogik/stock-data-extract/internal/provider/kite"
	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
	r2client "github.com/prabhatrastogik/stock-data-extract/internal/storage/r2"
	"github.com/prabhatrastogik/stock-data-extract/internal/storage/sqlite"
)

const (
	apiKey, apiSecret = "e2e-key", "e2e-secret"
	userID, password  = "AB1234", "hunter2"
	totpSecret        = "JBSWY3DPEHPK3PXP"
)

type env struct {
	t      *testing.T
	kite   *fakekite.Server
	deps   extractor.Deps
	store  *r2client.Client
	db     *sqlite.DB
	today  time.Time // simulated "today" (IST date)
	logins int
}

func setup(t *testing.T) *env {
	t.Helper()
	endpoint := os.Getenv("E2E_S3_ENDPOINT")
	if endpoint == "" {
		t.Skip("E2E_S3_ENDPOINT not set")
	}

	// Fresh bucket per test (the local S3 store runs without auth).
	bucket := fmt.Sprintf("e2e-%d", time.Now().UnixNano())
	req, _ := http.NewRequest(http.MethodPut, endpoint+"/"+bucket, nil)
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("create bucket: %v %v", err, resp)
	}

	today := extractor.MarketDate(time.Now())
	kite := fakekite.New(apiKey, apiSecret, userID, password, totpSecret, today)
	ts := httptest.NewServer(kite.Handler())
	t.Cleanup(ts.Close)

	db, err := sqlite.Open(t.TempDir() + "/stock.db")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = db.Close() })

	start := today.AddDate(0, 0, -50).Format("2006-01-02")
	cfg := &config.Config{
		Extraction: config.ExtractionConfig{
			Equity: config.AssetConfig{
				Exchanges: []string{"NSE"}, Intervals: []string{"day", "15min"},
				BackfillFrom: map[string]string{"day": start, "15min": start},
				FnOOnly:      true, IncludeIndices: true, Indices: []string{"NIFTY 50"},
			},
			Futures: config.AssetConfig{
				Exchanges: []string{"NFO"}, Intervals: []string{"day"},
				BackfillFrom: map[string]string{"day": start},
			},
			Options: config.OptionsConfig{
				Exchanges: []string{"NFO"}, Underlyings: []string{"NIFTY"}, Intervals: []string{"day"},
				BackfillFrom: map[string]string{"day": start},
			},
		},
		Kite:                     config.KiteConfig{RateLimitRPS: 200, ChunkDays: map[string]int{"day": 365, "15min": 60}},
		InstrumentsRetentionDays: 365,
	}

	store := r2client.New("unused", "e2eaccess", "e2esecret", bucket, endpoint)
	p := kiteprovider.New(apiKey, "", cfg.Kite.RateLimitRPS) // no token: first run must log in
	p.SetBaseURI(ts.URL)

	e := &env{t: t, kite: kite, store: store, db: db, today: today}
	lc := kiteprovider.LoginConfig{
		APIKey: apiKey, APISecret: apiSecret, UserID: userID, Password: password, TOTPSecret: totpSecret,
		APIBaseURI: ts.URL, LoginBaseURI: ts.URL,
	}
	e.deps = extractor.Deps{
		Provider: p, Store: store, DB: db, Cfg: cfg,
		Refresh: func(ctx context.Context) (string, error) {
			e.logins++
			return kiteprovider.AutoLogin(ctx, lc) // real headless Chrome against the fake login page
		},
		Now: func() time.Time { return e.today.Add(8 * time.Hour).In(extractor.IST) },
	}
	return e
}

func (e *env) backfillAll(end time.Time) {
	e.t.Helper()
	bf := extractor.NewBackfiller(e.deps)
	for _, job := range []struct{ typ, interval string }{
		{"equity", "day"}, {"equity", "15min"}, {"futures", "day"}, {"options", "day"},
	} {
		var from map[string]string
		switch job.typ {
		case "equity":
			from = e.deps.Cfg.Extraction.Equity.BackfillFrom
		case "futures":
			from = e.deps.Cfg.Extraction.Futures.BackfillFrom
		default:
			from = e.deps.Cfg.Extraction.Options.BackfillFrom
		}
		start, _ := time.Parse("2006-01-02", from[job.interval])
		if err := bf.Run(context.Background(), extractor.BackfillConfig{Type: job.typ, Interval: job.interval, StartDate: start, EndDate: end}); err != nil {
			e.t.Fatalf("backfill %s %s: %v", job.typ, job.interval, err)
		}
	}
}

func (e *env) incrementalAt(today time.Time) {
	e.t.Helper()
	e.today = today
	if err := extractor.NewIncrementalExtractor(e.deps).Run(context.Background()); err != nil {
		e.t.Fatalf("incremental at %s: %v", today.Format("2006-01-02"), err)
	}
}

func (e *env) verifyClean() {
	e.t.Helper()
	for _, job := range []struct{ typ, interval string }{
		{"equity", "day"}, {"equity", "15min"}, {"futures", "day"}, {"options", "day"},
	} {
		results, err := extractor.Verify(context.Background(), e.deps, job.typ, job.interval)
		if err != nil {
			e.t.Fatalf("verify %s %s: %v", job.typ, job.interval, err)
		}
		for _, r := range results {
			e.t.Errorf("verify %s %s: %s first=%s checkpoint=%s missing=%v late=%v", job.typ, job.interval,
				r.Series, r.First.Format("2006-01-02"), r.Checkpoint.Format("2006-01-02"), r.Missing, r.LateStart)
		}
	}
}

// candles reads every partition of a candle series and returns bar times.
func (e *env) candles(prefix string) []time.Time {
	e.t.Helper()
	ctx := context.Background()
	keys, err := e.store.List(ctx, prefix)
	if err != nil {
		e.t.Fatal(err)
	}
	var out []time.Time
	for _, k := range keys {
		data, _ := e.store.Download(ctx, k)
		recs, err := goparquet.Read[pq.CandleRecord](bytes.NewReader(data), int64(len(data)))
		if err != nil {
			e.t.Fatalf("read %s: %v", k, err)
		}
		for _, r := range recs {
			out = append(out, time.UnixMicro(r.Timestamp).In(fakekite.IST))
		}
	}
	return out
}

func (e *env) assertComplete(prefix, interval string, from, to time.Time) {
	e.t.Helper()
	want := fakekite.Bars(time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, fakekite.IST),
		time.Date(to.Year(), to.Month(), to.Day(), 23, 59, 59, 0, fakekite.IST), interval)
	got := e.candles(prefix)
	if len(got) != len(want) {
		e.t.Errorf("%s: want %d bars %s..%s, got %d", prefix, len(want), from.Format("2006-01-02"), to.Format("2006-01-02"), len(got))
		return
	}
	for i := range want {
		if !got[i].Equal(want[i]) {
			e.t.Errorf("%s: bar %d want %s got %s", prefix, i, want[i], got[i])
			return
		}
	}
}

// Backfill, then incremental runs with a multi-day outage in between. Every
// trading day must end up stored, with no holes and nothing extra.
func TestE2E_Lifecycle(t *testing.T) {
	e := setup(t)
	start := e.today.AddDate(0, 0, -50)

	// Initial backfill up to three weeks ago; the first call has no token,
	// so it must log in through the browser.
	backfillEnd := extractor.LastTradingDay(e.today.AddDate(0, 0, -21))
	e.backfillAll(backfillEnd)
	if e.logins != 1 {
		t.Fatalf("want exactly one browser login, got %d", e.logins)
	}

	// Scheduler runs two weeks ago, then the box is down until today.
	e.incrementalAt(e.today.AddDate(0, 0, -14))
	e.incrementalAt(e.today)
	last := extractor.LastTradingDay(e.today)

	e.assertComplete("NSE/EQ/RELIANCE/day/", "day", start, last)
	e.assertComplete("NSE/EQ/RELIANCE/15min/", "15min", start, last)
	e.assertComplete("NSE/EQ/NIFTY-50/day/", "day", start, last)
	if got := e.candles("NSE/EQ/NOFNOCO/"); len(got) != 0 {
		t.Errorf("non-F&O stock must be excluded with fno_only, got %d bars", len(got))
	}
	if got := e.candles("NSE/EQ/NIFTY-BANK/"); len(got) != 0 {
		t.Errorf("index outside the indices allowlist must be excluded, got %d bars", len(got))
	}
	e.verifyClean()

	// Options for NIFTY must not contain the NIFTYNXT50 decoy (strike 60000).
	keys, _ := e.store.List(context.Background(), "NFO/OPT/")
	for _, k := range keys {
		if !strings.HasPrefix(k, "NFO/OPT/NIFTY/") {
			t.Errorf("unexpected options key %s", k)
			continue
		}
		data, _ := e.store.Download(context.Background(), k)
		recs, _ := goparquet.Read[pq.OptionCandleRecord](bytes.NewReader(data), int64(len(data)))
		for _, r := range recs {
			if r.Strike == 60000 {
				t.Fatalf("NIFTYNXT50 contract leaked into %s", k)
			}
		}
	}

	// Snapshot written to R2 for the run date.
	if data, _ := e.store.Download(context.Background(), pq.InstrumentsSnapshotKey(e.today)); data == nil {
		t.Error("instrument snapshot missing for today")
	}
}

// Rate limits, transient 5xx, a permanently rejected contract, and a session
// that expires mid-backfill. The run must recover from all of them.
func TestE2E_FaultsAndMidRunTokenExpiry(t *testing.T) {
	e := setup(t)
	options := e.kite.Tokens(func(i fakekite.Instrument) bool { return i.Name == "NIFTY" && i.InstrumentType == "CE" })
	e.kite.SetFaults(fakekite.Faults{
		RateLimitEvery: 9,
		FailTimes:      map[int]int{options[0]: 2},
		BadTokens:      map[int]bool{options[1]: true},
		ExpireAfter:    15,
	})

	end := extractor.LastTradingDay(e.today)
	e.backfillAll(end)
	if e.logins != 2 {
		t.Errorf("want 2 browser logins (initial + mid-run expiry), got %d", e.logins)
	}
	e.assertComplete("NSE/EQ/RELIANCE/day/", "day", e.today.AddDate(0, 0, -50), end)
	e.verifyClean()

	if last, found, _ := e.db.GetOptionsLastDate("NIFTY", "day"); !found || !last.Equal(end) {
		t.Errorf("options checkpoint should reach %s despite the rejected contract, got %v (found=%v)", end.Format("2006-01-02"), last, found)
	}
}
