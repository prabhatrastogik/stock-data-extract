package extractor

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
	"github.com/prabhatrastogik/stock-data-extract/internal/storage/sqlite"
)

func newDeps(t *testing.T, fp *fakeProvider, now time.Time) (Deps, *fakeBlobStore, *sqlite.DB) {
	t.Helper()
	if fp.instruments == nil {
		fp.instruments = map[string][]provider.Instrument{"NSE": equityInstruments}
	}
	blob, db := newFakeBlob(), openTestDB(t)
	return Deps{Provider: fp, Store: blob, DB: db, Cfg: testCfg(), Now: fixedNow(now)}, blob, db
}

// failOn fails any request whose range includes day.
func failOn(day time.Time, err error) func(string, time.Time, time.Time) error {
	return func(_ string, from, to time.Time) error {
		if !day.Before(from) && !day.After(to) {
			return err
		}
		return nil
	}
}

// ---- backfill ----

func TestBackfiller_UnknownType(t *testing.T) {
	d, _, _ := newDeps(t, &fakeProvider{}, date(2024, 1, 8))
	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{Type: "bogus"}); err == nil {
		t.Fatal("want error for unknown type")
	}
}

func TestBackfiller_Equity_StoresCandlesAndCheckpoint(t *testing.T) {
	d, blob, db := newDeps(t, &fakeProvider{}, date(2024, 1, 8))
	seedEquityInstrument(t, db)

	end := date(2024, 1, 5)
	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: end,
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}

	got := candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024"))
	want := []string{"2024-01-01", "2024-01-02", "2024-01-03", "2024-01-04", "2024-01-05"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("days: want %v, got %v (keys %v)", want, got, keys(blob.data))
	}
	if last, found := mustLastDate(t, db, "RELIANCE", "day"); !found || !last.Equal(end) {
		t.Errorf("checkpoint: want %v, got %v (found=%v)", end, last, found)
	}
}

func TestBackfiller_Equity_ResumesFromCheckpoint(t *testing.T) {
	fp := &fakeProvider{}
	d, _, db := newDeps(t, fp, date(2024, 1, 8))
	seedEquityInstrument(t, db)
	if err := db.SetLastDate("NSE", "RELIANCE", "day", date(2024, 1, 3)); err != nil {
		t.Fatal(err)
	}

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if got := fp.historicalCalls[0].from; !got.Equal(date(2024, 1, 4)) {
		t.Errorf("want resume from 2024-01-04, got %v", got)
	}
}

func TestBackfiller_Equity_SkipsWhenAlreadyComplete(t *testing.T) {
	fp := &fakeProvider{}
	d, _, db := newDeps(t, fp, date(2024, 1, 8))
	seedEquityInstrument(t, db)
	_ = db.SetLastDate("NSE", "RELIANCE", "day", date(2024, 1, 5))

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if n := len(fp.historicalCalls); n > 0 {
		t.Errorf("provider should not be called when checkpoint == end; got %d calls", n)
	}
}

func TestBackfiller_Equity_FetchesInstrumentsWhenDBEmpty(t *testing.T) {
	fp := &fakeProvider{}
	d, _, _ := newDeps(t, fp, date(2024, 1, 8))
	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if len(fp.historicalCalls) == 0 {
		t.Error("expected historical calls after fetching instruments from provider")
	}
}

// Regression: a failed chunk must stop the series. Previously later chunks
// succeeded and advanced the checkpoint past the hole, so it was never refetched.
func TestBackfiller_FailedChunkBlocksLaterChunks(t *testing.T) {
	fp := &fakeProvider{failFn: failOn(date(2024, 1, 3), errors.New("boom"))}
	d, _, db := newDeps(t, fp, date(2024, 1, 15))
	d.Cfg.Kite.ChunkDays["day"] = 2 // chunks: 1-2, 3-4, 5-6, ...
	seedEquityInstrument(t, db)

	err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 10),
	})
	if err == nil {
		t.Fatal("want an error reporting the incomplete series")
	}
	if last, _ := mustLastDate(t, db, "RELIANCE", "day"); !last.Equal(date(2024, 1, 2)) {
		t.Errorf("checkpoint must stop before the failed chunk: want 2024-01-02, got %v", last)
	}
	for _, c := range fp.historicalCalls {
		if c.from.After(date(2024, 1, 3)) {
			t.Errorf("no requests expected after the failed chunk, got one from %v", c.from)
		}
	}
}

// Regression: 15-min requests must cover the whole last day of each month.
func TestBackfiller_15Min_IncludesLastDayOfMonth(t *testing.T) {
	fp := &fakeProvider{}
	d, blob, db := newDeps(t, fp, date(2024, 2, 5))
	d.Cfg.Extraction.Equity.BackfillFrom["15min"] = "2024-01-29"
	seedEquityInstrument(t, db)

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "15min", StartDate: date(2024, 1, 29), EndDate: date(2024, 2, 2),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	got := candleDays(t, blob, pq.Equity15MinKey("RELIANCE", "2024-01"))
	want := []string{"2024-01-29", "2024-01-30", "2024-01-31"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("January 15min days: want %v, got %v", want, got)
	}
}

func TestBackfiller_FromStartIgnoresCheckpoint(t *testing.T) {
	fp := &fakeProvider{}
	d, _, db := newDeps(t, fp, date(2024, 1, 8))
	seedEquityInstrument(t, db)
	_ = db.SetLastDate("NSE", "RELIANCE", "day", date(2024, 1, 5))

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5), FromStart: true,
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if len(fp.historicalCalls) == 0 || !fp.historicalCalls[0].from.Equal(date(2024, 1, 1)) {
		t.Errorf("FromStart must refetch from StartDate, calls: %v", fp.historicalCalls)
	}
}

// ---- incremental ----

// Regression: after downtime the incremental run must catch up from the
// checkpoint instead of fetching only yesterday and jumping the checkpoint.
func TestIncremental_CatchesUpAfterDowntime(t *testing.T) {
	d, blob, db := newDeps(t, &fakeProvider{}, date(2024, 1, 5)) // Friday → yesterday is Thu Jan 4
	_ = db.SetLastDate("NSE", "RELIANCE", "day", date(2024, 1, 1))

	if err := NewIncrementalExtractor(d).Run(context.Background()); err != nil {
		t.Fatalf("incremental: %v", err)
	}
	got := candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024"))
	want := []string{"2024-01-02", "2024-01-03", "2024-01-04"}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("days: want %v, got %v", want, got)
	}
	if last, _ := mustLastDate(t, db, "RELIANCE", "day"); !last.Equal(date(2024, 1, 4)) {
		t.Errorf("checkpoint: want 2024-01-04, got %v", last)
	}
}

// Regression: a day that fails must be refetched on the next run, not skipped.
func TestIncremental_FailedDayIsRetriedNextRun(t *testing.T) {
	fp := &fakeProvider{failFn: failOn(date(2024, 1, 3), errors.New("boom"))}
	d, blob, db := newDeps(t, fp, date(2024, 1, 4)) // yesterday = Jan 3
	_ = db.SetLastDate("NSE", "RELIANCE", "day", date(2024, 1, 2))

	if err := NewIncrementalExtractor(d).Run(context.Background()); err == nil {
		t.Fatal("want error from failed series")
	}
	if last, _ := mustLastDate(t, db, "RELIANCE", "day"); !last.Equal(date(2024, 1, 2)) {
		t.Fatalf("checkpoint must not advance on failure, got %v", last)
	}

	fp.failFn = nil
	d.Now = fixedNow(date(2024, 1, 5)) // next day, yesterday = Jan 4
	if err := NewIncrementalExtractor(d).Run(context.Background()); err != nil {
		t.Fatalf("second run: %v", err)
	}
	got := candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024"))
	if want := []string{"2024-01-03", "2024-01-04"}; !reflect.DeepEqual(got, want) {
		t.Errorf("days: want %v, got %v", want, got)
	}
}

// Regression: an incremental run before any backfill must not create a
// checkpoint, otherwise the later backfill would skip all history.
func TestIncremental_WithoutCheckpointDoesNotBlockBackfill(t *testing.T) {
	d, blob, db := newDeps(t, &fakeProvider{}, date(2024, 1, 10)) // yesterday = Jan 9

	if err := NewIncrementalExtractor(d).Run(context.Background()); err != nil {
		t.Fatalf("incremental: %v", err)
	}
	if _, found := mustLastDate(t, db, "RELIANCE", "day"); found {
		t.Fatal("incremental must not create a checkpoint for a never-backfilled series")
	}
	if got := candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024")); !reflect.DeepEqual(got, []string{"2024-01-09"}) {
		t.Errorf("incremental should still store yesterday, got %v", got)
	}

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 9),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	got := candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024"))
	if len(got) != 7 || got[0] != "2024-01-01" {
		t.Errorf("backfill must fetch full history, got %v", got)
	}
}

func TestIncremental_PrunesOldInstrumentSnapshots(t *testing.T) {
	d, _, db := newDeps(t, &fakeProvider{}, date(2024, 1, 10))
	d.Cfg.InstrumentsRetentionDays = 5
	old := []pq.InstrumentRecord{{Token: 1, TradingSymbol: "OLDCO", Exchange: "NSE", InstrumentType: "EQ"}}
	if err := db.UpsertInstruments(date(2024, 1, 1), old); err != nil {
		t.Fatal(err)
	}
	if err := NewIncrementalExtractor(d).Run(context.Background()); err != nil {
		t.Fatalf("incremental: %v", err)
	}
	n, err := db.PruneInstruments(date(2024, 1, 2))
	if err != nil || n != 0 {
		t.Errorf("snapshot from 2024-01-01 should already be pruned (n=%d, err=%v)", n, err)
	}
}

// ---- session refresh ----

// Regression: a token that expires mid-run is refreshed and the call retried.
func TestSession_RefreshesOnAuthErrorMidRun(t *testing.T) {
	calls := 0
	fp := &fakeProvider{failFn: func(string, time.Time, time.Time) error {
		calls++
		if calls == 1 {
			return fmt.Errorf("%w: token expired", provider.ErrAuth)
		}
		return nil
	}}
	d, blob, db := newDeps(t, fp, date(2024, 1, 8))
	seedEquityInstrument(t, db)
	refreshes := 0
	d.Refresh = func(context.Context) (string, error) { refreshes++; return "new-token", nil }

	if err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	}); err != nil {
		t.Fatalf("backfill: %v", err)
	}
	if refreshes != 1 || !reflect.DeepEqual(fp.accessTokens, []string{"new-token"}) {
		t.Errorf("want one refresh setting new-token, got refreshes=%d tokens=%v", refreshes, fp.accessTokens)
	}
	if len(candleDays(t, blob, pq.EquityDayKey("RELIANCE", "2024"))) != 5 {
		t.Error("data should be stored after the refreshed retry")
	}
}

func TestSession_AuthErrorWithoutRefresherAborts(t *testing.T) {
	fp := &fakeProvider{failFn: func(string, time.Time, time.Time) error {
		return fmt.Errorf("%w: token expired", provider.ErrAuth)
	}}
	d, _, db := newDeps(t, fp, date(2024, 1, 8))
	seedEquityInstrument(t, db)
	err := NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "equity", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	})
	if !errors.Is(err, provider.ErrAuth) {
		t.Errorf("want ErrAuth abort, got %v", err)
	}
}

// ---- options ----

func optionInstruments() []provider.Instrument {
	exp := time.Date(2024, 1, 25, 0, 0, 0, 0, IST)
	return []provider.Instrument{
		{Token: "1", TradingSymbol: "NIFTY24JAN18000CE", Name: "NIFTY", Exchange: "NFO", InstrumentType: "CE", Segment: "NFO-OPT", Expiry: exp, Strike: 18000},
		{Token: "2", TradingSymbol: "NIFTY24JAN18000PE", Name: "NIFTY", Exchange: "NFO", InstrumentType: "PE", Segment: "NFO-OPT", Expiry: exp, Strike: 18000},
		{Token: "3", TradingSymbol: "NIFTYNXT5024JAN60000CE", Name: "NIFTYNXT50", Exchange: "NFO", InstrumentType: "CE", Segment: "NFO-OPT", Expiry: exp, Strike: 60000},
		{Token: "4", TradingSymbol: "BANKNIFTY24JAN45000CE", Name: "BANKNIFTY", Exchange: "NFO", InstrumentType: "CE", Segment: "NFO-OPT", Expiry: exp, Strike: 45000},
	}
}

func optionsDeps(t *testing.T, fp *fakeProvider) (Deps, *fakeBlobStore, *sqlite.DB) {
	fp.instruments = map[string][]provider.Instrument{"NSE": equityInstruments, "NFO": optionInstruments()}
	d, blob, db := newDeps(t, fp, date(2024, 1, 8))
	d.Cfg.Extraction.Options.Disabled = false
	return d, blob, db
}

func runOptionsBackfill(d Deps) error {
	return NewBackfiller(d).Run(context.Background(), BackfillConfig{
		Type: "options", Interval: "day", StartDate: date(2024, 1, 1), EndDate: date(2024, 1, 5),
	})
}

// Regression: NIFTY must not pick up NIFTYNXT50 contracts (prefix match), and
// an options backfill on an empty DB must load instruments rather than no-op.
func TestOptions_ExactUnderlyingOnEmptyDB(t *testing.T) {
	fp := &fakeProvider{}
	d, blob, db := optionsDeps(t, fp)

	if err := runOptionsBackfill(d); err != nil {
		t.Fatalf("options backfill: %v", err)
	}
	if got := fp.calledTokens(); !reflect.DeepEqual(got, map[string]int{"1": 1, "2": 1}) {
		t.Errorf("want only NIFTY contracts 1 and 2 fetched, got %v", got)
	}
	if recs := optionRecords(t, blob, pq.OptionsDayKey("NIFTY", "2024")); len(recs) != 10 {
		t.Errorf("want 2 contracts × 5 days = 10 records, got %d", len(recs))
	}
	if last, found, _ := db.GetOptionsLastDate("NIFTY", "day"); !found || !last.Equal(date(2024, 1, 5)) {
		t.Errorf("checkpoint: want 2024-01-05, got %v (found=%v)", last, found)
	}
}

// A contract the provider rejects outright must not stall the underlying.
func TestOptions_BadRequestContractIsSkipped(t *testing.T) {
	fp := &fakeProvider{failFn: func(token string, _, _ time.Time) error {
		if token == "2" {
			return fmt.Errorf("%w: invalid instrument", provider.ErrBadRequest)
		}
		return nil
	}}
	d, _, db := optionsDeps(t, fp)
	if err := runOptionsBackfill(d); err != nil {
		t.Fatalf("options backfill: %v", err)
	}
	if _, found, _ := db.GetOptionsLastDate("NIFTY", "day"); !found {
		t.Error("checkpoint should advance when the only failure is a rejected contract")
	}
}

// A transient failure gets a second pass; if it persists, the fetched data is
// kept but the checkpoint does not advance.
func TestOptions_TransientFailureRetriedThenBlocksCheckpoint(t *testing.T) {
	fp := &fakeProvider{failFn: func(token string, _, _ time.Time) error {
		if token == "2" {
			return errors.New("gateway timeout")
		}
		return nil
	}}
	d, blob, db := optionsDeps(t, fp)
	if err := runOptionsBackfill(d); err == nil {
		t.Fatal("want error for incomplete underlying")
	}
	if got := fp.calledTokens()["2"]; got != optionPasses {
		t.Errorf("failing contract should be tried %d times, got %d", optionPasses, got)
	}
	if _, found, _ := db.GetOptionsLastDate("NIFTY", "day"); found {
		t.Error("checkpoint must not advance while a contract is failing")
	}
	if recs := optionRecords(t, blob, pq.OptionsDayKey("NIFTY", "2024")); len(recs) != 5 {
		t.Errorf("data for the healthy contract should still be written, got %d records", len(recs))
	}
}

// ---- verify ----

// Reproduces the two kinds of damage the old code left behind: a hole below
// the checkpoint, and a checkpoint set by incremental before any backfill
// (history missing). Verify must flag both; a from-start backfill repairs them.
func TestVerify_DetectsDamageAndFromStartRepairs(t *testing.T) {
	fp := &fakeProvider{}
	fp.instruments = map[string][]provider.Instrument{"NSE": {
		{Token: "1", TradingSymbol: "RELIANCE", Exchange: "NSE", InstrumentType: "EQ"},
		{Token: "2", TradingSymbol: "TCS", Exchange: "NSE", InstrumentType: "EQ"},
		{Token: "3", TradingSymbol: "INFY", Exchange: "NSE", InstrumentType: "EQ"},
	}}
	d, _, _ := newDeps(t, fp, date(2024, 1, 8))
	ctx := context.Background()
	bf := NewBackfiller(d)
	run := func(from, to time.Time, fromStart bool) {
		t.Helper()
		if err := bf.Run(ctx, BackfillConfig{Type: "equity", Interval: "day", StartDate: from, EndDate: to, FromStart: fromStart}); err != nil {
			t.Fatalf("backfill: %v", err)
		}
	}
	run(date(2024, 1, 1), date(2024, 1, 5), false)

	// Damage: TCS only has Jan 4–5 (late start); INFY is missing Jan 3–4.
	tcsKey, infyKey := pq.EquityDayKey("TCS", "2024"), pq.EquityDayKey("INFY", "2024")
	blob := d.Store.(*fakeBlobStore)
	delete(blob.data, tcsKey)
	delete(blob.data, infyKey)
	for sym, days := range map[string][][2]time.Time{
		"TCS":  {{date(2024, 1, 4), date(2024, 1, 5)}},
		"INFY": {{date(2024, 1, 1), date(2024, 1, 2)}, {date(2024, 1, 5), date(2024, 1, 5)}},
	} {
		tok := map[string]string{"TCS": "2", "INFY": "3"}[sym]
		for _, r := range days {
			c, _ := fp.Historical(ctx, tok, "day", r[0], r[1], false, false)
			if err := pq.AppendCandles(ctx, blob, pq.EquityDayKey(sym, "2024"), candlesToRecords(c)); err != nil {
				t.Fatal(err)
			}
		}
	}

	results, err := Verify(ctx, d, "equity", "day")
	if err != nil {
		t.Fatalf("verify: %v", err)
	}
	bySeries := map[string]VerifyResult{}
	for _, r := range results {
		bySeries[r.Series] = r
	}
	if len(bySeries) != 2 {
		t.Fatalf("want TCS and INFY flagged, got %+v", results)
	}
	if !bySeries["NSE/EQ/TCS/day"].LateStart {
		t.Error("TCS should be flagged as a late start")
	}
	if m := bySeries["NSE/EQ/INFY/day"].Missing; len(m) != 2 || !m[0].Equal(date(2024, 1, 3)) {
		t.Errorf("INFY should be missing Jan 3–4, got %v", m)
	}

	run(date(2024, 1, 1), date(2024, 1, 5), true)
	if results, err := Verify(ctx, d, "equity", "day"); err != nil || len(results) != 0 {
		t.Errorf("after from-start backfill verify should be clean, got %+v (err=%v)", results, err)
	}
}
