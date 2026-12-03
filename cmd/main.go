package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"
	// Embed the IANA timezone database so cron.timezone (e.g. Asia/Kolkata)
	// resolves on hosts without /usr/share/zoneinfo (minimal VPS images).
	_ "time/tzdata"

	"github.com/prabhatrastogik/stock-data-extract/internal/config"
	"github.com/prabhatrastogik/stock-data-extract/internal/extractor"
	kiteprovider "github.com/prabhatrastogik/stock-data-extract/internal/provider/kite"
	"github.com/prabhatrastogik/stock-data-extract/internal/scheduler"
	r2client "github.com/prabhatrastogik/stock-data-extract/internal/storage/r2"
	"github.com/prabhatrastogik/stock-data-extract/internal/storage/sqlite"
)

const usage = `usage: stock-data-extract <command> [flags]

commands:
  run                                     start the cron scheduler
  incremental                             run one incremental pass now
  backfill --type T [--interval I] [--from-start]
                                          historical backfill (T: equity|futures|options)
  verify [--type T] [--interval I]        report gaps between checkpoints and R2 data
  token-refresh                           automated Kite login; prints an access token`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, usage)
		os.Exit(2)
	}

	// token-refresh needs no config, SQLite, or R2 — dispatch before any initialisation
	if os.Args[1] == "token-refresh" {
		runTokenRefresh()
		return
	}

	cfg, err := config.Load(envOrDefault("CONFIG_PATH", "config.yaml"))
	if err != nil {
		log.Fatalf("config: %v", err)
	}

	if err := os.MkdirAll(filepath.Dir(cfg.SQLitePath), 0o755); err != nil {
		log.Fatalf("sqlite dir: %v", err)
	}

	// Every command except verify writes SQLite and R2; only one such process
	// may run at a time against the same database.
	if os.Args[1] != "verify" {
		unlock, err := lockDB(cfg.SQLitePath)
		if err != nil {
			log.Fatal(err)
		}
		defer unlock()
	}

	db, err := sqlite.Open(cfg.SQLitePath)
	if err != nil {
		log.Fatalf("sqlite: %v", err)
	}
	defer func() { _ = db.Close() }()

	r2 := r2client.New(
		mustEnv("R2_ACCOUNT_ID"),
		mustEnv("R2_ACCESS_KEY_ID"),
		mustEnv("R2_SECRET_ACCESS_KEY"),
		cfg.R2Bucket,
		os.Getenv("R2_ENDPOINT"), // test-only override (MinIO)
	)

	// Start from the token cached by an earlier process today, so separate
	// commands share one login. Otherwise fall back to KITE_ACCESS_TOKEN (optional
	// when auto-refresh credentials are set); an invalid token triggers a login.
	cache := tokenCache()
	accessToken := os.Getenv("KITE_ACCESS_TOKEN")
	if tok, ok := cache.Load(); ok {
		accessToken = tok
		log.Printf("using cached Kite access token from %s", cache.Path)
	}
	kiteProvider := kiteprovider.New(mustEnv("KITE_API_KEY"), accessToken, cfg.Kite.RateLimitRPS)
	if uri := os.Getenv("KITE_API_BASE_URI"); uri != "" { // test-only override (fake Kite)
		kiteProvider.SetBaseURI(uri)
	}

	deps := extractor.Deps{
		Provider: kiteProvider,
		Store:    r2,
		DB:       db,
		Cfg:      cfg,
		Refresh:  buildRefresher(cache),
	}

	ctx, cancel := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer cancel()

	var cmdErr error
	switch os.Args[1] {
	case "run":
		cmdErr = runScheduler(ctx, cfg, deps)
	case "incremental":
		cmdErr = extractor.NewIncrementalExtractor(deps).Run(ctx)
	case "backfill":
		cmdErr = runBackfill(ctx, cfg, deps, os.Args[2:])
	case "verify":
		cmdErr = runVerify(ctx, cfg, deps, os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command: %s\n\n%s\n", os.Args[1], usage)
		os.Exit(2)
	}
	if cmdErr != nil {
		// log.Fatal would skip the deferred unlock and db.Close.
		log.Printf("%s failed: %v", os.Args[1], cmdErr)
		cancel()
		_ = db.Close()
		os.Exit(1)
	}
	log.Printf("%s complete.", os.Args[1])
}

func runScheduler(ctx context.Context, cfg *config.Config, deps extractor.Deps) error {
	if cfg.Cron.Schedule == "" {
		return fmt.Errorf("cron.schedule is required in config.yaml for the run command")
	}

	sched, err := scheduler.New(extractor.NewIncrementalExtractor(deps), extractor.NewBackfiller(deps), cfg)
	if err != nil {
		return err
	}
	if err := sched.Start(); err != nil {
		return fmt.Errorf("scheduler start: %w", err)
	}
	log.Printf("Scheduler started (%s). Incremental: %q  Backfill: %q",
		cfg.Cron.Timezone, cfg.Cron.Schedule, cfg.Cron.BackfillSchedule)

	<-ctx.Done()
	log.Println("Shutting down...")
	sched.Stop()
	return nil
}

func runBackfill(ctx context.Context, cfg *config.Config, deps extractor.Deps, args []string) error {
	fs := flag.NewFlagSet("backfill", flag.ExitOnError)
	assetType := fs.String("type", "", "equity|futures|options")
	interval := fs.String("interval", "day", "day|15min")
	fromStart := fs.Bool("from-start", false, "ignore checkpoints and re-fetch from backfill_from (repairs gaps; writes are idempotent)")
	_ = fs.Parse(args)

	backfillFrom, err := backfillFromFor(cfg, *assetType)
	if err != nil {
		return err
	}
	startStr, ok := backfillFrom[*interval]
	if !ok {
		return fmt.Errorf("no extraction.%s.backfill_from.%s in config", *assetType, *interval)
	}
	startDate, err := time.Parse("2006-01-02", startStr)
	if err != nil {
		return fmt.Errorf("invalid backfill_from date %q: %w", startStr, err)
	}

	bcfg := extractor.BackfillConfig{
		Type:      *assetType,
		Interval:  *interval,
		StartDate: startDate,
		EndDate:   extractor.LastTradingDay(extractor.MarketDate(time.Now())),
		FromStart: *fromStart,
	}
	log.Printf("Starting backfill: type=%s interval=%s from=%s to=%s from-start=%v",
		bcfg.Type, bcfg.Interval, startStr, bcfg.EndDate.Format("2006-01-02"), bcfg.FromStart)
	return extractor.NewBackfiller(deps).Run(ctx, bcfg)
}

func runVerify(ctx context.Context, cfg *config.Config, deps extractor.Deps, args []string) error {
	fs := flag.NewFlagSet("verify", flag.ExitOnError)
	only := fs.String("type", "", "equity|futures|options (default: all)")
	onlyInterval := fs.String("interval", "", "day|15min (default: all configured)")
	_ = fs.Parse(args)

	ext := cfg.Extraction
	targets := []struct {
		assetType string
		intervals []string
	}{
		{"equity", ext.Equity.Intervals},
		{"futures", ext.Futures.Intervals},
		{"options", ext.Options.Intervals},
	}

	problems := 0
	for _, tg := range targets {
		if *only != "" && *only != tg.assetType {
			continue
		}
		for _, iv := range tg.intervals {
			if *onlyInterval != "" && *onlyInterval != iv {
				continue
			}
			results, err := extractor.Verify(ctx, deps, tg.assetType, iv)
			if err != nil {
				return fmt.Errorf("verify %s %s: %w", tg.assetType, iv, err)
			}
			log.Printf("[verify] %s %s: %d series with problems", tg.assetType, iv, len(results))
			for _, r := range results {
				problems++
				switch {
				case r.First.IsZero():
					fmt.Printf("%s: checkpoint %s but no data in R2\n", r.Series, r.Checkpoint.Format("2006-01-02"))
				default:
					fmt.Printf("%s: data %s..%s, %d missing day(s)%s%s\n",
						r.Series, r.First.Format("2006-01-02"), r.Checkpoint.Format("2006-01-02"),
						len(r.Missing), formatDays(r.Missing), lateStartNote(r.LateStart))
				}
			}
		}
	}
	if problems > 0 {
		return fmt.Errorf("%d series with problems — repair with: backfill --type <type> --interval <interval> --from-start", problems)
	}
	return nil
}

func formatDays(days []time.Time) string {
	if len(days) == 0 {
		return ""
	}
	const show = 5
	s := " ["
	for i, d := range days {
		if i == show {
			s += fmt.Sprintf(" …+%d", len(days)-show)
			break
		}
		if i > 0 {
			s += " "
		}
		s += d.Format("2006-01-02")
	}
	return s + "]"
}

func lateStartNote(late bool) string {
	if late {
		return "; history starts later than other series (never backfilled, or listed later)"
	}
	return ""
}

func backfillFromFor(cfg *config.Config, assetType string) (map[string]string, error) {
	switch assetType {
	case "equity":
		return cfg.Extraction.Equity.BackfillFrom, nil
	case "futures":
		return cfg.Extraction.Futures.BackfillFrom, nil
	case "options":
		return cfg.Extraction.Options.BackfillFrom, nil
	case "":
		return nil, fmt.Errorf("--type is required: equity, futures, or options")
	}
	return nil, fmt.Errorf("unknown --type %q: want equity, futures, or options", assetType)
}

func runTokenRefresh() {
	fmt.Println("Starting automated Kite login...")

	accessToken, err := kiteprovider.AutoLogin(context.Background(), loginConfig(true))
	if err != nil {
		fmt.Fprintf(os.Stderr, "login failed: %v\n", err)
		os.Exit(1)
	}

	fmt.Println("\nAccess token obtained successfully.")
	cache := tokenCache()
	if err := cache.Save(accessToken); err != nil {
		fmt.Fprintf(os.Stderr, "warning: could not cache token: %v\n", err)
	} else {
		fmt.Printf("Cached in %s: other commands on this host reuse it until 06:00 IST.\n", cache.Path)
	}
	fmt.Printf("\nTo use it elsewhere:\n")
	fmt.Printf("  export KITE_ACCESS_TOKEN=%s\n", accessToken)
}

// tokenCache returns the access-token cache, kept next to the SQLite file
// (outside the database, so Litestream never copies it to R2).
// KITE_TOKEN_CACHE overrides the path.
func tokenCache() kiteprovider.TokenCache {
	path := os.Getenv("KITE_TOKEN_CACHE")
	if path == "" {
		path = filepath.Join(filepath.Dir(config.SQLitePath()), "kite-token.json")
	}
	return kiteprovider.TokenCache{Path: path, APIKey: mustEnv("KITE_API_KEY")}
}

// buildRefresher returns an automated-login refresher when credentials are
// configured, or nil to disable auto-refresh. New tokens are cached for later
// processes.
func buildRefresher(cache kiteprovider.TokenCache) extractor.Refresher {
	if os.Getenv("KITE_USER_ID") == "" || os.Getenv("KITE_PASSWORD") == "" || os.Getenv("KITE_TOTP_SECRET") == "" {
		return nil
	}
	lc := loginConfig(false)
	return func(ctx context.Context) (string, error) {
		token, err := kiteprovider.AutoLogin(ctx, lc)
		if err != nil {
			return "", err
		}
		if err := cache.Save(token); err != nil {
			log.Printf("warning: could not cache access token: %v", err)
		}
		return token, nil
	}
}

// loginConfig reads login settings from the environment. With required set,
// missing credentials are fatal; otherwise only the API secret is.
func loginConfig(required bool) kiteprovider.LoginConfig {
	get := os.Getenv
	if required {
		get = mustEnv
	}
	return kiteprovider.LoginConfig{
		APIKey:       mustEnv("KITE_API_KEY"),
		APISecret:    mustEnv("KITE_API_SECRET"),
		UserID:       get("KITE_USER_ID"),
		Password:     get("KITE_PASSWORD"),
		TOTPSecret:   get("KITE_TOTP_SECRET"),
		APIBaseURI:   os.Getenv("KITE_API_BASE_URI"),   // test-only override
		LoginBaseURI: os.Getenv("KITE_LOGIN_BASE_URI"), // test-only override
	}
}

// lockDB takes an exclusive, non-blocking lock next to the SQLite file so two
// writer processes never run against the same database and R2 data.
func lockDB(sqlitePath string) (func(), error) {
	path := sqlitePath + ".lock"
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, fmt.Errorf("open lock file: %w", err)
	}
	if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("another stock-data-extract process is using %s (stop the service first): %w", sqlitePath, err)
	}
	return func() {
		_ = syscall.Flock(int(f.Fd()), syscall.LOCK_UN)
		_ = f.Close()
	}, nil
}

func mustEnv(key string) string {
	v := os.Getenv(key)
	if v == "" {
		log.Fatalf("required env var %s is not set", key)
	}
	return v
}

func envOrDefault(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
