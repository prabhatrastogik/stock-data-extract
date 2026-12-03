package config

import (
	"fmt"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Extraction ExtractionConfig `yaml:"extraction"`
	Kite       KiteConfig       `yaml:"kite"`
	Cron       CronConfig       `yaml:"cron"`

	// InstrumentsRetentionDays is how many days of instrument snapshots to keep
	// in SQLite. R2 keeps every daily snapshot regardless. Default 365.
	InstrumentsRetentionDays int `yaml:"instruments_retention_days"`

	SQLitePath string // populated from SQLITE_PATH env var
	R2Bucket   string // populated from R2_BUCKET env var
}

type ExtractionConfig struct {
	Equity  AssetConfig   `yaml:"equity"`
	Futures AssetConfig   `yaml:"futures"`
	Options OptionsConfig `yaml:"options"`
}

type AssetConfig struct {
	Disabled       bool              `yaml:"disabled"` // skip this asset type in incremental runs and scheduled backfill
	Exchanges      []string          `yaml:"exchanges"`
	Intervals      []string          `yaml:"intervals"`
	BackfillFrom   map[string]string `yaml:"backfill_from"`
	FnOOnly        bool              `yaml:"fno_only"`        // limit EQ to stocks with active F&O contracts
	IncludeIndices bool              `yaml:"include_indices"` // also extract NSE index instruments
	Indices        []string          `yaml:"indices"`         // specific indices to include (empty = all); accepts "NIFTY 50" or "NIFTY-50"
}

type OptionsConfig struct {
	Disabled     bool              `yaml:"disabled"` // skip options in incremental runs and scheduled backfill
	Exchanges    []string          `yaml:"exchanges"`
	Underlyings  []string          `yaml:"underlyings"`
	Intervals    []string          `yaml:"intervals"`
	BackfillFrom map[string]string `yaml:"backfill_from"`
}

type KiteConfig struct {
	RateLimitRPS int            `yaml:"rate_limit_rps"`
	ChunkDays    map[string]int `yaml:"chunk_days"`
}

type CronConfig struct {
	Schedule         string `yaml:"schedule"`
	BackfillSchedule string `yaml:"backfill_schedule"`
	// Timezone the schedules are written in, e.g. "Asia/Kolkata". Defaults to
	// UTC so older configs keep their meaning.
	Timezone string `yaml:"timezone"`
}

// AllExchanges returns the unique exchanges across all asset types, in config order.
func (c *Config) AllExchanges() []string {
	seen := make(map[string]bool)
	var out []string
	ext := c.Extraction
	for _, list := range [][]string{ext.Equity.Exchanges, ext.Futures.Exchanges, ext.Options.Exchanges} {
		for _, ex := range list {
			if !seen[ex] {
				seen[ex] = true
				out = append(out, ex)
			}
		}
	}
	return out
}

// Location returns the timezone the cron schedules are interpreted in.
func (c CronConfig) Location() (*time.Location, error) {
	if c.Timezone == "" {
		return time.UTC, nil
	}
	return time.LoadLocation(c.Timezone)
}

// validIntervals are the intervals the extractors know how to partition.
var validIntervals = map[string]bool{"day": true, "15min": true}

func validateAsset(name string, intervals []string, backfillFrom map[string]string) error {
	for _, iv := range intervals {
		if !validIntervals[iv] {
			return fmt.Errorf("extraction.%s.intervals: unsupported interval %q (want day or 15min)", name, iv)
		}
		from, ok := backfillFrom[iv]
		if !ok {
			return fmt.Errorf("extraction.%s.backfill_from.%s is required", name, iv)
		}
		if _, err := time.Parse("2006-01-02", from); err != nil {
			return fmt.Errorf("extraction.%s.backfill_from.%s: %w", name, iv, err)
		}
	}
	return nil
}

// SQLitePath returns the database path from SQLITE_PATH, or the local dev default.
func SQLitePath() string {
	if p := os.Getenv("SQLITE_PATH"); p != "" {
		return p
	}
	return "./data/stock.db"
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read config %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parse config: %w", err)
	}

	// Single source of truth: env vars (must match litestream.yml and start.sh)
	cfg.SQLitePath = SQLitePath()
	cfg.R2Bucket = os.Getenv("R2_BUCKET")

	// Validation
	if cfg.R2Bucket == "" {
		return nil, fmt.Errorf("R2_BUCKET env var is required")
	}
	if cfg.Kite.RateLimitRPS == 0 {
		return nil, fmt.Errorf("kite.rate_limit_rps is required")
	}
	if len(cfg.Extraction.Equity.Exchanges) == 0 {
		return nil, fmt.Errorf("extraction.equity.exchanges must not be empty")
	}
	if len(cfg.Extraction.Equity.Intervals) == 0 {
		return nil, fmt.Errorf("extraction.equity.intervals must not be empty")
	}
	if len(cfg.Extraction.Futures.Exchanges) == 0 {
		return nil, fmt.Errorf("extraction.futures.exchanges must not be empty")
	}
	if len(cfg.Extraction.Futures.Intervals) == 0 {
		return nil, fmt.Errorf("extraction.futures.intervals must not be empty")
	}
	if len(cfg.Extraction.Options.Exchanges) == 0 {
		return nil, fmt.Errorf("extraction.options.exchanges must not be empty")
	}
	if len(cfg.Extraction.Options.Underlyings) == 0 {
		return nil, fmt.Errorf("extraction.options.underlyings must not be empty")
	}
	if len(cfg.Extraction.Options.Intervals) == 0 {
		return nil, fmt.Errorf("extraction.options.intervals must not be empty")
	}

	if err := validateAsset("equity", cfg.Extraction.Equity.Intervals, cfg.Extraction.Equity.BackfillFrom); err != nil {
		return nil, err
	}
	if err := validateAsset("futures", cfg.Extraction.Futures.Intervals, cfg.Extraction.Futures.BackfillFrom); err != nil {
		return nil, err
	}
	if err := validateAsset("options", cfg.Extraction.Options.Intervals, cfg.Extraction.Options.BackfillFrom); err != nil {
		return nil, err
	}
	if _, err := cfg.Cron.Location(); err != nil {
		return nil, fmt.Errorf("cron.timezone: %w", err)
	}
	if cfg.InstrumentsRetentionDays == 0 {
		cfg.InstrumentsRetentionDays = 365
	}

	return &cfg, nil
}
