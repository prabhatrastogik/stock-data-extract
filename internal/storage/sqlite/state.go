package sqlite

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

const dateFmt = "2006-01-02"

func (d *DB) GetLastDate(exchange, symbol, interval string) (time.Time, bool, error) {
	var s string
	err := d.db.QueryRow(
		`SELECT last_date FROM extraction_state WHERE exchange=? AND symbol=? AND interval=?`,
		exchange, symbol, interval,
	).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("get last date: %w", err)
	}
	t, err := time.Parse(dateFmt, s)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse last date %q: %w", s, err)
	}
	return t, true, nil
}

func (d *DB) SetLastDate(exchange, symbol, interval string, date time.Time) error {
	_, err := d.db.Exec(
		`INSERT INTO extraction_state(exchange, symbol, interval, last_date, updated_at)
		 VALUES(?,?,?,?,datetime('now'))
		 ON CONFLICT(exchange,symbol,interval) DO UPDATE SET
		   last_date=excluded.last_date,
		   updated_at=excluded.updated_at`,
		exchange, symbol, interval, date.Format(dateFmt),
	)
	if err != nil {
		return fmt.Errorf("set last date: %w", err)
	}
	return nil
}

func (d *DB) GetOptionsLastDate(underlying, interval string) (time.Time, bool, error) {
	var s string
	err := d.db.QueryRow(
		`SELECT last_date FROM options_extraction_state WHERE underlying=? AND interval=?`,
		underlying, interval,
	).Scan(&s)
	if errors.Is(err, sql.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, fmt.Errorf("get options last date: %w", err)
	}
	t, err := time.Parse(dateFmt, s)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("parse options last date %q: %w", s, err)
	}
	return t, true, nil
}

func (d *DB) SetOptionsLastDate(underlying, interval string, date time.Time) error {
	_, err := d.db.Exec(
		`INSERT INTO options_extraction_state(underlying, interval, last_date, updated_at)
		 VALUES(?,?,?,datetime('now'))
		 ON CONFLICT(underlying,interval) DO UPDATE SET
		   last_date=excluded.last_date,
		   updated_at=excluded.updated_at`,
		underlying, interval, date.Format(dateFmt),
	)
	if err != nil {
		return fmt.Errorf("set options last date: %w", err)
	}
	return nil
}

// LastDates returns every checkpoint for exchange and interval, keyed by symbol.
func (d *DB) LastDates(exchange, interval string) (map[string]time.Time, error) {
	return d.scanDates(`SELECT symbol, last_date FROM extraction_state WHERE exchange=? AND interval=?`, exchange, interval)
}

// OptionsLastDates returns every options checkpoint for interval, keyed by underlying.
func (d *DB) OptionsLastDates(interval string) (map[string]time.Time, error) {
	return d.scanDates(`SELECT underlying, last_date FROM options_extraction_state WHERE interval=?`, interval)
}

func (d *DB) scanDates(query string, args ...interface{}) (map[string]time.Time, error) {
	rows, err := d.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("list checkpoints: %w", err)
	}
	defer func() { _ = rows.Close() }()
	out := make(map[string]time.Time)
	for rows.Next() {
		var k, s string
		if err := rows.Scan(&k, &s); err != nil {
			return nil, err
		}
		t, err := time.Parse(dateFmt, s)
		if err != nil {
			return nil, fmt.Errorf("parse checkpoint %q for %s: %w", s, k, err)
		}
		out[k] = t
	}
	return out, rows.Err()
}
