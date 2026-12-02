package sqlite

import (
	"fmt"
	"strings"
	"time"

	pq "github.com/prabhatrastogik/stock-data-extract/internal/storage/parquet"
)

func (d *DB) UpsertInstruments(date time.Time, records []pq.InstrumentRecord) error {
	tx, err := d.db.Begin()
	if err != nil {
		return fmt.Errorf("begin upsert instruments tx: %w", err)
	}

	dateStr := date.Format("2006-01-02")
	stmt, err := tx.Prepare(`
		INSERT INTO instruments
			(snapshot_date, instrument_token, exchange_token, exchange, tradingsymbol, name,
			 instrument_type, segment, expiry, strike, lot_size, tick_size)
		VALUES (?,?,?,?,?,?,?,?,?,?,?,?)
		ON CONFLICT(snapshot_date, instrument_token) DO UPDATE SET
			exchange_token=excluded.exchange_token,
			exchange=excluded.exchange,
			tradingsymbol=excluded.tradingsymbol,
			name=excluded.name,
			instrument_type=excluded.instrument_type,
			segment=excluded.segment,
			expiry=excluded.expiry,
			strike=excluded.strike,
			lot_size=excluded.lot_size,
			tick_size=excluded.tick_size
	`)
	if err != nil {
		_ = tx.Rollback()
		return fmt.Errorf("prepare upsert instruments: %w", err)
	}
	defer func() { _ = stmt.Close() }()

	for _, r := range records {
		if _, err := stmt.Exec(
			dateStr, r.Token, r.ExchangeToken, r.Exchange, r.TradingSymbol, r.Name,
			r.InstrumentType, r.Segment, r.Expiry, r.Strike, r.LotSize, r.TickSize,
		); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("upsert instrument %s: %w", r.TradingSymbol, err)
		}
	}

	return tx.Commit()
}

// latestSnapshot is a SQL fragment selecting the most recent snapshot date for
// the exchange bound to its placeholder. Snapshots are tracked per exchange so a
// partial fetch (e.g. backfill loading only NFO) never hides another exchange.
const instrumentCols = `SELECT instrument_token, exchange_token, tradingsymbol, name, exchange,
		       instrument_type, segment, expiry, strike, lot_size, tick_size`

const latestSnapshot = `(SELECT MAX(snapshot_date) FROM instruments WHERE exchange = ?)`

func (d *DB) LatestInstruments(exchange, instrumentType string) ([]pq.InstrumentRecord, error) {
	rows, err := d.db.Query(`
		SELECT instrument_token, exchange_token, tradingsymbol, name, exchange,
               instrument_type, segment, expiry, strike, lot_size, tick_size
		FROM instruments
		WHERE snapshot_date = `+latestSnapshot+`
		  AND exchange = ?
		  AND instrument_type = ?
	`, exchange, exchange, instrumentType)
	if err != nil {
		return nil, fmt.Errorf("query latest instruments: %w", err)
	}
	defer func() { _ = rows.Close() }()

	return scanInstruments(rows)
}

// HasInstruments reports whether any snapshot exists for exchange.
func (d *DB) HasInstruments(exchange string) (bool, error) {
	var n int
	err := d.db.QueryRow(`SELECT COUNT(*) FROM (SELECT 1 FROM instruments WHERE exchange = ? LIMIT 1)`, exchange).Scan(&n)
	if err != nil {
		return false, fmt.Errorf("check instruments %s: %w", exchange, err)
	}
	return n > 0, nil
}

// FnOEquityInstruments returns NSE EQ instruments whose tradingsymbol appears as
// the name field of a futures contract in one of the futures exchanges. This
// identifies stocks with active F&O coverage without any additional API calls.
func (d *DB) FnOEquityInstruments(equityExchange string, futuresExchanges []string) ([]pq.InstrumentRecord, error) {
	if len(futuresExchanges) == 0 {
		return d.LatestInstruments(equityExchange, "EQ")
	}

	// One "(exchange = ? AND snapshot_date = latest-for-that-exchange)" clause per futures exchange.
	clauses := make([]string, len(futuresExchanges))
	args := []interface{}{equityExchange, equityExchange}
	for i, ex := range futuresExchanges {
		clauses[i] = "(exchange = ? AND snapshot_date = " + latestSnapshot + ")"
		args = append(args, ex, ex)
	}

	// Kite stores NSE indices with instrument_type='EQ' and segment='INDICES'.
	// Exclude them from the EQ/F&O result so they don't accidentally appear here
	// even if their tradingsymbol happened to match a FUT name.
	query := fmt.Sprintf(`
		`+instrumentCols+`
		FROM instruments
		WHERE snapshot_date = `+latestSnapshot+`
		  AND exchange = ?
		  AND instrument_type = 'EQ'
		  AND segment != 'INDICES'
		  AND tradingsymbol IN (
		      SELECT DISTINCT name
		      FROM instruments
		      WHERE instrument_type = 'FUT' AND (%s)
		  )
	`, strings.Join(clauses, " OR "))

	rows, err := d.db.Query(query, args...)
	if err != nil {
		return nil, fmt.Errorf("query F&O equity instruments: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanInstruments(rows)
}

// LatestInstrumentsBySegment returns instruments from the most recent snapshot
// matching the given exchange and segment (e.g. "INDICES"). This is needed because
// Kite stores NSE index instruments with instrument_type="EQ" and segment="INDICES",
// so LatestInstruments("NSE","INDICES") would return nothing.
func (d *DB) LatestInstrumentsBySegment(exchange, segment string) ([]pq.InstrumentRecord, error) {
	rows, err := d.db.Query(`
		`+instrumentCols+`
		FROM instruments
		WHERE snapshot_date = `+latestSnapshot+`
		  AND exchange = ?
		  AND segment = ?
	`, exchange, exchange, segment)
	if err != nil {
		return nil, fmt.Errorf("query instruments by segment: %w", err)
	}
	defer func() { _ = rows.Close() }()
	return scanInstruments(rows)
}

// LatestOptionContracts returns the CE and PE contracts for one underlying.
// Matches on the exact Kite name field, which for NFO derivatives is the
// underlying symbol ("NIFTY", "RELIANCE"). A tradingsymbol prefix match would
// wrongly include e.g. NIFTYNXT50 contracts under NIFTY.
func (d *DB) LatestOptionContracts(exchange, underlying string) ([]pq.InstrumentRecord, error) {
	rows, err := d.db.Query(`
		`+instrumentCols+`
		FROM instruments
		WHERE snapshot_date = `+latestSnapshot+`
		  AND exchange = ?
		  AND name = ?
		  AND instrument_type IN ('CE', 'PE')
	`, exchange, exchange, underlying)
	if err != nil {
		return nil, fmt.Errorf("query option contracts %s: %w", underlying, err)
	}
	defer func() { _ = rows.Close() }()
	return scanInstruments(rows)
}

// PruneInstruments deletes snapshots older than before. The daily Parquet
// snapshots in R2 keep the full history; SQLite only needs recent ones.
func (d *DB) PruneInstruments(before time.Time) (int64, error) {
	res, err := d.db.Exec(`DELETE FROM instruments WHERE snapshot_date < ?`, before.Format("2006-01-02"))
	if err != nil {
		return 0, fmt.Errorf("prune instruments: %w", err)
	}
	return res.RowsAffected()
}

func scanInstruments(rows interface {
	Next() bool
	Scan(...interface{}) error
	Err() error
}) ([]pq.InstrumentRecord, error) {
	var out []pq.InstrumentRecord
	for rows.Next() {
		var r pq.InstrumentRecord
		if err := rows.Scan(
			&r.Token, &r.ExchangeToken, &r.TradingSymbol, &r.Name, &r.Exchange,
			&r.InstrumentType, &r.Segment, &r.Expiry, &r.Strike, &r.LotSize, &r.TickSize,
		); err != nil {
			return nil, fmt.Errorf("scan instrument: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
