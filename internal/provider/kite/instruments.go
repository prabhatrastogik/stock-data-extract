package kite

import (
	"context"
	"fmt"
	"strconv"

	kiteconnect "github.com/zerodha/gokiteconnect/v4"

	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
)

func (p *KiteProvider) Instruments(ctx context.Context, exchange string) ([]provider.Instrument, error) {
	var raw kiteconnect.Instruments
	err := p.withRetry(ctx, func() error {
		var callErr error
		raw, callErr = p.kc.GetInstrumentsByExchange(exchange)
		return callErr
	})
	if err != nil {
		return nil, fmt.Errorf("kite instruments %s: %w", exchange, err)
	}

	out := make([]provider.Instrument, 0, len(raw))
	for _, r := range raw {
		inst := provider.Instrument{
			Token:          strconv.FormatUint(uint64(r.InstrumentToken), 10),
			ExchangeToken:  r.ExchangeToken,
			TradingSymbol:  r.Tradingsymbol,
			Name:           r.Name,
			Exchange:       r.Exchange,
			InstrumentType: r.InstrumentType,
			Segment:        r.Segment,
			Strike:         r.StrikePrice,
			LotSize:        int(r.LotSize),
			TickSize:       r.TickSize,
		}
		// Expiry is zero for equity; only set for derivatives
		if r.Expiry.Year() > 1 {
			inst.Expiry = r.Expiry.Time
		}
		out = append(out, inst)
	}
	return out, nil
}
