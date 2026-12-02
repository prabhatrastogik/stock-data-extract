package kite

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	kiteconnect "github.com/zerodha/gokiteconnect/v4"

	"github.com/prabhatrastogik/stock-data-extract/internal/provider"
)

const maxAttempts = 3

type KiteProvider struct {
	kc             *kiteconnect.Client
	limiter        *Limiter
	initialBackoff time.Duration // 0 → defaults to time.Second; override in tests
}

func New(apiKey, accessToken string, rps int) *KiteProvider {
	kc := kiteconnect.New(apiKey)
	kc.SetAccessToken(accessToken)
	return &KiteProvider{kc: kc, limiter: NewLimiter(rps)}
}

// SetBaseURI points the API client at a different host. Used by end-to-end
// tests to substitute a fake Kite server; production uses the library default.
func (p *KiteProvider) SetBaseURI(uri string) {
	p.kc.SetBaseURI(uri)
}

func (p *KiteProvider) SetAccessToken(token string) {
	p.kc.SetAccessToken(token)
}

func (p *KiteProvider) ValidateToken(ctx context.Context) error {
	if err := p.limiter.Wait(ctx); err != nil {
		return err
	}
	if _, err := p.kc.GetUserProfile(); err != nil {
		return fmt.Errorf("token validation failed: %w", classify(err))
	}
	return nil
}

// Historical fetches OHLC candles, retrying rate-limit and transient server errors.
func (p *KiteProvider) Historical(
	ctx context.Context,
	token string,
	interval string,
	from, to time.Time,
	continuous bool,
	oi bool,
) ([]provider.Candle, error) {
	tokenInt, err := strconv.Atoi(token)
	if err != nil {
		return nil, fmt.Errorf("invalid token %q: %w", token, err)
	}
	kiteInterval := mapInterval(interval)

	var raw []kiteconnect.HistoricalData
	err = p.withRetry(ctx, func() error {
		var callErr error
		raw, callErr = p.kc.GetHistoricalData(tokenInt, kiteInterval, from, to, continuous, oi)
		return callErr
	})
	if err != nil {
		return nil, fmt.Errorf("historical data token %s: %w", token, err)
	}

	candles := make([]provider.Candle, 0, len(raw))
	for _, r := range raw {
		candles = append(candles, provider.Candle{
			Time:   r.Date.Time,
			Open:   r.Open,
			High:   r.High,
			Low:    r.Low,
			Close:  r.Close,
			Volume: int64(r.Volume),
			OI:     int64(r.OI),
		})
	}
	return candles, nil
}

// withRetry runs call up to maxAttempts times, waiting on the rate limiter before
// each attempt and backing off exponentially between retryable failures. The
// returned error is classified (see classify).
func (p *KiteProvider) withRetry(ctx context.Context, call func() error) error {
	backoff := p.initialBackoff
	if backoff == 0 {
		backoff = time.Second
	}
	var err error
	for attempt := 1; ; attempt++ {
		if waitErr := p.limiter.Wait(ctx); waitErr != nil {
			return waitErr
		}
		err = call()
		if err == nil {
			return nil
		}
		if !isRetryable(err) {
			return classify(err)
		}
		if attempt == maxAttempts {
			return fmt.Errorf("after %d attempts: %w", attempt, classify(err))
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(backoff):
			backoff *= 2
		}
	}
}

func mapInterval(interval string) string {
	if interval == "15min" {
		return "15minute"
	}
	return interval
}

// isRetryable reports whether a Kite error is worth retrying: HTTP 429 (rate
// limit) or any 5xx / network failure. gokiteconnect's Error() returns only the
// message text, so classification must use the typed error's Code field.
func isRetryable(err error) bool {
	var ke kiteconnect.Error
	if !errors.As(err, &ke) {
		return false
	}
	return ke.Code == http.StatusTooManyRequests || ke.Code >= http.StatusInternalServerError
}

// classify wraps Kite errors with the provider sentinel errors so callers can
// react without knowing about gokiteconnect.
func classify(err error) error {
	var ke kiteconnect.Error
	if !errors.As(err, &ke) {
		return err
	}
	switch {
	case ke.ErrorType == kiteconnect.TokenError || ke.Code == http.StatusUnauthorized:
		return fmt.Errorf("%w: %v", provider.ErrAuth, err)
	case ke.Code == http.StatusBadRequest:
		return fmt.Errorf("%w: %v", provider.ErrBadRequest, err)
	}
	return err
}
