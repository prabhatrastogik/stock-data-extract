// Package fakekite is an in-memory stand-in for the Kite Connect API and login
// pages, used by end-to-end tests. It speaks the same wire formats as Kite
// (instrument CSV, JSON envelopes, IST candle timestamps), serves a login flow
// with the selectors login.go expects, and can inject faults.
package fakekite

import (
	"crypto/sha256"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"log"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/pquerna/otp/totp"
)

// IST is the timezone Kite reports candle times in.
var IST = time.FixedZone("IST", 5*3600+30*60)

// Instrument is one row of the instrument dump.
type Instrument struct {
	Token          int
	TradingSymbol  string
	Name           string
	Exchange       string
	InstrumentType string
	Segment        string
	Expiry         string // YYYY-MM-DD or ""
	Strike         float64
	LotSize        int
}

// Faults configures injected failures. Zero values disable each fault.
type Faults struct {
	RateLimitEvery int          // every Nth historical call returns 429
	FailTimes      map[int]int  // token → number of 500s before succeeding
	BadTokens      map[int]bool // token → always 400 InputException
	ExpireAfter    int          // invalidate all sessions after N historical calls (once)
}

type Server struct {
	APIKey, APISecret, UserID, Password, TOTPSecret string

	mu          sync.Mutex
	instruments map[string][]Instrument
	faults      Faults
	sessions    map[string]bool
	seq         int
	histCalls   int
	logins      int
	expired     bool
}

// New returns a server with the default instrument universe (see Universe).
func New(apiKey, apiSecret, userID, password, totpSecret string, now time.Time) *Server {
	s := &Server{
		APIKey: apiKey, APISecret: apiSecret, UserID: userID, Password: password, TOTPSecret: totpSecret,
		instruments: map[string][]Instrument{},
		sessions:    map[string]bool{},
	}
	for _, inst := range Universe(now) {
		s.instruments[inst.Exchange] = append(s.instruments[inst.Exchange], inst)
	}
	return s
}

// Universe is a small but realistic instrument set: F&O stocks, a non-F&O
// stock, indices, monthly futures, and options for NIFTY plus a NIFTYNXT50
// decoy whose symbols share the "NIFTY" prefix.
func Universe(now time.Time) []Instrument {
	exp1 := monthlyExpiry(now, 0)
	exp2 := monthlyExpiry(now, 1)
	sym := func(base string, exp time.Time, suffix string) string {
		return base + strings.ToUpper(exp.Format("06Jan")) + suffix
	}
	out := []Instrument{
		{Token: 738561, TradingSymbol: "RELIANCE", Name: "RELIANCE INDUSTRIES", Exchange: "NSE", InstrumentType: "EQ", Segment: "NSE", LotSize: 1},
		{Token: 2953217, TradingSymbol: "TCS", Name: "TATA CONSULTANCY SERV LT", Exchange: "NSE", InstrumentType: "EQ", Segment: "NSE", LotSize: 1},
		{Token: 1111111, TradingSymbol: "NOFNOCO", Name: "NO FNO CO", Exchange: "NSE", InstrumentType: "EQ", Segment: "NSE", LotSize: 1},
		{Token: 256265, TradingSymbol: "NIFTY 50", Name: "NIFTY 50", Exchange: "NSE", InstrumentType: "EQ", Segment: "INDICES"},
		{Token: 260105, TradingSymbol: "NIFTY BANK", Name: "NIFTY BANK", Exchange: "NSE", InstrumentType: "EQ", Segment: "INDICES"},
	}
	tok := 20000000
	next := func() int { tok++; return tok }
	for _, exp := range []time.Time{exp1, exp2} {
		e := exp.Format("2006-01-02")
		out = append(out,
			Instrument{Token: next(), TradingSymbol: sym("RELIANCE", exp, "FUT"), Name: "RELIANCE", Exchange: "NFO", InstrumentType: "FUT", Segment: "NFO-FUT", Expiry: e, LotSize: 500},
			Instrument{Token: next(), TradingSymbol: sym("TCS", exp, "FUT"), Name: "TCS", Exchange: "NFO", InstrumentType: "FUT", Segment: "NFO-FUT", Expiry: e, LotSize: 175},
			Instrument{Token: next(), TradingSymbol: sym("NIFTY", exp, "FUT"), Name: "NIFTY", Exchange: "NFO", InstrumentType: "FUT", Segment: "NFO-FUT", Expiry: e, LotSize: 75},
		)
		for _, strike := range []float64{24000, 24500} {
			for _, typ := range []string{"CE", "PE"} {
				out = append(out, Instrument{Token: next(), TradingSymbol: sym("NIFTY", exp, fmt.Sprintf("%.0f%s", strike, typ)), Name: "NIFTY", Exchange: "NFO", InstrumentType: typ, Segment: "NFO-OPT", Expiry: e, Strike: strike, LotSize: 75})
			}
		}
		out = append(out, Instrument{Token: next(), TradingSymbol: sym("NIFTYNXT50", exp, "60000CE"), Name: "NIFTYNXT50", Exchange: "NFO", InstrumentType: "CE", Segment: "NFO-OPT", Expiry: e, Strike: 60000, LotSize: 25})
	}
	return out
}

// monthlyExpiry returns the last Thursday of the month offset months after now.
func monthlyExpiry(now time.Time, offset int) time.Time {
	first := time.Date(now.Year(), now.Month()+time.Month(offset)+1, 1, 0, 0, 0, 0, time.UTC)
	d := first.AddDate(0, 0, -1)
	for d.Weekday() != time.Thursday {
		d = d.AddDate(0, 0, -1)
	}
	return d
}

// Tokens returns the instrument tokens matching pred.
func (s *Server) Tokens(pred func(Instrument) bool) []int {
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []int
	for _, list := range s.instruments {
		for _, inst := range list {
			if pred(inst) {
				out = append(out, inst.Token)
			}
		}
	}
	return out
}

func (s *Server) SetFaults(f Faults) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.faults = f
	s.expired = false
	s.histCalls = 0
}

// Logins returns how many sessions have been issued.
func (s *Server) Logins() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.logins
}

// IssueToken returns a valid access token without the browser flow.
func (s *Server) IssueToken() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.newSessionLocked()
}

func (s *Server) newSessionLocked() string {
	s.seq++
	s.logins++
	t := fmt.Sprintf("access-%d", s.seq)
	s.sessions[t] = true
	return t
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /user/profile", s.authed(func(w http.ResponseWriter, r *http.Request) {
		writeData(w, map[string]string{"user_id": s.UserID})
	}))
	mux.HandleFunc("GET /instruments/{exchange}", s.authed(s.handleInstruments))
	mux.HandleFunc("GET /instruments/historical/{token}/{interval}", s.authed(s.handleHistorical))
	mux.HandleFunc("POST /session/token", s.handleSession)
	mux.HandleFunc("GET /connect/login", s.handleLoginPage)
	mux.HandleFunc("POST /connect/login", s.handlePassword)
	mux.HandleFunc("POST /connect/twofa", s.handleTwoFA)
	return logRequests(mux)
}

func (s *Server) authed(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		auth := r.Header.Get("Authorization") // "token api_key:access_token"
		token := auth[strings.LastIndex(auth, ":")+1:]
		s.mu.Lock()
		ok := s.sessions[token]
		s.mu.Unlock()
		if !ok {
			writeErr(w, http.StatusForbidden, "TokenException", "Incorrect `api_key` or `access_token`.")
			return
		}
		next(w, r)
	}
}

func (s *Server) handleInstruments(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	list := s.instruments[r.PathValue("exchange")]
	s.mu.Unlock()
	w.Header().Set("Content-Type", "text/csv")
	cw := csv.NewWriter(w)
	_ = cw.Write([]string{"instrument_token", "exchange_token", "tradingsymbol", "name", "last_price", "expiry", "strike", "tick_size", "lot_size", "instrument_type", "segment", "exchange"})
	for _, i := range list {
		_ = cw.Write([]string{
			strconv.Itoa(i.Token), strconv.Itoa(i.Token / 256), i.TradingSymbol, i.Name, "0", i.Expiry,
			strconv.FormatFloat(i.Strike, 'f', -1, 64), "0.05", strconv.Itoa(max(i.LotSize, 1)), i.InstrumentType, i.Segment, i.Exchange,
		})
	}
	cw.Flush()
}

// maxDays mirrors Kite's per-request range limits.
var maxDays = map[string]int{"day": 2000, "15minute": 200}

func (s *Server) handleHistorical(w http.ResponseWriter, r *http.Request) {
	token, _ := strconv.Atoi(r.PathValue("token"))
	interval := r.PathValue("interval")

	s.mu.Lock()
	s.histCalls++
	n, f := s.histCalls, &s.faults
	switch {
	case f.ExpireAfter > 0 && n > f.ExpireAfter && !s.expired:
		s.expired = true
		s.sessions = map[string]bool{}
		s.mu.Unlock()
		writeErr(w, http.StatusForbidden, "TokenException", "Token is invalid or has expired.")
		return
	case f.RateLimitEvery > 0 && n%f.RateLimitEvery == 0:
		s.mu.Unlock()
		writeErr(w, http.StatusTooManyRequests, "NetworkException", "Too many requests")
		return
	case f.BadTokens[token]:
		s.mu.Unlock()
		writeErr(w, http.StatusBadRequest, "InputException", "invalid token")
		return
	case f.FailTimes[token] > 0:
		f.FailTimes[token]--
		s.mu.Unlock()
		writeErr(w, http.StatusBadGateway, "NetworkException", "Gateway timed out")
		return
	}
	s.mu.Unlock()

	limit, ok := maxDays[interval]
	if !ok {
		writeErr(w, http.StatusBadRequest, "InputException", "invalid interval")
		return
	}
	// Kite reads from/to as IST wall-clock times.
	from, err1 := time.ParseInLocation("2006-01-02 15:04:05", r.URL.Query().Get("from"), IST)
	to, err2 := time.ParseInLocation("2006-01-02 15:04:05", r.URL.Query().Get("to"), IST)
	if err1 != nil || err2 != nil || to.Before(from) {
		writeErr(w, http.StatusBadRequest, "InputException", "invalid from or to date")
		return
	}
	if to.Sub(from) > time.Duration(limit)*24*time.Hour {
		writeErr(w, http.StatusBadRequest, "InputException", "interval exceeds max limit")
		return
	}

	var candles [][]interface{}
	for _, bar := range Bars(from, to, interval) {
		px := float64(token%1000) + float64(bar.YearDay())
		candles = append(candles, []interface{}{bar.Format("2006-01-02T15:04:05-0700"), px, px + 2, px - 2, px + 1, 1000, token % 97})
	}
	writeData(w, map[string]interface{}{"candles": candles})
}

// Bars returns the candle start times Kite would return for [from, to]:
// weekdays only, 00:00 IST for daily, 09:15–15:15 IST every 15 minutes intraday.
func Bars(from, to time.Time, interval string) []time.Time {
	var out []time.Time
	for d := time.Date(from.Year(), from.Month(), from.Day(), 0, 0, 0, 0, IST); !d.After(to); d = d.AddDate(0, 0, 1) {
		if d.Weekday() == time.Saturday || d.Weekday() == time.Sunday {
			continue
		}
		if interval == "day" {
			if !d.Before(from) {
				out = append(out, d)
			}
			continue
		}
		for bar := d.Add(9*time.Hour + 15*time.Minute); bar.Before(d.Add(15*time.Hour + 30*time.Minute)); bar = bar.Add(15 * time.Minute) {
			if !bar.Before(from) && !bar.After(to) {
				out = append(out, bar)
			}
		}
	}
	return out
}

func (s *Server) handleSession(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	sum := sha256.Sum256([]byte(s.APIKey + r.Form.Get("request_token") + s.APISecret))
	if r.Form.Get("checksum") != hex.EncodeToString(sum[:]) || !strings.HasPrefix(r.Form.Get("request_token"), "rt-") {
		writeErr(w, http.StatusForbidden, "TokenException", "Invalid checksum")
		return
	}
	s.mu.Lock()
	token := s.newSessionLocked()
	s.mu.Unlock()
	writeData(w, map[string]string{"user_id": s.UserID, "access_token": token, "api_key": s.APIKey})
}

// The login pages use the selectors login.go relies on: input#userid,
// input#password, button[type=submit], and a type=number TOTP input that
// reuses id="userid".
var loginPage = template.Must(template.New("login").Parse(`<!doctype html><html><body>
{{if .TwoFA}}
<form method="post" action="/connect/twofa">
  <input type="hidden" name="api_key" value="{{.APIKey}}">
  <input id="userid" type="number" maxlength="6" name="totp">
  <button type="submit">Continue</button>
</form>
{{else}}
<form method="post" action="/connect/login">
  <input type="hidden" name="api_key" value="{{.APIKey}}">
  <input id="userid" type="text" name="user_id">
  <input id="password" type="password" name="password">
  <button type="submit">Login</button>
</form>
{{end}}
{{if .Error}}<p class="error">{{.Error}}</p>{{end}}
</body></html>`))

type pageData struct {
	APIKey string
	TwoFA  bool
	Error  string
}

func (s *Server) handleLoginPage(w http.ResponseWriter, r *http.Request) {
	_ = loginPage.Execute(w, pageData{APIKey: r.URL.Query().Get("api_key")})
}

func (s *Server) handlePassword(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if r.Form.Get("user_id") != s.UserID || r.Form.Get("password") != s.Password {
		_ = loginPage.Execute(w, pageData{APIKey: r.Form.Get("api_key"), Error: "Invalid user ID or password"})
		return
	}
	_ = loginPage.Execute(w, pageData{APIKey: r.Form.Get("api_key"), TwoFA: true})
}

func (s *Server) handleTwoFA(w http.ResponseWriter, r *http.Request) {
	_ = r.ParseForm()
	if !totp.Validate(r.Form.Get("totp"), s.TOTPSecret) {
		_ = loginPage.Execute(w, pageData{APIKey: r.Form.Get("api_key"), TwoFA: true, Error: "Invalid TOTP"})
		return
	}
	// Like Kite, redirect to the app's registered URL; nothing listens there.
	s.mu.Lock()
	s.seq++
	rt := fmt.Sprintf("rt-%d", s.seq)
	s.mu.Unlock()
	http.Redirect(w, r, "http://127.0.0.1:9/?action=login&status=success&request_token="+rt, http.StatusFound)
}

func writeData(w http.ResponseWriter, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]interface{}{"status": "success", "data": data})
}

func writeErr(w http.ResponseWriter, code int, errType, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(map[string]string{"status": "error", "error_type": errType, "message": msg})
}

func logRequests(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/connect") || r.URL.Path == "/session/token" {
			log.Printf("[fakekite] %s %s", r.Method, r.URL.Path)
		}
		next.ServeHTTP(w, r)
	})
}
