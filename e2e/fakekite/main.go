// Command fakekite serves the fake Kite API for the Linux end-to-end script.
// Credentials come from the same env vars the app reads.
package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/prabhatrastogik/stock-data-extract/internal/e2e/fakekite"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:8765", "listen address")
	rateLimitEvery := flag.Int("rate-limit-every", 0, "return 429 on every Nth historical call")
	expireAfter := flag.Int("expire-after", 0, "invalidate sessions after N historical calls")
	flag.Parse()

	s := fakekite.New(os.Getenv("KITE_API_KEY"), os.Getenv("KITE_API_SECRET"), os.Getenv("KITE_USER_ID"),
		os.Getenv("KITE_PASSWORD"), os.Getenv("KITE_TOTP_SECRET"), time.Now())
	s.SetFaults(fakekite.Faults{RateLimitEvery: *rateLimitEvery, ExpireAfter: *expireAfter})
	log.Printf("fakekite listening on %s", *addr)
	log.Fatal(http.ListenAndServe(*addr, s.Handler()))
}
