// Command sink is a fake destination for load and failure tests. It remembers which
// events it accepted, and the query string makes it slow or faulty:
//
//	POST /hook?delay=50ms&fail=0.1
package main

import (
	"encoding/json"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"strconv"
	"sync"
	"time"
)

func main() {
	var mu sync.Mutex
	accepted := map[string]int{} // webhook-id -> times accepted

	http.HandleFunc("POST /hook", func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		q := r.URL.Query()
		if d, err := time.ParseDuration(q.Get("delay")); err == nil {
			time.Sleep(d)
		}
		if p, err := strconv.ParseFloat(q.Get("fail"), 64); err == nil && rand.Float64() < p {
			http.Error(w, "simulated failure", http.StatusInternalServerError)
			return
		}
		mu.Lock()
		accepted[r.Header.Get("webhook-id")]++
		mu.Unlock()
	})
	http.HandleFunc("GET /stats", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		total := 0
		for _, n := range accepted {
			total += n
		}
		json.NewEncoder(w).Encode(map[string]int{"unique": len(accepted), "total": total})
	})
	http.HandleFunc("GET /accepted", func(w http.ResponseWriter, _ *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		json.NewEncoder(w).Encode(accepted)
	})
	http.HandleFunc("POST /reset", func(http.ResponseWriter, *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		clear(accepted)
	})
	// Stands in for Discord, so that alert notifications can be tried without an account.
	http.HandleFunc("POST /alerts", func(_ http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		log.Printf("alert notification: %s", body)
	})
	log.Fatal(http.ListenAndServe(":9090", nil))
}
