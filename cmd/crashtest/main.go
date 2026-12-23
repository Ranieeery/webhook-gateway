// Command crashtest proves that no acknowledged event is lost. It sends events at a fixed
// rate, repeating each one until it is acknowledged as a provider would, while it kills
// the gateway and PostgreSQL. At the end, the events accepted by the sink must be exactly
// the acknowledged ones. Requires the compose environment to be running.
package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
)

const (
	gateway = "http://127.0.0.1:8080"
	admin   = "http://127.0.0.1:8081"
	sink    = "http://127.0.0.1:9090"
)

var (
	rate  = flag.Int("rate", 200, "events per second")
	fail  = flag.Float64("fail", 0.1, "probability of the destination answering 500")
	token = flag.String("token", "development-admin-token", "admin token")

	client = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{MaxIdleConnsPerHost: 200}}
)

func main() {
	flag.Parse()
	post(sink+"/reset", nil, nil)
	var source struct{ ID, Secret, Path string }
	post(admin+"/v1/sources", map[string]any{"name": "crashtest"}, &source)
	post(admin+"/v1/destinations", map[string]any{
		"source_id": source.ID, "url": fmt.Sprintf("http://sink:9090/hook?delay=20ms&fail=%g", *fail),
	}, nil)
	key, err := stdwebhook.ParseSecret(source.Secret)
	if err != nil {
		log.Fatal(err)
	}

	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		acked   = map[string]bool{}
		resends atomic.Int64
		stop    = make(chan struct{})
	)
	go func() {
		defer close(stop)
		time.Sleep(5 * time.Second)
		crash("gateway")
		time.Sleep(7 * time.Second)
		crash("postgres")
		time.Sleep(7 * time.Second)
	}()

	run, sent := time.Now().UnixNano(), 0
	tick := time.NewTicker(time.Second / time.Duration(*rate))
	for running := true; running; {
		select {
		case <-stop:
			running = false
		case <-tick.C:
			id := fmt.Sprintf("%d-%d", run, sent)
			sent++
			wg.Go(func() {
				for {
					if eventID, ok := send(gateway+source.Path, key, id); ok {
						mu.Lock()
						acked[eventID] = true
						mu.Unlock()
						return
					}
					resends.Add(1)
					time.Sleep(500 * time.Millisecond)
				}
			})
		}
	}
	wg.Wait()
	log.Printf("sent=%d acknowledged=%d resends=%d; waiting for the deliveries", sent, len(acked), resends.Load())

	accepted := map[string]int{}
	missing, start := len(acked), time.Now()
	for ; missing > 0 && time.Since(start) < 3*time.Minute; time.Sleep(time.Second) {
		clear(accepted)
		res, err := client.Get(sink + "/accepted")
		if err != nil {
			log.Fatal(err)
		}
		err = json.NewDecoder(res.Body).Decode(&accepted)
		res.Body.Close()
		if err != nil {
			log.Fatal(err)
		}
		missing = 0
		for id := range acked {
			if accepted[id] == 0 {
				missing++
			}
		}
	}
	extra, repeated := 0, 0
	for id, n := range accepted {
		if !acked[id] {
			extra++
		}
		repeated += n - 1
	}
	log.Printf("lost=%d unknown=%d delivered_twice=%d waited=%s", missing, extra, repeated, time.Since(start).Round(time.Second))
	if missing > 0 || extra > 0 || len(acked) != sent {
		log.Fatal("FAIL")
	}
	log.Print("PASS: every acknowledged event was delivered")
}

func send(url string, key []byte, id string) (eventID string, ok bool) {
	now := time.Now()
	body := fmt.Appendf(nil, `{"id":%q,"type":"payment.received"}`, id)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Fatal(err)
	}
	req.Header.Set(stdwebhook.HeaderID, id)
	req.Header.Set(stdwebhook.HeaderTimestamp, fmt.Sprint(now.Unix()))
	req.Header.Set(stdwebhook.HeaderSignature, stdwebhook.Sign(key, id, now, body))
	res, err := client.Do(req)
	if err != nil {
		return "", false
	}
	defer res.Body.Close()
	var out struct {
		EventID string `json:"event_id"`
	}
	err = json.NewDecoder(res.Body).Decode(&out)
	return out.EventID, err == nil && res.StatusCode == http.StatusOK
}

// crash kills the container without any chance to clean up, then starts it again.
func crash(service string) {
	for _, args := range [][]string{{"kill", "-s", "KILL", service}, {"start", service}} {
		log.Printf("docker compose %s", strings.Join(args, " "))
		if out, err := exec.Command("docker", append([]string{"compose"}, args...)...).CombinedOutput(); err != nil {
			log.Fatalf("%v: %s", err, out)
		}
		time.Sleep(2 * time.Second)
	}
}

func post(url string, in, out any) {
	body, err := json.Marshal(in)
	if err != nil {
		log.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
	if err != nil {
		log.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+*token)
	res, err := client.Do(req)
	if err != nil {
		log.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode >= 300 {
		log.Fatalf("%s answered %s", url, res.Status)
	}
	if out != nil {
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			log.Fatal(err)
		}
	}
}
