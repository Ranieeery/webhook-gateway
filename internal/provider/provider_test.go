package provider

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
)

var now = time.Unix(1_800_000_000, 0)

func request(body string, headers ...string) Request {
	h := http.Header{}
	for i := 0; i < len(headers); i += 2 {
		h.Set(headers[i], headers[i+1])
	}
	return Request{Header: h, Query: url.Values{}, Body: []byte(body), Now: now}
}

func check(t *testing.T, name, secret string, r Request, wantID string, ok bool) {
	t.Helper()
	id, err := Verify(name, secret, r)
	if ok && (err != nil || id != wantID) {
		t.Fatalf("got id %q err %v, want id %q", id, err, wantID)
	}
	if !ok && !errors.Is(err, ErrUnauthenticated) {
		t.Fatalf("got id %q err %v, want ErrUnauthenticated", id, err)
	}
}

func TestStandard(t *testing.T) {
	secret := stdwebhook.NewSecret()
	key, err := stdwebhook.ParseSecret(secret)
	if err != nil {
		t.Fatal(err)
	}
	signed := func(ts time.Time) Request {
		return request("{}", "webhook-id", "msg_1", "webhook-timestamp", fmt.Sprint(ts.Unix()),
			"webhook-signature", "v1,AAAA "+stdwebhook.Sign(key, "msg_1", ts, []byte("{}")))
	}
	check(t, Standard, secret, signed(now), "msg_1", true)
	check(t, Standard, secret, signed(now.Add(-6*time.Minute)), "", false)
	check(t, Standard, secret, signed(now.Add(6*time.Minute)), "", false)
	check(t, Standard, stdwebhook.NewSecret(), signed(now), "", false)

	tampered := signed(now)
	tampered.Body = []byte(`{"a":1}`)
	check(t, Standard, secret, tampered, "", false)

	otherID := signed(now)
	otherID.Header.Set("webhook-id", "msg_2")
	check(t, Standard, secret, otherID, "", false)
}

func TestStripe(t *testing.T) {
	const secret, body = "whsec_test", `{"id":"evt_1","data":{"object":{}}}`
	header := func(ts time.Time) string {
		sig := hex.EncodeToString(sum(secret, fmt.Sprint(ts.Unix()), ".", body))
		return fmt.Sprintf("t=%d,v1=%s,v1=%s,v0=ff", ts.Unix(), strings.Repeat("00", 32), sig)
	}
	check(t, Stripe, secret, request(body, "Stripe-Signature", header(now)), "evt_1", true)
	check(t, Stripe, secret, request(body, "Stripe-Signature", header(now.Add(-time.Hour))), "", false)
	check(t, Stripe, secret, request(body+" ", "Stripe-Signature", header(now)), "", false)
	check(t, Stripe, secret, request(body), "", false)
}

func TestMercadoPago(t *testing.T) {
	const secret = "s3cret"
	build := func(signedID, queryID, body string) Request {
		sig := hex.EncodeToString(sum(secret, "id:"+signedID+";request-id:req-1;ts:1704908010;"))
		r := request(body, "x-signature", "ts=1704908010,v1="+sig, "x-request-id", "req-1")
		r.Query.Set("data.id", queryID)
		return r
	}
	const body = `{"id":12345,"type":"payment","data":{"id":"ABC9"}}`
	check(t, MercadoPago, secret, build("ABC9", "ABC9", body), "ABC9:12345", true)
	check(t, MercadoPago, secret, build("abc9", "ABC9", body), "ABC9:12345", true)
	check(t, MercadoPago, secret, build("ABC9", "ABC8", body), "", false)
	check(t, MercadoPago, secret, build("ABC9", "ABC9", `{"id":1,"data":{"id":"OTHER"}}`), "", false)
	check(t, MercadoPago, "wrong", build("ABC9", "ABC9", body), "", false)

	withoutID := build("ABC9", "ABC9", body)
	withoutID.Query.Del("data.id")
	check(t, MercadoPago, secret, withoutID, "", false)
}

func TestAsaas(t *testing.T) {
	token := strings.Repeat("a", 40)
	body := `{"id":"evt_05b&368","event":"PAYMENT_RECEIVED"}`
	check(t, Asaas, token, request(body, "asaas-access-token", token), "evt_05b&368", true)
	check(t, Asaas, token, request(body, "asaas-access-token", token+"x"), "", false)
	check(t, Asaas, token, request(body), "", false)
	check(t, Asaas, token, request("not json", "asaas-access-token", token), "", true)
}

func TestEventIDIsAlwaysStorable(t *testing.T) {
	token := strings.Repeat("a", 40)
	for _, id := range []string{strings.Repeat("x", 5000), `a\u0000b`} {
		got, err := Verify(Asaas, token, request(`{"id":"`+id+`"}`, "asaas-access-token", token))
		if err != nil || !strings.HasPrefix(got, "sha256:") {
			t.Fatalf("got %q, %v", got, err)
		}
	}
}
