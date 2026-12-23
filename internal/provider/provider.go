// Package provider authenticates incoming webhooks and extracts the identifier used
// for deduplication, according to the rules of each payment provider.
package provider

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/Ranieeery/webhook-gateway/internal/stdwebhook"
)

const (
	Standard    = "standard"
	Stripe      = "stripe"
	MercadoPago = "mercadopago"
	Asaas       = "asaas"
)

// Tolerance limits how old a signed timestamp may be, to stop replayed requests.
const Tolerance = 5 * time.Minute

// ErrUnauthenticated wraps every verification failure.
var ErrUnauthenticated = errors.New("webhook could not be authenticated")

type Request struct {
	Header http.Header
	Query  url.Values
	Body   []byte
	Now    time.Time
}

// ValidateSecret rejects secrets the provider could never have issued.
func ValidateSecret(name, secret string) error {
	switch name {
	case Standard:
		_, err := stdwebhook.ParseSecret(secret)
		return err
	case Stripe:
		if !strings.HasPrefix(secret, "whsec_") {
			return errors.New("stripe secrets start with whsec_")
		}
	case Asaas:
		if len(secret) < 32 || len(secret) > 255 {
			return errors.New("asaas tokens have between 32 and 255 characters")
		}
	case MercadoPago:
		if secret == "" {
			return errors.New("secret is required")
		}
	default:
		return fmt.Errorf("unknown provider %q", name)
	}
	return nil
}

// Verify authenticates the request and returns the provider's event ID. The ID is empty
// when the payload has none: the event is then accepted without deduplication, because
// losing a payment event is worse than delivering it twice.
func Verify(name, secret string, r Request) (eventID string, err error) {
	switch name {
	case Standard:
		eventID, err = verifyStandard(secret, r)
	case Stripe:
		eventID, err = verifyStripe(secret, r)
	case MercadoPago:
		eventID, err = verifyMercadoPago(secret, r)
	case Asaas:
		eventID, err = verifyAsaas(secret, r)
	default:
		err = fmt.Errorf("unknown provider %q", name)
	}
	if err != nil {
		return "", fmt.Errorf("%w: %w", ErrUnauthenticated, err)
	}
	return normalizeID(eventID), nil
}

func verifyStandard(secret string, r Request) (string, error) {
	key, err := stdwebhook.ParseSecret(secret)
	if err != nil {
		return "", err
	}
	id := r.Header.Get(stdwebhook.HeaderID)
	return id, stdwebhook.Verify(key, id, r.Header.Get(stdwebhook.HeaderTimestamp),
		r.Header.Get(stdwebhook.HeaderSignature), r.Body, r.Now, Tolerance)
}

// Stripe signs "<t>.<body>" and may send several v1 signatures during a secret rotation.
func verifyStripe(secret string, r Request) (string, error) {
	fields := parseFields(r.Header.Get("Stripe-Signature"))
	ts := first(fields["t"])
	sec, err := strconv.ParseInt(ts, 10, 64)
	if err != nil || r.Now.Sub(time.Unix(sec, 0)).Abs() > Tolerance {
		return "", stdwebhook.ErrTimestamp
	}
	if !anyHexMatches(fields["v1"], sum(secret, ts, ".", string(r.Body))) {
		return "", stdwebhook.ErrSignature
	}
	return parseBody(r.Body).ID.String(), nil
}

// Mercado Pago signs only data.id (from the query), x-request-id and ts. The body is not
// covered, so the resource ID in the body must at least agree with the signed one.
//
// The timestamp is not checked against the clock: the documentation does not say whether
// retries are signed again, and the official SDK leaves that check off by default.
func verifyMercadoPago(secret string, r Request) (string, error) {
	fields := parseFields(r.Header.Get("X-Signature"))
	ts := first(fields["ts"])
	dataID := strings.TrimSpace(r.Query.Get("data.id"))
	if ts == "" || dataID == "" {
		return "", errors.New("ts or data.id is missing")
	}
	rest := "ts:" + ts + ";"
	if id := strings.TrimSpace(r.Header.Get("X-Request-Id")); id != "" {
		rest = "request-id:" + id + ";" + rest
	}
	// The SDK documents a lowercased data.id but signs it as received, so accept both.
	if !anyHexMatches(fields["v1"], sum(secret, "id:", dataID, ";", rest)) &&
		!anyHexMatches(fields["v1"], sum(secret, "id:", strings.ToLower(dataID), ";", rest)) {
		return "", stdwebhook.ErrSignature
	}
	body := parseBody(r.Body)
	if id := body.Data.ID.String(); id != "" && !strings.EqualFold(id, dataID) {
		return "", errors.New("data.id in the body differs from the signed one")
	}
	// The body ID is not signed either. Tying it to the signed resource keeps a captured
	// request from claiming the ID of someone else's event.
	if id := body.ID.String(); id != "" {
		return dataID + ":" + id, nil
	}
	return "", nil
}

// Asaas sends a shared token instead of a signature.
func verifyAsaas(secret string, r Request) (string, error) {
	got := sha256.Sum256([]byte(r.Header.Get("Asaas-Access-Token")))
	want := sha256.Sum256([]byte(secret))
	if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
		return "", errors.New("token does not match")
	}
	return parseBody(r.Body).ID.String(), nil
}

// flexID reads identifiers that providers send either as a string or as a number.
type flexID string

func (f *flexID) UnmarshalJSON(b []byte) error {
	b = bytes.TrimSpace(b)
	if len(b) == 0 || b[0] == '{' || b[0] == '[' || bytes.Equal(b, []byte("null")) {
		return nil
	}
	if b[0] == '"' {
		var s string
		if err := json.Unmarshal(b, &s); err != nil {
			return err
		}
		*f = flexID(s)
		return nil
	}
	*f = flexID(b)
	return nil
}

func (f flexID) String() string { return string(f) }

type payload struct {
	ID   flexID `json:"id"`
	Data struct {
		ID flexID `json:"id"`
	} `json:"data"`
}

func parseBody(body []byte) payload {
	var p payload
	if err := json.Unmarshal(body, &p); err != nil {
		// Keep what was decoded: "data" may legitimately have another type.
		return payload{ID: p.ID, Data: p.Data}
	}
	return p
}

// normalizeID keeps IDs storable: PostgreSQL text rejects NUL and invalid UTF-8, and
// B-tree entries have a size limit.
func normalizeID(id string) string {
	if len(id) > 255 || strings.ContainsRune(id, 0) || strings.ToValidUTF8(id, "") != id {
		h := sha256.Sum256([]byte(id))
		return "sha256:" + hex.EncodeToString(h[:])
	}
	return id
}

func parseFields(header string) map[string][]string {
	fields := map[string][]string{}
	for part := range strings.SplitSeq(header, ",") {
		if k, v, ok := strings.Cut(part, "="); ok {
			k = strings.ToLower(strings.TrimSpace(k))
			fields[k] = append(fields[k], strings.TrimSpace(v))
		}
	}
	return fields
}

func first(values []string) string {
	if len(values) == 0 {
		return ""
	}
	return values[0]
}

func sum(secret string, parts ...string) []byte {
	h := hmac.New(sha256.New, []byte(secret))
	for _, p := range parts {
		h.Write([]byte(p))
	}
	return h.Sum(nil)
}

func anyHexMatches(candidates []string, want []byte) bool {
	for _, c := range candidates {
		if got, err := hex.DecodeString(c); err == nil && hmac.Equal(got, want) {
			return true
		}
	}
	return false
}
