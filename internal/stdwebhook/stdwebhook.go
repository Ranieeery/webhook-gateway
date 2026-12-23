// Package stdwebhook signs and verifies messages following the symmetric scheme of
// the Standard Webhooks 1.0.0 specification. The gateway accepts it from producers and
// uses it to sign everything it delivers.
package stdwebhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/Ranieeery/webhook-gateway/internal/secretbox"
)

const (
	HeaderID        = "Webhook-Id"
	HeaderTimestamp = "Webhook-Timestamp"
	HeaderSignature = "Webhook-Signature"

	secretPrefix = "whsec_"
	minKeyBytes  = 24
	maxKeyBytes  = 64
)

var (
	ErrSecret    = errors.New("secret must be whsec_ followed by 24 to 64 bytes in base64")
	ErrSignature = errors.New("signature does not match")
	ErrTimestamp = errors.New("timestamp is missing or outside the tolerance")
)

func NewSecret() string {
	return secretPrefix + base64.StdEncoding.EncodeToString(secretbox.RandomBytes(32))
}

func ParseSecret(secret string) ([]byte, error) {
	encoded, ok := strings.CutPrefix(secret, secretPrefix)
	if !ok {
		return nil, ErrSecret
	}
	key, err := base64.StdEncoding.DecodeString(encoded)
	if err != nil || len(key) < minKeyBytes || len(key) > maxKeyBytes {
		return nil, ErrSecret
	}
	return key, nil
}

// Sign returns the value of the webhook-signature header.
func Sign(key []byte, id string, ts time.Time, body []byte) string {
	return "v1," + base64.StdEncoding.EncodeToString(mac(key, id, strconv.FormatInt(ts.Unix(), 10), body))
}

// Verify accepts the message when any of the v1 signatures matches, so that producers
// can rotate secrets.
func Verify(key []byte, id, timestamp, signatures string, body []byte, now time.Time, tolerance time.Duration) error {
	sec, err := strconv.ParseInt(timestamp, 10, 64)
	if err != nil || now.Sub(time.Unix(sec, 0)).Abs() > tolerance {
		return ErrTimestamp
	}
	if id == "" {
		return ErrSignature
	}
	want := mac(key, id, timestamp, body)
	for candidate := range strings.FieldsSeq(signatures) {
		encoded, ok := strings.CutPrefix(candidate, "v1,")
		if !ok {
			continue
		}
		if got, err := base64.StdEncoding.DecodeString(encoded); err == nil && hmac.Equal(got, want) {
			return nil
		}
	}
	return ErrSignature
}

func mac(key []byte, id, timestamp string, body []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(id + "." + timestamp + "."))
	h.Write(body)
	return h.Sum(nil)
}
