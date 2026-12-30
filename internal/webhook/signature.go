// Package webhook checks signatures and reads events in the format of Stripe snapshot events.
package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strconv"
	"strings"
	"time"
)

var (
	ErrNoSignature  = errors.New("signature header is missing or malformed")
	ErrBadSignature = errors.New("signature does not match")
	ErrOldTimestamp = errors.New("signature timestamp is outside the allowed window")
)

// Sign builds a header "t=<unix>,v1=<hex hmac-sha256 of 't.body'>".
func Sign(secret string, at time.Time, body []byte) string {
	t := strconv.FormatInt(at.Unix(), 10)
	return "t=" + t + ",v1=" + hex.EncodeToString(mac(secret, t, body))
}

func mac(secret, t string, body []byte) []byte {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(t + "."))
	m.Write(body)
	return m.Sum(nil)
}

// Verify accepts the body if any secret matches any v1 value. Several secrets
// allow a secret to be rotated without losing deliveries.
func Verify(header string, body []byte, secrets []string, tolerance time.Duration, now time.Time) error {
	var t string
	var sigs [][]byte
	for _, part := range strings.Split(header, ",") {
		k, v, _ := strings.Cut(strings.TrimSpace(part), "=")
		switch k {
		case "t":
			t = v
		case "v1":
			if b, err := hex.DecodeString(v); err == nil {
				sigs = append(sigs, b)
			}
		}
	}
	unix, err := strconv.ParseInt(t, 10, 64)
	if err != nil || len(sigs) == 0 {
		return ErrNoSignature
	}
	matched := false
	for _, s := range secrets {
		want := mac(s, t, body)
		for _, got := range sigs {
			if hmac.Equal(want, got) {
				matched = true
			}
		}
	}
	if !matched {
		return ErrBadSignature
	}
	if age := now.Unix() - unix; age > int64(tolerance.Seconds()) || age < -int64(tolerance.Seconds()) {
		return ErrOldTimestamp
	}
	return nil
}
