package webhook

import (
	"testing"
	"time"
)

func TestSignMatchesIndependentValue(t *testing.T) {
	// printf '1700000000.{"id":"evt_1"}' | openssl dgst -sha256 -hmac whsec_test
	want := "t=1700000000,v1=c89214b5b5da833daed6f0b8c5bb6bd58cea9022bd80ccc78230f3942d632925"
	if got := Sign("whsec_test", time.Unix(1700000000, 0), []byte(`{"id":"evt_1"}`)); got != want {
		t.Fatalf("got %s", got)
	}
}

func TestVerify(t *testing.T) {
	now := time.Unix(1700000000, 0)
	body := []byte(`{"id":"evt_1"}`)
	good := Sign("new", now, body)
	for name, c := range map[string]struct {
		header string
		body   string
		want   error
	}{
		"good":              {good, string(body), nil},
		"older secret":      {Sign("old", now, body), string(body), nil},
		"second v1 matches": {good[:13] + ",v1=00ff" + good[12:], string(body), nil},
		"changed body":      {good, `{"id":"evt_2"}`, ErrBadSignature},
		"wrong secret":      {Sign("other", now, body), string(body), ErrBadSignature},
		"empty":             {"", string(body), ErrNoSignature},
		"no v1":             {"t=1700000000", string(body), ErrNoSignature},
		"not hex":           {"t=1700000000,v1=zz", string(body), ErrNoSignature},
		"changed time":      {"t=1700000001" + good[12:], string(body), ErrBadSignature},
		"at the limit":      {Sign("new", now.Add(-5*time.Minute), body), string(body), nil},
		"too old":           {Sign("new", now.Add(-5*time.Minute-time.Second), body), string(body), ErrOldTimestamp},
		"from the future":   {Sign("new", now.Add(6*time.Minute), body), string(body), ErrOldTimestamp},
	} {
		if got := Verify(c.header, []byte(c.body), []string{"new", "old"}, 5*time.Minute, now); got != c.want {
			t.Errorf("%s: got %v, want %v", name, got, c.want)
		}
	}
}
