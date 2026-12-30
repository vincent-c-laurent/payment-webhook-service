package worker

import (
	"testing"
	"time"
)

func TestBackoffDoublesAndStopsAtMax(t *testing.T) {
	want := []time.Duration{2, 4, 8, 16, 32, 60, 60}
	for i, w := range want {
		w *= time.Second
		for range 200 {
			if d := Backoff(i+1, 2*time.Second, time.Minute); d < w/2 || d > w {
				t.Fatalf("attempt %d: %s is outside %s to %s", i+1, d, w/2, w)
			}
		}
	}
	if d := Backoff(1000, 2*time.Second, time.Minute); d > time.Minute {
		t.Fatal(d)
	}
}
