package delivery

import (
	"math"
	"testing"
	"time"
)

func TestBackoff(t *testing.T) {
	const s = time.Second
	tests := []struct {
		try         int
		base, limit time.Duration
		full        time.Duration
	}{
		{1, 5 * s, time.Hour, 5 * s},
		{2, 5 * s, time.Hour, 10 * s},
		{5, 5 * s, time.Hour, 80 * s},
		{11, 5 * s, time.Hour, time.Hour},
		{1, 2 * s, s, s},
		{1000, 5 * s, math.MaxInt64, math.MaxInt64}, // must not overflow
		{1, 1, s, 1},                                // must never reach 0, which means give up
	}
	for _, tt := range tests {
		for range 200 {
			if d := backoff(tt.try, tt.base, tt.limit); d > tt.full || d < tt.full/2 || d <= 0 {
				t.Fatalf("backoff(%d, %v, %v) = %v, want between half of %v and all of it", tt.try, tt.base, tt.limit, d, tt.full)
			}
		}
	}
}
