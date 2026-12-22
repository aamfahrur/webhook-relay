package delivery

import (
	"math/rand/v2"
	"time"
)

// backoff returns the delay after the given failed try, counted from 1. It
// doubles from base up to limit. Up to half is then taken off at random, so
// events that failed together do not all come back at the same moment.
func backoff(try int, base, limit time.Duration) time.Duration {
	d := min(base, limit)
	for i := 1; i < try && d < limit; i++ {
		if d > limit/2 { // doubling would pass the limit, or overflow
			d = limit
		} else {
			d *= 2
		}
	}
	return d - rand.N(d/2+1)
}
