package segment

import "time"

// timeTime and timeNow exist so tests can substitute a clock without touching
// the store internals.
type timeTime = time.Time

var timeNow = time.Now
