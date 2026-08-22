package metric

import "sync"

// Histogram tracks integer samples for latency-like observations.
type Histogram struct {
	mu    sync.Mutex
	items []int64
}

// Observe adds one sample.
func (h *Histogram) Observe(v int64) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.items = append(h.items, v)
}

// Average returns the mean of the samples, or zero when empty.
func (h *Histogram) Average() int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	if len(h.items) == 0 {
		return 0
	}
	var total int64
	for _, v := range h.items {
		total += v
	}
	return total / int64(len(h.items))
}
