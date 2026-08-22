// Package metric collects simple counters for the indexing pipeline.
package metric

import (
	"fmt"
	"sort"
	"strings"
	"sync"
)

// Registry is a concurrency-safe counter set.
type Registry struct {
	mu   sync.Mutex
	vals map[string]int64
}

// New creates an empty registry.
func New() *Registry {
	return &Registry{vals: make(map[string]int64)}
}

// Inc increments a counter.
func (r *Registry) Inc(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vals[name]++
}

// Add adds delta to a counter.
func (r *Registry) Add(name string, delta int64) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.vals[name] += delta
}

// Get returns a counter value.
func (r *Registry) Get(name string) int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.vals[name]
}

// Snapshot returns a copy of all counters.
func (r *Registry) Snapshot() map[string]int64 {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make(map[string]int64, len(r.vals))
	for k, v := range r.vals {
		out[k] = v
	}
	return out
}

// Report renders the counters as a sorted text table.
func (r *Registry) Report() string {
	snap := r.Snapshot()
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	for _, k := range keys {
		fmt.Fprintf(&b, "%s=%d\n", k, snap[k])
	}
	return b.String()
}
