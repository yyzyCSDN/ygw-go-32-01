// Package catalog is the visible segment table of the index. Segments are
// published after sealing, removed after merge, and served to searchers as
// ordered snapshots. The catalog also owns the generation counter.
package catalog

import (
	"sort"
	"sync"

	"indexmesh/internal/model"
)

// Catalog maintains the published segments.
type Catalog struct {
	mu       sync.Mutex
	nextGen  int64
	version  int64
	segments []*model.Segment
	listeners []func(int64)
}

// New creates an empty catalog.
func New() *Catalog {
	return &Catalog{nextGen: 1}
}

// NextGeneration reserves the next segment generation.
func (c *Catalog) NextGeneration() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	gen := c.nextGen
	c.nextGen++
	return gen
}

// Publish adds a sealed segment to the visible table.
func (c *Catalog) Publish(seg *model.Segment) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.segments = append(c.segments, seg)
	c.version++
	c.notifyLocked()
}

// Remove drops a segment from the visible table by id.
func (c *Catalog) Remove(id string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	kept := c.segments[:0]
	for _, seg := range c.segments {
		if seg.ID != id {
			kept = append(kept, seg)
		}
	}
	c.segments = kept
	c.version++
	c.notifyLocked()
}

// View returns a snapshot of the published segments ordered by generation,
// newest first, so a searcher that keeps the first hit per document returns
// the newest content.
func (c *Catalog) View() []*model.Segment {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]*model.Segment, 0, len(c.segments))
	for _, seg := range c.segments {
		cp := *seg
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Generation < out[j].Generation })
	return out
}

// Version returns a monotonically increasing counter bumped on every publish
// or removal.
func (c *Catalog) Version() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.version
}

// Count returns the number of visible segments.
func (c *Catalog) Count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.segments)
}

// Subscribe registers a listener invoked whenever the visible set changes.
// Searchers use it to drop stale cached views.
func (c *Catalog) Subscribe(listener func(int64)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.listeners = append(c.listeners, listener)
}

func (c *Catalog) notifyLocked() {
	for _, l := range c.listeners {
		l(c.version)
	}
}
