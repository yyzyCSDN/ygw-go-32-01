// Package dictionary maps normalized term text to numeric ids. The dictionary
// is versioned: a new generation is created for every hot reload, and ids
// from different generations must never be mixed inside one query.
package dictionary

import (
	"sort"
	"sync"

	"indexmesh/internal/model"
)

// Dictionary assigns stable numeric ids to terms and keeps the current
// versioned snapshot for readers.
type Dictionary struct {
	mu       sync.RWMutex
	version  int64
	byText   map[string]uint32
	byID     map[uint32]string
	nextID   uint32
}

// New creates an empty dictionary with version zero.
func New() *Dictionary {
	return &Dictionary{
		byText: make(map[string]uint32),
		byID:   make(map[uint32]string),
	}
}

// Add registers a term and returns its id. Adding an existing term returns
// the existing id.
func (d *Dictionary) Add(text string) uint32 {
	d.mu.Lock()
	defer d.mu.Unlock()
	if id, ok := d.byText[text]; ok {
		return id
	}
	id := d.nextID
	d.nextID++
	d.byText[text] = id
	d.byID[id] = text
	return id
}

// Snapshot returns the current generation. The snapshot is immutable.
func (d *Dictionary) Snapshot() *model.DictGeneration {
	d.mu.RLock()
	defer d.mu.RUnlock()
	entries := make(map[string]uint32, len(d.byText))
	for text, id := range d.byText {
		entries[text] = id
	}
	return &model.DictGeneration{Version: d.version, Entries: entries}
}

// Publish freezes the current term set as a new generation. Future Add calls
// still mutate the mutable table, but readers holding an old snapshot keep
// seeing the old ids.
func (d *Dictionary) Publish() *model.DictGeneration {
	d.mu.Lock()
	defer d.mu.Unlock()
	d.version++
	texts := make([]string, 0, len(d.byText))
	for text := range d.byText {
		texts = append(texts, text)
	}
	sort.Strings(texts)
	entries := make(map[string]uint32, len(texts))
	renumbered := make(map[uint32]string, len(texts))
	for i, text := range texts {
		id := uint32(i)
		entries[text] = id
		renumbered[id] = text
	}
	d.byID = renumbered
	return &model.DictGeneration{Version: d.version, Entries: entries}
}

// Version returns the current version number.
func (d *Dictionary) Version() int64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.version
}

// Text resolves an id back to its term text.
func (d *Dictionary) Text(id uint32) (string, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	text, ok := d.byID[id]
	return text, ok
}
