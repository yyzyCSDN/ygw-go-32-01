// Package tombstone records deleted documents. A deletion is global: once a
// document id is marked, no segment may return it, regardless of the segment
// generation the deletion was recorded against.
package tombstone

import "sync"

// Store keeps the set of deleted document ids.
type Store struct {
	mu      sync.Mutex
	deleted map[string]int64
}

// New creates an empty tombstone store.
func New() *Store {
	return &Store{deleted: make(map[string]int64)}
}

// Mark records a deletion. gen is the generation of the newest segment at
// deletion time and is kept for merge bookkeeping.
func (s *Store) Mark(docID string, gen int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted[docID] = gen
}

// Generation returns the generation recorded for a deleted document.
func (s *Store) Generation(docID string) (int64, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gen, ok := s.deleted[docID]
	return gen, ok
}

// IsDeleted reports whether a document id was deleted.
func (s *Store) IsDeleted(docID string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, ok := s.deleted[docID]
	return ok
}

// Snapshot returns a copy of the deleted set.
func (s *Store) Snapshot() map[string]int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]int64, len(s.deleted))
	for id, gen := range s.deleted {
		out[id] = gen
	}
	return out
}

// Replace swaps the whole deleted set. It is used by the merger to compact
// tombstone state after folding source segments.
func (s *Store) Replace(snapshot map[string]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = snapshot
}

// Merge folds an earlier snapshot into the live set. Records that were added
// after the snapshot (for example during a merge) are kept.
func (s *Store) Merge(snapshot map[string]int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, gen := range snapshot {
		if _, ok := s.deleted[id]; !ok {
			s.deleted[id] = gen
		}
	}
}

// Count returns the number of tombstones.
func (s *Store) Count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.deleted)
}
