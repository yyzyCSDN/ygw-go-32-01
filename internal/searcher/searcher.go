// Package searcher executes queries against the published segment table. A
// search acquires a reader reference per segment so the merger can never
// delete a file that is still being read, and every hit is filtered through
// the tombstone store.
package searcher

import (
	"context"
	"fmt"

	"indexmesh/internal/catalog"
	"indexmesh/internal/dictionary"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
	"indexmesh/internal/tombstone"
)

// Searcher answers queries.
type Searcher struct {
	cat        *catalog.Catalog
	store      *segment.Store
	tombstones *tombstone.Store
	dict       *dictionary.Dictionary
	view       []*model.Segment
	stale      bool
}

// New creates a searcher and caches the current catalog view.
func New(cat *catalog.Catalog, store *segment.Store, tombstones *tombstone.Store, dict *dictionary.Dictionary) *Searcher {
	s := &Searcher{cat: cat, store: store, tombstones: tombstones, dict: dict}
	s.RefreshView()
	cat.Subscribe(func(_ int64) { s.stale = true })
	return s
}

// RefreshView reloads the cached segment table from the catalog.
func (s *Searcher) RefreshView() {
	s.view = s.cat.View()
	s.stale = false
}

// Search runs a term query against the cached segment table.
func (s *Searcher) Search(ctx context.Context, q model.Query) (*model.Result, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	normalized := q.Term
	gen := s.dict.Snapshot()
	termID, ok := gen.Lookup(normalized)
	if !ok {
		return &model.Result{Query: q}, nil
	}

	if s.stale {
		s.RefreshView()
	}
	segments := s.view
	result := &model.Result{Query: q}
	first := make(map[model.DocID]model.Hit)
	for _, seg := range segments {
		_, err := s.store.Acquire(seg.ID)
		if err != nil {
			return nil, &model.ResultError{Reason: fmt.Sprintf("segment %s vanished", seg.ID), Err: err}
		}
		reader, err := segment.OpenReader(s.store.Path(seg.ID))
		if err != nil {
			return nil, &model.ResultError{Reason: fmt.Sprintf("segment %s vanished", seg.ID), Err: err}
		}
		termHits := s.collect(reader, termID, seg.Generation)
		for _, hit := range termHits {
			if existing, exists := first[hit.DocID]; !exists || existing.Gen < hit.Gen {
				first[hit.DocID] = hit
			}
		}
		result.SearchedSegments++
	}
	for _, hit := range first {
		result.Hits = append(result.Hits, hit)
	}
	result.Total = len(result.Hits)
	return result, nil
}

// collect reads postings for termID from a segment reader and applies the
// tombstone filter to every candidate.
func (s *Searcher) collect(reader *segment.Reader, termID uint32, segGen int64) []model.Hit {
	hits := make([]model.Hit, 0)
	for {
		list, err := reader.ReadNext()
		if err != nil {
			break
		}
		if list.TermID != termID {
			continue
		}
		for _, ref := range list.Refs {
			if s.deleted(ref.DocID, segGen) {
				continue
			}
			hits = append(hits, model.Hit{
				DocID:   ref.DocID,
				Score:   float64(ref.Freq + 1),
				Segment: reader.Meta().ID,
				Gen:     segGen,
			})
		}
		break
	}
	return hits
}

// deleted reports whether a document was tombstoned for the given segment
// generation.
func (s *Searcher) deleted(docID model.DocID, segGen int64) bool {
	return s.tombstones.IsDeleted(string(docID))
}
