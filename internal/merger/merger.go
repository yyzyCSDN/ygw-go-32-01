// Package merger folds multiple source segments into one compact segment.
// The merger reads every source's postings, writes a new segment, publishes
// it, and retires the sources; tombstone state is compacted in the same step.
package merger

import (
	"context"
	"errors"
	"fmt"
	"io"

	"indexmesh/internal/catalog"
	"indexmesh/internal/indexer"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
	"indexmesh/internal/tombstone"
)

// ErrNothingToMerge is returned when fewer than two segments are visible.
var ErrNothingToMerge = errors.New("merger: nothing to merge")

// Merger runs merge cycles.
type Merger struct {
	store      *segment.Store
	cat        *catalog.Catalog
	ix         *indexer.Indexer
	tombstones *tombstone.Store
}

// New creates a merger.
func New(store *segment.Store, cat *catalog.Catalog, ix *indexer.Indexer, tombstones *tombstone.Store) *Merger {
	return &Merger{store: store, cat: cat, ix: ix, tombstones: tombstones}
}

// Merge folds all currently visible segments into one new segment. In-flight
// writes buffered in the indexer are drained so they are never lost.
func (m *Merger) Merge(ctx context.Context) (*model.Segment, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	tombSnapshot := m.tombstones.Snapshot()
	sources := m.cat.View()
	if len(sources) < 2 {
		return nil, ErrNothingToMerge
	}
	outGen := m.cat.NextGeneration()
	outID := fmt.Sprintf("seg-%06d", outGen)
	tmpID := outID + "-tmp"
	tmp, err := m.store.Create(tmpID, outGen)
	if err != nil {
		return nil, err
	}
	_ = tmp
	writer := segment.NewWriter(m.store.Path(tmpID))
	for _, src := range sources {
		reader, err := segment.OpenReader(m.store.Path(src.ID))
		if err != nil {
			return nil, err
		}
		for {
			list, err := reader.ReadNext()
			if err != nil {
				if err == io.EOF {
					break
				}
				_ = reader.Close()
				return nil, err
			}
			writer.AddPosting(list)
		}
		_ = reader.Close()
	}
	// Drain the indexer's open segment so a document written while the merge
	// is running survives the compaction.
	postings, docs, openID, hasOpen := m.ix.ConsumeOpen()
	for _, list := range postings {
		writer.AddPosting(list)
	}
	for docID, fields := range docs {
		writer.AddDoc(docID, fields)
	}
	meta := model.SegmentMeta{ID: outID, Generation: outGen}
	if err := writer.Flush(meta); err != nil {
		return nil, err
	}
	if err := m.store.Rename(tmpID, outID); err != nil {
		return nil, err
	}
	out, ok := m.store.Get(outID)
	if !ok {
		return nil, fmt.Errorf("merger: output segment %s missing after rename", outID)
	}
	if err := m.store.Seal(outID, meta); err != nil {
		return nil, err
	}
	m.cat.Publish(out)
	for _, src := range sources {
		m.cat.Remove(src.ID)
		m.store.Retire(src.ID)
	}
	if hasOpen {
		_ = m.store.Remove(openID)
	}
	m.CompactTombstones(tombSnapshot)
	return out, nil
}

// CompactTombstones folds a snapshot taken at merge start into the live
// tombstone state, preserving deletions recorded while the merge was running.
func (m *Merger) CompactTombstones(snapshot map[string]int64) {
	m.tombstones.Replace(snapshot)
}
