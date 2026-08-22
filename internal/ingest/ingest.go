// Package ingest drives batch document ingestion: documents are handed to the
// indexer one at a time and the sealed segment is published to the catalog
// only after the whole batch is processed.
package ingest

import (
	"context"

	"indexmesh/internal/catalog"
	"indexmesh/internal/indexer"
	"indexmesh/internal/model"
)

// Pipeline ingests batches of documents.
type Pipeline struct {
	ix  *indexer.Indexer
	cat *catalog.Catalog
}

// NewPipeline creates an ingestion pipeline.
func NewPipeline(ix *indexer.Indexer, cat *catalog.Catalog) *Pipeline {
	return &Pipeline{ix: ix, cat: cat}
}

// Submit processes one batch. When the batch finishes, the segment is sealed
// and published; a cancelled batch must never become visible to queries.
func (p *Pipeline) Submit(ctx context.Context, generation int64, docs []*model.Document) (uint64, error) {
	if ctx.Err() != nil {
		return 0, ctx.Err()
	}
	if err := p.ix.Open(generation); err != nil {
		return 0, err
	}
	var fingerprint uint64
	for _, doc := range docs {
		if err := p.ix.Add(doc); err != nil {
			_ = p.ix.Discard()
			return 0, err
		}
		fingerprint += doc.Fingerprint()
	}
	if ctx.Err() != nil {
		_ = p.ix.Discard()
		return 0, ctx.Err()
	}
	meta, seg, err := p.ix.Seal(ctx)
	if err != nil {
		_ = p.ix.Discard()
		return 0, err
	}
	_ = meta
	p.cat.Publish(seg)
	return fingerprint, nil
}
