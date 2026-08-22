package ingest

import "indexmesh/internal/model"

// Batch is a named group of documents submitted together.
type Batch struct {
	Name string
	Docs []*model.Document
}

// Size returns the number of documents in the batch.
func (b *Batch) Size() int {
	return len(b.Docs)
}
