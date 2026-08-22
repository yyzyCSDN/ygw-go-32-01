package ingest

import (
	"context"
	"sync"
	"testing"

	"indexmesh/internal/catalog"
	"indexmesh/internal/dictionary"
	"indexmesh/internal/indexer"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
	"indexmesh/internal/tokenizer"
)

// flipCtx reports cancellation on every Err() call after the first one, which
// deterministically cancels a batch in the middle of processing.
type flipCtx struct {
	context.Context
	mu    sync.Mutex
	calls int
}

func (c *flipCtx) Err() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if c.calls == 1 {
		return nil
	}
	return context.Canceled
}

func TestCancelledBatchSegmentNotPublished(t *testing.T) {
	store := segment.NewStore(t.TempDir())
	dict := dictionary.New()
	tok := tokenizer.New(2)
	cat := catalog.New()
	ix := indexer.New(store, dict, tok)
	pipeline := NewPipeline(ix, cat)
	ctx := &flipCtx{Context: context.Background()}

	docs := []*model.Document{
		{ID: "doc-1", Raw: []byte("one")},
		{ID: "doc-2", Raw: []byte("two")},
	}
	_, err := pipeline.Submit(ctx, cat.NextGeneration(), docs)
	if err == nil {
		t.Fatalf("cancelled batch must return an error")
	}
	if cat.Count() != 0 {
		t.Fatalf("cancelled batch published a partial segment, visible=%d", cat.Count())
	}
}
