package searcher

import (
	"context"
	"testing"

	"indexmesh/internal/catalog"
	"indexmesh/internal/dictionary"
	"indexmesh/internal/indexer"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
	"indexmesh/internal/tokenizer"
	"indexmesh/internal/tombstone"
)

func TestTombstoneFiltersAllSegments(t *testing.T) {
	ctx := context.Background()
	store := segment.NewStore(t.TempDir())
	dict := dictionary.New()
	tok := tokenizer.New(2)
	cat := catalog.New()
	tombs := tombstone.New()
	ix := indexer.New(store, dict, tok)

	doc := &model.Document{ID: "doc-old"}
	doc.AddField("title", "alpha")
	doc.Raw = []byte("doc-old")
	if err := ix.Open(1); err != nil {
		t.Fatal(err)
	}
	if err := ix.Add(doc); err != nil {
		t.Fatal(err)
	}
	_, seg, err := ix.Seal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cat.Publish(seg)

	// The deletion is recorded against a newer generation than the segment
	// that still holds the document; the tombstone must win either way.
	tombs.Mark("doc-old", 2)

	srch := New(cat, store, tombs, dict)
	res, err := srch.Search(ctx, model.Query{Term: "alpha"})
	if err != nil {
		t.Fatal(err)
	}
	if res.Total != 0 {
		t.Fatalf("deleted document must not be returned from any segment, got %d", res.Total)
	}
}
