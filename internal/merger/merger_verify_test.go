package merger

import (
	"context"
	"testing"

	"indexmesh/internal/catalog"
	"indexmesh/internal/dictionary"
	"indexmesh/internal/indexer"
	"indexmesh/internal/model"
	"indexmesh/internal/searcher"
	"indexmesh/internal/segment"
	"indexmesh/internal/tokenizer"
	"indexmesh/internal/tombstone"
)

func ingestOne(t *testing.T, ctx context.Context, ix *indexer.Indexer, cat *catalog.Catalog, gen int64, id, term string) {
	t.Helper()
	doc := &model.Document{ID: model.DocID(id)}
	doc.AddField("title", term)
	doc.Raw = []byte(id)
	if err := ix.Open(gen); err != nil {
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
}

func TestMergeKeepsInFlightWrite(t *testing.T) {
	ctx := context.Background()
	store := segment.NewStore(t.TempDir())
	dict := dictionary.New()
	tok := tokenizer.New(2)
	cat := catalog.New()
	tombs := tombstone.New()
	ix := indexer.New(store, dict, tok)
	m := New(store, cat, ix, tombs)

	ingestOne(t, ctx, ix, cat, cat.NextGeneration(), "doc-a", "alpha")
	ingestOne(t, ctx, ix, cat, cat.NextGeneration(), "doc-b", "beta")

	// A document is buffered in the open segment while the merge starts.
	if err := ix.Open(cat.NextGeneration()); err != nil {
		t.Fatal(err)
	}
	inflight := &model.Document{ID: "doc-x", Raw: []byte("doc-x")}
	inflight.AddField("title", "alpha")
	if err := ix.Add(inflight); err != nil {
		t.Fatal(err)
	}

	if _, err := m.Merge(ctx); err != nil {
		t.Fatal(err)
	}
	srch := searcher.New(cat, store, tombs, dict)
	res, err := srch.Search(ctx, model.Query{Term: "alpha"})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range res.Hits {
		if h.DocID == "doc-x" {
			return
		}
	}
	t.Fatalf("in-flight write doc-x was lost by the merge, hits=%+v", res.Hits)
}
