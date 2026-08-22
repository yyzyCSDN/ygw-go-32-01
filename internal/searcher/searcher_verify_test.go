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

func TestCancelledQueryReleasesSegmentRef(t *testing.T) {
	ctx := context.Background()
	store := segment.NewStore(t.TempDir())
	dict := dictionary.New()
	tok := tokenizer.New(2)
	cat := catalog.New()
	tombs := tombstone.New()
	ix := indexer.New(store, dict, tok)

	doc := &model.Document{ID: "doc-1", Raw: []byte("doc-1")}
	doc.AddField("title", "alpha")
	if err := ix.Open(cat.NextGeneration()); err != nil {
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

	srch := New(cat, store, tombs, dict)
	if _, err := srch.Search(ctx, model.Query{Term: "alpha"}); err != nil {
		t.Fatal(err)
	}
	live, ok := store.Get("seg-000001")
	if !ok {
		t.Fatal("segment missing after search")
	}
	if live.RefCount != 0 {
		t.Fatalf("segment reference leaked after query, refcount=%d", live.RefCount)
	}
}
