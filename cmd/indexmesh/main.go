// Command indexmesh starts a demo indexing service: it ingests documents,
// answers queries, deletes documents, merges segments, captures a snapshot
// and restores it, printing the metrics at the end.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"path/filepath"

	"indexmesh/internal/catalog"
	"indexmesh/internal/dictionary"
	"indexmesh/internal/indexer"
	"indexmesh/internal/ingest"
	"indexmesh/internal/merger"
	"indexmesh/internal/metric"
	"indexmesh/internal/model"
	"indexmesh/internal/searcher"
	"indexmesh/internal/segment"
	"indexmesh/internal/snapshot"
	"indexmesh/internal/tokenizer"
	"indexmesh/internal/tombstone"
	"indexmesh/internal/worker"
)

func main() {
	dataDir := flag.String("data", "index-data", "directory for segments and snapshots")
	flag.Parse()
	ctx := context.Background()

	store := segment.NewStore(filepath.Join(*dataDir, "segments"))
	dict := dictionary.New()
	tok := tokenizer.New(2)
	cat := catalog.New()
	tombs := tombstone.New()
	ix := indexer.New(store, dict, tok)
	defer ix.Close()
	pipeline := ingest.NewPipeline(ix, cat)
	mrg := merger.New(store, cat, ix, tombs)
	snap := snapshot.New(store, cat, filepath.Join(*dataDir, "snapshots"))
	metrics := metric.New()
	sch := worker.NewScheduler(pipeline, mrg, snap, metrics, 3)

	go sch.Run(ctx)
	sch.Submit(ingest.Batch{Name: "batch-1", Docs: sampleDocs("golang", "router", "cache")})
	sch.Submit(ingest.Batch{Name: "batch-2", Docs: sampleDocs("search", "segment", "merge")})
	sch.Submit(ingest.Batch{Name: "batch-3", Docs: sampleDocs("golang", "index", "query")})
	sch.Drain()
	<-sch.Done()

	// Simulate a dictionary hot reload; term ids stay stable across reloads.
	_ = dictionary.NewReloader(dict).Apply()

	srch := searcher.New(cat, store, tombs, dict)
	plan := searcher.BuildPlan(model.Query{Term: "golang", Limit: 10}, cat.Count())
	fmt.Printf("plan segments=%d fresh=%v\n", plan.Segments, plan.FreshView)
	res, err := srch.Search(ctx, model.Query{Term: "golang", Limit: 10})
	if err != nil {
		fmt.Fprintln(os.Stderr, "search:", err)
		os.Exit(1)
	}
	res.Hits = searcher.TopN(res.Hits, 10)
	_ = searcher.LoadFields(store, res.Hits)
	fmt.Printf("hits for golang: %d\n", res.Total)

	tombs.Mark("doc-golang-0", 1)
	tombs.Mark("doc-router-1", 2)

	if merger.ShouldRun(cat.Count(), 2) {
		mergePlan := merger.BuildPlan(cat.Count(), 0)
		fmt.Printf("merge plan sources=%d\n", mergePlan.Sources)
		if _, err := mrg.Merge(ctx); err != nil && err != merger.ErrNothingToMerge {
			fmt.Fprintln(os.Stderr, "merge:", err)
			os.Exit(1)
		}
	}
	srch.RefreshView()
	res2, err := srch.Search(ctx, model.Query{Term: "golang", Limit: 10})
	if err != nil {
		fmt.Fprintln(os.Stderr, "search after merge:", err)
		os.Exit(1)
	}
	fmt.Printf("hits after merge: %d\n", res2.Total)

	if _, err := snap.Capture(); err != nil {
		fmt.Fprintln(os.Stderr, "snapshot:", err)
		os.Exit(1)
	}
	recoveredCat := catalog.New()
	recoveredSnap := snapshot.New(store, recoveredCat, filepath.Join(*dataDir, "snapshots"))
	if _, err := recoveredSnap.Restore(); err != nil {
		fmt.Fprintln(os.Stderr, "restore:", err)
		os.Exit(1)
	}
	metrics.Add("searched", 2)
	batches, merges := sch.Stats()
	fmt.Printf("batches=%d merges=%d latency_avg=%dms fp=%d\n", batches, merges, sch.LatencyAvg(), sch.LastFingerprint())
	fmt.Print(metrics.Report())
	fmt.Printf("visible segments: %d, recovered: %d, tombstones: %d\n", cat.Count(), recoveredCat.Count(), tombs.Count())
}

func sampleDocs(terms ...string) []*model.Document {
	docs := make([]*model.Document, 0, len(terms))
	for i, term := range terms {
		id := fmt.Sprintf("doc-%s-%d", term, i)
		doc := &model.Document{ID: model.DocID(id)}
		doc.AddField("title", term+" service")
		doc.AddField("body", term+" request path")
		doc.Raw = []byte(term)
		docs = append(docs, doc)
	}
	return docs
}
