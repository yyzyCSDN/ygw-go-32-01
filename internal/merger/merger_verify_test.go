package merger

import (
	"testing"

	"indexmesh/internal/tombstone"
)

func TestConcurrentDeleteTombstoneSurvivesMerge(t *testing.T) {
	tombs := tombstone.New()
	m := &Merger{tombstones: tombs}
	before := tombs.Snapshot()

	// A deletion recorded while the merge is running must survive compaction.
	tombs.Mark("doc-a", 1)
	m.CompactTombstones(before)

	if !tombs.IsDeleted("doc-a") {
		t.Fatalf("concurrent delete was lost by merge compaction")
	}
}
