package segment

import (
	"testing"

	"indexmesh/internal/model"
)

func TestSegmentKeepsReferenceWhileQuerying(t *testing.T) {
	store := NewStore(t.TempDir())
	seg, err := store.Create("seg-000001", 1)
	if err != nil {
		t.Fatal(err)
	}
	w := NewWriter(store.Path(seg.ID))
	w.AddPosting(model.PostingList{TermID: 7, Refs: []model.TermRef{{DocID: "doc-1"}}})
	w.AddDoc("doc-1", nil)
	meta := model.SegmentMeta{ID: seg.ID, Generation: 1}
	if err := w.Flush(meta); err != nil {
		t.Fatal(err)
	}
	if err := store.Seal(seg.ID, meta); err != nil {
		t.Fatal(err)
	}

	// A query holds a reference while the merger removes the segment from the
	// catalog; the files must survive until the last reader is done.
	if _, err := store.Acquire(seg.ID); err != nil {
		t.Fatal(err)
	}
	if err := store.Remove(seg.ID); err != nil {
		t.Fatal(err)
	}
	r, err := OpenReader(store.Path(seg.ID))
	if err != nil {
		t.Fatalf("reader must keep working while the segment is referenced: %v", err)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	store.ReleaseRef(seg.ID)
	if _, ok := store.Get(seg.ID); ok {
		t.Fatalf("segment must be removed after the last reference is released")
	}
}
