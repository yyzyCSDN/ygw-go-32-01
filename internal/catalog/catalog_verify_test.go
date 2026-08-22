package catalog

import (
	"testing"
	"time"

	"indexmesh/internal/model"
)

func TestCatalogNewerGenerationWins(t *testing.T) {
	cat := New()
	cat.Publish(model.NewSegment("seg-000001", 1, time.Now()))
	cat.Publish(model.NewSegment("seg-000002", 2, time.Now()))
	view := cat.View()
	if len(view) != 2 {
		t.Fatalf("expected 2 visible segments, got %d", len(view))
	}
	if view[0].Generation != 2 {
		t.Fatalf("newest segment must be served first, got generation %d", view[0].Generation)
	}
}
