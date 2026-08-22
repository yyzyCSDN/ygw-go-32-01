// Package snapshot captures and restores the visible index state. A snapshot
// records the published segments and their metadata; restore re-publishes
// segments that were written to disk before a restart.
package snapshot

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"indexmesh/internal/catalog"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
)

// SnapshotMeta is the persisted snapshot record.
type SnapshotMeta struct {
	Version    int64                `json:"version"`
	CapturedAt time.Time            `json:"captured_at"`
	Segments   []model.SegmentMeta  `json:"segments"`
	Deletes    map[string]int64     `json:"deletes,omitempty"`
}

// Snapshotter writes and restores snapshots.
type Snapshotter struct {
	store *segment.Store
	cat   *catalog.Catalog
	root  string
}

// New creates a snapshotter rooted at dir.
func New(store *segment.Store, cat *catalog.Catalog, dir string) *Snapshotter {
	return &Snapshotter{store: store, cat: cat, root: dir}
}

// Capture persists the current visible segments.
func (s *Snapshotter) Capture() (SnapshotMeta, error) {
	meta := SnapshotMeta{
		Version:    s.cat.Version(),
		CapturedAt: time.Now(),
		Deletes:    make(map[string]int64),
	}
	for _, seg := range s.cat.View() {
		segMeta, err := (segment.MetaCodec{}).Decode(s.store.Path(seg.ID))
		if err != nil {
			return SnapshotMeta{}, err
		}
		meta.Segments = append(meta.Segments, segMeta)
	}
	if err := os.MkdirAll(s.root, 0o755); err != nil {
		return SnapshotMeta{}, err
	}
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return SnapshotMeta{}, err
	}
	if err := os.WriteFile(filepath.Join(s.root, "snapshot.json"), raw, 0o644); err != nil {
		return SnapshotMeta{}, err
	}
	return meta, nil
}

// Restore re-publishes the segment directories found on disk. In-flight merge
// directories are excluded because they were never published.
func (s *Snapshotter) Restore() (SnapshotMeta, error) {
	raw, err := os.ReadFile(filepath.Join(s.root, "snapshot.json"))
	if err != nil {
		return SnapshotMeta{}, err
	}
	var meta SnapshotMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return SnapshotMeta{}, err
	}
	entries, err := os.ReadDir(s.store.Root())
	if err != nil {
		return SnapshotMeta{}, err
	}
	for _, entry := range entries {
		if !entry.IsDir() || strings.HasSuffix(entry.Name(), "-tmp") {
			continue
		}
		segMeta, err := (segment.MetaCodec{}).Decode(filepath.Join(s.store.Root(), entry.Name()))
		if err != nil {
			return SnapshotMeta{}, fmt.Errorf("snapshot: decode %s: %w", entry.Name(), err)
		}
		seg := model.NewSegment(segMeta.ID, segMeta.Generation, segMeta.CreatedAt)
		seg.State = model.SegmentSealed
		seg.DocCount = segMeta.DocCount
		seg.Bytes = segMeta.Bytes
		if err := s.store.Register(seg); err != nil {
			return SnapshotMeta{}, err
		}
		s.cat.Publish(seg)
	}
	return meta, nil
}
