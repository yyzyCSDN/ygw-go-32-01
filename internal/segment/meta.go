// Package segment implements the on-disk representation of inverted-index
// segments: metadata, byte streams and readers. A segment is immutable once
// sealed; the store is responsible for reference-counted lifecycle so
// searchers never touch files that were already removed.
package segment

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"

	"indexmesh/internal/model"
)

const metaName = "segment.json"

// MetaCodec serializes and deserializes SegmentMeta.
type MetaCodec struct{}

// Encode writes the metadata for a segment directory.
func (MetaCodec) Encode(dir string, meta model.SegmentMeta) error {
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return fmt.Errorf("segment: encode meta: %w", err)
	}
	return os.WriteFile(filepath.Join(dir, metaName), raw, 0o644)
}

// Decode reads the metadata of a segment directory.
func (MetaCodec) Decode(dir string) (model.SegmentMeta, error) {
	raw, err := os.ReadFile(filepath.Join(dir, metaName))
	if err != nil {
		return model.SegmentMeta{}, fmt.Errorf("segment: read meta: %w", err)
	}
	var meta model.SegmentMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return model.SegmentMeta{}, fmt.Errorf("segment: decode meta: %w", err)
	}
	return meta, nil
}
