package segment

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"indexmesh/internal/model"
)

// ReadDocFields loads the stored fields of one document from a segment
// directory. The document must exist in the segment.
func ReadDocFields(dir string, docID model.DocID) ([]model.Field, error) {
	f, err := os.Open(filepath.Join(dir, "docs.bin"))
	if err != nil {
		return nil, fmt.Errorf("segment: open docs: %w", err)
	}
	defer f.Close()
	target := []byte(docID)
	for {
		var header [8]byte
		if _, err := io.ReadFull(f, header[:]); err != nil {
			return nil, fmt.Errorf("segment: document %s not found: %w", docID, err)
		}
		idLen := int(binary.LittleEndian.Uint32(header[0:4]))
		rawLen := int(binary.LittleEndian.Uint32(header[4:8]))
		id := make([]byte, idLen)
		if _, err := io.ReadFull(f, id); err != nil {
			return nil, err
		}
		raw := make([]byte, rawLen)
		if _, err := io.ReadFull(f, raw); err != nil {
			return nil, err
		}
		if string(id) == string(target) {
			var fields []model.Field
			if err := json.Unmarshal(raw, &fields); err != nil {
				return nil, err
			}
			return fields, nil
		}
	}
}
