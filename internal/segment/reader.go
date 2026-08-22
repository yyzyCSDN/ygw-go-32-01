package segment

import (
	"bufio"
	"encoding/binary"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"indexmesh/internal/model"
)

const postingsName = "postings.bin"

// Reader reads the postings of one sealed segment from disk.
type Reader struct {
	meta model.SegmentMeta
	f    *os.File
	br   *bufio.Reader
}

// OpenReader opens a segment directory for reading.
func OpenReader(dir string) (*Reader, error) {
	codec := MetaCodec{}
	meta, err := codec.Decode(dir)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(filepath.Join(dir, postingsName))
	if err != nil {
		return nil, fmt.Errorf("segment: open postings: %w", err)
	}
	return &Reader{meta: meta, f: f, br: bufio.NewReader(f)}, nil
}

// Meta returns the segment metadata.
func (r *Reader) Meta() model.SegmentMeta {
	return r.meta
}

// ReadNext reads the next posting list. io.EOF means the stream ended.
func (r *Reader) ReadNext() (model.PostingList, error) {
	var header [8]byte
	if _, err := io.ReadFull(r.br, header[:]); err != nil {
		return model.PostingList{}, err
	}
	termID := binary.LittleEndian.Uint32(header[0:4])
	refs := int(binary.LittleEndian.Uint32(header[4:8]))
	list := model.PostingList{TermID: termID, Refs: make([]model.TermRef, 0, refs)}
	for i := 0; i < refs; i++ {
		var docLen [8]byte
		if _, err := io.ReadFull(r.br, docLen[:]); err != nil {
			return model.PostingList{}, err
		}
		docIDLen := int(binary.LittleEndian.Uint32(docLen[0:4]))
		pos := int(binary.LittleEndian.Uint32(docLen[4:8]))
		name := make([]byte, docIDLen)
		if _, err := io.ReadFull(r.br, name); err != nil {
			return model.PostingList{}, err
		}
		list.Refs = append(list.Refs, model.TermRef{DocID: model.DocID(name), Pos: pos, Freq: 1})
	}
	return list, nil
}

// Close closes the underlying file.
func (r *Reader) Close() error {
	if r.f != nil {
		return r.f.Close()
	}
	return nil
}
