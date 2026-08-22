package segment

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"

	"indexmesh/internal/model"
)

// Writer buffers postings and document payloads and flushes them into a
// segment directory in the on-disk format understood by Reader.
type Writer struct {
	dir      string
	postings map[uint32]*model.PostingList
	docs     map[model.DocID][]model.Field
}

// NewWriter creates a writer targeting a segment directory.
func NewWriter(dir string) *Writer {
	return &Writer{
		dir:      dir,
		postings: make(map[uint32]*model.PostingList),
		docs:     make(map[model.DocID][]model.Field),
	}
}

// AddPosting buffers one term postings list. Lists for the same term are
// merged.
func (w *Writer) AddPosting(list model.PostingList) {
	existing, ok := w.postings[list.TermID]
	if !ok {
		cp := list
		cp.Refs = append([]model.TermRef(nil), list.Refs...)
		w.postings[list.TermID] = &cp
		return
	}
	existing.Refs = append(existing.Refs, list.Refs...)
}

// AddDoc stores the searchable fields of a document.
func (w *Writer) AddDoc(docID model.DocID, fields []model.Field) {
	w.docs[docID] = append([]model.Field(nil), fields...)
}

// BufferPostings returns a copy of the buffered postings; used by the merger
// to fold in-flight writes into a merged segment.
func (w *Writer) BufferPostings() []model.PostingList {
	out := make([]model.PostingList, 0, len(w.postings))
	for _, list := range w.postings {
		cp := *list
		cp.Refs = append([]model.TermRef(nil), list.Refs...)
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].TermID < out[j].TermID })
	return out
}

// Flush writes postings, documents and metadata to the segment directory.
func (w *Writer) Flush(meta model.SegmentMeta) error {
	if err := w.writePostings(); err != nil {
		return err
	}
	if err := w.writeDocs(); err != nil {
		return err
	}
	meta.TermCount = len(w.postings)
	meta.DocCount = len(w.docs)
	meta.Bytes = fileSize(w.dir)
	return (MetaCodec{}).Encode(w.dir, meta)
}

func (w *Writer) writePostings() error {
	path := filepath.Join(w.dir, postingsName)
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	ids := make([]uint32, 0, len(w.postings))
	for id := range w.postings {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	var header [8]byte
	for _, id := range ids {
		list := w.postings[id]
		binary.LittleEndian.PutUint32(header[0:4], id)
		binary.LittleEndian.PutUint32(header[4:8], uint32(len(list.Refs)))
		if _, err := f.Write(header[:]); err != nil {
			return err
		}
		for _, ref := range list.Refs {
			docID := []byte(ref.DocID)
			var refHeader [8]byte
			binary.LittleEndian.PutUint32(refHeader[0:4], uint32(len(docID)))
			binary.LittleEndian.PutUint32(refHeader[4:8], uint32(ref.Pos))
			if _, err := f.Write(refHeader[:]); err != nil {
				return err
			}
			if _, err := f.Write(docID); err != nil {
				return err
			}
		}
	}
	return nil
}

func (w *Writer) writeDocs() error {
	path := filepath.Join(w.dir, "docs.bin")
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	ids := make([]model.DocID, 0, len(w.docs))
	for id := range w.docs {
		ids = append(ids, id)
	}
	sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
	for _, id := range ids {
		raw, err := json.Marshal(w.docs[id])
		if err != nil {
			return err
		}
		idBytes := []byte(id)
		var header [8]byte
		binary.LittleEndian.PutUint32(header[0:4], uint32(len(idBytes)))
		binary.LittleEndian.PutUint32(header[4:8], uint32(len(raw)))
		if _, err := f.Write(header[:]); err != nil {
			return err
		}
		if _, err := f.Write(idBytes); err != nil {
			return err
		}
		if _, err := f.Write(raw); err != nil {
			return err
		}
	}
	return nil
}

func fileSize(dir string) int64 {
	var total int64
	_ = filepath.WalkDir(dir, func(_ string, d os.DirEntry, err error) error {
		if err == nil && !d.IsDir() {
			if info, err := d.Info(); err == nil {
				total += info.Size()
			}
		}
		return nil
	})
	return total
}

// ValidateFormat re-opens the freshly written segment to verify the writer
// and reader agree on the binary layout.
func ValidateFormat(dir string) error {
	r, err := OpenReader(dir)
	if err != nil {
		return fmt.Errorf("segment: validate open: %w", err)
	}
	defer r.Close()
	for {
		list, err := r.ReadNext()
		if err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}
			return fmt.Errorf("segment: validate read: %w", err)
		}
		_ = list
	}
}
