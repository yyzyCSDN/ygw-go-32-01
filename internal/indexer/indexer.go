// Package indexer converts documents into sealed index segments. The indexer
// owns the current writing segment and the term dictionary; sealing a segment
// makes its postings visible through the catalog.
package indexer

import (
	"context"
	"fmt"
	"sync"
	"time"

	"indexmesh/internal/dictionary"
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
	"indexmesh/internal/tokenizer"
)

// Indexer writes documents into one open segment at a time.
type Indexer struct {
	mu        sync.Mutex
	store     *segment.Store
	dict      *dictionary.Dictionary
	tok       *tokenizer.Tokenizer
	writer    *segment.Writer
	openID    string
	openGen   int64
	openDocs  int
	docFields map[model.DocID][]model.Field
}

// New creates an indexer over the given store and dictionary.
func New(store *segment.Store, dict *dictionary.Dictionary, tok *tokenizer.Tokenizer) *Indexer {
	return &Indexer{
		store:     store,
		dict:      dict,
		tok:       tok,
		docFields: make(map[model.DocID][]model.Field),
	}
}

// Open starts a new writing segment with the given generation. The previous
// open segment must be sealed or drained first.
func (ix *Indexer) Open(generation int64) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.writer != nil {
		return fmt.Errorf("indexer: an open segment already exists")
	}
	id := fmt.Sprintf("seg-%06d", generation)
	seg, err := ix.store.Create(id, generation)
	if err != nil {
		return err
	}
	ix.writer = segment.NewWriter(ix.store.Path(id))
	ix.openID = seg.ID
	ix.openGen = generation
	ix.openDocs = 0
	ix.docFields = make(map[model.DocID][]model.Field)
	return nil
}

// Add tokenizes and buffers one document into the open segment.
func (ix *Indexer) Add(doc *model.Document) error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.writer == nil {
		return fmt.Errorf("indexer: no open segment")
	}
	byTerm := make(map[uint32]*model.PostingList)
	for _, field := range doc.Fields {
		for _, term := range ix.tok.Tokenize(field.Name, field.Value) {
			id := ix.dict.Add(term.Text)
			list, ok := byTerm[id]
			if !ok {
				list = &model.PostingList{TermID: id}
				byTerm[id] = list
			}
			list.Refs = append(list.Refs, model.TermRef{DocID: doc.ID, Field: field.Name, Pos: len(list.Refs)})
		}
	}
	for _, list := range byTerm {
		ix.writer.AddPosting(*list)
	}
	ix.writer.AddDoc(doc.ID, doc.Fields)
	ix.docFields[doc.ID] = doc.Fields
	ix.openDocs++
	return nil
}

// Seal flushes the open segment to disk and returns its metadata and the
// registered segment. A cancelled context aborts the seal so a cancelled
// batch can never publish a partial segment. The caller is responsible for
// publishing it to the catalog.
func (ix *Indexer) Seal(ctx context.Context) (model.SegmentMeta, *model.Segment, error) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.writer == nil {
		return model.SegmentMeta{}, nil, fmt.Errorf("indexer: no open segment")
	}
	if ctx.Err() != nil {
		return model.SegmentMeta{}, nil, ctx.Err()
	}
	meta := model.SegmentMeta{
		ID:         ix.openID,
		Generation: ix.openGen,
		DocCount:   ix.openDocs,
		CreatedAt:  time.Now(),
	}
	if err := ix.writer.Flush(meta); err != nil {
		return model.SegmentMeta{}, nil, err
	}
	if err := segment.ValidateFormat(ix.store.Path(ix.openID)); err != nil {
		return model.SegmentMeta{}, nil, err
	}
	if err := ix.store.Seal(ix.openID, meta); err != nil {
		return model.SegmentMeta{}, nil, err
	}
	seg, ok := ix.store.Get(ix.openID)
	if !ok {
		return model.SegmentMeta{}, nil, fmt.Errorf("indexer: segment %s missing after seal", ix.openID)
	}
	ix.writer = nil
	return meta, seg, nil
}

// ConsumeOpen drains the postings and documents buffered in the open segment
// and resets the open state. The merger uses it so in-flight writes survive a
// compaction: the returned postings and documents are folded into the merged
// segment, and the returned id identifies the now-empty open segment that the
// caller should remove. When there is no open segment nothing is drained.
func (ix *Indexer) ConsumeOpen() ([]model.PostingList, map[model.DocID][]model.Field, string, bool) {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.writer == nil {
		return nil, nil, "", false
	}
	postings := ix.writer.BufferPostings()
	docs := ix.docFields
	id := ix.openID
	ix.writer = nil
	ix.openID = ""
	ix.openGen = 0
	ix.openDocs = 0
	ix.docFields = make(map[model.DocID][]model.Field)
	return postings, docs, id, true
}

// Discard abandons the open segment without publishing it and removes its
// files from the store.
func (ix *Indexer) Discard() error {
	ix.mu.Lock()
	defer ix.mu.Unlock()
	if ix.writer == nil {
		return nil
	}
	id := ix.openID
	ix.writer = nil
	ix.openDocs = 0
	return ix.store.RemoveNow(id)
}
