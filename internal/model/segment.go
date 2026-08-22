package model

import "time"

// SegmentState describes the lifecycle of an index segment.
type SegmentState int

const (
	// SegmentWriting means the segment is still receiving documents.
	SegmentWriting SegmentState = iota
	// SegmentPublished means the segment is visible to queries.
	SegmentPublished
	// SegmentMerging means the segment is being folded into a new segment.
	SegmentMerging
	// SegmentSealed means the segment is immutable and no longer receives writes.
	SegmentSealed
	// SegmentDeleted means the segment files were removed.
	SegmentDeleted
)

func (s SegmentState) String() string {
	switch s {
	case SegmentWriting:
		return "writing"
	case SegmentPublished:
		return "published"
	case SegmentMerging:
		return "merging"
	case SegmentSealed:
		return "sealed"
	case SegmentDeleted:
		return "deleted"
	default:
		return "unknown"
	}
}

// Segment describes one inverted-index segment. The segment owns a stable
// generation number so the catalog can order segments by age; higher
// generations always win over lower generations for the same term.
type Segment struct {
	ID         string
	Generation int64
	DocCount   int
	State      SegmentState
	CreatedAt  time.Time
	Bytes      int64
	RefCount   int
}

// NewSegment creates a segment in writing state with the given identity.
func NewSegment(id string, generation int64, now time.Time) *Segment {
	return &Segment{ID: id, Generation: generation, State: SegmentWriting, CreatedAt: now}
}

// AddRef increments the reference counter. Callers must pair every AddRef
// with a Release.
func (s *Segment) AddRef() {
	s.RefCount++
}

// Release decrements the reference counter. The segment is safe to delete
// only when RefCount drops to zero and the state is sealed.
func (s *Segment) Release() {
	if s.RefCount > 0 {
		s.RefCount--
	}
}

// TermRef is a postings entry: a term occurrence inside one document.
type TermRef struct {
	DocID DocID
	Field string
	Pos   int
	Freq  int
}

// PostingList is the inverted index payload for one term inside a segment.
type PostingList struct {
	TermID uint32
	Refs   []TermRef
}

// SegmentMeta describes the on-disk metadata of a segment.
type SegmentMeta struct {
	ID         string
	Generation int64
	DocCount   int
	Bytes      int64
	TermCount  int
	CreatedAt  time.Time
}
