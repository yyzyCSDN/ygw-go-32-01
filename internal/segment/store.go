package segment

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"indexmesh/internal/model"
)

// Store owns the segment directories on disk and the reference-counted live
// set. A segment file is removed only after every reader released its
// reference and the segment is sealed.
type Store struct {
	mu       sync.Mutex
	root     string
	codec    MetaCodec
	segments map[string]*model.Segment
	retired  map[string]bool
}

// NewStore opens the segment store rooted at dir.
func NewStore(dir string) *Store {
	return &Store{
		root:     dir,
		segments: make(map[string]*model.Segment),
		retired:  make(map[string]bool),
	}
}

// Create allocates a new writing segment and its directory.
func (s *Store) Create(id string, generation int64) (*model.Segment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.segments[id]; ok {
		return nil, fmt.Errorf("segment: %s already exists", id)
	}
	dir := s.dir(id)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	seg := model.NewSegment(id, generation, s.now())
	s.segments[id] = seg
	return seg, nil
}

// Get returns a live segment by id without changing its reference count.
func (s *Store) Get(id string) (*model.Segment, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	return seg, ok
}

// Acquire adds a reader reference to a segment. The caller must release it
// with ReleaseRef. Acquire fails when the segment was deleted.
func (s *Store) Acquire(id string) (*model.Segment, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	if !ok || seg.State == model.SegmentDeleted {
		return nil, fmt.Errorf("segment: %s is not available", id)
	}
	seg.AddRef()
	return seg, nil
}

// AcquireReader opens a segment for reading and pins it until the returned
// release function is called. The release function closes the reader and
// drops the reference exactly once.
func (s *Store) AcquireReader(id string) (*Reader, func(), error) {
	if _, err := s.Acquire(id); err != nil {
		return nil, nil, err
	}
	reader, err := OpenReader(s.Path(id))
	if err != nil {
		s.ReleaseRef(id)
		return nil, nil, err
	}
	var once sync.Once
	release := func() {
		once.Do(func() {
			_ = reader.Close()
			s.ReleaseRef(id)
		})
	}
	return reader, release, nil
}

// ReleaseRef drops a reader reference. When the segment is sealed and the
// reference count hits zero, the on-disk files are removed.
func (s *Store) ReleaseRef(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	if !ok {
		return
	}
	seg.Release()
	if s.retired[id] && seg.RefCount == 0 {
		s.deleteLocked(id)
		delete(s.retired, id)
	}
}

// Seal marks a segment immutable and persists its metadata.
func (s *Store) Seal(id string, meta model.SegmentMeta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	if !ok {
		return fmt.Errorf("segment: %s not found", id)
	}
	seg.State = model.SegmentSealed
	seg.DocCount = meta.DocCount
	seg.Bytes = meta.Bytes
	if err := s.codec.Encode(s.dir(id), meta); err != nil {
		return err
	}
	return nil
}

// Retire marks a sealed segment for deletion once every reader released its
// reference. The segment must already be removed from the catalog.
func (s *Store) Retire(id string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	if !ok {
		return
	}
	s.retired[id] = true
	if seg.RefCount == 0 {
		s.deleteLocked(id)
		delete(s.retired, id)
	}
}

// Remove marks a segment deleted and retires its files. The files are removed
// immediately only when no reader holds a reference; otherwise deletion is
// deferred until the last reference is released, so in-flight queries never
// touch deleted files. Marking the state SegmentDeleted also blocks new
// acquires, so only readers that already hold a reference can finish.
func (s *Store) Remove(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[id]
	if !ok {
		return nil
	}
	seg.State = model.SegmentDeleted
	if seg.RefCount == 0 {
		delete(s.retired, id)
		s.deleteLocked(id)
		return nil
	}
	// A reader is still active: keep the files on disk until the last reference
	// is released, at which point ReleaseRef deletes them via deleteLocked.
	s.retired[id] = true
	return nil
}

// RemoveNow deletes a segment directory unconditionally. It must only be
// used for segments that can never be referenced again.
func (s *Store) RemoveNow(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if seg, ok := s.segments[id]; ok {
		seg.State = model.SegmentDeleted
	}
	delete(s.retired, id)
	return os.RemoveAll(s.dir(id))
}

func (s *Store) dir(id string) string {
	return filepath.Join(s.root, sanitize(id))
}

// Path returns the on-disk directory of a segment id.
func (s *Store) Path(id string) string {
	return s.dir(id)
}

// Root returns the store's root directory.
func (s *Store) Root() string {
	return s.root
}

// Register inserts a segment into the live set. Existing entries are
// replaced; used by snapshot restore.
func (s *Store) Register(seg *model.Segment) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.segments[seg.ID] = seg
	delete(s.retired, seg.ID)
	return nil
}

// Rename moves a segment directory to a new id, updating the live set.
func (s *Store) Rename(oldID, newID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	seg, ok := s.segments[oldID]
	if !ok {
		return fmt.Errorf("segment: %s not found", oldID)
	}
	if err := os.Rename(s.dir(oldID), s.dir(newID)); err != nil {
		return err
	}
	seg.ID = newID
	delete(s.segments, oldID)
	s.segments[newID] = seg
	return nil
}

func (s *Store) now() timeTime {
	return timeNow()
}

func (s *Store) deleteLocked(id string) {
	_ = os.RemoveAll(s.dir(id))
	delete(s.segments, id)
}

func sanitize(id string) string {
	replacer := strings.NewReplacer("/", "_", "\\", "_", "..", "_")
	return replacer.Replace(id)
}
