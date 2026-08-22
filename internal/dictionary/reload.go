package dictionary

import "indexmesh/internal/model"

// Reloader swaps in a fresh dictionary generation without blocking writers.
// The reloader is used by the control path to hot-load a new term set while
// ingestion continues.
type Reloader struct {
	target *Dictionary
}

// NewReloader wraps a dictionary for reload coordination.
func NewReloader(d *Dictionary) *Reloader {
	return &Reloader{target: d}
}

// Apply publishes the current mutable table as a new version. It returns the
// generation that readers should use from now on.
func (r *Reloader) Apply() *model.DictGeneration {
	return r.target.Publish()
}
