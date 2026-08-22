package searcher

import "indexmesh/internal/model"

// Plan describes which segments a query will touch and the term being
// resolved. It is produced before execution so callers can log or throttle.
type Plan struct {
	Term      string
	Segments  int
	FreshView bool
}

// BuildPlan derives a plan from a query and the current segment count.
func BuildPlan(q model.Query, visible int) Plan {
	return Plan{Term: q.Term, Segments: visible, FreshView: true}
}
