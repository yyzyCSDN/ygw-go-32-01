package model

// Query is a parsed search request. Term is the normalized token to match;
// Limit caps the number of returned documents.
type Query struct {
	Term  string
	Limit int
}

// Hit is one matched document returned by the searcher.
type Hit struct {
	DocID   DocID
	Score   float64
	Segment string
	Gen     int64
	Fields  []Field
}

// Result is the complete search response.
type Result struct {
	Query   Query
	Hits    []Hit
	Total   int
	SearchedSegments int
}

// ResultError is returned when the search could not run because one of the
// segments vanished while the query was executing.
type ResultError struct {
	Reason string
	Err    error
}

func (e *ResultError) Error() string {
	if e.Err == nil {
		return "indexmesh: " + e.Reason
	}
	return "indexmesh: " + e.Reason + ": " + e.Err.Error()
}

func (e *ResultError) Unwrap() error {
	return e.Err
}
