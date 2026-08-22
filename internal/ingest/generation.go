package ingest

// Generation returns the next segment generation reserved by the catalog.
// The pipeline exposes it through the scheduler so batches and merge cycles
// never collide on generation numbers.
func (p *Pipeline) Generation() int64 {
	return p.cat.NextGeneration()
}
