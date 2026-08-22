package indexer

// Close releases all resources held by the indexer. It is safe to call with
// no open segment.
func (ix *Indexer) Close() error {
	return ix.Discard()
}
