package model

// Term is a normalized token produced by the tokenizer. The same normalized
// text always maps to the same TermID inside one dictionary generation.
type Term struct {
	Text  string
	ID    uint32
	Field string
}

// DictGeneration is a versioned dictionary snapshot. Consumers must carry the
// generation they were created with so term ids never cross versions.
type DictGeneration struct {
	Version int64
	Entries map[string]uint32
}

// Lookup resolves a normalized term text to an id in this generation.
func (g *DictGeneration) Lookup(text string) (uint32, bool) {
	id, ok := g.Entries[text]
	return id, ok
}
