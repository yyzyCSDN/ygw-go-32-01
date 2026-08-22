// Package tokenizer splits document fields into normalized terms. The
// tokenizer is deterministic: the same field value always produces the same
// term sequence, which keeps dictionary ids stable across re-indexing.
package tokenizer

import (
	"strings"
	"unicode"

	"indexmesh/internal/model"
)

// Tokenizer normalizes raw field text into terms.
type Tokenizer struct {
	minLen int
}

// New creates a tokenizer that drops tokens shorter than minLen.
func New(minLen int) *Tokenizer {
	if minLen < 1 {
		minLen = 1
	}
	return &Tokenizer{minLen: minLen}
}

// Tokenize converts a field value into normalized terms. The returned terms
// carry no ids; the dictionary assigns ids afterwards.
func (t *Tokenizer) Tokenize(field string, value string) []model.Term {
	terms := make([]model.Term, 0, 8)
	var word strings.Builder
	flush := func() {
		if word.Len() == 0 {
			return
		}
		text := strings.ToLower(word.String())
		word.Reset()
		if len([]rune(text)) < t.minLen {
			return
		}
		terms = append(terms, model.Term{Text: text, Field: field})
	}
	for _, r := range value {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			word.WriteRune(r)
		} else {
			flush()
		}
	}
	flush()
	return terms
}
