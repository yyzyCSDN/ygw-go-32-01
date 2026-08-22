// Package model defines the core document, segment, term and query types
// shared by the indexing pipeline. Every package in indexmesh works against
// these values so the ingestion, merge and search paths can be composed
// without importing each other.
package model

import "github.com/cespare/xxhash/v2"

// DocID is the stable identity of an indexed document. A document with the
// same DocID written twice is treated as an update of the previous content.
type DocID string

// Field is a single named text field extracted from a document.
type Field struct {
	Name  string
	Value string
}

// Document is the input unit of ingestion. Raw is the original payload
// attached to the document for later inspection; fields are the searchable
// parts produced by the tokenizer before the document reaches a segment.
type Document struct {
	ID     DocID
	Fields []Field
	Raw    []byte
}

// Fingerprint returns a stable content hash of the document. Ingestion uses
// it to verify a batch was written intact.
func (d *Document) Fingerprint() uint64 {
	if len(d.Raw) > 0 {
		return xxhash.Sum64(d.Raw)
	}
	return xxhash.Sum64String(string(d.ID))
}

// AddField appends a field to the document. Duplicate field names are allowed
// and all values are indexed.
func (d *Document) AddField(name, value string) {
	d.Fields = append(d.Fields, Field{Name: name, Value: value})
}
