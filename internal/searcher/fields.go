package searcher

import (
	"indexmesh/internal/model"
	"indexmesh/internal/segment"
)

// LoadFields attaches the stored fields of each hit from its source segment.
func LoadFields(store *segment.Store, hits []model.Hit) error {
	for i := range hits {
		fields, err := segment.ReadDocFields(store.Path(hits[i].Segment), hits[i].DocID)
		if err != nil {
			continue
		}
		hits[i].Fields = fields
	}
	return nil
}

// TopN keeps the first limit hits by score, preserving the newest-first order
// established by the search.
func TopN(hits []model.Hit, limit int) []model.Hit {
	if limit <= 0 || len(hits) <= limit {
		return hits
	}
	return hits[:limit]
}
