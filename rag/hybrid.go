package rag

import (
	"github.com/yurika0211/luckyagent-runtime/internal/lexical"
	"sort"
)

func (r *Retriever) hybridRerank(query string, queryVec []float64, dense []SearchResult, limit int, config RetrieverConfig) []SearchResult {
	queryTerms := lexical.Unique(lexical.Terms(query))
	if len(queryTerms) == 0 {
		return dense
	}
	chunks := r.indexer.AllChunks()
	corpus := make(map[string]string, len(chunks))
	for id, chunk := range chunks {
		if chunk == nil || (config.FilterSource != "" && chunk.Metadata["source"] != config.FilterSource) {
			continue
		}
		if shouldExcludeRAGSearchResult(SearchResult{ID: id, Metadata: chunk.Metadata}) {
			continue
		}
		corpus[id] = chunk.Metadata["title"] + "\n" + chunk.Content
	}
	if len(corpus) == 0 {
		return dense
	}
	lexicalScores, maxLexical := lexical.Scores(query, corpus)
	denseScores := make(map[string]SearchResult, len(dense))
	for _, result := range dense {
		denseScores[result.ID] = result
	}
	ids := make(map[string]struct{}, len(dense)+len(lexicalScores))
	for id := range denseScores {
		ids[id] = struct{}{}
	}
	for id := range lexicalScores {
		ids[id] = struct{}{}
	}

	weight := config.DenseWeight
	results := make([]SearchResult, 0, len(ids))
	for id := range ids {
		chunk := chunks[id]
		if chunk == nil {
			continue
		}
		denseScore := 0.0
		if result, ok := denseScores[id]; ok {
			denseScore = result.Score
		} else if entry, ok := r.store.Get(id); ok {
			denseScore = cosineSimilarity(queryVec, entry.Vector)
		}
		if denseScore < 0 {
			denseScore = 0
		}
		lexicalScore := 0.0
		if maxLexical > 0 {
			lexicalScore = lexicalScores[id] / maxLexical
		}
		results = append(results, SearchResult{
			ID:       id,
			Score:    weight*denseScore + (1-weight)*lexicalScore,
			Metadata: copyMap(chunk.Metadata),
		})
	}
	sort.SliceStable(results, func(i, j int) bool { return results[i].Score > results[j].Score })
	if limit > 0 && len(results) > limit {
		results = results[:limit]
	}
	return results
}
