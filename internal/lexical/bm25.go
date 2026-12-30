package lexical

import (
	"math"
	"strings"
	"unicode"
)

type lexicalDocument struct {
	id string

	terms  []string
	counts map[string]int
}

// Scores ranks an in-memory corpus. It never persists or logs input.
func Scores(query string, chunks map[string]string) (map[string]float64, float64) {
	queryTerms := Unique(Terms(query))
	docs := make([]lexicalDocument, 0, len(chunks))
	docFreq := make(map[string]int, len(queryTerms))
	totalLength := 0
	for id, text := range chunks {
		terms := Terms(text)
		counts := make(map[string]int)
		for _, term := range terms {
			counts[term]++
		}
		for _, term := range queryTerms {
			if counts[term] > 0 {
				docFreq[term]++
			}
		}
		docs = append(docs, lexicalDocument{id: id, terms: terms, counts: counts})
		totalLength += len(terms)
	}
	if len(docs) == 0 {
		return nil, 0
	}
	avgLength := float64(totalLength) / float64(len(docs))
	if avgLength < 1 {
		avgLength = 1
	}
	lexicalScores := make(map[string]float64, len(docs))
	maxLexical := 0.0
	const k1, b = 1.2, 0.75
	for _, doc := range docs {
		score := 0.0
		for _, term := range queryTerms {
			tf := float64(doc.counts[term])
			if tf == 0 {
				continue
			}
			df := float64(docFreq[term])
			idf := math.Log(1 + (float64(len(docs))-df+0.5)/(df+0.5))
			lengthNorm := 1 - b + b*float64(len(doc.terms))/avgLength
			score += idf * (tf * (k1 + 1)) / (tf + k1*lengthNorm)
		}
		if score > 0 {
			lexicalScores[doc.id] = score
			if score > maxLexical {
				maxLexical = score
			}
		}
	}

	return lexicalScores, maxLexical
}
func Terms(text string) []string {
	text = strings.ToLower(text)
	terms := make([]string, 0, len(text)/4)
	word := make([]rune, 0, 16)
	flush := func() {
		if len(word) > 0 {
			terms = append(terms, string(word))
			word = word[:0]
		}
	}
	var previousHan rune
	for _, r := range text {
		switch {
		case unicode.Is(unicode.Han, r):
			flush()
			terms = append(terms, string(r))
			if previousHan != 0 {
				terms = append(terms, string([]rune{previousHan, r}))
			}
			previousHan = r
		case unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-':
			previousHan = 0
			word = append(word, r)
		default:
			previousHan = 0
			flush()
		}
	}
	flush()
	return terms
}

func Unique(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		if value == "" {
			continue
		}
		if _, ok := seen[value]; ok {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	return out
}
