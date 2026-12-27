package rag

import (
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"
)

func TestLongUnbrokenChunkLimit(t *testing.T) {
	for _, width := range []int{1, 7, 512} {
		overlap := width / 4
		for _, size := range []int{width - 1, width, width + 1, 8192} {
			raw := strings.Repeat("🍃", size)
			pieces := splitChunks(raw, width, overlap)
			var joined strings.Builder
			for i, s := range pieces {
				r := []rune(s)
				if len(r) == 0 || len(r) > width || !utf8.ValidString(s) {
					t.Fatalf("width %d, size %d: piece %d has %d runes", width, size, i, len(r))
				}
				if i > 0 {
					if len(r) <= overlap {
						t.Fatal("did not advance")
					}
					r = r[overlap:]
				}
				joined.WriteString(string(r))
			}
			if joined.String() != raw {
				t.Fatalf("width %d, size %d: data lost", width, size)
			}
		}
	}
	mixed := "first. " + strings.Repeat("文", 8192) + "。last!\n\n" + strings.Repeat("x", 513)
	for _, s := range splitChunks(mixed, 512, 64) {
		if n := utf8.RuneCountInString(s); n == 0 || n > 512 {
			t.Fatal(n)
		}
	}
}

func TestIncrementalTokenStats(t *testing.T) {
	emb := &toggleFailEmbedder{dim: 8}
	idx := NewIndexer(NewVectorStore(8), emb)
	check := func() {
		t.Helper()
		if got, want := idx.Stats().TotalTokens, estimateChunkMapTokens(idx.chunks); got != want {
			t.Fatalf("tokens: got %d, want %d", got, want)
		}
	}
	for i := 0; i < 70; i++ {
		key := fmt.Sprint(i % 11)
		emb.fail = i%7 == 4
		_, err := idx.IndexText(key, "test", strings.Repeat("文", i*51+1))
		if (err != nil) != emb.fail {
			t.Fatalf("step %d: %v", i, err)
		}
		check()
		if i%5 == 3 {
			idx.RemoveDocument(docID(fmt.Sprint((i + 9) % 11)))
			check()
		}
	}
}
func BenchmarkIndexSingleChunkDocuments(b *testing.B) {
	for _, n := range []int{500, 1000, 2000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			text := strings.Repeat("x", 512)
			for j := 0; j < b.N; j++ {
				idx := NewIndexer(NewVectorStore(2), &contextCheckingEmbedder{dim: 2})
				for i := 0; i < n; i++ {
					if _, err := idx.IndexText(fmt.Sprint(i), "doc", text); err != nil {
						b.Fatal(err)
					}
				}
				if idx.Stats().TotalTokens != n*128 {
					b.Fatal(idx.Stats().TotalTokens)
				}
			}
		})
	}
}
