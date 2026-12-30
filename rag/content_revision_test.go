package rag

import (
	"context"
	"errors"
	"github.com/yurika0211/luckyagent-runtime/embedder"
	"testing"
)

type revisionFailure struct{ embedder.Embedder }

func (revisionFailure) EmbedBatch(context.Context, []string) ([][]float64, error) {
	return nil, errors.New("synthetic rejection")
}

func TestContentRevisionCommitBoundaries(t *testing.T) {
	m := NewRAGManager(embedder.NewMockEmbedder(8), DefaultRAGConfig())
	idx := m.Indexer()
	first := idx.ContentRevision()
	doc, err := m.IndexText("stable", "title", "before")
	if err != nil || idx.ContentRevision() <= first {
		t.Fatal("index", err)
	}
	prior := idx.ContentRevision()
	if _, err := m.IndexText("stable", "title", "after"); err != nil || idx.ContentRevision() <= prior {
		t.Fatal("replace", err)
	}
	prior = idx.ContentRevision()
	healthy := idx.embedder
	idx.embedder = revisionFailure{healthy}
	if _, err := idx.IndexText("stable", "title", "broken"); err == nil || idx.ContentRevision() != prior {
		t.Fatal("failed update published")
	}
	idx.embedder = healthy
	if idx.RemoveDocument("absent") || idx.ContentRevision() != prior {
		t.Fatal("no-op deletion published")
	}
	snap := NewPersistence(t.TempDir())
	if err := snap.Save(m); err != nil {
		t.Fatal(err)
	}
	if _, err := snap.Load(m); err != nil || idx.ContentRevision() <= prior {
		t.Fatal("restore", err)
	}
	prior = idx.ContentRevision()
	if !idx.RemoveDocument(doc.ID) || idx.ContentRevision() <= prior {
		t.Fatal("missing deletion")
	}
	if next := NewRAGManager(healthy, DefaultRAGConfig()); next.Indexer().ContentRevision() == idx.ContentRevision() {
		t.Fatal("index instances share revision")
	}
}

type failingRevisionStore struct {
	VectorStoreBackend
	failOnce bool
}

func (s *failingRevisionStore) Upsert(id string, v []float64, meta map[string]string) error {
	if s.failOnce {
		s.failOnce = false
		return errors.New("synthetic store rejection")
	}
	return s.VectorStoreBackend.Upsert(id, v, meta)
}
func TestContentRevisionFailedStoreCommit(t *testing.T) {
	store := &failingRevisionStore{VectorStoreBackend: NewVectorStore(8)}
	idx := NewIndexer(store, embedder.NewMockEmbedder(8))
	doc, err := idx.IndexText("stable", "title", "first version")
	if err != nil {
		t.Fatal(err)
	}
	before := idx.ContentRevision()
	store.failOnce = true
	if _, err := idx.IndexText("stable", "title", "second version"); err == nil || store.failOnce {
		t.Fatal("missing store failure")
	}
	chunk, ok := idx.GetChunk(doc.Chunks[0])
	if !ok || chunk.Content != "first version" || store.Len() != 1 || idx.ContentRevision() != before {
		t.Fatal("failed replace changed the visible index")
	}
}
