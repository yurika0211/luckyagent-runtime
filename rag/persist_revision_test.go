package rag

import (
	"context"
	"fmt"
	"path/filepath"
	"testing"

	"github.com/yurika0211/luckyagent-runtime/embedder"
)

func snapshotTestManager(dim int) *RAGManager {
	cfg := DefaultRAGConfig()
	cfg.RetrieverConfig.UseHybrid = false
	return NewRAGManager(embedder.NewMockEmbedder(dim), cfg)
}

func TestSnapshotReplacesWholeIndexOrKeepsPreviousGeneration(t *testing.T) {
	p := NewPersistence(t.TempDir())
	src := snapshotTestManager(8)
	fresh, err := src.IndexText("snapshot", "snapshot", "bright green metal")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Save(src); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name    string
		dim     int
		wantErr bool
	}{{"replace", 8, false}, {"incompatible", 16, true}} {
		t.Run(tc.name, func(t *testing.T) {
			dst := snapshotTestManager(tc.dim)
			old, err := dst.IndexText("prior", "old title", "past blue paper")
			if err != nil {
				t.Fatal(err)
			}
			before := dst.Indexer().ContentRevision()
			n, err := p.Load(dst)
			if (err != nil) != tc.wantErr {
				t.Fatalf("Load returned %d, %v", n, err)
			}
			want := fresh
			if tc.wantErr {
				want = old
			}
			if (before == dst.Indexer().ContentRevision()) != tc.wantErr || dst.Stats().DocumentCount != 1 || dst.Store().Len() != 1 {
				t.Fatal("unexpected restored revision, documents or vectors")
			}
			if _, ok := dst.GetDocument(want.ID); !ok {
				t.Fatal("expected document missing")
			}
			for _, probe := range []struct {
				doc  *Document
				text string
			}{{old, "past blue paper"}, {fresh, "bright green metal"}} {
				hits, err := dst.SearchWithOptions(context.Background(), probe.text, SearchOptions{TopK: 8, MinScore: .001, FilterSource: probe.doc.Path})
				if err != nil {
					t.Fatal(err)
				}
				if probe.doc.ID == want.ID {
					if len(hits) != 1 || hits[0].ChunkID != want.Chunks[0] || hits[0].Content != probe.text {
						t.Fatalf("wrong restored hits: %+v", hits)
					}
				} else if len(hits) != 0 {
					t.Fatalf("other generation visible: %+v", hits)
				}
			}
		})
	}
}

func TestSnapshotReadDuringReplacement(t *testing.T) {
	live := snapshotTestManager(8)
	var snapshots []*Persistence
	for _, source := range []string{"first", "second"} {
		src := snapshotTestManager(8)
		if _, err := src.IndexText(source, source, "shared text"); err != nil {
			t.Fatal(err)
		}
		p := NewPersistence(t.TempDir())
		if err := p.Save(src); err != nil {
			t.Fatal(err)
		}
		snapshots = append(snapshots, p)
	}
	if _, err := snapshots[0].Load(live); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		for i := 0; i < 100; i++ {
			hits, err := live.Search(context.Background(), "shared text")
			if err != nil {
				result <- err
				return
			}
			if len(hits) != 1 || hits[0].Content != "shared text" {
				result <- fmt.Errorf("mixed snapshot: %+v", hits)
				return
			}
		}
		result <- nil
	}()
	for i := 0; i < 50; i++ {
		if _, err := snapshots[i%2].Load(live); err != nil {
			t.Fatal(err)
		}
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestJSONRestoreLeavesSQLiteReopenIntact(t *testing.T) {
	vec := embedder.NewMockEmbedder(8)
	db := filepath.Join(t.TempDir(), "rag.db")
	open := func() *RAGManager {
		m, err := NewRAGManagerWithSQLite(vec, DefaultRAGConfig(), db)
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	m := open()
	old, err := m.IndexText("original", "original", "original text")
	if err != nil {
		t.Fatal(err)
	}
	before := m.Indexer().ContentRevision()
	snap := NewPersistence(t.TempDir())
	if err := snap.Save(snapshotTestManager(8)); err != nil {
		t.Fatal(err)
	}
	if _, err := snap.Load(m); err == nil || m.Indexer().ContentRevision() != before {
		t.Fatal("JSON restore modified SQLite")
	}
	if err := m.Store().(*SQLiteStore).Close(); err != nil {
		t.Fatal(err)
	}
	m = open()
	defer m.Store().(*SQLiteStore).Close()
	if _, ok := m.GetDocument(old.ID); !ok || m.Store().Len() != 1 {
		t.Fatal("SQLite reopen lost original index")
	}
}
