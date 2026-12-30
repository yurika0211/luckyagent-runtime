package rag

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"time"
)

// Persistence handles saving and loading RAG index data to/from disk as JSON.
// It is used when the SQLite store is unavailable.
type Persistence struct {
	dir string // directory for persistence files
}

// NewPersistence creates a new Persistence instance.
func NewPersistence(dir string) *Persistence {
	return &Persistence{dir: dir}
}

// persistData is the on-disk format for the RAG index.
type persistData struct {
	Version   int                  `json:"version"`
	SavedAt   time.Time            `json:"saved_at"`
	Documents map[string]*Document `json:"documents"`
	Chunks    map[string]*Chunk    `json:"chunks"`
	Vectors   map[string]*vecEntry `json:"vectors"`
	Stats     IndexStats           `json:"stats"`
}

// vecEntry is a JSON-serializable vector entry.
type vecEntry struct {
	ID       string            `json:"id"`
	Vector   []float64         `json:"vector"`
	Metadata map[string]string `json:"metadata"`
}

// Save persists the current RAG index state to disk.
func (p *Persistence) Save(m *RAGManager) error {
	if m == nil {
		return fmt.Errorf("rag manager is nil")
	}

	if err := os.MkdirAll(p.dir, 0700); err != nil {
		return fmt.Errorf("create persistence dir: %w", err)
	}

	// Collect data from manager components
	m.mu.Lock()
	defer m.mu.Unlock()
	m.embedderMu.RLock()
	defer m.embedderMu.RUnlock()

	indexer := m.Indexer()
	store := m.Store()

	// Get documents
	indexer.mu.RLock()
	docs := make(map[string]*Document, len(indexer.documents))
	for k, v := range indexer.documents {
		cp := *v
		cp.Chunks = append([]string{}, v.Chunks...)
		cp.Metadata = copyMap(v.Metadata)
		docs[k] = &cp
	}

	chunks := make(map[string]*Chunk, len(indexer.chunks))
	for k, v := range indexer.chunks {
		cp := *v
		cp.Metadata = copyMap(v.Metadata)
		chunks[k] = &cp
	}
	stats := indexer.stats
	stats.Sources = make(map[string]int)
	for k, v := range indexer.stats.Sources {
		stats.Sources[k] = v
	}
	// Get vectors via interface methods
	ids := store.AllIDs()
	vectors := make(map[string]*vecEntry, len(ids))
	for _, id := range ids {
		entry, ok := store.Get(id)
		if !ok {
			continue
		}
		vec := make([]float64, len(entry.Vector))
		copy(vec, entry.Vector)
		vectors[id] = &vecEntry{
			ID:       entry.ID,
			Vector:   vec,
			Metadata: copyMap(entry.Metadata),
		}
	}
	dim := store.Dimension()
	indexer.mu.RUnlock()

	data := persistData{
		Version:   1,
		SavedAt:   time.Now(),
		Documents: docs,
		Chunks:    chunks,
		Vectors:   vectors,
		Stats:     stats,
	}

	// Write to temp file first, then rename for atomicity
	f, err := os.CreateTemp(p.dir, ".rag-index-*.tmp")
	if err != nil {
		return fmt.Errorf("create temp file: %w", err)
	}

	tmpFile := f.Name()
	defer os.Remove(tmpFile)
	enc := json.NewEncoder(f)
	if err := enc.Encode(data); err != nil {
		f.Close()
		return fmt.Errorf("encode data: %w", err)
	}
	if err := f.Close(); err != nil {
		return fmt.Errorf("close snapshot: %w", err)
	}

	// Atomic rename
	finalPath := filepath.Join(p.dir, "rag-index.json")
	if err := os.Rename(tmpFile, finalPath); err != nil {
		return fmt.Errorf("rename temp file: %w", err)
	}

	// Also save dimension info separately for quick loading
	metaPath := filepath.Join(p.dir, "rag-meta.json")
	meta := map[string]interface{}{
		"version":  1,
		"dim":      dim,
		"saved_at": data.SavedAt,
		"docs":     len(docs),
		"chunks":   len(chunks),
		"vectors":  len(vectors),
	}
	metaBytes, _ := json.MarshalIndent(meta, "", "  ")
	os.WriteFile(metaPath, metaBytes, 0600)

	return nil
}

// Load restores the RAG index state from disk.
// Returns the number of documents loaded, or an error.
func (p *Persistence) Load(m *RAGManager) (int, error) {
	if m == nil {
		return 0, fmt.Errorf("rag manager is nil")
	}

	finalPath := filepath.Join(p.dir, "rag-index.json")
	data, err := os.ReadFile(finalPath)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil // no saved data, that's fine
		}
		return 0, fmt.Errorf("read persistence file: %w", err)
	}

	var pd persistData
	if err := json.Unmarshal(data, &pd); err != nil {
		return 0, fmt.Errorf("decode persistence data: %w", err)
	}

	if pd.Version != 1 {
		return 0, fmt.Errorf("unsupported persistence version: %d", pd.Version)
	}

	// JSON snapshots are the in-memory fallback. SQLite restores its own
	// durable tables when opened and must never be partially overwritten here.
	store, ok := m.Store().(*VectorStore)
	if !ok {
		return 0, fmt.Errorf("JSON snapshot restore requires an in-memory index")
	}
	m.embedderMu.Lock()
	defer m.embedderMu.Unlock()
	staged := NewVectorStore(store.Dimension())
	if err := pd.validateAndStage(staged); err != nil {
		return 0, err
	}

	indexer := m.Indexer()
	indexer.snapshotMu.Lock()
	defer indexer.snapshotMu.Unlock()
	indexer.mu.Lock()
	defer indexer.mu.Unlock()
	store.mu.Lock()
	defer store.mu.Unlock()
	store.entries = staged.entries
	indexer.documents = pd.Documents
	indexer.chunks = pd.Chunks
	indexer.stats = pd.Stats
	indexer.revision = nextIndexRevision.Add(1)
	return len(pd.Documents), nil
}

// Decode and validate the entire candidate before publishing any part of it.
func (pd *persistData) validateAndStage(staged *VectorStore) error {
	if pd.Documents == nil || pd.Chunks == nil || pd.Vectors == nil {
		return fmt.Errorf("snapshot missing documents, chunks or vectors")
	}
	owned := make(map[string]bool, len(pd.Chunks))
	for id, doc := range pd.Documents {
		if doc == nil || doc.ID != id {
			return fmt.Errorf("invalid snapshot document %q", id)
		}
		for _, cid := range doc.Chunks {
			if pd.Chunks[cid] == nil || owned[cid] {
				return fmt.Errorf("invalid snapshot chunk reference %q", cid)
			}
			owned[cid] = true
		}
	}
	if len(owned) != len(pd.Chunks) || len(pd.Chunks) != len(pd.Vectors) {
		return fmt.Errorf("snapshot chunk and vector sets do not match")
	}
	for cid, c := range pd.Chunks {
		v := pd.Vectors[cid]
		if c.ID != cid || v == nil || v.ID != cid {
			return fmt.Errorf("invalid snapshot chunk or vector %q", cid)
		}
		if err := staged.Upsert(cid, v.Vector, v.Metadata); err != nil {
			return fmt.Errorf("restore vector %q: %w", cid, err)
		}
	}
	pd.Stats.DocumentCount = len(pd.Documents)
	pd.Stats.ChunkCount = len(pd.Chunks)
	pd.Stats.TotalTokens = estimateChunkMapTokens(pd.Chunks)
	if pd.Stats.Sources == nil {
		pd.Stats.Sources = make(map[string]int)
	}
	return nil
}

// Exists returns true if a persisted index exists on disk.
func (p *Persistence) Exists() bool {
	finalPath := filepath.Join(p.dir, "rag-index.json")
	_, err := os.Stat(finalPath)
	return err == nil
}

// LastSaved returns the last save time, or zero time if never saved.
func (p *Persistence) LastSaved() time.Time {
	metaPath := filepath.Join(p.dir, "rag-meta.json")
	data, err := os.ReadFile(metaPath)
	if err != nil {
		return time.Time{}
	}
	var meta map[string]interface{}
	if err := json.Unmarshal(data, &meta); err != nil {
		return time.Time{}
	}
	if savedAt, ok := meta["saved_at"].(string); ok {
		t, err := time.Parse(time.RFC3339, savedAt)
		if err == nil {
			return t
		}
	}
	return time.Time{}
}

// Clear removes all persisted data from disk.
func (p *Persistence) Clear() error {
	files := []string{"rag-index.json", "rag-meta.json", ".rag-index.tmp"}
	var firstErr error
	for _, f := range files {
		path := filepath.Join(p.dir, f)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}
