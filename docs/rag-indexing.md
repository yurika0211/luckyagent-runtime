# RAG indexing boundaries

IndexText targets 512 Unicode code points with 64 code points of overlap. Paragraph and sentence boundaries are preferred. Sentences larger than a window are split into overlapping rune windows. This affects future indexing, without rewriting existing documents.

Token counts use the sum of each chunk's rune count divided by four and rounded up. Indexing stages new counts outside the lock, then subtracts replaced chunks and adds the staged total only after a successful store write. Removal subtracts the deleted chunks. Loading an index recomputes the initial count.

Run the synthetic scaling check with `go test -run '^$' -bench '^BenchmarkIndexSingleChunkDocuments$' -benchmem ./rag`.
