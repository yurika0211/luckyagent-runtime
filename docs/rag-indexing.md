# RAG indexing boundaries

IndexText targets 512 Unicode code points with 64 code points of overlap. Paragraph and sentence boundaries are preferred. Sentences larger than a window are split into overlapping rune windows. This affects future indexing, without rewriting existing documents.

Token counts use the sum of each chunk's rune count divided by four and rounded up. Indexing stages new counts outside the lock, then subtracts replaced chunks and adds the staged total only after a successful store write. Removal subtracts the deleted chunks. Loading an index recomputes the initial count.

Run the synthetic scaling check with `go test -run '^$' -bench '^BenchmarkIndexSingleChunkDocuments$' -benchmem ./rag`.

## Query embedding failures

A retriever suppresses new vector calls for 60 seconds after a structured HTTP 400 explicitly rejects the model or embedding configuration. One search can probe at expiry. Replacing the embedder clears the cooldown and prevents late responses from changing the new configuration. Input rejections and unclassified errors do not trigger suppression.

Hybrid searches can still return lexical matches. Vector-only searches return typed errors, including `ErrQueryCooldown` for suppressed calls. Cancellation is propagated. `Retriever.QueryStats` separates accepted searches, calls to Embed, HTTP client attempts observed by native providers (including retries), rejection types, suppression, probes, fallback attempts, lexical hits, empty results, failures and cancellation. A cache hit can have zero HTTP attempts. Third-party transports are opaque.

The optional `LH_RAG_RETRIEVAL_LOG` contains status, admission reason, call/fallback flags, counters and latency. Query hashes, content, source paths, result identifiers, vectors and upstream response bodies are excluded.

## Cache invalidation

Indexer.ContentRevision returns an opaque, process-local revision. A new
index, successful document replacement, removal or snapshot restore changes
it under the index lock. A failed write or absent deletion leaves it intact.
Read the revision before assembling evidence and check it again before
writing to an in-process cache. Do not persist the revision or use it to
compare indexes in different processes. Direct writes to the vector backend
are outside this contract.

JSON snapshot restore replaces the in-memory fallback index as one generation.
It validates document/chunk references and vector dimensions before publishing.
A failed restore leaves the current index and ContentRevision intact. SQLite
restores from its own database on open. Loading a JSON snapshot into a live
SQLite manager returns an error.
