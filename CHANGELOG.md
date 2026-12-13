# Changelog

## 1.0.1 — 2026-12-13

- `sql.query` and `sql_one` refuse a statement that starts with a write, such as
  INSERT, before sending it. They used to send it, the server applied it, and only
  then did the call raise, so a retry wrote twice. Use `sql.run` for writes.
- When a write still reaches the server, for example `SELECT 1; INSERT ...`, the
  error says that it was applied and must not be retried. The exception is still
  caught by the handlers that caught it in 1.0.0.
- A failed batch's error message carries the server's reason, and the new
  `OCBatchError.rolled_back` says whether the server undid the batch.
- The README covers NULL columns, highlights, checking a failed batch, and
  repairing an install after `originchain` was uninstalled. The migration guide
  notes that `db.ask` was removed.

## 1.0.0 — 2026-12-11

- The PyPI distribution is now `originchaindb` (it was `originchain`). The import
  name stays `originchain`, so application code does not change.
- Handwritten language-native clients around the shared database contract.
- Connect using `OC_URL` and `OC_TOKEN`.
- Consistent SQL, schema, row, vector, full-text and graph namespaces.
- Complete SQL results and explicit partial-batch errors.
- Encoded resource paths, no automatic write retries (`vector.put_bulk` resends
  only answers that wrote nothing), and no redirect following.
- Shared HTTP conformance tests and source-only CI.

- Application-managed rotating credential providers and local redacted request observers.
- Native transport configuration and typed row conversion with explicit conversion errors.
- Shared failure tests, pinned cross-language contract, versioned API and migration guides.
- Complete application integration example and manually dispatched live verification.

- Lazy bounded batch writes with acknowledged ranges and explicit unknown outcomes.
- Keyset pages and row iteration over unique immutable string keys, with native cancellation.
- Three-workload transport benchmarks, reviewed CI baselines and public API compatibility guards.
- Fresh application installation checks and signed CI artifact provenance.
- Complete bulk/read/resume example and detailed recovery guidance.

- `vector.put_bulk` upserts many vectors in bounded requests (1,000 vectors and
  16 MiB each by default), reads its input lazily (the async client also takes
  an async iterable), and resends only the two answers that wrote nothing (a 409
  `vector_collection_changed` and a 429), with the same request id and key on
  every attempt. A failed request is raised as `BatchWriteError` with the input
  range it covered.

Published on PyPI as `originchaindb` 1.0.0. The `originchain` package is no longer updated.
