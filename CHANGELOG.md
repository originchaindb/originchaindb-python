# Changelog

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
