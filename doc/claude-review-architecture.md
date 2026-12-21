# Architecture Review: `github.com/dioad/nosqlite`

_Reviewed: 2026-12-21 — branch `feat/table-upsert` (9ba10ce)_

---

## Executive Summary

`nosqlite` remains a small, healthy single-package library. At the review commit it had 6 source files (~2,100 lines) and 86% coverage; after resolving this review it has 8 source files (~2,200 lines) and 88% coverage. `make verify` passes cleanly (build, vet, `go test -race`, golangci-lint, gosec), and no production function exceeds cognitive complexity 10. Since the October review the library has added named tables, schema migration, `Upsert`, unique indexes and `UpsertByKey`. The most serious theme in this new surface was **naming SQL objects**: index names were built by a lossy, case-insensitive concatenation, so a caller could believe a unique constraint existed when none did, and table names were interpolated without escaping.

**All 13 findings from this review (#10–#22) have been resolved**; see `claude-review-architecture-resolved.md` for outcomes, commit SHAs and complexity deltas. Production cognitive complexity fell from 169 to 160 across the batch. Finding #22, which turned up while resolving #16, is resolved too.

Operability note: as an embedded library, nosqlite does not log or emit metrics, and that is correct. Callers who need query observability can wrap the `*sql.DB` they pass to `NewStoreWithDB`. No finding is raised for it.

---

## Findings

None open.

---

## Priority Table

| # | Priority | Status | Finding | File(s) |
|---|----------|--------|---------|---------|

All findings resolved; see `claude-review-architecture-resolved.md`.
