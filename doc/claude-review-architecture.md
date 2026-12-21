# Architecture Review: `github.com/dioad/nosqlite`

_Reviewed: 2026-12-21 — branch `feat/table-upsert` (9ba10ce)_

---

## Executive Summary

`nosqlite` remains a small, healthy single-package library. At the review commit it had 6 source files (~2,100 lines) and 86% coverage; after resolving this review it has 8 source files (~2,200 lines) and 88% coverage. `make verify` passes cleanly (build, vet, `go test -race`, golangci-lint, gosec), and no production function exceeds cognitive complexity 10. Since the October review the library has added named tables, schema migration, `Upsert`, unique indexes and `UpsertByKey`. The most serious theme in this new surface was **naming SQL objects**: index names were built by a lossy, case-insensitive concatenation, so a caller could believe a unique constraint existed when none did, and table names were interpolated without escaping.

**All 12 findings from this review (#10–#21) have been resolved**; see `claude-review-architecture-resolved.md` for outcomes, commit SHAs and complexity deltas. Production cognitive complexity fell from 169 to 160 across the batch. One new defect, found while resolving #16, is open below as #22.

Operability note: as an embedded library, nosqlite does not log or emit metrics, and that is correct. Callers who need query observability can wrap the `*sql.DB` they pass to `NewStoreWithDB`. No finding is raised for it.

---

## Findings

### 22. `Or()` with no clauses matches every row

- **File(s):** `clause.go` (`combinatorClause.Clause`, `Or`)
- **Dimension(s):** Correctness
- **Priority:** Low
- **Status:** Open
- **Description:** `combinatorClause.Clause` renders an empty clause list as `(1 == 1)` whatever its combinator. That is right for `And()`, whose godoc says so and which `All()` builds on. For `Or()` it is wrong: a disjunction of nothing is false, but `Or()` matches every row. Callers that build an `Or` from a dynamic list therefore get the whole table when the list is empty. Resolved finding #16 gave `ContainsAny()` the opposite, correct meaning (no values matches nothing), so the two now disagree. Found while resolving #16; not fixed there, to keep that commit to its finding.
- **Recommended fix:** In `combinatorClause.Clause`, return `(1 = 0)` for an empty `orCombinator` list, keeping `(1 == 1)` for `And`. Document both cases on `Or`, and add a test that `QueryMany(ctx, Or())` returns no rows and `Or(Or(), Equal(...))` behaves as the `Equal` alone. This changes behaviour for anyone relying on `Or()` matching everything, so call it out in the release notes.

---

## Priority Table

| # | Priority | Status | Finding | File(s) |
|---|----------|--------|---------|---------|
| 22 | Low | Open | `Or()` with no clauses matches every row | `clause.go` |

Findings #10–#21 are resolved; see `claude-review-architecture-resolved.md`.
