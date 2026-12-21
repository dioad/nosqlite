# Architecture Review: Resolved Findings — `github.com/dioad/nosqlite`

---

### 1. Clause field names are interpolated into SQL unsanitized — contradicts the `#nosec` justification already in the code ✅ Resolved

- **File(s):** `clause.go` (`jsonField`, `condition.Clause`), `table.go:318` (`CreateIndex`)
- **Dimension(s):** Security, Correctness
- **Priority:** High
- **Resolved in:** e109f61
- **Description:** `jsonField` builds `fmt.Sprintf("data->>'%s'", field)` directly from the caller-supplied field string, with no escaping. Every clause constructor (`Equal`, `GreaterThan`, `In`, `Between`, `Contains`, ...) routes through it, so a field value containing a `'` breaks out of the string literal. `table.go`'s `Delete`/`QueryOne`/`QueryMany`/`Update` carry a `#nosec G201` comment claiming `"clause.Clause() interpolates only escapeFieldName-sanitized identifiers"` — this is false. `escapeFieldName` is used *only* to build index names (`constructIndexName`); it is never called from `jsonField` or `condition.Clause()`. The same unescaped interpolation existed independently in `CreateIndex` (table.go:317-319): `escapeFieldName` there sanitized only the generated *index name*, not the `data->>'%s'` column expression built from the same raw `field` just three lines above.
- **Outcome:** Query clauses now pass the JSON field path as a bound parameter (`data->>?`) via `Clause()`/`Values()`, the same mechanism already used for comparison values — verified live that SQLite accepts the path operand as a bound parameter and that a quote-balanced injection payload (`"$.name' = 'injection' OR '1'='1"`) becomes inert (no error, no widened match) rather than altering the query. `CreateIndex` builds DDL, where SQLite rejects bound parameters in index expressions (verified: `"SQL logic error: parameters prohibited in index expressions"`), so its fields are instead validated against an allow-listed JSON-path character set (`validateIndexFields`, extracted to a separate function to keep `CreateIndex` itself from gaining complexity) before being interpolated. Corrected the four stale `#nosec G201` comments in `table.go` to describe the actual mechanism. Replaced `TestTable_QueryOneInjectInField`'s single-payload assertion (which only proved one malformed string broke SQL syntax) with a quote-balanced payload proving the field cannot widen a match, and added `TestTable_CreateIndex_RejectsInvalidField` for the DDL validation path. Complexity delta: `CreateIndex` 1→2 (a single `if err != nil { return }` guard — the minimal irreducible cost of the validation check); the extracted `validateIndexFields` helper carries the loop's complexity (3) as new code rather than a regression of an existing function. `go build`, `go vet`, and `go test -race ./...` all pass.

### 2. Comparison clauses silently corrupt every numeric type except `int`, `float64`, and `bool` ✅ Resolved

- **File(s):** `clause.go` (`condition.Values`)
- **Dimension(s):** Correctness
- **Priority:** High
- **Resolved in:** 94c40d9
- **Description:** `condition[T].Values()` type-switched on `any(c.Value)` and only recognized the literal types `string`, `int`, `float64`, `bool`; every other type permitted by the `number` constraint (`int8`/`16`/`32`/`64`, `uint`/`uint8`/`16`/`32`/`64`, `float32`) fell through to `default: return []any{fmt.Sprintf("%v", v)}`, converting the value to a string before it was bound as a SQL parameter. Verified end-to-end against a real store before the fix: inserting `numericIDFoo{ID: int64(7)}` and querying `Equal[int64]("$.id", int64(7))` returned **no match** for the row that existed, because SQLite's type-affinity comparison rules never consider an INTEGER column value equal to a bound TEXT value. `betweenCondition.Values()` already returned `c.From`/`c.To` directly with no such switch and was unaffected, confirming the switch was the defect rather than an intentional normalization step.
- **Outcome:** `condition[T].Values()` now returns `[]any{c.Field, c.Value}` directly, exactly as `betweenCondition.Values()` already did — `database/sql` binds every type the `number` constraint allows correctly without help. Added `TestTable_QueryOneNonLiteralNumericType`, which inserts a row with an `int64` id and confirms `Equal[int64]` now finds it (it did not, before this commit). Complexity delta: `condition.Values()` 1→0 (the type switch was removed entirely). `go build`, `go vet`, and `go test -race ./...` all pass.

### 3. Paginated queries have no `ORDER BY` — page contents and ordering are not actually guaranteed ✅ Resolved

- **File(s):** `table.go` (`Table.QueryManyWithPagination`, `TableWithTx.QueryManyWithPagination`, new `paginationQuery` helper)
- **Dimension(s):** Correctness
- **Priority:** High
- **Resolved in:** (this commit)
- **Description:** Both `QueryManyWithPagination` implementations built `SELECT data FROM ... WHERE ... LIMIT n OFFSET m` with no `ORDER BY` clause. SQL does not guarantee row order without one; the only reason `pagination_test.go`'s exact-sequence assertions passed was that SQLite happened to return rows from a plain table scan in rowid insertion order — an implementation detail of the query plan, not a documented guarantee.
- **Outcome:** Extracted the query-building logic duplicated across both `QueryManyWithPagination` methods into a single `paginationQuery(tableName, clauseSQL string, limit, offset uint64) string` helper that always appends `ORDER BY rowid` before `LIMIT`/`OFFSET`. `TestPaginationQuery` pins the exact generated SQL for all four limit/offset combinations. While unifying the two call sites, found and fixed a second, previously untested bug the extraction exposed: `TableWithTx.QueryManyWithPagination` omitted `LIMIT` entirely when `limit == 0`, so an offset-only call produced a bare `... OFFSET n` with no preceding `LIMIT`, which SQLite rejects outright (verified live: `"SQL logic error: near \"OFFSET\": syntax error"`) — `Table`'s version already worked around this with `LIMIT -1` for the same case, so the shared helper now does this unconditionally for both. Added `TestTableWithTx_QueryManyWithPagination_OffsetOnly` (failed before this fix) and `TestTable_QueryManyWithPagination_StableUnderIndex` (a realistic scenario with rows inserted out of rowid/id order and a competing index on the field used in the query, confirming callers observe the documented stable order). Complexity delta: `(*Table).QueryManyWithPagination` 15→12, `(*TableWithTx).QueryManyWithPagination` 14→12 (both dropped, from de-duplicating the query-building logic into the new `paginationQuery` helper, which carries complexity 3 as new code). `go build`, `go vet`, and `go test -race ./...` all pass.

### 4. `rows.Close()` error can never reach the caller — unnamed return values make the deferred capture a no-op ✅ Resolved

- **File(s):** `table.go` (`Table.QueryManyWithPagination`, `TableWithTx.QueryManyWithPagination`)
- **Dimension(s):** Correctness
- **Priority:** Medium
- **Resolved in:** (this commit)
- **Description:** Both methods deferred a closure that assigned `rows.Close()`'s error into the local `err` variable "so it isn't lost" — but the enclosing function signature used unnamed return values (`([]T, error)`). `return results, nil` evaluates and binds the return values *before* the deferred closure runs, so mutating the local `err` afterward had no effect on what was already returned. Duplicated verbatim at both call sites.
- **Outcome:** Both methods now use named return values (`(results []T, err error)`), so the deferred `rows.Close()` assignment actually reaches the caller when a close fails after a successful, fully-drained iteration. Simplified the deferred closure's nested `if closeErr != nil { if err == nil { ... } }` into a single `if closeErr != nil && err == nil`. A genuine `rows.Close()` failure is very difficult to force deterministically against the real SQLite driver without introducing a mock abstraction this small library doesn't otherwise have (and which would be disproportionate to add solely for this), so this was verified via the well-established Go named-return/defer semantics plus the full existing test suite continuing to pass unmodified, rather than a new forced-failure test. Complexity delta: both methods 12→10 (the nested defer condition flattened). `go build`, `go vet`, and `go test -race ./...` all pass.

### 5. `hasIndex` always returns `true` and has no caller that uses its result — delete it ✅ Resolved

- **File(s):** `table.go`
- **Dimension(s):** Correctness
- **Priority:** Medium
- **Resolved in:** (this commit)
- **Description:** `hasIndex` ran a `SELECT ... FROM sqlite_master` via `db.ExecContext`, which discards any result rows, then unconditionally returned `true` unless the database itself errored — it reported an index exists regardless of whether a matching row was found. Its only caller, `TestTable_CreateIndex`, discarded the boolean.
- **Outcome:** Deleted `hasIndex` entirely. `TestTable_CreateIndex`'s call to it (which only checked for an error that could never meaningfully occur) was replaced with a direct `sqlite_master` query that actually asserts the index row exists — the same pattern `TestTable_CreateIndexes_BareFieldNamesDoNotCollide` already used elsewhere in the same file. Complexity delta: n/a (function removed). `go build`, `go vet`, and `go test -race ./...` all pass.

### 6. No executable `Example` functions and no `examples/` directory, despite the project's own documentation rules requiring both ✅ Resolved

- **File(s):** README.md; `example_test.go` (new), `examples/basic-usage/` (new)
- **Dimension(s):** Documentation
- **Priority:** Medium
- **Resolved in:** (this commit)
- **Description:** The project's own `.claude/rules/go-testing.md` requires all code examples to be executable `func Example...` functions; `AGENTS.md` separately requires standalone runnable programs under `examples/`. Neither existed: the README's Quick Start was a plain, unverified code block, and there were no `func Example...` functions anywhere in the repo.
- **Outcome:** Added `example_test.go` with `Example()` (mirroring the README's Quick Start exactly — opens a store, creates a table, indexes a field, inserts a document, queries it with a combined `And`/`GreaterThanOrEqual`/`Contains` clause, and verifies the printed output) and `ExampleAnd()` (the README's Querying API combinator snippet, asserting the exact generated `Clause()` string). Both run and are output-checked by `go test`. Added `examples/basic-usage/` with a complete, runnable `package main` program and its own `README.md` (prerequisites, run instructions, expected output), per `AGENTS.md`'s convention — built and run directly to confirm its documented output (`Found: Alice (30)`) matches reality. `go build ./...`, `go vet ./...`, and `go test -race ./...` all pass with the new files included.

### 7. Existing tests use bare `t.Fatal`/`t.Errorf` throughout, contradicting the project's own testify mandate ✅ Resolved

- **File(s):** `store_test.go`, `table_test.go`, `clause_test.go`, `pagination_test.go`, `transaction_test.go`, `combined_test.go`
- **Dimension(s):** Good Engineering Practices
- **Priority:** Medium
- **Resolved in:** 1e97309, 69a6b71, c65d4e4, 0fa003d, 521ccce, d9685c7
- **Description:** `.claude/rules/go-testing.md` is explicit that all test assertions must use `github.com/stretchr/testify`, not bare `t.Error`/`t.Fatal`/manual comparisons. Every test in the repo used manual `if err != nil { t.Fatal(...) }` / `if got != want { t.Errorf(...) }` comparisons instead — a repo-wide convention mismatch, not an isolated lapse.
- **Outcome:** Per user decision (asked explicitly, since this adds a new dependency to `go.mod` — exactly the kind of decision this finding itself said should get sign-off first), did a full conversion now rather than a going-forward-only split. Added `github.com/stretchr/testify` and converted all six existing test files to `assert`/`require`, one file per commit: `store_test.go` (1e97309, which also added the dependency), `table_test.go` (69a6b71), `clause_test.go` (c65d4e4), `pagination_test.go` (0fa003d), `transaction_test.go` (521ccce), `combined_test.go` (d9685c7, completing the conversion). Along the way, replaced several manual "check length, then loop comparing each element" patterns with single `assert.Equal`/`assert.Contains` calls against a full expected slice (precise element-by-element comparison, clearer failure diffs), and added a small `fooIDs` helper in `pagination_test.go` (reused by `combined_test.go`) to extract a result slice's IDs for comparison against an expected sequence in one call. `go build`, `go vet`, and `go test -race ./...` pass after every commit in the sequence.

### 8. `Table.Update` discards `RowsAffected`, unlike `Table.Delete` — but fixing it is a breaking API change on a released module ✅ Resolved

- **File(s):** `table.go` (`Table.Update`, `TableWithTx.Update`, new `UpdateWithCount` on both)
- **Dimension(s):** Good Engineering Practices
- **Priority:** Low
- **Resolved in:** (this commit)
- **Description:** `Delete` returned `(int64, error)` so callers could tell whether anything matched; `Update` computed `rowsAffected` internally and discarded it, returning only `error`. `go.mod`'s `release.yml` tags real versions, so changing `Update`'s signature in place would break external consumers pinned to it.
- **Outcome:** Added `UpdateWithCount(ctx, clause, newVal) (int64, error)` on both `Table` and `TableWithTx`, containing the real update logic (including the `rowsAffected` lookup that was already being computed, just discarded). `Update` is now a thin wrapper: `_, err := UpdateWithCount(...); return err` — its signature and behavior are unchanged, so this is purely additive. This also incidentally removed a small piece of dead code noticed while extracting the helper: the original `if rowsAffected == 0 { return nil } return nil` had identical bodies on both branches. Added `TestTable_UpdateWithCount` and `TestTableWithTx_UpdateWithCount`, each covering both a matching and a non-matching clause. Complexity delta: `(*Table).Update` and `(*TableWithTx).Update` 5→4 on the new `UpdateWithCount` (the dead branch is gone), with the thin `Update` wrapper carrying no branching at all. `go build`, `go vet`, and `go test -race ./...` all pass.

### 9. Redundant `ctx.Err()` guards on write paths, absent on read paths — remove rather than extend ✅ Resolved

- **File(s):** `table.go` (`Insert`, `Delete`, `UpdateWithCount` on both `Table` and `TableWithTx`)
- **Dimension(s):** Good Engineering Practices
- **Priority:** Low
- **Resolved in:** (this commit)
- **Description:** `Insert`, `Update` (now `UpdateWithCount`), and `Delete` each opened with `if ctx.Err() != nil { return ..., fmt.Errorf("context error before %s: %w", ..., ctx.Err()) }`, but `QueryOne`, `QueryMany`, `QueryManyWithPagination`, and `Count` had no equivalent check. `database/sql`'s `*Context` methods already check context cancellation internally and return an error derived from `ctx.Err()`, so the explicit guard added no correctness, only different wrapping text.
- **Outcome:** Removed all six guards (`Insert`, `Delete`, `UpdateWithCount` on both `Table` and `TableWithTx`) rather than adding matching ones to the four read paths. Verified live with a pre-cancelled context that `Insert`, `Delete`, and `UpdateWithCount` still correctly return an error (`"failed to insert data: context canceled"`, etc.) from `ExecContext` alone, confirming the guards were purely redundant. Complexity delta: all six methods dropped by exactly 1 (the removed branch) — `Insert`/`Delete` 3→2, `UpdateWithCount` 4→3. `go build`, `go vet`, and `go test -race ./...` all pass. This was the last open finding from the review; see `claude-review-architecture.md` for the (now empty) open-findings state.

### 10. Index names collide, and the losing `CreateIndex`/`CreateUniqueIndex` reports success without creating anything ✅ Resolved

- **File(s):** `table.go` (`escapeFieldName`, `joinEscapedFieldNames`, `constructIndexName`, `CreateIndex`), `unique.go` (`uniqueIndexName`, `CreateUniqueIndex`)
- **Dimension(s):** Correctness, Beta-Release Readiness
- **Priority:** High
- **Resolved in:** 9896898
- **Description:** An index name is `idx_<table>_<fields joined by "_">`. Field names have `.` replaced by `__`, but an `_` already inside a table or field name is left as it is. Several distinct inputs therefore map to the same name. All of the following were confirmed by probe:
  - **Composite fields:** `("$.A", "$.B_C")` and `("$.A_B", "$.C")` both become `uidx_t_A_B_C`.
  - **Across tables:** table `a` with field `$.b_c` and table `a_b` with field `$.c` both become `uidx_a_b_c`. SQLite index names are global to the database, not per table.
  - **Case only:** `$.Name` and `$.name` become `uidx_t_Name` and `uidx_t_name`. SQLite identifiers are case-insensitive, so these are the same index.
  - **Path spelling:** `$.ID` and `ID` both become `idx_t_ID`, because of `TrimPrefix("$.")`, yet they produce different expression text.

  Every create statement uses `IF NOT EXISTS`, so the second create is a no-op that returns the index name and a `nil` error. For `CreateUniqueIndex` this is a silent loss of a data-integrity guarantee: the caller believes the key is unique, the database does not enforce it, and `UpsertByKey` then fails with `ErrNoUniqueIndex` (confirmed on the cross-table case). For `CreateIndex`, queries quietly run without the index.
- **Outcome:** Added `index.go` with `ensureIndex`, which both `CreateIndex` and `CreateUniqueIndex` now use. Before creating, it looks the name up in `sqlite_master` case-insensitively across every object type (tables, indexes, views and triggers share SQLite's namespace). If a *different* object holds the name, the index gets a deterministic `<name>_<8 hex chars of sha256(definition)>` instead, so calling again finds it under the same name. After creating, it checks that the object under the name really is the requested index, and otherwise returns the new `ErrIndexConflict`; success is never reported for an index that doesn't exist. This deviates from the recommendation of switching every index to hash-based names: readable names are kept wherever they don't collide, so existing databases keep their indexes and no duplicate indexes are created on upgrade. Every release from v0.1.0 to v0.12.2 wrote index DDL in the exact form `matches` compares against; `TestTable_CreateIndex_FindsIndexesFromReleasedVersions` (bc5b863) pins this both for indexes as written and after `Migrate` recreates them. `CreateIndex` now also returns `""` on error. New `index_test.go` covers the four collision shapes (underscore moved between composite fields, case-only, `$.x` vs `x`, cross-table) by asserting that both indexes exist and the second is enforced (`ErrDuplicateKey`), plus a name held by a table. Complexity: `CreateIndex` 1→1, `CreateUniqueIndex` 4→4 (an extra conflict branch was removed again to keep it at 4); the new `ensureIndex` is 7.

### 11. Table names are interpolated into SQL without escaping, behind invariants that callers can break ✅ Resolved

- **File(s):** `table.go` (`Table.Name`, `tableName`, `NewTable`, every `fmt.Sprintf` with `` `%s` ``), `unique.go`, `migrate.go`
- **Dimension(s):** Security, Correctness
- **Priority:** Medium
- **Resolved in:** d5c1b9c
- **Description:** Every statement wraps the table name in backticks but never escapes a backtick inside it. Safety relies on two invariants. Neither holds:
  - `Table.Name` is an exported, writable field. Setting it after construction bypasses `NewNamedTable`'s `validTableName` check; a probe that set it to `` t` WHERE 1=1; -- `` got that text through to the driver. The driver rejected it as multi-statement misuse, not as a validation failure.
  - The name `NewTable` derives from the type is never validated, and `reflect.Name`'s error is discarded (`t, _ :=`). An anonymous struct type produces a name containing spaces and quotes. One with a backtick in a struct tag, `struct{ A string "x`y" }`, breaks out of the quoting: `NewTable` fails with `near "y": syntax error`. Generic types produce names that include import paths, such as `nosqlite_gen[github_com/dioad/nosqlite_probea]`.

  Attacker-controlled Go type names are unrealistic. The point is that the `#nosec G201` justifications on these statements depend on properties that the public API does not enforce.
- **Outcome:** Added `quoteIdent`, which doubles backticks, and used it at every table and index interpolation site in `ops.go`, `table.go`, `unique.go`, `index.go` and `migrate.go`. Operations now read an unexported `name` fixed at creation. Unexporting `Name`, the recommendation's first option, would break the released API, so the non-breaking option was taken: `Name` stays, documented and deprecated as a copy that has no effect when changed, and a `TableName()` accessor is added. **Correction to the finding:** `reflect.Name` returns `(name, isPointer)`, not an error, so nothing was being discarded. The real gap there was that `NewTable[any]` panicked on a nil `reflect.Type`. `tableName` now uses the standard library's `reflect.TypeFor`, which drops the `github.com/dioad/reflect` dependency and yields identical names for concrete types, and `NewTable` returns `ErrInvalidTableName` for interface types. Other derived names are not rejected, since that would break callers using generic types; because they are now quoted they are safe, and the godoc and README steer anonymous and generic types to `NewNamedTable`. Tests cover `quoteIdent`, a backtick in a type-derived name (insert and read back), `NewTable[any]`, and a changed `Name` having no effect. Complexity: `NewTable` 0→1 and `tableName` 0→1, accepted because each is a guard the fix needs.

### 12. `NewStore(ctx, ":memory:")` gives every pooled connection its own, separate, empty database ✅ Resolved

- **File(s):** `store.go` (`NewStore`), `README.md`
- **Dimension(s):** Correctness, Documentation
- **Priority:** Medium
- **Resolved in:** 3eac1c5
- **Description:** `database/sql` opens more connections on demand, and each connection to `:memory:` is a private in-memory database. A probe created a table, opened a transaction (which pins one connection), then called `Count`. The second connection failed with `no such table: mem`. Tests and quick prototypes are exactly where callers reach for `:memory:`, and the failure is intermittent: it depends on pool pressure. Nothing documents or guards against it.
- **Outcome:** `NewStore` detects in-memory paths with `isInMemory` (`""`, `:memory:`, `file::memory:`, `mode=memory`) and calls `SetMaxOpenConns(1)`. Rewriting to a shared-cache URI was rejected because it trades the bug for `SQLITE_LOCKED` errors under concurrency, which `busy_timeout` does not wait out. The godoc and a new README section explain the consequence: an open `Transaction` holds the only connection. `TestNewStore_InMemory` (20 concurrent insert/count goroutines) was confirmed to fail with `no such table` without the fix. Complexity: `NewStore` 4→5, accepted for the single branch the fix requires; detection lives in the separate `isInMemory`.

### 13. `Upsert` inserts a new row on every call when `newVal` does not satisfy `clause` ✅ Resolved

- **File(s):** `table.go` (`TableWithTx.Upsert`, `Table.Upsert`), `README.md`
- **Dimension(s):** Correctness, Documentation
- **Priority:** Medium
- **Resolved in:** 40e682e
- **Description:** `Upsert(ctx, Equal("$.ID", "k"), P{ID: "other"})` finds no row matching `$.ID = 'k'`, so it inserts. The inserted row has `ID = "other"`, so the next call with the same clause again finds nothing and inserts again; a probe produced three rows from three calls. This is the idempotency trap that "upsert" is supposed to prevent, and it happens silently. The godoc and README describe the clause as identifying the row but never say that the stored value must match it. A common mismatch, such as comparing a string `"1"` against a stored number `1` (`->>` yields an integer, which never equals bound text), triggers the same growth.
- **Outcome:** `Upsert` now checks the clause against the value *before* writing, with `SELECT COUNT(*) FROM (SELECT ? AS data) WHERE <clause>`. This works because clauses only ever refer to the `data` column. On a mismatch it returns the new `ErrValueDoesNotMatchClause` without writing anything, so no savepoint is needed and a caller's transaction stays usable. This is simpler than the recommended check after writing. The godoc on both methods and the README document the requirement, including the string-vs-number pitfall, and point to `UpsertByKey`. Tests cover the insert path, the string-vs-number clause, the update path (nothing changes across repeated calls), and a `TableWithTx` that stays usable. Complexity: `TableWithTx.Upsert` 8→8, because the check is folded into the existing marshal step (`tableOps.upsertValue`, 3).

### 14. `Table` and `TableWithTx` duplicate almost every operation, and the copies are already diverging ✅ Resolved

- **File(s):** `table.go`, `unique.go` (`execer`), `migrate.go` (`queryer`)
- **Dimension(s):** Good Engineering Practices, Low Coupling/Complexity, Hexagonal Architecture
- **Priority:** Medium
- **Resolved in:** 9f45fcd (extraction), a99fc0c (behaviour)
- **Description:** These methods each exist twice, with near-identical bodies against `*sql.DB` and `*sql.Tx`: `Insert`, `QueryOne`, `QueryManyWithPagination`, `UpdateWithCount`, `Delete`, `DeleteAllButNewest`, `QueryAfter` and `Count`. The two copies have already drifted:
  - `TableWithTx.Count` wraps its error (`failed to count rows`); `Table.Count` returns the raw error.
  - Only the `Table` copies carry the `#nosec` justifications.

  Some code already goes through a shared function: `UpsertByKey` uses a single `upsertByKey` over an `execer` interface, and `Migrate` uses a separate `queryer`. Two one-method interfaces exist for what is one concept. Any new operation, or any fix to an existing one, has to be applied twice, and nothing tests that the two variants behave the same.
- **Outcome:** Phased refactor. **9f45fcd**, no behaviour change: new `ops.go` with one unexported `dbtx` interface (replacing both `execer` and `queryer`) and a `tableOps[T]` that implements `insert`, `queryOne`, `queryManyWithPagination`, `updateWithCount`, `delete`, `deleteAllButNewest`, `queryAfter`, `count` and `upsertByKey` once. The `Table` and `TableWithTx` methods became one-line delegations, cutting `table.go` by about 300 lines; the existing tests passed unmodified, and `Count`'s differing wrapping was deliberately preserved. **a99fc0c**: `tableOps.count` now wraps its error for both, and the new `TestTableAndTableWithTx_BehaveAlike` runs one script of every shared operation through each type and requires identical transcripts. Complexity: the duplicated `QueryManyWithPagination` (10, twice) now exists once; production cognitive complexity across the package went from 169 to 160 after all findings in this batch.

### 15. CI does not enforce the checks `make verify` defines, and uses deprecated workflow features ✅ Resolved

- **File(s):** `.github/workflows/go.yml`, `.github/workflows/release.yml`, `Makefile`
- **Dimension(s):** Beta-Release Readiness, Good Engineering Practices
- **Priority:** Medium
- **Resolved in:** 62a68de
- **Description:** `make verify` runs `go fmt`, `go fix`, `golangci-lint`, `gosec`, `go vet`, `go test -race` and `go build`. The PR workflow runs only `go vet` and the tests, so a change that fails lint or gosec can merge green. The workflows have also aged:
  - `go.yml` uses `actions/setup-go@v2`, while `release.yml` uses v5.
  - Both run `go get -v -t -d ./...`. The `-d` flag is deprecated, and `go get` outside module-update use is a no-op at best.
  - `release.yml` uses the deprecated `::set-output` command.
  - The tests run twice: once plain, then again with `-race`.
- **Outcome:** `go.yml` now runs the `make verify` checks without mutating anything: it fails on a `gofmt` or `go fix` diff, then builds, vets, runs `golangci-lint` (via `golangci-lint-action@v8`, pinned to the locally used v2.16.0) and `gosec`, and runs the tests once with `-race`. It uses `setup-go@v5` and has read-only `permissions`. `release.yml` replaces `::set-output` with `$GITHUB_OUTPUT` and `go get -d` with `go mod download`, runs the tests once, and replaces the archived `actions/create-release@v1` with `gh release create`; its `upload_url` output was never read. `actionlint`, which also shellchecks the `run:` scripts, passes. **Not yet exercised on GitHub**, since nothing was pushed: the first CI run after pushing is the real check. `gosec` is installed `@latest` and is unpinned.

### 16. Empty `ContainsAll`/`ContainsAny` and zero-field `CreateIndex` generate invalid SQL ✅ Resolved

- **File(s):** `clause.go` (`containsCondition.Clause`), `table.go` (`CreateIndex`, `CreateIndexes`)
- **Dimension(s):** Correctness
- **Priority:** Low
- **Resolved in:** ca7b33a
- **Description:** `ContainsAny[string]("$.tags")`, called with no values, renders `()`, and the query fails with `near ")": syntax error`. `CreateIndex(ctx)` with no fields does the same and returns the name `"idx_t_"` alongside the error. By contrast, `In("$.A")` with no values works: SQLite accepts `IN ()`. Callers that build value lists dynamically will hit the inconsistent behaviour, and the variadic signature does not suggest that an empty list is illegal.
- **Outcome:** `ContainsAll` with no values renders `(1 = 1)`, matching everything as `And()` does, and `ContainsAny` with no values renders `(1 = 0)`; both are documented. `CreateIndex` with no fields is rejected up front through `validateKeyFields`, whose message is now "at least one field is required". Tests cover both, including the empty `ContainsAny` inside an `Or`. Complexity: `containsCondition.Clause` 2→3, accepted: the empty case is one branch the fix needs, and moving it into the constructor only moves the point. `CreateIndex` stays at 1. While doing this, `Or()` with no clauses was found to match every row; that is recorded as new open finding #22.

### 17. SQL-safety justifications are stale, and the `#nosec` reasoning assumes every `Clause` is built by this package ✅ Resolved

- **File(s):** `table.go` (`paginationQuery`, `deleteAllButNewestQuery`, `queryAfterQuery`, every `"%s ...", "INSERT INTO"`-style format), `migrate.go` (`migrateTable`), `clause.go` (`Clause`)
- **Dimension(s):** Security, Documentation
- **Priority:** Low
- **Resolved in:** 22241b8
- **Description:** This is the same class of problem as resolved finding #1, re-emerging as the code changes:
  - `paginationQuery`'s comment says clause SQL "embeds no caller data at all, only `?` placeholders". Since `jsonField` was introduced, validated field paths are interpolated literally.
  - `deleteAllButNewestQuery` and `migrateTable` cite only `tableName[T]()` and omit `NewNamedTable`.
  - Several statements are built as `fmt.Sprintf("%s `%s` ...", "INSERT INTO", name)`. Splitting the SQL keyword into an argument appears to exist only to stop gosec from recognising the SQL. That hides the call site from the linter, where a `#nosec` comment with a reason would justify it.
  - `Clause` is an exported interface. A caller can implement it and return arbitrary SQL from `Clause()`, which every `Table` method then interpolates. That is a legitimate escape hatch, but it is undocumented, and it contradicts the "embeds only `?` placeholders" justification.
- **Outcome:** SQL keywords are written literally, so gosec now sees every statement. The single rationale for the package's SQL construction (quoted names, placeholder-only clause values, `validIndexField`-validated path literals, validated index expressions, `%d` integers, and trusted custom `Clause` implementations) is on `quoteIdent`, and all 13 `#nosec G201` comments now read `see quoteIdent`. The `Clause` godoc states that SQL returned by an implementation outside the package is used as is. gosec: 13 nosec, 0 issues. Complexity unchanged.

### 18. `QueryOne` returns an arbitrary row when more than one matches ✅ Resolved

- **File(s):** `table.go` (`Table.QueryOne`, `TableWithTx.QueryOne`)
- **Dimension(s):** Correctness, Documentation
- **Priority:** Low
- **Resolved in:** 3187240
- **Description:** `QueryOne` is `SELECT data ... WHERE <clause> LIMIT 1` with no `ORDER BY`. When several rows match, which one comes back depends on the query plan, for example whether an index is used, and can change when an index is added. Resolved finding #3 fixed the same issue for pagination, but `QueryOne` was not covered.
- **Outcome:** `tableOps.queryOne` now orders by `rowid` before `LIMIT 1`, so `QueryOne` returns the oldest match on both `Table` and `TableWithTx`, as documented. `TestTable_QueryOne_ReturnsOldestMatch` puts an index on `$.id` and inserts ids 3, 1, 2. Before the fix it returned id 1, the index order; now it returns 3. Complexity unchanged.

### 19. Inconsistent error wrapping on `Table`'s schema and count operations ✅ Resolved

- **File(s):** `table.go` (`Table.Count`, `createTableWithName`, `CreateIndex`), `unique.go`
- **Dimension(s):** Good Engineering Practices
- **Priority:** Low
- **Resolved in:** 673c14c
- **Description:**
  - `Table.Count`, `createTableWithName` (and through it `NewTable`), and `CreateIndex` return raw driver errors. Every other operation wraps with context (`failed to ...: %w`), and `CreateUniqueIndex` wraps with the index name.
  - `CreateIndex` also returns a non-empty index name alongside an error, whereas `CreateUniqueIndex` returns `""`.

  Callers looking at a failure from `NewTable` see `SQL logic error: ...` with no indication of which table or statement failed.
- **Outcome:** `CreateTable`, and through it `NewTable` and `NewNamedTable`, now wraps as `failed to create table %q`. `ensureIndex` wraps a failing CREATE as `failed to create index %s` with `%w`, so `CreateUniqueIndex` can still detect a unique violation, and `CreateUniqueIndex` no longer wraps it a second time. The other parts of this finding landed with earlier commits: `Table.Count`'s wrapping in a99fc0c (#14), and `CreateIndex` returning `""` on error in 9896898 (#10). Tests cover a closed store and a dropped table. Complexity: `CreateTable` 0→1, accepted for the error branch; `CreateUniqueIndex` 4→4.

### 20. Production `Table` and `TableWithTx` structs carry a test-only hook ✅ Resolved

- **File(s):** `table.go` (`Table.beforeUpsertInsert`, `TableWithTx.beforeUpsertInsert`, `WithTransaction`)
- **Dimension(s):** Good Engineering Practices, Low Coupling/Complexity
- **Priority:** Low
- **Resolved in:** f4d8b16
- **Description:** `beforeUpsertInsert` exists only so a test can pause `Upsert` between deciding to insert and inserting. It is a field on both production structs, copied by `WithTransaction` and checked on every `Upsert`. The cost is small, but it couples the production types to one test's needs, and it is a pattern that tends to accumulate.
- **Outcome:** Removed `beforeUpsertInsert` from both structs and from `WithTransaction`, without moving it to a package-level hook, which would be global mutable state read by every parallel test's `Upsert`. `TestTable_Upsert_HoldsWriteLockUntilInsert` now drives the race from outside. The first `Upsert` runs through `TableWithTx` in an open transaction holding the write lock, and a concurrent `Table.Upsert` of the same key must not finish before the commit, and must then replace the row rather than insert. A deliberately broken `Table.Upsert`, which checked for the row outside its transaction, was confirmed to fail the new test with a duplicate row. Complexity: `TableWithTx.Upsert` 8→7.

### 21. `golang.org/x/exp` is a pseudo-versioned dependency used only for numeric constraints, and `clause.go` has dead code ✅ Resolved

- **File(s):** `clause.go` (`number`, `combinatorClause.Values`), `go.mod`
- **Dimension(s):** Good Engineering Practices, Security (dependency exposure)
- **Priority:** Low
- **Resolved in:** 45716fb
- **Description:**
  - The only use of `golang.org/x/exp` is `constraints.Integer | constraints.Float`. `x/exp` is explicitly unstable, versioned by commit pseudo-version, and frequently bumped; it is an unnecessary supply-chain and churn surface for a two-line type constraint.
  - `combinatorClause.Values` contains a commented-out line (`// valuesOne := slices.Clone(...)`) left from an earlier implementation.
- **Outcome:** `number` now spells out the integer and float type set locally (`~int | ... | ~float64`), the `golang.org/x/exp` requirement is gone, and the dead comment in `combinatorClause.Values` is deleted. `go mod tidy` (also run with `GOWORK=off`, to rule out the shared workspace) now lists `golang.org/x/tools` as an indirect requirement at the already-selected version: `modernc.org/libc` needs it, and `x/exp`'s requirement used to pin it implicitly. Complexity unchanged.

### 22. `Or()` with no clauses matches every row ✅ Resolved

- **File(s):** `clause.go` (`combinatorClause.Clause`, `Or`)
- **Dimension(s):** Correctness
- **Priority:** Low
- **Resolved in:** 5b7ce02
- **Description:** `combinatorClause.Clause` renders an empty clause list as `(1 == 1)` whatever its combinator. That is right for `And()`, whose godoc says so and which `All()` builds on. For `Or()` it is wrong: a disjunction of nothing is false, but `Or()` matches every row. Callers that build an `Or` from a dynamic list therefore get the whole table when the list is empty. Resolved finding #16 gave `ContainsAny()` the opposite, correct meaning (no values matches nothing), so the two now disagree. Found while resolving #16; not fixed there, to keep that commit to its finding.
- **Outcome:** Each combinator now has an `identity()`: `(1 == 1)` for AND, as before, and `(1 = 0)` for OR, since a disjunction of no conditions is false. `combinatorClause.Clause` renders an empty list as its combinator's identity, so `Or()` matches nothing and an `Or` built from an empty list selects nothing. `containsCondition` reuses `identity()` for empty `ContainsAll`/`ContainsAny`, replacing the two hand-written cases added in #16. `And` and `Or` document their empty behaviour, and the README notes the change. The commit carries a `BREAKING CHANGE:` footer, because callers relying on `Or()` matching every row now get no rows. Tests: `TestCombinatorClause_Empty` covers both SQL texts, and `TestTable_QueryManyEmptyCombinators` checks results for `And()`, `Or()`, and empty combinators nested in `Or` and `And`. Reverting `identity()` to the old always-true text was confirmed to fail three of its cases. Complexity: `combinatorClause.Clause` 1→1, `containsCondition.Clause` 3→2 (down), and the new `identity` is 1.
