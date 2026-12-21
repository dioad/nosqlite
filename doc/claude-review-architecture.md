# Architecture Review: `github.com/dioad/nosqlite`

_Reviewed: 2026-12-21 — branch `feat/table-upsert` (9ba10ce)_

---

## Executive Summary

`nosqlite` remains a small, healthy single-package library (6 source files, ~2,100 lines). `make verify`'s Go checks pass cleanly. Build, vet, `go test -race` and golangci-lint all report no issues, coverage is 86%, and no production function exceeds cognitive complexity 10. Since the October review the library has added named tables, schema migration, `Upsert`, unique indexes and `UpsertByKey`. The most serious theme in this new surface is **naming SQL objects**. Index names are built by a lossy, case-insensitive concatenation, and `CREATE ... IF NOT EXISTS` turns every collision into a silent success. A caller can therefore believe a unique constraint exists when none does. Table names are interpolated without escaping, and the invariants that make this safe can be bypassed. Recommended focus: fix index naming (#10), then identifier quoting and `:memory:` (#11, #12), then the `Upsert` duplicate trap (#13), before any wider release of the upsert/unique-index feature.

Every finding below except #15 (CI) and #21 (dependency hygiene) was confirmed with a throwaway probe test against the current code. Earlier findings 1–9 are resolved; see `claude-review-architecture-resolved.md`. Numbering continues from there.

Operability note: as an embedded library, nosqlite does not log or emit metrics, and that is correct. Callers who need query observability can wrap the `*sql.DB` they pass to `NewStoreWithDB`. No finding is raised for it.

---

## Findings

### 10. Index names collide, and the losing `CreateIndex`/`CreateUniqueIndex` reports success without creating anything

- **File(s):** `table.go` (`escapeFieldName`, `joinEscapedFieldNames`, `constructIndexName`, `CreateIndex`), `unique.go` (`uniqueIndexName`, `CreateUniqueIndex`)
- **Dimension(s):** Correctness, Beta-Release Readiness
- **Priority:** High
- **Status:** Open
- **Description:** An index name is `idx_<table>_<fields joined by "_">`. Field names have `.` replaced by `__`, but an `_` already inside a table or field name is left as it is. Several distinct inputs therefore map to the same name. All of the following were confirmed by probe:
  - **Composite fields:** `("$.A", "$.B_C")` and `("$.A_B", "$.C")` both become `uidx_t_A_B_C`.
  - **Across tables:** table `a` with field `$.b_c` and table `a_b` with field `$.c` both become `uidx_a_b_c`. SQLite index names are global to the database, not per table.
  - **Case only:** `$.Name` and `$.name` become `uidx_t_Name` and `uidx_t_name`. SQLite identifiers are case-insensitive, so these are the same index.
  - **Path spelling:** `$.ID` and `ID` both become `idx_t_ID`, because of `TrimPrefix("$.")`, yet they produce different expression text.

  Every create statement uses `IF NOT EXISTS`, so the second create is a no-op that returns the index name and a `nil` error. For `CreateUniqueIndex` this is a silent loss of a data-integrity guarantee: the caller believes the key is unique, the database does not enforce it, and `UpsertByKey` then fails with `ErrNoUniqueIndex` (confirmed on the cross-table case). For `CreateIndex`, queries quietly run without the index.
- **Recommended fix:**
  1. Make names injective. For example, use a short hash of the exact index expression list and table name, such as `idx_<table>_<sha256(table + "\x00" + exprs)[:12]>`, optionally keeping a readable prefix. Lowercase the readable part so that case alone never decides uniqueness.
  2. Stop trusting `IF NOT EXISTS`. After the create, read `sqlite_master` (`type='index' AND name=?`) and return an error if `tbl_name` or `sql` differs from what was asked for. This also protects databases that already hold indexes under the old names.
  3. Decide how existing indexes are handled. The simplest option is to keep them: a different name scheme just creates a new index alongside. Optionally have `Migrate` drop old-scheme `idx_`/`uidx_` indexes whose definition has been recreated under the new name.
  4. Add regression tests for each of the four collision shapes above.

### 11. Table names are interpolated into SQL without escaping, behind invariants that callers can break

- **File(s):** `table.go` (`Table.Name`, `tableName`, `NewTable`, every `fmt.Sprintf` with `` `%s` ``), `unique.go`, `migrate.go`
- **Dimension(s):** Security, Correctness
- **Priority:** Medium
- **Status:** Open
- **Description:** Every statement wraps the table name in backticks but never escapes a backtick inside it. Safety relies on two invariants. Neither holds:
  - `Table.Name` is an exported, writable field. Setting it after construction bypasses `NewNamedTable`'s `validTableName` check; a probe that set it to `` t` WHERE 1=1; -- `` got that text through to the driver. The driver rejected it as multi-statement misuse, not as a validation failure.
  - The name `NewTable` derives from the type is never validated, and `reflect.Name`'s error is discarded (`t, _ :=`). An anonymous struct type produces a name containing spaces and quotes. One with a backtick in a struct tag, `struct{ A string "x`y" }`, breaks out of the quoting: `NewTable` fails with `near "y": syntax error`. Generic types produce names that include import paths, such as `nosqlite_gen[github_com/dioad/nosqlite_probea]`.

  Attacker-controlled Go type names are unrealistic. The point is that the `#nosec G201` justifications on these statements depend on properties that the public API does not enforce.
- **Recommended fix:**
  1. Add a `quoteIdent(name string) string` helper that doubles embedded backticks. Use it at every interpolation site, so safety no longer depends on where the name came from.
  2. Make `Name` read-only: unexport the field and add a `Name()` accessor. This is a breaking API change; if a deprecation window is wanted, keep the field but document it as read-only and have methods read from an unexported copy.
  3. In `NewTable`, handle `reflect.Name`'s error. Optionally reject derived names that fail `validTableName` and point the caller to `NewNamedTable`; at minimum, document that anonymous and generic types produce unstable names.

### 12. `NewStore(ctx, ":memory:")` gives every pooled connection its own, separate, empty database

- **File(s):** `store.go` (`NewStore`), `README.md`
- **Dimension(s):** Correctness, Documentation
- **Priority:** Medium
- **Status:** Open
- **Description:** `database/sql` opens more connections on demand, and each connection to `:memory:` is a private in-memory database. A probe created a table, opened a transaction (which pins one connection), then called `Count`. The second connection failed with `no such table: mem`. Tests and quick prototypes are exactly where callers reach for `:memory:`, and the failure is intermittent: it depends on pool pressure. Nothing documents or guards against it.
- **Recommended fix:** In `NewStore`, detect in-memory DSNs (`:memory:`, `mode=memory`, an empty path). Either call `db.SetMaxOpenConns(1)`, which makes concurrent use serialize but stay correct, or reject them with an error naming a supported alternative. `file:<name>?mode=memory&cache=shared` is unsuitable as a recommendation because shared cache is incompatible with WAL. Document the behaviour in `NewStore`'s godoc and in the README, and add a test that runs a transaction alongside a non-transactional read on an in-memory store.

### 13. `Upsert` inserts a new row on every call when `newVal` does not satisfy `clause`

- **File(s):** `table.go` (`TableWithTx.Upsert`, `Table.Upsert`), `README.md`
- **Dimension(s):** Correctness, Documentation
- **Priority:** Medium
- **Status:** Open
- **Description:** `Upsert(ctx, Equal("$.ID", "k"), P{ID: "other"})` finds no row matching `$.ID = 'k'`, so it inserts. The inserted row has `ID = "other"`, so the next call with the same clause again finds nothing and inserts again; a probe produced three rows from three calls. This is the idempotency trap that "upsert" is supposed to prevent, and it happens silently. The godoc and README describe the clause as identifying the row but never say that the stored value must match it. A common mismatch, such as comparing a string `"1"` against a stored number `1` (`->>` yields an integer, which never equals bound text), triggers the same growth.
- **Recommended fix:** Inside the existing transaction, after the insert or update, check that the written row matches the clause:

  ```sql
  SELECT 1 FROM t WHERE rowid = ? AND <clause>
  ```

  Use `last_insert_rowid()` for the insert path. Keep the matched rowid from the update path, or re-run the count. If the row does not match, roll back and return a new `ErrValueDoesNotMatchClause` sentinel. Document the requirement on both `Upsert` methods and in the README, and point callers to `UpsertByKey`, which derives the key from the value and cannot have this problem.

### 14. `Table` and `TableWithTx` duplicate almost every operation, and the copies are already diverging

- **File(s):** `table.go`, `unique.go` (`execer`), `migrate.go` (`queryer`)
- **Dimension(s):** Good Engineering Practices, Low Coupling/Complexity, Hexagonal Architecture
- **Priority:** Medium
- **Status:** Open
- **Description:** These methods each exist twice, with near-identical bodies against `*sql.DB` and `*sql.Tx`: `Insert`, `QueryOne`, `QueryManyWithPagination`, `UpdateWithCount`, `Delete`, `DeleteAllButNewest`, `QueryAfter` and `Count`. The two copies have already drifted:
  - `TableWithTx.Count` wraps its error (`failed to count rows`); `Table.Count` returns the raw error.
  - Only the `Table` copies carry the `#nosec` justifications.

  Some code already goes through a shared function: `UpsertByKey` uses a single `upsertByKey` over an `execer` interface, and `Migrate` uses a separate `queryer`. Two one-method interfaces exist for what is one concept. Any new operation, or any fix to an existing one, has to be applied twice, and nothing tests that the two variants behave the same.
- **Recommended fix:** Follow the phased-refactor pattern.
  1. **Phase 1, no behavior change:** introduce one unexported `dbtx` interface that `*sql.DB` and `*sql.Tx` both satisfy (`ExecContext`, `QueryContext`, `QueryRowContext`), replacing `execer` and `queryer`. Move each operation into a free generic function, `queryOne[T](ctx, dbtx, name, clause)` and so on, and make both `Table` and `TableWithTx` methods one-line delegations. Existing tests must pass unmodified.
  2. **Phase 2:** harmonise error wrapping and the `#nosec` comments in the single remaining copy. Add a small table-driven test that runs each operation through both `Table` and `TableWithTx` and asserts identical results.

### 15. CI does not enforce the checks `make verify` defines, and uses deprecated workflow features

- **File(s):** `.github/workflows/go.yml`, `.github/workflows/release.yml`, `Makefile`
- **Dimension(s):** Beta-Release Readiness, Good Engineering Practices
- **Priority:** Medium
- **Status:** Open
- **Description:** `make verify` runs `go fmt`, `go fix`, `golangci-lint`, `gosec`, `go vet`, `go test -race` and `go build`. The PR workflow runs only `go vet` and the tests, so a change that fails lint or gosec can merge green. The workflows have also aged:
  - `go.yml` uses `actions/setup-go@v2`, while `release.yml` uses v5.
  - Both run `go get -v -t -d ./...`. The `-d` flag is deprecated, and `go get` outside module-update use is a no-op at best.
  - `release.yml` uses the deprecated `::set-output` command.
  - The tests run twice: once plain, then again with `-race`.
- **Recommended fix:** Change `go.yml` to install the tools and run `make verify`, or add `golangci/golangci-lint-action` and a gosec step. Move to `actions/setup-go@v5`, drop `go get -d` (use `go mod download` if anything is needed), replace `set-output` with `>> "$GITHUB_OUTPUT"`, and keep only the `-race` test run.

### 16. Empty `ContainsAll`/`ContainsAny` and zero-field `CreateIndex` generate invalid SQL

- **File(s):** `clause.go` (`containsCondition.Clause`), `table.go` (`CreateIndex`, `CreateIndexes`)
- **Dimension(s):** Correctness
- **Priority:** Low
- **Status:** Open
- **Description:** `ContainsAny[string]("$.tags")`, called with no values, renders `()`, and the query fails with `near ")": syntax error`. `CreateIndex(ctx)` with no fields does the same and returns the name `"idx_t_"` alongside the error. By contrast, `In("$.A")` with no values works: SQLite accepts `IN ()`. Callers that build value lists dynamically will hit the inconsistent behaviour, and the variadic signature does not suggest that an empty list is illegal.
- **Recommended fix:** In `containsCondition.Clause`, render an empty `ContainsAll` as `(1 = 1)`, since it vacuously matches, and an empty `ContainsAny` as `(1 = 0)`. This mirrors `And()`/`Or()` semantics. In `CreateIndex`, reuse `validateKeyFields`, which already requires at least one field, and return `""` with the error. Add tests for both cases.

### 17. SQL-safety justifications are stale, and the `#nosec` reasoning assumes every `Clause` is built by this package

- **File(s):** `table.go` (`paginationQuery`, `deleteAllButNewestQuery`, `queryAfterQuery`, every `"%s ...", "INSERT INTO"`-style format), `migrate.go` (`migrateTable`), `clause.go` (`Clause`)
- **Dimension(s):** Security, Documentation
- **Priority:** Low
- **Status:** Open
- **Description:** This is the same class of problem as resolved finding #1, re-emerging as the code changes:
  - `paginationQuery`'s comment says clause SQL "embeds no caller data at all, only `?` placeholders". Since `jsonField` was introduced, validated field paths are interpolated literally.
  - `deleteAllButNewestQuery` and `migrateTable` cite only `tableName[T]()` and omit `NewNamedTable`.
  - Several statements are built as `fmt.Sprintf("%s `%s` ...", "INSERT INTO", name)`. Splitting the SQL keyword into an argument appears to exist only to stop gosec from recognising the SQL. That hides the call site from the linter, where a `#nosec` comment with a reason would justify it.
  - `Clause` is an exported interface. A caller can implement it and return arbitrary SQL from `Clause()`, which every `Table` method then interpolates. That is a legitimate escape hatch, but it is undocumented, and it contradicts the "embeds only `?` placeholders" justification.
- **Recommended fix:** Write the SQL keywords literally and add an accurate, centralised justification, for example one doc comment on the `quoteIdent` helper from #11 that each `#nosec` references. State in the `Clause` godoc that the SQL a custom implementation returns is trusted and interpolated as is, so it must not contain caller data.

### 18. `QueryOne` returns an arbitrary row when more than one matches

- **File(s):** `table.go` (`Table.QueryOne`, `TableWithTx.QueryOne`)
- **Dimension(s):** Correctness, Documentation
- **Priority:** Low
- **Status:** Open
- **Description:** `QueryOne` is `SELECT data ... WHERE <clause> LIMIT 1` with no `ORDER BY`. When several rows match, which one comes back depends on the query plan, for example whether an index is used, and can change when an index is added. Resolved finding #3 fixed the same issue for pagination, but `QueryOne` was not covered.
- **Recommended fix:** Add `ORDER BY rowid`, so the oldest match is returned (or `DESC` if newest is the more useful contract), and document which row is returned. With #14 in place this is a one-line change.

### 19. Inconsistent error wrapping on `Table`'s schema and count operations

- **File(s):** `table.go` (`Table.Count`, `createTableWithName`, `CreateIndex`), `unique.go`
- **Dimension(s):** Good Engineering Practices
- **Priority:** Low
- **Status:** Open
- **Description:**
  - `Table.Count`, `createTableWithName` (and through it `NewTable`), and `CreateIndex` return raw driver errors. Every other operation wraps with context (`failed to ...: %w`), and `CreateUniqueIndex` wraps with the index name.
  - `CreateIndex` also returns a non-empty index name alongside an error, whereas `CreateUniqueIndex` returns `""`.

  Callers looking at a failure from `NewTable` see `SQL logic error: ...` with no indication of which table or statement failed.
- **Recommended fix:** Wrap each of these with the table or index name (`failed to create table %q: %w`, `failed to create index %s: %w`, `failed to count rows: %w`). Return `""` from `CreateIndex` on error. Fold this into Phase 2 of #14 if that lands first.

### 20. Production `Table` and `TableWithTx` structs carry a test-only hook

- **File(s):** `table.go` (`Table.beforeUpsertInsert`, `TableWithTx.beforeUpsertInsert`, `WithTransaction`)
- **Dimension(s):** Good Engineering Practices, Low Coupling/Complexity
- **Priority:** Low
- **Status:** Open
- **Description:** `beforeUpsertInsert` exists only so a test can pause `Upsert` between deciding to insert and inserting. It is a field on both production structs, copied by `WithTransaction` and checked on every `Upsert`. The cost is small, but it couples the production types to one test's needs, and it is a pattern that tends to accumulate.
- **Recommended fix:** Keep the seam, but out of the public types' shape. Either use an unexported package-level hook variable, set and restored only by the test (tests in this package are not `t.Parallel` on this path), or drive the race from outside. For example, hold a competing write transaction open and assert that `Upsert` blocks until it commits, which tests the observable locking behaviour rather than an internal step. Choose whichever keeps the existing test's guarantee, which is that `Upsert` holds the write lock until it inserts.

### 21. `golang.org/x/exp` is a pseudo-versioned dependency used only for numeric constraints, and `clause.go` has dead code

- **File(s):** `clause.go` (`number`, `combinatorClause.Values`), `go.mod`
- **Dimension(s):** Good Engineering Practices, Security (dependency exposure)
- **Priority:** Low
- **Status:** Open
- **Description:**
  - The only use of `golang.org/x/exp` is `constraints.Integer | constraints.Float`. `x/exp` is explicitly unstable, versioned by commit pseudo-version, and frequently bumped; it is an unnecessary supply-chain and churn surface for a two-line type constraint.
  - `combinatorClause.Values` contains a commented-out line (`// valuesOne := slices.Clone(...)`) left from an earlier implementation.
- **Recommended fix:** Define the constraint locally:

  ```go
  ~int | ~int8 | ~int16 | ~int32 | ~int64 | ~uint | ~uint8 | ~uint16 | ~uint32 | ~uint64 | ~uintptr | ~float32 | ~float64
  ```

  Then remove the import, run `go mod tidy`, and delete the dead comment.

---

## Priority Table

| # | Priority | Status | Finding | File(s) |
|---|----------|--------|---------|---------|
| 10 | High   | Open | Index names collide; losing create silently reports success | `table.go`, `unique.go` |
| 11 | Medium | Open | Table names interpolated unescaped behind bypassable invariants | `table.go`, `unique.go`, `migrate.go` |
| 12 | Medium | Open | `:memory:` gives each pooled connection a separate database | `store.go`, `README.md` |
| 13 | Medium | Open | `Upsert` inserts every call when value doesn't satisfy clause | `table.go`, `README.md` |
| 14 | Medium | Open | `Table`/`TableWithTx` duplicate every operation and are diverging | `table.go`, `unique.go`, `migrate.go` |
| 15 | Medium | Open | CI doesn't enforce `make verify`; deprecated workflow features | `.github/workflows/*.yml`, `Makefile` |
| 16 | Low    | Open | Empty `ContainsAll`/`ContainsAny`/`CreateIndex()` generate invalid SQL | `clause.go`, `table.go` |
| 17 | Low    | Open | Stale `#nosec` justifications; open `Clause` interface undocumented | `table.go`, `migrate.go`, `clause.go` |
| 18 | Low    | Open | `QueryOne` returns an arbitrary row among multiple matches | `table.go` |
| 19 | Low    | Open | Inconsistent error wrapping on schema/count operations | `table.go`, `unique.go` |
| 20 | Low    | Open | Production structs carry a test-only `Upsert` hook | `table.go` |
| 21 | Low    | Open | `x/exp` dependency only for numeric constraints; dead code | `clause.go`, `go.mod` |
