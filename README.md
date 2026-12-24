# nosqlite

A lightweight NoSQL-like document store for Go, backed by SQLite and its JSONB support.

`nosqlite` provides a type-safe, document-oriented interface on top of SQLite. It allows you to store Go structs as JSON
documents while still benefiting from SQLite's performance, reliability, and indexing capabilities.

## Features

- **Document-oriented**: Store and retrieve Go structs directly.
- **Type-safe**: Leverages Go generics for a clean, type-safe API.
- **SQLite-backed**: Single-file database, ACID compliance, and excellent performance.
- **Rich Querying**: Fluent API for complex queries (Equal, In, Between, Contains, etc.).
- **Indexing**: Easily create indexes on JSON fields for fast lookups.
- **Transactions**: Full support for ACID transactions.
- **Pagination**: Built-in support for `Limit` and `Offset`, plus stable cursor paging in insertion order.
- **Retention**: Delete all but the newest N rows in one statement.
- **Upsert**: Insert or replace the row a clause matches, safely under concurrency.
- **Unique keys**: Unique indexes on JSON fields, with single-statement upserts by key.
- **Ordered queries**: The first or every matching document in a field's order, including by time, using an index.
- **Data migrations**: Run your own migrations of stored documents once each, recorded and safe across processes.

## Installation

```bash
go get github.com/dioad/nosqlite
```

## Quick Start

```go
package main

import (
    "context"
    "fmt"
    "log"

    "github.com/dioad/nosqlite"
)

type User struct {
    ID    string `json:"id"`
    Name  string `json:"name"`
    Age   int    `json:"age"`
    Tags  []string `json:"tags"`
}

func main() {
    ctx := context.Background()

    // Create a new store
    store, err := nosqlite.NewStore(ctx, "users.db")
    if err != nil {
        log.Fatal(err)
    }
    defer store.Close()

    // Initialize a table for User documents
    users, err := nosqlite.NewTable[User](ctx, store)
    if err != nil {
        log.Fatal(err)
    }

    // Create an index for faster queries
    _, err = users.CreateIndex(ctx, "id")
    if err != nil {
        log.Fatal(err)
    }

    // Insert a document
    newUser := User{
        ID:   "1",
        Name: "Alice",
        Age:  30,
        Tags: []string{"go", "sqlite"},
    }
    err = users.Insert(ctx, newUser)
    if err != nil {
        log.Fatal(err)
    }

    // Query documents
    clause := nosqlite.And(
        nosqlite.GreaterThanOrEqual("age", 25),
        nosqlite.Contains("tags", "go"),
    )
    
    foundUsers, err := users.QueryMany(ctx, clause)
    if err != nil {
        log.Fatal(err)
    }

    for _, u := range foundUsers {
        fmt.Printf("Found: %s (%d)\n", u.Name, u.Age)
    }
}
```

## In-memory stores

`NewStore(ctx, ":memory:")` works, but each SQLite connection to an
in-memory database gets its own empty database, so `NewStore` limits such a
store to one connection. Operations run one at a time, and an open
`Transaction` holds the connection: a `Table` call made outside it waits until
the transaction ends, and waits forever if made by the goroutine that should
end it. Use a file in a temporary directory when that matters.

## Table names

`NewTable[T]` names the table after `T`'s package and type: `main.User`
becomes `main_user`. Renaming `User`, or moving it to another package, opens a
different, empty table, and the data already stored stays behind in the old
one.

To keep the data where it is through a refactor, name the table yourself:

```go
users, err := nosqlite.NewNamedTable[User](ctx, store, "users")
```

The name must be a letter or underscore followed by letters, digits and
underscores. Anything else returns `ErrInvalidTableName`. `ExampleNewNamedTable`
in `example_test.go` runs this.

`NewNamedTable` is also the better choice for anonymous struct types and
instantiated generic types, whose derived names spell out their fields or
type arguments, and it is required for interface types, from which
`NewTable` cannot derive a name. `Table.TableName()` returns the name a table
was created with; the exported `Name` field is deprecated, and changing it has
no effect.

## Querying API

`nosqlite` provides a rich set of clauses for querying your data:

- `Equal(field, value)`
- `NotEqual(field, value)`
- `GreaterThan(field, value)`, `GreaterThanOrEqual(field, value)`
- `LessThan(field, value)`, `LessThanOrEqual(field, value)`
- `In(field, values...)`
- `Between(field, from, to)`
- `Like(field, pattern)`
- `True(field)`, `False(field)`
- `Contains(field, value)`
- `ContainsAll(field, values...)`: with no values, matches every document
- `ContainsAny(field, values...)`: with no values, matches no document
- `IsNull(field)`: the field is absent or JSON `null`
- `IsNotNull(field)`: the field is present and not `null`

Combine them using `And(...)` and `Or(...)`:

```go
clause := nosqlite.Or(
    nosqlite.Equal("status", "active"),
    nosqlite.And(
        nosqlite.Equal("status", "pending"),
        nosqlite.GreaterThan("priority", 10),
    ),
)
```

With no clauses, `And()` matches every document (it is what `All()` uses)
and `Or()` matches none, so an `Or` built from an empty list selects nothing
rather than everything. Before this was fixed, `Or()` matched every document.

`QueryOne` returns the oldest matching document (by insertion order) when
several match, or `nil` when none does.

## Indexes

`CreateIndex(ctx, fields...)` and `CreateUniqueIndex(ctx, fields...)` index
JSON fields and return the index's name, normally `idx_<table>_<fields>` (or
`uidx_...` for a unique index). Distinct field lists can map to the same
readable name, for example `("a", "b_c")` and `("a_b", "c")`, or names that
differ only in case, so when the name is already held by a different index
the new one gets a short hash suffix instead. Calling either again finds the
existing index. If no name can be used, the error wraps `ErrIndexConflict`.
Query clauses use an index when they name a field exactly as it was indexed,
for example `$.name` for an index created on `$.name`.

## Ordered Queries

`QueryFirst` returns the first document matching a clause in the order of a
JSON field, or `nil` when none matches. `QueryManyOrdered` returns every
matching document in that order, with `limit` and `offset` as in
`QueryManyWithPagination`. Both are also available on a `TableWithTx`.

```go
newest, err := events.QueryFirst(ctx,
    nosqlite.In("$.event_type", "usage", "refund"),
    nosqlite.Order{Field: "$.occurred_at", Desc: true, Time: true},
)
```

`Order.Field` is validated like an index field, and no caller value is put
into the SQL text. Without `Time`, values are compared as SQLite compares
them, so text sorts as text. An RFC 3339 timestamp sorts correctly as text
only when every value has the same offset and precision. With `Time` set, the
field is read as a time with `unixepoch(field, 'subsec')`, to the millisecond,
so `2026-01-01T10:00:00+02:00` sorts before `2026-01-01T09:00:00Z`.

Documents whose order value is null are skipped: those without the field,
those where it is JSON `null`, and with `Time` set, those where it is not a
time. Documents with equal values come in insertion order, oldest first when
ascending and newest first when descending.

An ordered query reads an index on its field instead of sorting:
`CreateIndex(ctx, "$.rank")` serves `Order{Field: "$.rank"}`, and
`CreateTimeIndex(ctx, "$.occurred_at")`, named `tidx_<table>_<fields>`, serves
`Order{Field: "$.occurred_at", Time: true}`. A plain index on a time field
cannot serve a `Time` order. `ExampleTable_QueryFirst` is a runnable version.

## Cursor Paging and Retention

Offset paging can skip or repeat rows when the table is appended to or trimmed
between pages. `QueryAfter` pages by SQLite rowid (insertion order) instead,
returning the cursor to pass for the next page:

```go
var cursor int64
for {
    page, last, err := events.QueryAfter(ctx, nosqlite.All(), cursor, 100)
    if err != nil {
        log.Fatal(err)
    }
    if len(page) == 0 {
        break
    }
    // process page...
    cursor = last
}
```

`DeleteAllButNewest` keeps only the newest N rows by insertion order, using a
single statement however many rows it removes:

```go
deleted, err := events.DeleteAllButNewest(ctx, 10_000)
```

Both are also available on a `TableWithTx`. Insertion order is the table's
`rowid INTEGER PRIMARY KEY AUTOINCREMENT` column, which SQLite never reuses or
renumbers, so a saved cursor stays valid across deletes and `VACUUM`.

## Upsert

`Upsert` stores a value as the row a clause matches: it replaces that row's
data, or inserts a new row when none matches, and reports whether it inserted.

```go
inserted, err := floors.Upsert(ctx, nosqlite.Equal("$.consumer", "billing"), floor)
```

It runs as one write transaction, so concurrent `Upsert`s of the same key
cannot both insert. A replaced row keeps its rowid, so `QueryAfter` cursors
stay valid (a `Delete` followed by an `Insert` would move it to the end). If
the clause matches more than one row, nothing changes and the error wraps
`ErrMultipleMatches`. `TableWithTx.Upsert` does the same inside a transaction
of your own. `ExampleTable_Upsert` is a runnable version.

The value must itself satisfy the clause: `floor.Consumer` above must be
`"billing"`. Otherwise the stored row would not match the clause, and every
later `Upsert` with it would insert another row, so `Upsert` changes nothing
and returns an error wrapping `ErrValueDoesNotMatchClause`. Watch for type
mismatches: `Equal("$.id", "1")` does not match a stored number `1`.
`UpsertByKey` reads the key from the value, so it cannot have this problem.

## Unique Keys

`CreateUniqueIndex` makes one or more fields a unique key, so the database
rejects any write that would give two rows the same key: `Insert`, `Update`
and `Upsert` then return an error wrapping `ErrDuplicateKey`. Rows where a key
field is missing or null are not constrained.

With the index in place, `UpsertByKey` replaces the row with the value's key,
or inserts the value, in a single statement that reads the key from the value
itself:

```go
if _, err := floors.CreateUniqueIndex(ctx, "$.consumer"); err != nil {
    log.Fatal(err)
}
err := floors.UpsertByKey(ctx, floor, "$.consumer")
```

It returns `ErrMissingKey` for a value without a key, and `ErrNoUniqueIndex`
if the table has no unique index on exactly those fields. Unlike `Upsert` it
does not report whether it inserted. It is also available on a `TableWithTx`.

On a table that already holds duplicate keys, `CreateUniqueIndex` creates
nothing and returns `ErrDuplicateKey`, saying how many keys are shared. Remove
the duplicates first, for example with `DeleteAllButNewestPerKey`, which keeps
the newest row for each key:

```go
if _, err := floors.DeleteAllButNewestPerKey(ctx, "$.consumer"); err != nil {
    log.Fatal(err)
}
if _, err := floors.CreateUniqueIndex(ctx, "$.consumer"); err != nil {
    log.Fatal(err) // a writer added a duplicate in between: safe to retry
}
```

`Migrate` keeps unique indexes. `ExampleTable_UpsertByKey` is a runnable
version.

## Schema Migration

Tables created by earlier versions of nosqlite have no `AUTOINCREMENT` rowid,
so SQLite may reuse the rowid of a deleted newest row, and `VACUUM` may
renumber rows. `NewTable` migrates such a table automatically the first time
it opens it. It rebuilds the table in a single transaction, keeping every row's
rowid and recreating its indexes and triggers; views on the table keep working.
On a large table this holds the write lock while the rows are copied. On a
read-only database (`mode=ro`, or a replica) the table is left unmigrated.

To schedule that copy yourself, opt out when opening the store and call
`Migrate` later:

```go
store, err := nosqlite.NewStore(ctx, "events.db", nosqlite.WithoutTableMigration())
// ...
events, err := nosqlite.NewTable[Event](ctx, store)
// ... later, at a convenient time:
migrated, err := events.Migrate(ctx)
```

An unmigrated table keeps working, without the rowid guarantees above.

## Data Migrations

`Store.RunMigrations` applies your own data migrations, such as renaming a
field or normalising a value, once each. It records every applied migration
in a `nosqlite_migrations` table (a reserved name), keyed by a namespace you
choose and the migration's ID, and never runs a recorded migration again.
Migrations therefore need not be idempotent, and need not scan their table
on every start.

```go
table := nosqlite.QuoteIdent(events.TableName())
results, err := store.RunMigrations(ctx, "accounting", []nosqlite.Migration{
    {ID: "001-rename-service-type", Apply: nosqlite.SQL(
        "UPDATE " + table + " SET data = json_remove(json_set(data, '$.kind', data->>'$.service_type'), '$.service_type')" +
            " WHERE json_type(data, '$.service_type') IS NOT NULL",
    )},
    {ID: "002-normalise-hostnames", Apply: func(ctx context.Context, tx *nosqlite.Transaction) error {
        rows := endpoints.WithTransaction(tx) // typed access, inside the migration's transaction
        // ... read rows and Update them ...
        return nil
    }},
})
for _, r := range results {
    log.Printf("applied migration %s in %s", r.ID, r.Duration)
}
```

- **Once, atomically.** Each migration runs in its own transaction together
  with its record, so a crash leaves it either applied and recorded, or
  neither.
- **In order, stopping at a failure.** A failing migration is rolled back and
  not recorded, later ones do not run, and the error names it. The results of
  those applied before it are returned with the error.
- **Across processes.** Processes starting together against one file apply
  each migration once.
- **Cheap when nothing is pending.** RunMigrations then only reads the record
  and takes no write lock, so a read-only database works too. A pending
  migration on a read-only database returns an error wrapping `ErrReadOnly`.
- **Observable.** Each result says how long its migration held the write
  lock, during which other writers wait.

A migration's `Apply` must use only the transaction it is given: through
`Table.WithTransaction(tx)` for typed rows, or `tx.Exec` for SQL (which is
what `SQL(statements...)` does). Name tables in SQL with `QuoteIdent`. Never
reuse or rename an ID once released.

To adopt it for migrations that used to run on every start, give each an ID
and pass it to `RunMigrations`: it runs once more, the first time it is
recorded, which is safe because such a migration is already idempotent.
`ExampleStore_RunMigrations` and
[`examples/data-migration`](examples/data-migration) are runnable versions.

## License

Apache License, Version 2.0. See [LICENSE](LICENSE) for details.
