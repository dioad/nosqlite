# data-migration

Demonstrates `Store.RunMigrations`: data migrations, one in SQL and one in
Go, applied once each and recorded, so later starts skip them.

## Prerequisites

None beyond the module's own dependencies (fetched automatically via `go run`
or `go build`).

## Running

```bash
go run github.com/dioad/nosqlite/examples/data-migration
```

Or build and run the binary directly:

```bash
cd examples/data-migration
go build
./data-migration
```

This creates a `data-migration.db` SQLite file in the current directory.
Delete it to start from a clean slate.

## Expected output

The first run applies both migrations (durations vary):

```
applied backfill-last-seen in 1.2ms
applied lowercase-hostnames in 900µs
endpoint: edge-1.example.com (last seen 1970-01-01T00:00:00Z)
```

Running it again applies nothing, because both migrations are recorded in
the `nosqlite_migrations` table:

```
no migrations pending
endpoint: edge-1.example.com (last seen 1970-01-01T00:00:00Z)
```
