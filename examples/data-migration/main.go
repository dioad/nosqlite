// Command data-migration demonstrates nosqlite's data-migration runner: it
// opens a store, applies the data migrations not yet recorded, and logs what
// ran and for how long. Run it twice against the same file: the second run
// applies nothing.
package main

import (
	"context"
	"fmt"
	"log"

	"github.com/dioad/nosqlite"
)

// Endpoint is the document type stored in this example.
type Endpoint struct {
	Hostname string `json:"hostname"`
	// LastSeenAt is backfilled by the "backfill-last-seen" migration.
	LastSeenAt string `json:"last_seen_at,omitempty"`
}

func main() {
	if err := run(); err != nil {
		log.Fatal(err)
	}
}

// run holds main's logic in a function that returns its error instead of
// calling log.Fatal directly, so the deferred store.Close() runs.
func run() (err error) {
	ctx := context.Background()

	store, err := nosqlite.NewStore(ctx, "data-migration.db")
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	endpoints, err := nosqlite.NewNamedTable[Endpoint](ctx, store, "endpoints")
	if err != nil {
		return err
	}
	if err := seed(ctx, endpoints); err != nil {
		return err
	}

	results, err := store.RunMigrations(ctx, "endpoints", migrations(endpoints))
	if err != nil {
		return err
	}
	if len(results) == 0 {
		fmt.Println("no migrations pending")
	}
	for _, r := range results {
		fmt.Printf("applied %s in %s\n", r.ID, r.Duration)
	}

	return printEndpoints(ctx, endpoints)
}

// seed inserts an endpoint written before the migrations existed, the first
// time the example runs.
func seed(ctx context.Context, endpoints *nosqlite.Table[Endpoint]) error {
	count, err := endpoints.Count(ctx)
	if err != nil || count > 0 {
		return err
	}

	return endpoints.Insert(ctx, Endpoint{Hostname: "Edge-1.Example.COM"})
}

// printEndpoints prints every stored endpoint.
func printEndpoints(ctx context.Context, endpoints *nosqlite.Table[Endpoint]) error {
	all, err := endpoints.All(ctx)
	if err != nil {
		return err
	}
	for _, e := range all {
		fmt.Printf("endpoint: %s (last seen %s)\n", e.Hostname, e.LastSeenAt)
	}

	return nil
}

// migrations lists the data migrations in the order they must run. Append
// new ones to the end, and never change or reuse an ID once released.
func migrations(endpoints *nosqlite.Table[Endpoint]) []nosqlite.Migration {
	table := nosqlite.QuoteIdent(endpoints.TableName())

	return []nosqlite.Migration{
		{
			// A SQL migration.
			ID: "backfill-last-seen",
			Apply: nosqlite.SQL(
				"UPDATE " + table + " SET data = json_set(data, '$.last_seen_at', '1970-01-01T00:00:00Z')" +
					" WHERE json_extract(data, '$.last_seen_at') IS NULL",
			),
		},
		{
			// A Go migration, reading and writing typed rows through the
			// migration's transaction.
			ID: "lowercase-hostnames",
			Apply: func(ctx context.Context, tx *nosqlite.Transaction) error {
				return lowercaseHostnames(ctx, endpoints.WithTransaction(tx))
			},
		},
	}
}
