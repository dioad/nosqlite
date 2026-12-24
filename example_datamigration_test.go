package nosqlite_test

import (
	"context"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"

	"github.com/dioad/nosqlite"
)

// exampleService is the document type used by ExampleStore_RunMigrations.
type exampleService struct {
	Name string `json:"name"`
	Kind string `json:"kind,omitempty"`
	// LegacyType is the field the "rename-type" migration replaces with Kind.
	LegacyType string `json:"service_type,omitempty"`
}

// ExampleStore_RunMigrations applies two data migrations, one in SQL and one
// in Go, then runs them again as the next start would: they are recorded,
// so nothing runs. It is described in the README's Data Migrations section.
func ExampleStore_RunMigrations() {
	if err := runMigrationsExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// first start applied: [rename-type lowercase-names]
	// second start applied: []
	// stored: {Name:edge Kind:proxy LegacyType:}
}

// runMigrationsExample holds ExampleStore_RunMigrations's logic so its
// defers run on every path; see runExample.
func runMigrationsExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-run-migrations-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()
	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "services.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	services, err := nosqlite.NewNamedTable[exampleService](ctx, store, "services")
	if err != nil {
		return err
	}
	if err := services.Insert(ctx, exampleService{Name: "EDGE", LegacyType: "proxy"}); err != nil {
		return err
	}

	table := nosqlite.QuoteIdent(services.TableName())
	migrations := []nosqlite.Migration{
		{
			ID: "rename-type",
			Apply: nosqlite.SQL(
				"UPDATE " + table + " SET data = json_remove(json_set(data, '$.kind', data->>'$.service_type'), '$.service_type')" +
					" WHERE json_type(data, '$.service_type') IS NOT NULL",
			),
		},
		{
			ID: "lowercase-names",
			Apply: func(ctx context.Context, tx *nosqlite.Transaction) error {
				// Typed access to the table, inside the migration's transaction.
				txServices := services.WithTransaction(tx)
				all, err := txServices.All(ctx)
				if err != nil {
					return err
				}
				for _, s := range all {
					old := s.Name
					s.Name = strings.ToLower(s.Name)
					if err := txServices.Update(ctx, nosqlite.Equal("$.name", old), s); err != nil {
						return err
					}
				}

				return nil
			},
		},
	}

	for _, start := range []string{"first", "second"} {
		results, err := store.RunMigrations(ctx, "services", migrations)
		if err != nil {
			return err
		}
		ids := make([]string, len(results))
		for i, r := range results {
			ids[i] = r.ID // r.Duration says how long it held the write lock
		}
		fmt.Printf("%s start applied: %v\n", start, ids)
	}

	stored, err := services.QueryOne(ctx, nosqlite.All())
	if err != nil {
		return err
	}
	fmt.Printf("stored: %+v\n", *stored)

	return nil
}
