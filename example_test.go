package nosqlite_test

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"

	"github.com/dioad/nosqlite"
)

// exampleUser is the document type used by Example.
type exampleUser struct {
	ID   string   `json:"id"`
	Name string   `json:"name"`
	Age  int      `json:"age"`
	Tags []string `json:"tags"`
}

// Example demonstrates the basic workflow: open a store, create a table for
// a document type, insert a document, and query it back with a combined
// clause. This mirrors the README's Quick Start - if this example's output
// stops matching, the README is out of date.
func Example() {
	if err := runExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// Found: Alice (30)
}

// runExample holds Example's logic in a function that returns its error
// instead of calling log.Fatal directly, so every defer below actually runs
// on every path - calling log.Fatal after registering a defer would skip it,
// since os.Exit terminates the process before deferred calls run.
func runExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()

	store, err := nosqlite.NewStore(context.Background(), filepath.Join(dir, "users.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	users, err := nosqlite.NewTable[exampleUser](ctx, store)
	if err != nil {
		return err
	}

	if _, err := users.CreateIndex(ctx, "id"); err != nil {
		return err
	}

	newUser := exampleUser{
		ID:   "1",
		Name: "Alice",
		Age:  30,
		Tags: []string{"go", "sqlite"},
	}
	if err := users.Insert(ctx, newUser); err != nil {
		return err
	}

	clause := nosqlite.And(
		nosqlite.GreaterThanOrEqual("age", 25),
		nosqlite.Contains("tags", "go"),
	)

	foundUsers, err := users.QueryMany(ctx, clause)
	if err != nil {
		return err
	}

	for _, u := range foundUsers {
		fmt.Printf("Found: %s (%d)\n", u.Name, u.Age)
	}

	return nil
}

// ExampleAnd demonstrates combining multiple clauses with And and Or, as
// described in the README's Querying API section.
func ExampleAnd() {
	clause := nosqlite.Or(
		nosqlite.Equal("status", "active"),
		nosqlite.And(
			nosqlite.Equal("status", "pending"),
			nosqlite.GreaterThan("priority", 10),
		),
	)

	fmt.Println(clause.Clause())
	// Output:
	// ((data->>'status' = ?) OR ((data->>'status' = ?) AND (data->>'priority' > ?)))
}

// ExampleIsNull demonstrates matching a field that is absent or null
// alongside an ordinary comparison, as described in the README's Querying
// API section.
func ExampleIsNull() {
	clause := nosqlite.Or(
		nosqlite.Equal("topic", "orders"),
		nosqlite.And(nosqlite.IsNull("topic"), nosqlite.Equal("type", "orders")),
	)

	fmt.Println(clause.Clause())
	// Output:
	// ((data->>'topic' = ?) OR ((data->>'topic' IS NULL) AND (data->>'type' = ?)))
}

// exampleEvent is the document type used by ExampleTable_QueryAfter.
type exampleEvent struct {
	Seq int `json:"seq"`
}

// ExampleTable_QueryAfter demonstrates count-based retention with
// DeleteAllButNewest followed by cursor paging with QueryAfter, as described
// in the README's Cursor Paging and Retention section.
func ExampleTable_QueryAfter() {
	if err := runQueryAfterExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// deleted 2
	// page [3 4]
	// page [5]
}

// runQueryAfterExample holds ExampleTable_QueryAfter's logic so its defers
// run on every path; see runExample.
func runQueryAfterExample() (err error) {
	dir, err := os.MkdirTemp("", "nosqlite-example")
	if err != nil {
		return err
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()

	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "events.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	events, err := nosqlite.NewTable[exampleEvent](ctx, store)
	if err != nil {
		return err
	}

	for seq := 1; seq <= 5; seq++ {
		if err := events.Insert(ctx, exampleEvent{Seq: seq}); err != nil {
			return err
		}
	}

	deleted, err := events.DeleteAllButNewest(ctx, 3)
	if err != nil {
		return err
	}
	fmt.Println("deleted", deleted)

	var cursor int64
	for {
		page, last, err := events.QueryAfter(ctx, nosqlite.All(), cursor, 2)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		seqs := make([]int, len(page))
		for i, e := range page {
			seqs[i] = e.Seq
		}
		fmt.Println("page", seqs)
		cursor = last
	}

	return nil
}

// exampleLegacyEvent is the document type used by ExampleTable_Migrate.
type exampleLegacyEvent struct {
	Seq int `json:"seq"`
}

// ExampleTable_Migrate demonstrates opting out of automatic migration with
// WithoutTableMigration and migrating a table from an earlier nosqlite
// version later, as described in the README's Schema Migration section.
func ExampleTable_Migrate() {
	if err := runMigrateExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// migrated: true
	// migrated again: false
}

// runMigrateExample holds ExampleTable_Migrate's logic so its defers run on
// every path; see runExample.
func runMigrateExample() (err error) {
	dir, err := os.MkdirTemp("", "nosqlite-example")
	if err != nil {
		return err
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()

	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "events.db"), nosqlite.WithoutTableMigration())
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	// Stand in for a table written by an earlier nosqlite version, which
	// used this schema.
	tx, err := store.Begin(ctx)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, "CREATE TABLE `nosqlite_test_examplelegacyevent` (data jsonb)"); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}

	events, err := nosqlite.NewTable[exampleLegacyEvent](ctx, store)
	if err != nil {
		return err
	}

	migrated, err := events.Migrate(ctx)
	if err != nil {
		return err
	}
	fmt.Println("migrated:", migrated)

	migrated, err = events.Migrate(ctx)
	if err != nil {
		return err
	}
	fmt.Println("migrated again:", migrated)

	return nil
}

// exampleAccountV2 stands in for a stored type after a refactor renamed it.
type exampleAccountV2 struct {
	ID string `json:"id"`
}

// ExampleNewNamedTable shows a table named explicitly, so the stored data
// stays where it is when the Go type is renamed or moved.
func ExampleNewNamedTable() {
	if err := runNamedTableExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// accounts holds 1 row
}

func runNamedTableExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-named-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()
	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "accounts.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	accounts, err := nosqlite.NewNamedTable[exampleAccountV2](ctx, store, "accounts")
	if err != nil {
		return err
	}
	if err := accounts.Insert(ctx, exampleAccountV2{ID: "acc-1"}); err != nil {
		return err
	}

	n, err := accounts.Count(ctx)
	if err != nil {
		return err
	}
	fmt.Printf("%s holds %d row\n", accounts.TableName(), n)

	return nil
}

// exampleFloor is the document type used by ExampleTable_Upsert: one resume
// position per consumer.
type exampleFloor struct {
	Consumer string `json:"consumer"`
	Position int    `json:"position"`
}

// ExampleTable_Upsert saves a value as the row for one key, inserting it the
// first time and replacing it afterwards.
func ExampleTable_Upsert() {
	if err := runUpsertExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// inserted: true
	// inserted: false
	// rows: 1, position: 42
}

// runUpsertExample holds ExampleTable_Upsert's logic so its defers run on
// every path; see runExample.
func runUpsertExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-upsert-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()
	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "floors.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	floors, err := nosqlite.NewTable[exampleFloor](ctx, store)
	if err != nil {
		return err
	}

	key := nosqlite.Equal("$.consumer", "billing")
	for _, position := range []int{7, 42} {
		inserted, err := floors.Upsert(ctx, key, exampleFloor{Consumer: "billing", Position: position})
		if err != nil {
			return err
		}
		fmt.Println("inserted:", inserted)
	}

	n, err := floors.Count(ctx)
	if err != nil {
		return err
	}
	floor, err := floors.QueryOne(ctx, key)
	if err != nil {
		return err
	}
	fmt.Printf("rows: %d, position: %d\n", n, floor.Position)

	return nil
}

// ExampleTable_UpsertByKey makes a field a unique key, then saves values by
// that key in a single statement each.
func ExampleTable_UpsertByKey() {
	if err := runUpsertByKeyExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// rows: 1, position: 42
	// duplicate insert rejected: true
}

// runUpsertByKeyExample holds ExampleTable_UpsertByKey's logic so its defers
// run on every path; see runExample.
func runUpsertByKeyExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-upsert-by-key-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()
	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "floors.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	floors, err := nosqlite.NewTable[exampleFloor](ctx, store)
	if err != nil {
		return err
	}
	if _, err := floors.CreateUniqueIndex(ctx, "$.consumer"); err != nil {
		return err
	}

	for _, position := range []int{7, 42} {
		if err := floors.UpsertByKey(ctx, exampleFloor{Consumer: "billing", Position: position}, "$.consumer"); err != nil {
			return err
		}
	}

	n, err := floors.Count(ctx)
	if err != nil {
		return err
	}
	floor, err := floors.QueryOne(ctx, nosqlite.Equal("$.consumer", "billing"))
	if err != nil {
		return err
	}
	fmt.Printf("rows: %d, position: %d\n", n, floor.Position)

	err = floors.Insert(ctx, exampleFloor{Consumer: "billing"})
	fmt.Println("duplicate insert rejected:", errors.Is(err, nosqlite.ErrDuplicateKey))

	return nil
}

// exampleOccurrence is the document type used by ExampleTable_QueryFirst.
type exampleOccurrence struct {
	Type       string `json:"event_type"`
	OccurredAt string `json:"occurred_at"`
}

// ExampleTable_QueryFirst finds the newest event of some types by a time
// field, using an index on that time, as described in the README's Ordered
// Queries section. The timestamps have different offsets, so their text
// order is not their time order.
func ExampleTable_QueryFirst() {
	if err := runQueryFirstExample(); err != nil {
		log.Fatal(err)
	}
	// Output:
	// newest: usage at 2026-01-01T10:30:00+02:00
}

// runQueryFirstExample holds ExampleTable_QueryFirst's logic so its defers
// run on every path; see runExample.
func runQueryFirstExample() (err error) {
	dir, mkdirErr := os.MkdirTemp("", "nosqlite-query-first-example")
	if mkdirErr != nil {
		return mkdirErr
	}
	defer func() {
		if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
			err = rerr
		}
	}()

	ctx := context.Background()
	store, err := nosqlite.NewStore(ctx, filepath.Join(dir, "events.db"))
	if err != nil {
		return err
	}
	defer func() {
		if cerr := store.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()

	events, err := nosqlite.NewNamedTable[exampleOccurrence](ctx, store, "events")
	if err != nil {
		return err
	}
	if _, err := events.CreateTimeIndex(ctx, "$.occurred_at"); err != nil {
		return err
	}

	for _, e := range []exampleOccurrence{
		{Type: "usage", OccurredAt: "2026-01-01T08:00:00Z"},
		{Type: "usage", OccurredAt: "2026-01-01T10:30:00+02:00"}, // 08:30 UTC
		{Type: "billing", OccurredAt: "2026-01-01T09:00:00Z"},
	} {
		if err := events.Insert(ctx, e); err != nil {
			return err
		}
	}

	newest, err := events.QueryFirst(ctx,
		nosqlite.In("$.event_type", "usage", "refund"),
		nosqlite.Order{Field: "$.occurred_at", Desc: true, Time: true},
	)
	if err != nil {
		return err
	}
	fmt.Printf("newest: %s at %s\n", newest.Type, newest.OccurredAt)

	return nil
}
