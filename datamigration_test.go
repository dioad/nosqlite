package nosqlite

import (
	"context"
	"errors"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// note is the document type the data-migration tests rewrite.
type note struct {
	Text  string `json:"text,omitzero"`
	Title string `json:"title,omitzero"`
}

// helperMigrationStore opens a store on a new file in a test directory, and
// returns it with the file's path, for opening the same file again.
func helperMigrationStore(ctx context.Context, t *testing.T) (*Store, string) {
	t.Helper()

	file := filepath.Join(t.TempDir(), "migrations.db")
	store, err := NewStore(ctx, file)
	require.NoError(t, err)
	t.Cleanup(func() { helperCloseStore(t, store) })

	return store, file
}

// countingMigration returns a migration that counts how often it is applied
// in calls, and inserts a note with text id so its effect is visible.
func countingMigration(id string, notes *Table[note], calls *atomic.Int64) Migration {
	return Migration{
		ID: id,
		Apply: func(ctx context.Context, tx *Transaction) error {
			calls.Add(1)

			return notes.WithTransaction(tx).Insert(ctx, note{Text: id})
		},
	}
}

// helperNoteTexts returns the text of every note, in insertion order.
func helperNoteTexts(ctx context.Context, t *testing.T, notes *Table[note]) []string {
	t.Helper()

	all, err := notes.All(ctx)
	require.NoError(t, err)
	texts := make([]string, len(all))
	for i, n := range all {
		texts[i] = n.Text
	}

	return texts
}

// resultIDs returns the ID of each result.
func resultIDs(results []MigrationResult) []string {
	ids := make([]string, len(results))
	for i, r := range results {
		ids[i] = r.ID
	}

	return ids
}

func TestStore_RunMigrations_AppliesOnceAndRecords(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)

	var calls atomic.Int64
	migrations := []Migration{
		countingMigration("001-first", notes, &calls),
		countingMigration("002-second", notes, &calls),
	}

	results, err := store.RunMigrations(ctx, "notes", migrations)
	require.NoError(t, err)
	assert.Equal(t, []string{"001-first", "002-second"}, resultIDs(results), "migrations run in the order given")
	for _, r := range results {
		assert.Positive(t, r.Duration, "migration %q must report how long it took", r.ID)
	}
	assert.Equal(t, []string{"001-first", "002-second"}, helperNoteTexts(ctx, t, notes))

	var recorded int
	require.NoError(t, store.db.QueryRowContext(ctx,
		"SELECT COUNT(*) FROM nosqlite_migrations WHERE namespace = 'notes' AND applied_at != ''",
	).Scan(&recorded))
	assert.Equal(t, 2, recorded, "each applied migration must be recorded")

	// A second run skips the recorded migrations.
	results, err = store.RunMigrations(ctx, "notes", migrations)
	require.NoError(t, err)
	assert.Empty(t, results)
	assert.Equal(t, int64(2), calls.Load(), "no migration may run twice")

	// Of a longer list, only the new migration runs.
	results, err = store.RunMigrations(ctx, "notes", append(migrations, countingMigration("003-third", notes, &calls)))
	require.NoError(t, err)
	assert.Equal(t, []string{"003-third"}, resultIDs(results))
	assert.Equal(t, []string{"001-first", "002-second", "003-third"}, helperNoteTexts(ctx, t, notes))
}

func TestStore_RunMigrations_FailureRollsBackAndStops(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)

	errBoom := errors.New("boom")
	var calls atomic.Int64
	failing := Migration{
		ID: "002-failing",
		Apply: func(ctx context.Context, tx *Transaction) error {
			// A write that must be rolled back with the migration.
			if err := notes.WithTransaction(tx).Insert(ctx, note{Text: "partial"}); err != nil {
				return err
			}

			return errBoom
		},
	}
	migrations := []Migration{
		countingMigration("001-before", notes, &calls),
		failing,
		countingMigration("003-after", notes, &calls),
	}

	results, err := store.RunMigrations(ctx, "notes", migrations)
	require.ErrorIs(t, err, errBoom)
	require.ErrorContains(t, err, `"002-failing"`, "the error must name the failed migration")
	assert.Equal(t, []string{"001-before"}, resultIDs(results), "migrations applied before the failure are reported")
	assert.Equal(t, []string{"001-before"}, helperNoteTexts(ctx, t, notes), "the failed migration's write is rolled back, and later ones do not run")

	// Once fixed, the failed migration was not recorded, so it runs, and so
	// do the ones after it.
	migrations[1] = countingMigration("002-failing", notes, &calls)
	results, err = store.RunMigrations(ctx, "notes", migrations)
	require.NoError(t, err)
	assert.Equal(t, []string{"002-failing", "003-after"}, resultIDs(results))
}

func TestStore_RunMigrations_PanicRollsBack(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)

	panicking := Migration{ID: "panics", Apply: func(ctx context.Context, tx *Transaction) error {
		if err := notes.WithTransaction(tx).Insert(ctx, note{Text: "partial"}); err != nil {
			return err
		}
		panic("boom")
	}}
	assert.Panics(t, func() { _, _ = store.RunMigrations(ctx, "notes", []Migration{panicking}) })

	var calls atomic.Int64
	results, err := store.RunMigrations(ctx, "notes", []Migration{countingMigration("panics", notes, &calls)})
	require.NoError(t, err, "the store must be usable after a panic")
	assert.Equal(t, []string{"panics"}, resultIDs(results), "a migration that panicked is not recorded")
	assert.Equal(t, []string{"panics"}, helperNoteTexts(ctx, t, notes))
}

func TestStore_RunMigrations_NamespacesAreIndependent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)

	var calls atomic.Int64
	for _, namespace := range []string{"accounting", "registry"} {
		results, err := store.RunMigrations(ctx, namespace, []Migration{countingMigration("001", notes, &calls)})
		require.NoError(t, err)
		assert.Equal(t, []string{"001"}, resultIDs(results), "ID 001 in %q is not the one in another namespace", namespace)
	}
	assert.Equal(t, int64(2), calls.Load())
}

// TestStore_RunMigrations_Concurrent runs the same migrations from several
// stores on one file at once, as several processes starting together would.
func TestStore_RunMigrations_Concurrent(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	_, file := helperMigrationStore(ctx, t)

	const runners = 4
	var calls atomic.Int64
	applied := make([][]MigrationResult, runners)

	var wg sync.WaitGroup
	for i := range runners {
		store, err := NewStore(ctx, file)
		require.NoError(t, err)
		t.Cleanup(func() { helperCloseStore(t, store) })
		notes, err := NewTable[note](ctx, store)
		require.NoError(t, err)

		migrations := []Migration{
			countingMigration("001", notes, &calls),
			countingMigration("002", notes, &calls),
		}
		wg.Go(func() {
			results, err := store.RunMigrations(ctx, "notes", migrations)
			assert.NoError(t, err)
			applied[i] = results
		})
	}
	wg.Wait()

	assert.Equal(t, int64(2), calls.Load(), "each migration must be applied exactly once across all runners")

	reported := make([]string, 0, 2)
	for _, results := range applied {
		reported = append(reported, resultIDs(results)...)
	}
	assert.ElementsMatch(t, []string{"001", "002"}, reported, "each migration is reported by the runner that applied it")

	store := helperOpenStoreWithFile(t, file)
	defer helperCloseStore(t, store)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)
	assert.ElementsMatch(t, []string{"001", "002"}, helperNoteTexts(ctx, t, notes), "each migration's effect happens once")
}

func TestStore_RunMigrations_ReadOnly(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	t.Run("a pending migration is an ErrReadOnly error", func(t *testing.T) {
		t.Parallel()

		_, file := helperMigrationStore(ctx, t)
		reader, err := NewStore(ctx, "file:"+file+"?mode=ro")
		require.NoError(t, err)
		defer helperCloseStore(t, reader)

		_, err = reader.RunMigrations(ctx, "notes", []Migration{{ID: "001", Apply: SQL("SELECT 1")}})
		require.ErrorIs(t, err, ErrReadOnly)
	})

	t.Run("recorded migrations need no write", func(t *testing.T) {
		t.Parallel()

		writer, file := helperMigrationStore(ctx, t)
		migrations := []Migration{{ID: "001", Apply: SQL("SELECT 1")}}
		_, err := writer.RunMigrations(ctx, "notes", migrations)
		require.NoError(t, err)

		reader, err := NewStore(ctx, "file:"+file+"?mode=ro")
		require.NoError(t, err)
		defer helperCloseStore(t, reader)

		results, err := reader.RunMigrations(ctx, "notes", migrations)
		require.NoError(t, err)
		assert.Empty(t, results)
	})

	t.Run("a new migration after recorded ones is an ErrReadOnly error", func(t *testing.T) {
		t.Parallel()

		// The record table exists, so the refusal comes from the
		// migration's own transaction rather than from creating the table.
		writer, file := helperMigrationStore(ctx, t)
		_, err := writer.RunMigrations(ctx, "notes", []Migration{{ID: "001", Apply: SQL("SELECT 1")}})
		require.NoError(t, err)

		reader, err := NewStore(ctx, "file:"+file+"?mode=ro")
		require.NoError(t, err)
		defer helperCloseStore(t, reader)

		results, err := reader.RunMigrations(ctx, "notes", []Migration{
			{ID: "001", Apply: SQL("SELECT 1")},
			{ID: "002", Apply: SQL("SELECT 1")},
		})
		require.ErrorIs(t, err, ErrReadOnly)
		assert.Empty(t, results)
	})
}

func TestStore_RunMigrations_RejectsInvalidMigrations(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)

	var calls atomic.Int64
	apply := func(context.Context, *Transaction) error {
		calls.Add(1)

		return nil
	}

	tests := []struct {
		name       string
		namespace  string
		migrations []Migration
	}{
		{name: "empty namespace", namespace: "", migrations: []Migration{{ID: "1", Apply: apply}}},
		{name: "empty ID", namespace: "ns", migrations: []Migration{{ID: "1", Apply: apply}, {ID: "", Apply: apply}}},
		{name: "repeated ID", namespace: "ns", migrations: []Migration{{ID: "1", Apply: apply}, {ID: "1", Apply: apply}}},
		{name: "no Apply func", namespace: "ns", migrations: []Migration{{ID: "1", Apply: apply}, {ID: "2"}}},
	}
	// Cleanups run after the parallel subtests finish.
	t.Cleanup(func() { assert.Zero(t, calls.Load(), "nothing may run when the list is invalid") })
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			_, err := store.RunMigrations(ctx, test.namespace, test.migrations)
			require.ErrorIs(t, err, ErrInvalidMigration)
		})
	}
}

func TestSQL(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, _ := helperMigrationStore(ctx, t)
	notes, err := NewTable[note](ctx, store)
	require.NoError(t, err)
	require.NoError(t, notes.Insert(ctx, note{Title: "renamed"}))

	table := QuoteIdent(notes.TableName())
	rename := SQL(
		"UPDATE "+table+" SET data = json_set(data, '$.text', data->>'$.title') WHERE data->>'$.title' IS NOT NULL",
		"UPDATE "+table+" SET data = json_remove(data, '$.title')",
	)
	_, err = store.RunMigrations(ctx, "notes", []Migration{{ID: "rename-title", Apply: rename}})
	require.NoError(t, err)

	all, err := notes.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []note{{Text: "renamed"}}, all)

	// A failing statement is named, and the statements before it are
	// rolled back.
	broken := SQL("UPDATE "+table+" SET data = json_set(data, '$.text', 'changed')", "NOT SQL")
	_, err = store.RunMigrations(ctx, "notes", []Migration{{ID: "broken", Apply: broken}})
	require.ErrorContains(t, err, "statement 2")

	all, err = notes.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []note{{Text: "renamed"}}, all)
}
