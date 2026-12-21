package nosqlite

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// keyedFoo is a document with a composite key (tenant, id), used by the
// unique index tests.
type keyedFoo struct {
	Tenant string `json:"tenant,omitzero"`
	ID     int    `json:"id,omitzero"`
	Name   string `json:"name,omitzero"`
}

func TestTable_CreateUniqueIndex(t *testing.T) {
	t.Parallel()

	t.Run("rejects writes that duplicate a key", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		name, err := table.CreateUniqueIndex(ctx, "$.id")
		require.NoError(t, err)
		assert.Equal(t, "uidx_"+table.Name+"_id", name)

		require.NoError(t, table.Insert(ctx, Foo{ID: 1, Name: "first"}))
		require.NoError(t, table.Insert(ctx, Foo{ID: 2, Name: "second"}))

		err = table.Insert(ctx, Foo{ID: 1, Name: "again"})
		require.ErrorIs(t, err, ErrDuplicateKey, "Insert")

		err = table.Update(ctx, Equal("$.id", 2), Foo{ID: 1, Name: "moved"})
		require.ErrorIs(t, err, ErrDuplicateKey, "Update")

		_, err = table.Upsert(ctx, Equal("$.name", "new"), Foo{ID: 1, Name: "new"})
		require.ErrorIs(t, err, ErrDuplicateKey, "Upsert whose clause misses the row holding the key")

		all, err := table.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []Foo{{ID: 1, Name: "first"}, {ID: 2, Name: "second"}}, all)
	})

	t.Run("does not constrain rows missing the key", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		_, err := table.CreateUniqueIndex(ctx, "$.id")
		require.NoError(t, err)

		require.NoError(t, table.Insert(ctx, Foo{Name: "no-id"}))
		require.NoError(t, table.Insert(ctx, Foo{Name: "no-id"}))
	})

	t.Run("is idempotent and distinct from a plain index", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		_, err := table.CreateIndex(ctx, "$.id")
		require.NoError(t, err)
		_, err = table.CreateUniqueIndex(ctx, "$.id")
		require.NoError(t, err)
		_, err = table.CreateUniqueIndex(ctx, "$.id")
		require.NoError(t, err)

		require.NoError(t, table.Insert(ctx, Foo{ID: 1}))
		require.ErrorIs(t, table.Insert(ctx, Foo{ID: 1}), ErrDuplicateKey, "the unique index must exist despite the plain one")
	})

	t.Run("rejects invalid fields", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		_, err := table.CreateUniqueIndex(ctx)
		require.Error(t, err, "no fields")

		_, err = table.CreateUniqueIndex(ctx, "$.id') OR 1=1 --")
		require.ErrorContains(t, err, "invalid index field")
	})
}

func TestTable_CreateUniqueIndex_MigratesDuplicates(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[keyedFoo](ctx, t, store)

	for _, row := range []keyedFoo{
		{Tenant: "a", ID: 1, Name: "a1-old"},
		{Tenant: "a", ID: 1, Name: "a1-new"},
		{Tenant: "b", ID: 1, Name: "b1"},
		{Tenant: "a", ID: 2, Name: "a2-old"},
		{Tenant: "a", ID: 2, Name: "a2-mid"},
		{Tenant: "a", ID: 2, Name: "a2-new"},
		{Name: "no-key"},
		{Name: "no-key"},
	} {
		require.NoError(t, table.Insert(ctx, row))
	}

	_, err := table.CreateUniqueIndex(ctx, "$.tenant", "$.id")
	require.ErrorIs(t, err, ErrDuplicateKey)
	require.ErrorContains(t, err, "2 keys are shared by more than one row")

	deleted, err := table.DeleteAllButNewestPerKey(ctx, "$.tenant", "$.id")
	require.NoError(t, err)
	assert.EqualValues(t, 3, deleted)

	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []keyedFoo{
		{Tenant: "a", ID: 1, Name: "a1-new"},
		{Tenant: "b", ID: 1, Name: "b1"},
		{Tenant: "a", ID: 2, Name: "a2-new"},
		{Name: "no-key"},
		{Name: "no-key"},
	}, all, "the newest row of each key, and every keyless row, must remain")

	_, err = table.CreateUniqueIndex(ctx, "$.tenant", "$.id")
	require.NoError(t, err)
}

func TestMigrate_KeepsUniqueIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, err := NewStore(ctx, helperTempFile(t), WithoutTableMigration())
	require.NoError(t, err)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)
	table := helperTable[legacyDoc](ctx, t, store)

	_, err = table.CreateUniqueIndex(ctx, "$.seq")
	require.NoError(t, err)

	migrated, err := table.Migrate(ctx)
	require.NoError(t, err)
	require.True(t, migrated)

	require.ErrorIs(t, table.Insert(ctx, legacyDoc{Seq: 3}), ErrDuplicateKey)
	require.NoError(t, table.UpsertByKey(ctx, legacyDoc{Seq: 3}, "$.seq"))
}

func TestTable_UpsertByKey(t *testing.T) {
	t.Parallel()

	t.Run("inserts a new key and replaces an existing one in place", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[keyedFoo](ctx, t, store)
		_, err := table.CreateUniqueIndex(ctx, "$.tenant", "$.id")
		require.NoError(t, err)

		require.NoError(t, table.UpsertByKey(ctx, keyedFoo{Tenant: "a", ID: 1, Name: "first"}, "$.tenant", "$.id"))
		require.NoError(t, table.UpsertByKey(ctx, keyedFoo{Tenant: "b", ID: 1, Name: "other tenant"}, "$.tenant", "$.id"))
		_, rowIDBefore, err := table.QueryAfter(ctx, Equal("$.tenant", "a"), 0, 0)
		require.NoError(t, err)

		require.NoError(t, table.UpsertByKey(ctx, keyedFoo{Tenant: "a", ID: 1, Name: "replaced"}, "$.tenant", "$.id"))

		all, err := table.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []keyedFoo{
			{Tenant: "a", ID: 1, Name: "replaced"},
			{Tenant: "b", ID: 1, Name: "other tenant"},
		}, all)

		_, rowIDAfter, err := table.QueryAfter(ctx, Equal("$.tenant", "a"), 0, 0)
		require.NoError(t, err)
		assert.Equal(t, rowIDBefore, rowIDAfter, "a replaced row must keep its rowid")
	})

	t.Run("rejects a value missing a key field", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[keyedFoo](ctx, t, store)
		_, err := table.CreateUniqueIndex(ctx, "$.tenant", "$.id")
		require.NoError(t, err)

		err = table.UpsertByKey(ctx, keyedFoo{ID: 1, Name: "no tenant"}, "$.tenant", "$.id")
		require.ErrorIs(t, err, ErrMissingKey)

		n, err := table.Count(ctx)
		require.NoError(t, err)
		assert.Zero(t, n)
	})

	t.Run("requires a unique index on the key fields", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[keyedFoo](ctx, t, store)
		_, err := table.CreateIndex(ctx, "$.id")
		require.NoError(t, err)

		err = table.UpsertByKey(ctx, keyedFoo{ID: 1}, "$.id")
		require.ErrorIs(t, err, ErrNoUniqueIndex, "a plain index is not enough")
	})

	t.Run("concurrent upserts of one key leave exactly one row", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[keyedFoo](ctx, t, store)
		_, err := table.CreateUniqueIndex(ctx, "$.id")
		require.NoError(t, err)

		const writers = 20
		var wg sync.WaitGroup
		errs := make(chan error, writers)
		for i := range writers {
			wg.Go(func() {
				errs <- table.UpsertByKey(ctx, keyedFoo{ID: 7, Name: fmt.Sprintf("writer-%d", i)}, "$.id")
			})
		}
		wg.Wait()
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}
		n, err := table.Count(ctx)
		require.NoError(t, err)
		assert.EqualValues(t, 1, n)
	})
}

func TestTableWithTx_UpsertByKey(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[keyedFoo](ctx, t, store)
	_, err := table.CreateUniqueIndex(ctx, "$.id")
	require.NoError(t, err)

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	tableTx := table.WithTransaction(tx)

	require.NoError(t, tableTx.UpsertByKey(ctx, keyedFoo{ID: 1, Name: "first"}, "$.id"))
	require.NoError(t, tableTx.UpsertByKey(ctx, keyedFoo{ID: 1, Name: "second"}, "$.id"))
	require.ErrorIs(t, tableTx.UpsertByKey(ctx, keyedFoo{Name: "no id"}, "$.id"), ErrMissingKey)
	require.NoError(t, tx.Commit())

	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []keyedFoo{{ID: 1, Name: "second"}}, all)
}
