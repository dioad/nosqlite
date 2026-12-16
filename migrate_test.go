package nosqlite

import (
	"context"
	"fmt"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type legacyDoc struct {
	Seq int `json:"seq"`
}

// helperLegacyTable creates legacyDoc's table with the schema earlier
// nosqlite versions used, (data jsonb) with a plain rowid, holding rows with
// seq 1-4 at rowids 1-4 except rowid 2, which is deleted to leave a gap that
// a migration must preserve. It also adds an index the migration must keep.
func helperLegacyTable(ctx context.Context, t *testing.T, store *Store) {
	t.Helper()

	name := tableName[legacyDoc]()
	// #nosec G201 -- name is derived from the Go type name
	for _, statement := range []string{
		fmt.Sprintf("CREATE TABLE `%s` (data jsonb)", name),
		fmt.Sprintf(`INSERT INTO `+"`%s`"+` (data) VALUES ('{"seq":1}'), ('{"seq":2}'), ('{"seq":3}'), ('{"seq":4}')`, name),
		fmt.Sprintf("DELETE FROM `%s` WHERE rowid = 2", name),
		fmt.Sprintf("CREATE INDEX `idx_%[1]s_seq` ON `%[1]s` (data->>'$.seq')", name),
	} {
		_, err := store.db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}
}

func helperTableSchema(ctx context.Context, t *testing.T, store *Store, name string) string {
	t.Helper()

	var schema string
	err := store.db.QueryRowContext(ctx, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", name).Scan(&schema)
	require.NoError(t, err)

	return schema
}

// helperRowIDs returns every (rowid, seq) pair in insertion order, using
// QueryAfter one row at a time so each row's rowid is observable.
func helperRowIDs(ctx context.Context, t *testing.T, table *Table[legacyDoc]) map[int64]int {
	t.Helper()

	got := map[int64]int{}
	var cursor int64
	for {
		rows, last, err := table.QueryAfter(ctx, All(), cursor, 1)
		require.NoError(t, err)
		if len(rows) == 0 {
			return got
		}
		got[last] = rows[0].Seq
		cursor = last
	}
}

func TestNewTable_CreatesAutoincrementSchema(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[legacyDoc](ctx, t, store)

	assert.Contains(t, helperTableSchema(ctx, t, store, table.Name), "rowid INTEGER PRIMARY KEY AUTOINCREMENT")
}

// TestNewTable_RowIDNotReusedAfterDeletingNewest pins the guarantee the
// AUTOINCREMENT schema exists for: a reader whose cursor has passed the
// newest row must still see a row inserted after that row is deleted.
func TestNewTable_RowIDNotReusedAfterDeletingNewest(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[legacyDoc](ctx, t, store)

	for seq := 1; seq <= 3; seq++ {
		require.NoError(t, table.Insert(ctx, legacyDoc{Seq: seq}))
	}
	_, cursor, err := table.QueryAfter(ctx, All(), 0, 0)
	require.NoError(t, err)

	_, err = table.Delete(ctx, Equal("$.seq", 3))
	require.NoError(t, err)
	require.NoError(t, table.Insert(ctx, legacyDoc{Seq: 4}))

	rows, _, err := table.QueryAfter(ctx, All(), cursor, 0)
	require.NoError(t, err)
	assert.Equal(t, []legacyDoc{{Seq: 4}}, rows)
}

func TestNewTable_MigratesLegacyTable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	table := helperTable[legacyDoc](ctx, t, store)

	assert.Contains(t, helperTableSchema(ctx, t, store, table.Name), "AUTOINCREMENT", "schema must have an AUTOINCREMENT rowid")
	assert.Equal(t, map[int64]int{1: 1, 3: 3, 4: 4}, helperRowIDs(ctx, t, table), "rows must keep their rowids")

	var detail string
	err := store.db.QueryRowContext(ctx,
		"EXPLAIN QUERY PLAN SELECT data FROM `"+table.Name+"` WHERE data->>'$.seq' = 3", // #nosec G202 -- table.Name is derived from the Go type name
	).Scan(new(int), new(int), new(int), &detail)
	require.NoError(t, err)
	assert.Contains(t, detail, "idx_"+table.Name+"_seq", "the index must be recreated and used")

	var scratchCount int
	err = store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM sqlite_master WHERE name = ?", table.Name+migrationTableSuffix).Scan(&scratchCount)
	require.NoError(t, err)
	assert.Zero(t, scratchCount, "no scratch table may be left behind")

	require.NoError(t, table.Insert(ctx, legacyDoc{Seq: 5}))
	rows, last, err := table.QueryAfter(ctx, All(), 4, 0)
	require.NoError(t, err)
	assert.Equal(t, []legacyDoc{{Seq: 5}}, rows)
	assert.Equal(t, int64(5), last, "new rows must continue after the highest migrated rowid")
}

func TestWithoutTableMigration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store, err := NewStore(ctx, helperTempFile(t), WithoutTableMigration())
	require.NoError(t, err)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	table := helperTable[legacyDoc](ctx, t, store)

	assert.NotContains(t, helperTableSchema(ctx, t, store, table.Name), "AUTOINCREMENT", "NewTable must leave the legacy table alone")
	assert.Equal(t, map[int64]int{1: 1, 3: 3, 4: 4}, helperRowIDs(ctx, t, table), "an unmigrated table must still be usable")

	migrated, err := table.Migrate(ctx)
	require.NoError(t, err)
	assert.True(t, migrated)
	assert.Contains(t, helperTableSchema(ctx, t, store, table.Name), "AUTOINCREMENT")
	assert.Equal(t, map[int64]int{1: 1, 3: 3, 4: 4}, helperRowIDs(ctx, t, table))

	migrated, err = table.Migrate(ctx)
	require.NoError(t, err)
	assert.False(t, migrated, "migrating an already-current table must be a no-op")
}

// TestMigrate_FailureLeavesTableUntouched forces the migration to fail
// partway, by occupying the scratch table's name with a view that DROP TABLE
// refuses to drop, and checks the transaction rolled everything back.
func TestMigrate_FailureLeavesTableUntouched(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	name := tableName[legacyDoc]()
	_, err := store.db.ExecContext(ctx, "CREATE VIEW `"+name+migrationTableSuffix+"` AS SELECT 1") // #nosec G202 -- name is derived from the Go type name
	require.NoError(t, err)

	_, err = NewTable[legacyDoc](ctx, store)
	require.ErrorContains(t, err, "failed to migrate table")

	assert.NotContains(t, helperTableSchema(ctx, t, store, name), "AUTOINCREMENT")
	var count int
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM `"+name+"`").Scan(&count)) // #nosec G202 -- name is derived from the Go type name
	assert.Equal(t, 3, count)
}

// TestMigrate_ConcurrentStores checks that two stores (standing in for two
// processes) migrating the same table at once both succeed, and exactly one
// of them performs the migration.
func TestMigrate_ConcurrentStores(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	file := helperTempFile(t)

	stores := make([]*Store, 4)
	for i := range stores {
		store, err := NewStore(ctx, file, WithoutTableMigration())
		require.NoError(t, err)
		defer helperCloseStore(t, store)
		stores[i] = store
	}
	helperLegacyTable(ctx, t, stores[0])

	results := make([]bool, len(stores))
	errs := make([]error, len(stores))
	var wg sync.WaitGroup
	for i, store := range stores {
		table := helperTable[legacyDoc](ctx, t, store)
		wg.Go(func() {
			results[i], errs[i] = table.Migrate(ctx)
		})
	}
	wg.Wait()

	migrations := 0
	for i := range stores {
		require.NoError(t, errs[i])
		if results[i] {
			migrations++
		}
	}
	assert.Equal(t, 1, migrations)
	assert.Contains(t, helperTableSchema(ctx, t, stores[0], tableName[legacyDoc]()), "AUTOINCREMENT")
}

func TestMigrate_KeepsTriggers(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	name := tableName[legacyDoc]()
	for _, statement := range []string{
		"CREATE TABLE audit (seq INTEGER)",
		"CREATE TRIGGER audit_insert AFTER INSERT ON `" + name + "` BEGIN INSERT INTO audit VALUES (new.data->>'$.seq'); END",
	} {
		_, err := store.db.ExecContext(ctx, statement)
		require.NoError(t, err, statement)
	}

	table := helperTable[legacyDoc](ctx, t, store)
	require.NoError(t, table.Insert(ctx, legacyDoc{Seq: 5}))

	var audited int
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT seq FROM audit").Scan(&audited))
	assert.Equal(t, 5, audited, "the trigger must survive the migration and fire")
}

func TestMigrate_KeepsViewsWorking(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	name := tableName[legacyDoc]()
	_, err := store.db.ExecContext(ctx, "CREATE VIEW legacy_seqs AS SELECT data->>'$.seq' AS seq FROM `"+name+"`") // #nosec G202 -- name is derived from the Go type name
	require.NoError(t, err)

	table := helperTable[legacyDoc](ctx, t, store)
	assert.Contains(t, helperTableSchema(ctx, t, store, table.Name), "AUTOINCREMENT")

	var total int
	require.NoError(t, store.db.QueryRowContext(ctx, "SELECT SUM(seq) FROM legacy_seqs").Scan(&total))
	assert.Equal(t, 1+3+4, total, "the view must still select from the migrated table")
}

// TestMigrate_ResetsLegacyAlterTable checks the pragma Migrate sets on its
// connection is turned off before the connection returns to the pool. The
// pool is limited to one connection so the check runs on that same one.
func TestMigrate_ResetsLegacyAlterTable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	store.db.SetMaxOpenConns(1)
	helperLegacyTable(ctx, t, store)

	helperTable[legacyDoc](ctx, t, store)

	var legacy int
	require.NoError(t, store.db.QueryRowContext(ctx, "PRAGMA legacy_alter_table").Scan(&legacy))
	assert.Zero(t, legacy)
}

// TestMigrate_RowIDNotReusedAfterMigration checks the migrated table has the
// AUTOINCREMENT guarantee, which also needs sqlite_sequence to have followed
// the scratch table's rename.
func TestMigrate_RowIDNotReusedAfterMigration(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	helperLegacyTable(ctx, t, store)

	table := helperTable[legacyDoc](ctx, t, store)
	_, err := table.Delete(ctx, Equal("$.seq", 4))
	require.NoError(t, err)
	require.NoError(t, table.Insert(ctx, legacyDoc{Seq: 5}))

	rows, last, err := table.QueryAfter(ctx, All(), 3, 0)
	require.NoError(t, err)
	assert.Equal(t, []legacyDoc{{Seq: 5}}, rows)
	assert.Equal(t, int64(5), last, "rowid 4 must not be reused")
}

func TestNewTable_ReadOnlyLegacyTableIsLeftUnmigrated(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	file := helperTempFile(t)
	writer := helperOpenStoreWithFile(t, file)
	helperLegacyTable(ctx, t, writer)
	helperCloseStore(t, writer)

	reader, err := NewStore(ctx, "file:"+file+"?mode=ro")
	require.NoError(t, err)
	defer helperCloseStore(t, reader)

	table, err := NewTable[legacyDoc](ctx, reader)
	require.NoError(t, err, "NewTable must not fail because a read-only table cannot be migrated")
	assert.Equal(t, map[int64]int{1: 1, 3: 3, 4: 4}, helperRowIDs(ctx, t, table))

	_, err = table.Migrate(ctx)
	require.Error(t, err, "an explicit Migrate must still report that it could not migrate")
	assert.True(t, isReadOnly(err))
}
