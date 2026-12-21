package nosqlite

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// caseDoc has fields whose JSON names differ only in case, and fields whose
// names contain underscores, the two shapes that made index names collide.
type caseDoc struct {
	Upper string `json:"Name,omitzero"` //nolint:tagliatelle // differs from "name" only in case, on purpose
	Lower string `json:"name,omitzero"`
	A     string `json:"a,omitzero"`
	AB    string `json:"a_b,omitzero"`
	BC    string `json:"b_c,omitzero"`
	C     string `json:"c,omitzero"`
}

// helperIndexSQL returns the stored definition of the index named name.
func helperIndexSQL(ctx context.Context, t *testing.T, store *Store, name string) string {
	t.Helper()

	definition, found, err := schemaObjectSQL(ctx, store.db, name)
	require.NoError(t, err)
	require.True(t, found, "expected index %q to exist", name)

	return definition
}

// TestTable_CreateUniqueIndex_CollidingNames is a regression test: index
// names are built by joining escaped field names with "_", which maps
// distinct field lists to one name, and SQLite compares names without regard
// to case across the whole database. CREATE UNIQUE INDEX IF NOT EXISTS used
// to turn the second index into a silent no-op, so a key the caller believed
// unique was not enforced.
func TestTable_CreateUniqueIndex_CollidingNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		first, second []string
		// duplicate returns two documents that share only the second
		// index's key.
		duplicate func() (caseDoc, caseDoc)
	}{
		{
			name:   "underscore moved between composite fields",
			first:  []string{"$.a", "$.b_c"},
			second: []string{"$.a_b", "$.c"},
			duplicate: func() (caseDoc, caseDoc) {
				return caseDoc{AB: "x", C: "y", A: "1"}, caseDoc{AB: "x", C: "y", A: "2"}
			},
		},
		{
			name:   "fields differing only in case",
			first:  []string{"$.Name"},
			second: []string{"$.name"},
			duplicate: func() (caseDoc, caseDoc) {
				return caseDoc{Lower: "x", Upper: "1"}, caseDoc{Lower: "x", Upper: "2"}
			},
		},
		{
			name:   "same field with and without the $. prefix",
			first:  []string{"$.c"},
			second: []string{"c"},
			duplicate: func() (caseDoc, caseDoc) {
				return caseDoc{C: "x", A: "1"}, caseDoc{C: "x", A: "2"}
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			store := helperOpenStore(t)
			defer helperCloseStore(t, store)
			table, err := NewNamedTable[caseDoc](ctx, store, "docs")
			require.NoError(t, err)

			firstName, err := table.CreateUniqueIndex(ctx, test.first...)
			require.NoError(t, err)
			secondName, err := table.CreateUniqueIndex(ctx, test.second...)
			require.NoError(t, err)
			assert.NotEqual(t, firstName, secondName)

			again, err := table.CreateUniqueIndex(ctx, test.second...)
			require.NoError(t, err)
			assert.Equal(t, secondName, again, "creating the same index again must find it under the same name")

			a, b := test.duplicate()
			require.NoError(t, table.Insert(ctx, a))
			require.ErrorIs(t, table.Insert(ctx, b), ErrDuplicateKey, "the second index must be enforced")
		})
	}
}

// TestTable_CreateUniqueIndex_CollidingNamesAcrossTables is a regression
// test: index names are global to the database, so table "a" indexing b_c
// and table "a_b" indexing c both asked for uidx_a_b_c, and UpsertByKey on
// the second table then found no unique index.
func TestTable_CreateUniqueIndex_CollidingNamesAcrossTables(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	tableA, err := NewNamedTable[caseDoc](ctx, store, "a")
	require.NoError(t, err)
	tableAB, err := NewNamedTable[caseDoc](ctx, store, "a_b")
	require.NoError(t, err)

	nameA, err := tableA.CreateUniqueIndex(ctx, "$.b_c")
	require.NoError(t, err)
	nameAB, err := tableAB.CreateUniqueIndex(ctx, "$.c")
	require.NoError(t, err)
	assert.NotEqual(t, nameA, nameAB)
	assert.Contains(t, helperIndexSQL(ctx, t, store, nameAB), "ON `a_b`")

	require.NoError(t, tableAB.UpsertByKey(ctx, caseDoc{C: "k", A: "1"}, "$.c"))
	require.NoError(t, tableAB.UpsertByKey(ctx, caseDoc{C: "k", A: "2"}, "$.c"))
	all, err := tableAB.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []caseDoc{{C: "k", A: "2"}}, all)
}

// TestTable_CreateIndex_NameHeldByTable checks that an index whose usual
// name is taken by another kind of schema object is still created.
func TestTable_CreateIndex_NameHeldByTable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table, err := NewNamedTable[caseDoc](ctx, store, "docs")
	require.NoError(t, err)
	_, err = NewNamedTable[caseDoc](ctx, store, "idx_docs_c")
	require.NoError(t, err)

	name, err := table.CreateIndex(ctx, "$.c")
	require.NoError(t, err)
	assert.NotEqual(t, "idx_docs_c", name)
	assert.Equal(t, "CREATE INDEX `"+name+"` ON `docs` (data->>'$.c')", helperIndexSQL(ctx, t, store, name))
}
