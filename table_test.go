package nosqlite

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/glebarez/go-sqlite/compat"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type Bar struct {
	Name string `json:"name,omitzero"`
}

type Foo struct {
	ID   int      `json:"id,omitzero"`
	Name string   `json:"name,omitzero"`
	Bar  Bar      `json:"bar"`
	List []string `json:"list,omitzero"`
	Bool bool     `json:"bool,omitzero"`
}

type ID struct {
	ID string `json:"id,omitzero"`
}

type IDOne ID
type IDTwo ID

func helperTempFile(t *testing.T) string {
	t.Helper()

	tmpDir := os.TempDir()
	f, err := os.CreateTemp(tmpDir, "test-nosqlite.db")
	require.NoError(t, err)

	return f.Name()
}

func helperOpenStoreWithFile(t *testing.T, fileName string) *Store {
	t.Helper()

	store, err := NewStore(context.Background(), fileName)
	require.NoError(t, err)

	return store
}

func helperOpenStore(t *testing.T) *Store {
	t.Helper()

	fileName := helperTempFile(t)

	return helperOpenStoreWithFile(t, fileName)
}

func helperCloseStore(t *testing.T, store *Store) {
	t.Helper()

	require.NoError(t, store.Close())
}

func helperTable[T any](ctx context.Context, t *testing.T, store *Store) *Table[T] {
	t.Helper()

	table, err := NewTable[T](ctx, store)
	require.NoError(t, err)

	return table
}

func TestEscapeFieldName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		field    string
		expected string
	}{
		{"$.name", "name"},
		{"$.name.first", "name__first"},
		{"$.name.first.last", "name__first__last"},
		// Bare field names (no "$." prefix) are also valid - jsonFieldExpr
		// treats them as shorthand for "$.<field>" - and must not collapse to "".
		{"time", "time"},
		{"type", "type"},
	}

	for _, test := range tests {
		result := escapeFieldName(test.field)
		assert.Equal(t, test.expected, result)
	}
}

// TestTable_CreateIndexes_BareFieldNamesDoNotCollide is a regression test:
// escapeFieldName used to reduce any field with no "." (e.g. plain "time" or
// "type", as opposed to "$.time"/"$.type") to "", so distinct single-field
// indexes on a table ended up requesting the same index name. The second
// CREATE INDEX IF NOT EXISTS then silently no-op'd instead of creating the
// index it was asked for.
func TestTable_CreateIndexes_BareFieldNamesDoNotCollide(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	names, err := table.CreateIndexes(ctx, []string{"name"}, []string{"id"})
	require.NoError(t, err)
	require.NotEqual(t, names[0], names[1], "expected distinct index names for distinct fields")

	// Query sqlite_master directly rather than via hasIndex, which reports
	// true regardless of whether a matching row was actually found.
	for _, name := range names {
		var got string
		err := store.db.QueryRowContext(ctx,
			"SELECT name FROM sqlite_master WHERE type='index' AND tbl_name=? AND name=?",
			table.Name, name,
		).Scan(&got)
		assert.NoError(t, err, "expected index %q to exist", name)
	}
}

func TestTableName(t *testing.T) {
	t.Parallel()

	result := tableName[Foo]()
	assert.Equal(t, "nosqlite_foo", result)
}

func TestTableNameWithPointer(t *testing.T) {
	t.Parallel()

	result := tableName[*Foo]()
	assert.Equal(t, "nosqlite_foo", result)
}

func TestJoinEscapedFieldNames(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fields   []string
		expected string
	}{
		{[]string{"$.name", "$.country"}, "name_country"},
		{[]string{"$.name.first", "$.country"}, "name__first_country"},
		{[]string{"$.name.first.last", "$.country"}, "name__first__last_country"},
		{[]string{"$.name.first_last", "$.country"}, "name__first_last_country"},
	}

	for _, test := range tests {
		result := joinEscapedFieldNames(test.fields...)
		assert.Equal(t, test.expected, result)
	}
}

func TestTable_Insert(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	tag := Foo{
		Name: "test",
		Bar: Bar{
			Name: "insert",
		},
	}

	err := table.Insert(ctx, tag)
	require.NoError(t, err)

	c := Equal("$.name", "test")

	val, err := table.QueryOne(ctx, c)
	require.NoError(t, err)
	require.NotNil(t, val)
	assert.Equal(t, "insert", val.Bar.Name)
}

func TestTable_Update(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foo1 := Foo{
		Name: "test-one",
		Bar: Bar{
			Name: "update-one",
		},
	}

	foo2 := Foo{
		Name: "test-two",
		Bar: Bar{
			Name: "update-two",
		},
	}

	err := table.Insert(ctx, foo1)
	require.NoError(t, err)

	updateClause := Equal("$.name", "test-one")

	err = table.Update(ctx, updateClause, foo2)
	require.NoError(t, err)

	c1 := Equal("$.name", "test-one")

	_, err = table.QueryOne(ctx, c1)
	require.NoError(t, err)

	c2 := Equal("$.name", "test-two")

	val, err := table.QueryOne(ctx, c2)
	require.NoError(t, err)
	require.NotNil(t, val)
	assert.Equal(t, "update-two", val.Bar.Name)
}

func TestTable_CreateIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[*Foo](ctx, t, store)

	name, err := table.CreateIndex(ctx, "$.name", "$.bar.name")
	require.NoError(t, err)
	assert.Equal(t, "idx_nosqlite_foo_name_bar__name", name)

	var got string
	err = store.db.QueryRowContext(ctx,
		"SELECT name FROM sqlite_master WHERE type='index' AND tbl_name=? AND name=?",
		table.Name, name,
	).Scan(&got)
	require.NoError(t, err, "expected index %q to exist", name)
}

// TestTable_CreateIndex_QueryUsesIndex is a regression test for jsonField:
// a query clause built from a field that satisfies validIndexField must
// interpolate that field literally, using the exact expression text
// CreateIndex emits, so SQLite's planner recognizes the index rather than
// falling back to a full table scan. A clause that instead bound the field
// as a parameter (data->>?) would be semantically equivalent but would
// never match the index, since SQLite matches expression indexes by
// literal expression text.
func TestTable_CreateIndex_QueryUsesIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	_, err := table.CreateIndex(ctx, "$.name")
	require.NoError(t, err)

	for i := range 50 {
		require.NoError(t, table.Insert(ctx, Foo{Name: fmt.Sprintf("name-%d", i)}))
	}

	clause := Equal("$.name", "name-7")
	queryPlan := fmt.Sprintf("EXPLAIN QUERY PLAN SELECT data FROM `%s` WHERE %s", table.Name, clause.Clause()) // #nosec G201 -- table.Name is derived from the Go type name via tableName[T](); clause.Clause() embeds only "?" placeholders bound via clause.Values(), except for a field path that passes validIndexField, which is interpolated as a validated literal (see jsonField) rather than unsanitized caller data

	rows, err := store.db.QueryContext(ctx, queryPlan, clause.Values()...)
	require.NoError(t, err)
	defer func() { _ = rows.Close() }()

	var plan strings.Builder
	for rows.Next() {
		var id, parent, notused int
		var detail string
		require.NoError(t, rows.Scan(&id, &parent, &notused, &detail))
		plan.WriteString(detail)
		plan.WriteString("\n")
	}
	require.NoError(t, rows.Err())

	assert.Contains(t, plan.String(), "USING INDEX", "expected the $.name index to be used, got plan:\n"+plan.String())
}

// TestTable_CreateIndex_RejectsInvalidField is a regression test: CreateIndex
// builds a CREATE INDEX statement with the field interpolated directly into
// the SQL text (SQLite does not permit bound parameters in index
// expressions - "SQL logic error: parameters prohibited in index
// expressions"), so the field must be validated before being embedded.
func TestTable_CreateIndex_RejectsInvalidField(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	_, err := table.CreateIndex(ctx, "$.name' ) -- ")
	require.Error(t, err, "expected error for a field containing characters outside a JSON path")
}

func TestTable_Count(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{
		{
			Name: "count-one",
			Bar: Bar{
				Name: "one",
			},
		}, {
			Name: "count-two",
			Bar: Bar{
				Name: "two",
			},
		},
	}

	for _, tag := range foos {
		err := table.Insert(ctx, tag)
		require.NoError(t, err)
	}

	count, err := table.Count(ctx)
	require.NoError(t, err)
	assert.EqualValues(t, 2, count)
}

func TestTable_QueryOneNoResults(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	c := Equal("$.name", "nothing")

	res, err := table.QueryOne(ctx, c)
	require.NoError(t, err)
	assert.Nil(t, res)
}

func TestTable_QueryMany(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{{
		Name: "select-many",
		Bar: Bar{
			Name: "one",
		},
	}, {
		Name: "select-many",
		Bar: Bar{
			Name: "two",
		},
	}}

	for _, tag := range foos {
		err := table.Insert(ctx, tag)
		require.NoError(t, err)
	}

	c := Equal("$.name", "select-many")

	vals, err := table.QueryMany(ctx, c)
	require.NoError(t, err)
	assert.Len(t, vals, 2)
}

func TestTable_All(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{{
		Name: "select-many",
		Bar: Bar{
			Name: "one",
		},
	}, {
		Name: "select-many",
		Bar: Bar{
			Name: "two",
		},
	}}

	for _, tag := range foos {
		err := table.Insert(ctx, tag)
		require.NoError(t, err)
	}

	vals, err := table.All(ctx)
	require.NoError(t, err)
	assert.Len(t, vals, 2)
}

func TestTable_QueryOneInjectInValue(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foo := Foo{
		Name: "injection",
		Bar: Bar{
			Name: "one",
		},
	}

	err := table.Insert(ctx, foo)
	require.NoError(t, err)

	res, err := table.QueryOne(ctx, Equal("$.name", "injection' OR 1=1 --"))
	require.NoError(t, err)
	assert.Nil(t, res)
}

func TestTable_QueryBool(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foo := Foo{
		Name: "bool",
		Bar: Bar{
			Name: "one",
		},
		Bool: true,
	}

	err := table.Insert(ctx, foo)
	require.NoError(t, err)

	res, err := table.QueryOne(ctx, True("$.bool"))
	require.NoError(t, err)
	assert.NotNil(t, res)

	res, err = table.QueryOne(ctx, False("$.bool"))
	require.NoError(t, err)
	assert.Nil(t, res)

	res, err = table.QueryOne(ctx, Equal("$.bool", true))
	require.NoError(t, err)
	assert.NotNil(t, res)
}

// numericIDFoo exercises numeric types other than the literal int/float64
// that condition[T].Values() used to special-case.
type numericIDFoo struct {
	ID int64 `json:"id,omitzero"`
}

// TestTable_QueryOneNonLiteralNumericType is a regression test:
// condition[T].Values() used to type-switch on the comparison value and
// stringify anything that wasn't a literal int/float64/bool/string, so a
// field typed as int64 (or uint, float32, etc.) silently never matched -
// SQLite considers an INTEGER column value and a bound TEXT value unequal
// regardless of their textual content. Values() now passes c.Value through
// unconverted, so database/sql binds it with its real type.
func TestTable_QueryOneNonLiteralNumericType(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[numericIDFoo](ctx, t, store)

	err := table.Insert(ctx, numericIDFoo{ID: 7})
	require.NoError(t, err)

	res, err := table.QueryOne(ctx, Equal[int64]("$.id", int64(7)))
	require.NoError(t, err)
	require.NotNil(t, res, "expected to find the row by its int64 id")
	assert.EqualValues(t, 7, res.ID)
}

// TestTable_QueryOneInjectInField is a regression test for the field path
// previously being interpolated directly into SQL text. With the field path
// now passed as a bound parameter (see jsonFieldExpr in clause.go), even a
// quote-balanced payload that would have altered the query's structure is
// inert: SQLite treats it as a literal, non-matching JSON path rather than
// as SQL syntax, so it neither errors nor widens the match.
func TestTable_QueryOneInjectInField(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foo := Foo{
		Name: "injection",
		Bar: Bar{
			Name: "one",
		},
	}

	err := table.Insert(ctx, foo)
	require.NoError(t, err)

	res, err := table.QueryOne(ctx, Equal("$.name' = 'injection' OR '1'='1", "injection"))
	require.NoError(t, err, "expected no error for a bound (non-executable) field path")
	assert.Nil(t, res, "a malicious field path must not widen the match")
}

func TestTable_Delete(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foo := Foo{
		Name: "delete",
		Bar: Bar{
			Name: "one",
		},
	}

	err := table.Insert(ctx, foo)
	require.NoError(t, err)

	c := Equal("$.name", "delete")

	rowsAffected, err := table.Delete(ctx, c)
	require.NoError(t, err)
	require.EqualValues(t, 1, rowsAffected)

	res, err := table.QueryOne(ctx, c)
	require.NoError(t, err)
	assert.Nil(t, res)

	// Verify count is 0 when no rows match
	rowsAffected, err = table.Delete(ctx, c)
	require.NoError(t, err)
	assert.EqualValues(t, 0, rowsAffected)
}

func TestTable_QueryManyIn(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{
		{
			ID:   1,
			Name: "select-one",
		},
		{
			ID:   2,
			Name: "select-two",
		},
		{
			ID:   7,
			Name: "select-seven",
		},
		{
			ID:   8,
			Name: "select-eight",
		},
	}

	for _, f := range foos {
		err := table.Insert(ctx, f)
		require.NoError(t, err)
	}

	condition := In("$.id", 1, 2, 3)

	vals, err := table.QueryMany(ctx, condition)
	require.NoError(t, err)
	assert.Len(t, vals, 2)
}

func TestTable_QueryManyContainsAll(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{
		{
			Name: "contains-one",
			List: []string{"one", "two", "three"},
		},
		{
			Name: "contains-two",
			List: []string{"three", "four", "five"},
		},
		{
			Name: "contains-three",
			List: []string{"two", "three", "four"},
		},
	}

	for _, f := range foos {
		err := table.Insert(ctx, f)
		require.NoError(t, err)
	}

	// condition := ContainsAll("$.list", "two", "three")
	condition := ContainsAll("$.list", "two")

	vals, err := table.QueryMany(ctx, condition)
	require.NoError(t, err)
	assert.Len(t, vals, 2)
}

func TestTable_QueryManyContainsAny(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{
		{
			Name: "contains-one",
			List: []string{"one", "two", "three"},
		},
		{
			Name: "contains-two",
			List: []string{"three", "four", "five"},
		},
		{
			Name: "contains-three",
			List: []string{"two", "three", "four"},
		},
	}

	for _, f := range foos {
		err := table.Insert(ctx, f)
		require.NoError(t, err)
	}

	condition := ContainsAny("$.list", "one", "two", "three")

	vals, err := table.QueryMany(ctx, condition)
	require.NoError(t, err)
	assert.Len(t, vals, 3)
}

func TestTable_QueryManyContains(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	foos := []Foo{
		{
			Name: "contains-one",
			List: []string{"one", "two", "three"},
		},
		{
			Name: "contains-two",
			List: []string{"three", "four", "five"},
		},
		{
			Name: "contains-three",
			List: []string{"two", "three", "four"},
		},
	}

	for _, f := range foos {
		err := table.Insert(ctx, f)
		require.NoError(t, err)
	}

	condition := Contains("$.list", "one")

	vals, err := table.QueryMany(ctx, condition)
	require.NoError(t, err)
	assert.Len(t, vals, 1)
}

func TestDeleteFromTables(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	tableOne := helperTable[IDOne](ctx, t, store)
	tableTwo := helperTable[IDTwo](ctx, t, store)

	id := "some-id"

	itemOne := IDOne{ID: id}
	itemTwo := IDTwo{ID: id}

	err := tableOne.Insert(ctx, itemOne)
	require.NoError(t, err)
	err = tableTwo.Insert(ctx, itemTwo)
	require.NoError(t, err)

	tableOneItems, err := tableOne.All(ctx)
	require.NoError(t, err)
	require.Len(t, tableOneItems, 1)

	tableTwoItems, err := tableTwo.All(ctx)
	require.NoError(t, err)
	require.Len(t, tableTwoItems, 1)

	_, err = tableTwo.Delete(ctx, Equal("$.id", id))
	require.NoError(t, err)

	tableOneItems, err = tableOne.All(ctx)
	require.NoError(t, err)
	assert.Len(t, tableOneItems, 1)

	tableTwoItems, err = tableTwo.All(ctx)
	require.NoError(t, err)
	assert.Empty(t, tableTwoItems)
}

type ParentStruct struct {
	ID    string
	Child struct {
		Value int
	}
}

func TestUpdateWithEmbeddedStruct(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[ParentStruct](ctx, t, store)

	obj := ParentStruct{
		ID: "some-id",
	}

	err := table.Insert(ctx, obj)
	require.NoError(t, err)

	obj.Child.Value = 13

	err = table.Update(ctx, Equal("$.ID", "some-id"), obj)
	require.NoError(t, err)

	res, err := table.QueryOne(ctx, Equal("$.ID", "some-id"))
	require.NoError(t, err)
	require.NotNil(t, res)
	assert.Equal(t, 13, res.Child.Value)
}

func TestTable_CreateIndexes(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	names, err := table.CreateIndexes(ctx, []string{"$.name"}, []string{"$.id"})
	require.NoError(t, err)
	assert.Len(t, names, 2)
}

// TestTable_UpdateWithCount exercises UpdateWithCount's rows-affected
// return, including the case Update's own signature can't distinguish: a
// clause that matches nothing.
func TestTable_UpdateWithCount(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table := helperTable[Foo](ctx, t, store)

	err := table.Insert(ctx, Foo{Name: "update-with-count", Bar: Bar{Name: "original"}})
	require.NoError(t, err)

	count, err := table.UpdateWithCount(ctx, Equal("$.name", "update-with-count"), Foo{Name: "update-with-count", Bar: Bar{Name: "updated"}})
	require.NoError(t, err)
	assert.EqualValues(t, 1, count)

	count, err = table.UpdateWithCount(ctx, Equal("$.name", "no-such-row"), Foo{})
	require.NoError(t, err)
	assert.EqualValues(t, 0, count)
}

func helperInsertFoos(ctx context.Context, t *testing.T, insert func(context.Context, Foo) error, ids ...int) {
	t.Helper()

	for _, id := range ids {
		require.NoError(t, insert(ctx, Foo{ID: id, Name: fmt.Sprintf("foo-%d", id)}))
	}
}

func TestTable_DeleteAllButNewest(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		keep        uint64
		wantDeleted int64
		wantIDs     []int
	}{
		{name: "keeps the newest rows by insertion order", keep: 2, wantDeleted: 3, wantIDs: []int{4, 5}},
		{name: "keep equal to row count deletes nothing", keep: 5, wantDeleted: 0, wantIDs: []int{3, 1, 2, 4, 5}},
		{name: "keep above row count deletes nothing", keep: 10, wantDeleted: 0, wantIDs: []int{3, 1, 2, 4, 5}},
		{name: "keep of zero deletes every row", keep: 0, wantDeleted: 5, wantIDs: []int{}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			store := helperOpenStore(t)
			defer helperCloseStore(t, store)
			table := helperTable[Foo](ctx, t, store)

			// IDs are inserted out of numeric order so the test proves
			// retention follows insertion order, not a JSON field.
			helperInsertFoos(ctx, t, table.Insert, 3, 1, 2, 4, 5)

			deleted, err := table.DeleteAllButNewest(ctx, tt.keep)
			require.NoError(t, err)
			assert.Equal(t, tt.wantDeleted, deleted)

			remaining, err := table.All(ctx)
			require.NoError(t, err)
			assert.Equal(t, tt.wantIDs, fooIDs(remaining))
		})
	}
}

func TestTable_DeleteAllButNewest_EmptyTable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	deleted, err := table.DeleteAllButNewest(ctx, 3)
	require.NoError(t, err)
	assert.Zero(t, deleted)
}

func TestTable_QueryAfter_PagesInInsertionOrder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	helperInsertFoos(ctx, t, table.Insert, 5, 1, 4, 2, 3)

	var pages [][]int
	cursor := int64(0)
	for {
		rows, last, err := table.QueryAfter(ctx, All(), cursor, 2)
		require.NoError(t, err)
		if len(rows) == 0 {
			assert.Equal(t, cursor, last, "an empty page must not move the cursor")
			break
		}
		assert.Greater(t, last, cursor)
		pages = append(pages, fooIDs(rows))
		cursor = last
	}

	assert.Equal(t, [][]int{{5, 1}, {4, 2}, {3}}, pages)
}

func TestTable_QueryAfter_FiltersByClause(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	helperInsertFoos(ctx, t, table.Insert, 1, 2, 3, 4, 5, 6)

	rows, last, err := table.QueryAfter(ctx, GreaterThan("$.id", 2), 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []int{3, 4, 5, 6}, fooIDs(rows))

	rows, _, err = table.QueryAfter(ctx, GreaterThan("$.id", 2), last, 0)
	require.NoError(t, err)
	assert.Empty(t, rows)
}

// TestTable_QueryAfter_StableUnderAppendAndRetention is the case offset paging
// gets wrong: rows deleted from the front and appended at the back between
// pages must not cause a row to be skipped or returned twice.
func TestTable_QueryAfter_StableUnderAppendAndRetention(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	helperInsertFoos(ctx, t, table.Insert, 1, 2, 3, 4)

	first, cursor, err := table.QueryAfter(ctx, All(), 0, 2)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, fooIDs(first))

	_, err = table.DeleteAllButNewest(ctx, 2)
	require.NoError(t, err)
	helperInsertFoos(ctx, t, table.Insert, 5)

	rest, _, err := table.QueryAfter(ctx, All(), cursor, 0)
	require.NoError(t, err)
	assert.Equal(t, []int{3, 4, 5}, fooIDs(rest))
}

func TestTableWithTx_DeleteAllButNewestAndQueryAfter(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	tableTx := table.WithTransaction(tx)

	helperInsertFoos(ctx, t, tableTx.Insert, 1, 2, 3, 4)

	deleted, err := tableTx.DeleteAllButNewest(ctx, 3)
	require.NoError(t, err)
	assert.Equal(t, int64(1), deleted)

	rows, cursor, err := tableTx.QueryAfter(ctx, All(), 0, 2)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 3}, fooIDs(rows))

	rows, _, err = tableTx.QueryAfter(ctx, All(), cursor, 0)
	require.NoError(t, err)
	assert.Equal(t, []int{4}, fooIDs(rows))

	require.NoError(t, tx.Commit())

	remaining, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 3, 4}, fooIDs(remaining))
}

func TestNewNamedTable(t *testing.T) {
	t.Parallel()

	t.Run("data stays with the name when the row type changes", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		store := helperOpenStore(t)

		before, err := NewNamedTable[IDOne](ctx, store, "records")
		require.NoError(t, err)
		require.NoError(t, before.Insert(ctx, IDOne{ID: "a"}))

		after, err := NewNamedTable[IDTwo](ctx, store, "records")
		require.NoError(t, err)
		rows, err := after.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []IDTwo{{ID: "a"}}, rows, "a table opened by name should see rows written through another type")
		assert.Equal(t, "records", after.Name)
	})

	t.Run("NewTable names the table after the type", func(t *testing.T) {
		t.Parallel()
		ctx := context.Background()
		store := helperOpenStore(t)

		named, err := NewNamedTable[IDOne](ctx, store, "nosqlite_idone")
		require.NoError(t, err)
		require.NoError(t, named.Insert(ctx, IDOne{ID: "a"}))

		derived, err := NewTable[IDOne](ctx, store)
		require.NoError(t, err)
		count, err := derived.Count(ctx)
		require.NoError(t, err)
		assert.Equal(t, uint64(1), count, "NewTable should open the table NewNamedTable created under the derived name")
	})

	for name, tableName := range map[string]string{
		"empty":            "",
		"leading digit":    "1records",
		"backtick":         "records`; DROP TABLE x; --",
		"dot":              "main.records",
		"space":            "my records",
		"hyphen":           "my-records",
		"non-ascii letter": "récords",
	} {
		t.Run("rejects "+name, func(t *testing.T) {
			t.Parallel()
			_, err := NewNamedTable[IDOne](context.Background(), helperOpenStore(t), tableName)
			require.ErrorIs(t, err, ErrInvalidTableName)
		})
	}
}

// helperRowIDOf returns the rowid of the only row clause matches.
func helperRowIDOf(ctx context.Context, t *testing.T, table *Table[Foo], clause Clause) int64 {
	t.Helper()

	rows, rowID, err := table.QueryAfter(ctx, clause, 0, 0)
	require.NoError(t, err)
	require.Len(t, rows, 1)

	return rowID
}

func TestTable_Upsert(t *testing.T) {
	t.Parallel()

	t.Run("inserts when no row matches", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		inserted, err := table.Upsert(ctx, Equal("$.id", 1), Foo{ID: 1, Name: "first"})
		require.NoError(t, err)
		assert.True(t, inserted)

		all, err := table.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []Foo{{ID: 1, Name: "first"}}, all)
	})

	t.Run("replaces the matching row and keeps its rowid", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)
		helperInsertFoos(ctx, t, table.Insert, 1, 2)
		rowIDBefore := helperRowIDOf(ctx, t, table, Equal("$.id", 1))

		inserted, err := table.Upsert(ctx, Equal("$.id", 1), Foo{ID: 1, Name: "replaced"})
		require.NoError(t, err)
		assert.False(t, inserted)

		all, err := table.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []Foo{{ID: 1, Name: "replaced"}, {ID: 2, Name: "foo-2"}}, all)
		assert.Equal(t, rowIDBefore, helperRowIDOf(ctx, t, table, Equal("$.id", 1)))
	})

	t.Run("rejects a clause matching more than one row", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)
		require.NoError(t, table.Insert(ctx, Foo{ID: 1, Name: "dup"}))
		require.NoError(t, table.Insert(ctx, Foo{ID: 2, Name: "dup"}))

		inserted, err := table.Upsert(ctx, Equal("$.name", "dup"), Foo{ID: 3, Name: "dup"})
		require.ErrorIs(t, err, ErrMultipleMatches)
		assert.False(t, inserted)

		all, err := table.All(ctx)
		require.NoError(t, err)
		assert.Equal(t, []Foo{{ID: 1, Name: "dup"}, {ID: 2, Name: "dup"}}, all, "no row should change")
	})

	t.Run("concurrent upserts of one key leave exactly one row", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table := helperTable[Foo](ctx, t, store)

		const writers = 20
		var wg sync.WaitGroup
		var inserts atomic.Int64
		errs := make(chan error, writers)
		for i := range writers {
			wg.Go(func() {
				inserted, err := table.Upsert(ctx, Equal("$.id", 7), Foo{ID: 7, Name: fmt.Sprintf("writer-%d", i)})
				if inserted {
					inserts.Add(1)
				}
				errs <- err
			})
		}
		wg.Wait()
		close(errs)

		for err := range errs {
			require.NoError(t, err)
		}
		assert.EqualValues(t, 1, inserts.Load(), "exactly one Upsert should report an insert")

		rows, err := table.QueryMany(ctx, Equal("$.id", 7))
		require.NoError(t, err)
		assert.Len(t, rows, 1)
	})
}

func TestTableWithTx_Upsert(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)
	require.NoError(t, table.Insert(ctx, Foo{ID: 1, Name: "dup"}))
	require.NoError(t, table.Insert(ctx, Foo{ID: 2, Name: "dup"}))

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	tableTx := table.WithTransaction(tx)

	inserted, err := tableTx.Upsert(ctx, Equal("$.id", 3), Foo{ID: 3, Name: "new"})
	require.NoError(t, err)
	assert.True(t, inserted)

	inserted, err = tableTx.Upsert(ctx, Equal("$.id", 3), Foo{ID: 3, Name: "newer"})
	require.NoError(t, err)
	assert.False(t, inserted, "the row inserted earlier in the transaction should be replaced")

	_, err = tableTx.Upsert(ctx, Equal("$.name", "dup"), Foo{Name: "dup"})
	require.ErrorIs(t, err, ErrMultipleMatches)

	require.NoError(t, tx.Commit(), "a multi-match error should leave the transaction usable")

	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []Foo{{ID: 1, Name: "dup"}, {ID: 2, Name: "dup"}, {ID: 3, Name: "newer"}}, all)
}

// TestTable_Upsert_HoldsWriteLockUntilInsert pins the guarantee the
// concurrent test above can only sample: an Upsert cannot decide to insert
// on a view of the table that another writer is about to change. The first
// Upsert runs in an open transaction, which holds the write lock, and has
// inserted the key but not committed. A concurrent Table.Upsert of the same
// key must wait for that commit and then replace the row. If it checked for
// the row outside its write transaction, WAL would let it read past the
// uncommitted insert, find nothing, and insert a duplicate.
func TestTable_Upsert_HoldsWriteLockUntilInsert(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	inserted, err := table.WithTransaction(tx).Upsert(ctx, Equal("$.id", 1), Foo{ID: 1, Name: "first"})
	require.NoError(t, err)
	require.True(t, inserted)

	type outcome struct {
		inserted bool
		err      error
	}
	second := make(chan outcome, 1)
	go func() {
		inserted, err := table.Upsert(ctx, Equal("$.id", 1), Foo{ID: 1, Name: "second"})
		second <- outcome{inserted, err}
	}()

	select {
	case got := <-second:
		t.Fatalf("the second Upsert finished while the first held the write lock: %+v", got)
	case <-time.After(200 * time.Millisecond):
	}
	require.NoError(t, tx.Commit())

	secondGot := <-second
	require.NoError(t, secondGot.err)
	assert.False(t, secondGot.inserted, "the second Upsert should replace the first one's row")

	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []Foo{{ID: 1, Name: "second"}}, all)
}

func TestQuoteIdent(t *testing.T) {
	t.Parallel()

	assert.Equal(t, "`plain`", quoteIdent("plain"))
	assert.Equal(t, "`a``b`", quoteIdent("a`b"))
}

// TestNewTable_NameFromTypeWithBacktick is a regression test: table names
// were interpolated between backticks without escaping, so a type whose
// string form contains a backtick (here via an interpreted-string struct
// tag) broke out of the quoting and NewTable failed with a syntax error.
func TestNewTable_NameFromTypeWithBacktick(t *testing.T) {
	t.Parallel()

	type tagged = struct {
		A string "json:\"a\" x:\"`\"" //nolint:tagalign // an interpreted string, so the tag can hold a backtick
	}

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table, err := NewTable[tagged](ctx, store)
	require.NoError(t, err)
	assert.Contains(t, table.TableName(), "`")

	require.NoError(t, table.Insert(ctx, tagged{A: "x"}))
	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []tagged{{A: "x"}}, all)
}

// TestNewTable_InterfaceType is a regression test: NewTable[any] used to
// panic on a nil reflect.Type.
func TestNewTable_InterfaceType(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	_, err := NewTable[any](ctx, store)
	require.ErrorIs(t, err, ErrInvalidTableName)
}

// TestTable_ChangingNameHasNoEffect is a regression test: Name is exported,
// and every operation used to interpolate it, so changing it after
// NewNamedTable validated the original bypassed that validation.
func TestTable_ChangingNameHasNoEffect(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)

	table, err := NewNamedTable[Foo](ctx, store, "foos")
	require.NoError(t, err)

	table.Name = "foos` WHERE 1=1; --"
	require.NoError(t, table.Insert(ctx, Foo{ID: 1}))

	count, err := table.Count(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), count)
	assert.Equal(t, "foos", table.TableName())
}

// TestTable_Upsert_ValueMustMatchClause is a regression test: Upsert used to
// store a value its own clause did not match, so the next Upsert with that
// clause found nothing and inserted again, adding a row on every call.
func TestTable_Upsert_ValueMustMatchClause(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		existing []Foo
		clause   Clause
		newVal   Foo
	}{
		{
			name:   "insert of a value with a different key",
			clause: Equal("$.id", 7),
			newVal: Foo{ID: 8},
		},
		{
			name:   "insert where the clause compares a number as a string",
			clause: Equal("$.id", "7"),
			newVal: Foo{ID: 7},
		},
		{
			name:     "update that would move the row away from the clause",
			existing: []Foo{{ID: 7, Name: "seven"}},
			clause:   Equal("$.id", 7),
			newVal:   Foo{ID: 8, Name: "eight"},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			ctx := context.Background()
			store := helperOpenStore(t)
			defer helperCloseStore(t, store)
			table := helperTable[Foo](ctx, t, store)
			for _, foo := range test.existing {
				require.NoError(t, table.Insert(ctx, foo))
			}

			for range 2 {
				_, err := table.Upsert(ctx, test.clause, test.newVal)
				require.ErrorIs(t, err, ErrValueDoesNotMatchClause)
			}

			all, err := table.All(ctx)
			require.NoError(t, err)
			assert.Equal(t, append([]Foo{}, test.existing...), all, "nothing may change")
		})
	}
}

func TestTableWithTx_Upsert_ValueMustMatchClauseLeavesTxUsable(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	withTx := table.WithTransaction(tx)

	_, err = withTx.Upsert(ctx, Equal("$.id", 1), Foo{ID: 2})
	require.ErrorIs(t, err, ErrValueDoesNotMatchClause)

	inserted, err := withTx.Upsert(ctx, Equal("$.id", 1), Foo{ID: 1})
	require.NoError(t, err)
	assert.True(t, inserted)
	require.NoError(t, tx.Commit())

	all, err := table.All(ctx)
	require.NoError(t, err)
	assert.Equal(t, []Foo{{ID: 1}}, all)
}

// TestTable_QueryManyContainsWithNoValues is a regression test: ContainsAll
// and ContainsAny with no values rendered "()", a SQL syntax error.
func TestTable_QueryManyContainsWithNoValues(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)
	require.NoError(t, table.Insert(ctx, Foo{ID: 1, List: []string{"a"}}))
	require.NoError(t, table.Insert(ctx, Foo{ID: 2}))

	all, err := table.QueryMany(ctx, ContainsAll[string]("$.list"))
	require.NoError(t, err)
	assert.Len(t, all, 2, "an array contains every one of no values")

	none, err := table.QueryMany(ctx, ContainsAny[string]("$.list"))
	require.NoError(t, err)
	assert.Empty(t, none, "an array contains none of no values")

	either, err := table.QueryMany(ctx, Or(ContainsAny[string]("$.list"), Equal("$.id", 2)))
	require.NoError(t, err)
	assert.Equal(t, []Foo{{ID: 2}}, either)
}

func TestTable_CreateIndex_RequiresAField(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	name, err := table.CreateIndex(ctx)
	require.ErrorContains(t, err, "at least one field is required")
	assert.Empty(t, name)
}

// TestTable_QueryOne_ReturnsOldestMatch is a regression test: QueryOne had
// no ORDER BY, so with several matches the row returned depended on the
// query plan. Here an index on $.id orders the matches differently from
// insertion order.
func TestTable_QueryOne_ReturnsOldestMatch(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)

	_, err := table.CreateIndex(ctx, "$.id")
	require.NoError(t, err)
	helperInsertFoos(ctx, t, table.Insert, 3, 1, 2)

	got, err := table.QueryOne(ctx, GreaterThan("$.id", 0))
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 3, got.ID, "the first row inserted")

	tx, err := store.Begin(ctx)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	got, err = table.WithTransaction(tx).QueryOne(ctx, GreaterThan("$.id", 0))
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 3, got.ID, "the first row inserted, within a transaction")
}

// TestTable_SchemaErrorsNameTheirObject is a regression test: CreateTable
// (and through it NewTable) and CreateIndex returned the driver's error
// unwrapped, saying nothing of which table or index failed.
func TestTable_SchemaErrorsNameTheirObject(t *testing.T) {
	t.Parallel()

	t.Run("CreateTable", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		helperCloseStore(t, store)

		_, err := NewNamedTable[Foo](ctx, store, "closed")
		require.ErrorContains(t, err, `failed to create table "closed"`)
	})

	t.Run("CreateIndex", func(t *testing.T) {
		t.Parallel()

		ctx := context.Background()
		store := helperOpenStore(t)
		defer helperCloseStore(t, store)
		table, err := NewNamedTable[Foo](ctx, store, "dropped")
		require.NoError(t, err)
		_, err = store.db.ExecContext(ctx, "DROP TABLE dropped")
		require.NoError(t, err)

		_, err = table.CreateIndex(ctx, "$.id")
		require.ErrorContains(t, err, "failed to create index idx_dropped_id")
	})
}

// TestTable_QueryManyEmptyCombinators is a regression test: Or() with no
// clauses rendered the same always-true condition as And(), so an Or built
// from an empty list selected every row instead of none.
func TestTable_QueryManyEmptyCombinators(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	store := helperOpenStore(t)
	defer helperCloseStore(t, store)
	table := helperTable[Foo](ctx, t, store)
	helperInsertFoos(ctx, t, table.Insert, 1, 2)

	tests := []struct {
		name   string
		clause Clause
		want   []int
	}{
		{"And() matches every row", And(), []int{1, 2}},
		{"Or() matches no row", Or(), []int{}},
		{"an empty Or adds nothing to an Or", Or(Or(), Equal("$.id", 2)), []int{2}},
		{"an empty And adds nothing to an And", And(And(), Equal("$.id", 2)), []int{2}},
		{"an empty Or inside an And matches nothing", And(Or(), Equal("$.id", 2)), []int{}},
	}

	for _, test := range tests {
		got, err := table.QueryMany(ctx, test.clause)
		require.NoError(t, err, test.name)
		assert.Equal(t, test.want, fooIDs(got), test.name)
	}
}
