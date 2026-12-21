package nosqlite

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// tableAPI is the method set Table and TableWithTx share.
type tableAPI[T any] interface {
	Insert(ctx context.Context, data T) error
	QueryOne(ctx context.Context, clause Clause) (*T, error)
	QueryMany(ctx context.Context, clause Clause) ([]T, error)
	All(ctx context.Context) ([]T, error)
	UpdateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error)
	Upsert(ctx context.Context, clause Clause, newVal T) (bool, error)
	Delete(ctx context.Context, clause Clause) (int64, error)
	DeleteAllButNewest(ctx context.Context, keep uint64) (int64, error)
	QueryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) ([]T, int64, error)
	Count(ctx context.Context) (uint64, error)
}

// runTableScript runs the same sequence of operations through table and
// returns a transcript of every result, so that two implementations can be
// compared result for result.
func runTableScript(ctx context.Context, t *testing.T, table tableAPI[Foo]) []string {
	t.Helper()

	var transcript []string
	record := func(op string, results ...any) {
		transcript = append(transcript, fmt.Sprint(append([]any{op, " "}, results...)...))
	}
	// must fails the test on err and returns v, so a result can be
	// recorded straight from the call that produced it.
	must := func(v any, err error) any {
		t.Helper()
		require.NoError(t, err)

		return v
	}

	for id := 1; id <= 5; id++ {
		require.NoError(t, table.Insert(ctx, Foo{ID: id}))
	}
	record("Count", must(table.Count(ctx)))

	one, err := table.QueryOne(ctx, Equal("$.id", 3))
	require.NoError(t, err)
	record("QueryOne", *one)
	record("QueryMany", must(table.QueryMany(ctx, GreaterThan("$.id", 2))))
	record("UpdateWithCount", must(table.UpdateWithCount(ctx, Equal("$.id", 2), Foo{ID: 2, Name: "two"})))
	record("Delete", must(table.Delete(ctx, Equal("$.id", 1))))

	page, last, err := table.QueryAfter(ctx, All(), 0, 2)
	require.NoError(t, err)
	record("QueryAfter", page, last)
	record("DeleteAllButNewest", must(table.DeleteAllButNewest(ctx, 2)))
	record("Upsert", must(table.Upsert(ctx, Equal("$.id", 9), Foo{ID: 9})))
	record("All", must(table.All(ctx)))

	return transcript
}

// TestTableAndTableWithTx_BehaveAlike runs one script through Table and
// through TableWithTx, and requires identical results, so the two cannot
// drift apart.
func TestTableAndTableWithTx_BehaveAlike(t *testing.T) {
	t.Parallel()

	ctx := context.Background()

	poolStore := helperOpenStore(t)
	defer helperCloseStore(t, poolStore)
	viaPool := runTableScript(ctx, t, helperTable[Foo](ctx, t, poolStore))

	txStore := helperOpenStore(t)
	defer helperCloseStore(t, txStore)
	txTable := helperTable[Foo](ctx, t, txStore)
	tx, err := txStore.Begin(ctx)
	require.NoError(t, err)
	viaTx := runTableScript(ctx, t, txTable.WithTransaction(tx))
	require.NoError(t, tx.Commit())

	assert.Equal(t, viaPool, viaTx)
	assert.Equal(t, fmt.Sprint("All ", []Foo{{ID: 4}, {ID: 5}, {ID: 9}}), viaPool[len(viaPool)-1],
		"the script must end with the rows it kept, or the comparison proves little")
}
