package nosqlite

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// event is a document with a kind to filter on and two fields to order by:
// a number, and a time stored as RFC 3339 text.
type event struct {
	Seq        int    `json:"seq,omitzero"`
	Kind       string `json:"kind,omitzero"`
	Rank       int    `json:"rank,omitzero"`
	OccurredAt string `json:"occurred_at,omitzero"`
}

// helperEventTable returns a table holding events, inserted in the order
// given, so that rowid order is slice order.
func helperEventTable(ctx context.Context, t *testing.T, events ...event) *Table[event] {
	t.Helper()

	store, err := NewStore(ctx, helperTempFile(t))
	require.NoError(t, err)
	t.Cleanup(func() { helperCloseStore(t, store) })

	table, err := NewNamedTable[event](ctx, store, "events")
	require.NoError(t, err)
	for _, e := range events {
		require.NoError(t, table.Insert(ctx, e))
	}

	return table
}

// seqs returns the Seq of each event, to compare orders compactly.
func seqs(events []event) []int {
	out := make([]int, len(events))
	for i, e := range events {
		out[i] = e.Seq
	}

	return out
}

func TestTable_QueryFirst(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t,
		event{Seq: 1, Kind: "a", Rank: 20},
		event{Seq: 2, Kind: "b", Rank: 50},
		event{Seq: 3, Kind: "a", Rank: 10},
		event{Seq: 4, Kind: "a", Rank: 30},
		event{Seq: 5, Kind: "a"},
	)

	tests := []struct {
		name   string
		clause Clause
		order  Order
		want   int
	}{
		{name: "ascending", clause: Equal("$.kind", "a"), order: Order{Field: "$.rank"}, want: 3},
		{name: "descending", clause: Equal("$.kind", "a"), order: Order{Field: "$.rank", Desc: true}, want: 4},
		{name: "every row descending", clause: All(), order: Order{Field: "$.rank", Desc: true}, want: 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			got, err := table.QueryFirst(ctx, test.clause, test.order)
			require.NoError(t, err)
			require.NotNil(t, got)
			assert.Equal(t, test.want, got.Seq)
		})
	}

	t.Run("no match returns nil", func(t *testing.T) {
		t.Parallel()

		got, err := table.QueryFirst(ctx, Equal("$.kind", "missing"), Order{Field: "$.rank"})
		require.NoError(t, err)
		assert.Nil(t, got)
	})

	t.Run("rows without the field are skipped", func(t *testing.T) {
		t.Parallel()

		// Seq 5 has no rank, which SQLite would otherwise sort first.
		got, err := table.QueryFirst(ctx, Equal("$.seq", 5), Order{Field: "$.rank"})
		require.NoError(t, err)
		assert.Nil(t, got)
	})
}

func TestTable_QueryFirst_TiesFollowInsertionOrder(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t,
		event{Seq: 1, Rank: 1},
		event{Seq: 2, Rank: 1},
		event{Seq: 3, Rank: 1},
	)

	first, err := table.QueryFirst(ctx, All(), Order{Field: "$.rank"})
	require.NoError(t, err)
	require.NotNil(t, first)
	assert.Equal(t, 1, first.Seq, "ascending ties come oldest first")

	last, err := table.QueryFirst(ctx, All(), Order{Field: "$.rank", Desc: true})
	require.NoError(t, err)
	require.NotNil(t, last)
	assert.Equal(t, 3, last.Seq, "descending ties come newest first")
}

// TestTable_QueryFirst_Time uses timestamps whose text order disagrees with
// their time order, because they have different offsets and precisions.
func TestTable_QueryFirst_Time(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t,
		event{Seq: 1, OccurredAt: "2026-01-01T09:00:00Z"},           // 09:00:00.000Z
		event{Seq: 2, OccurredAt: "2026-01-01T10:00:00+02:00"},      // 08:00:00.000Z
		event{Seq: 3, OccurredAt: "2026-01-01T09:00:00.250Z"},       // 09:00:00.250Z
		event{Seq: 4, OccurredAt: "2026-01-01T03:30:00.5-05:00"},    // 08:30:00.500Z
		event{Seq: 5, OccurredAt: "not a time"},                     // skipped
		event{Seq: 6, OccurredAt: "2026-01-01T09:00:00.1234+00:00"}, // 09:00:00.123Z
	)

	asText, err := table.QueryManyOrdered(ctx, All(), Order{Field: "$.occurred_at"}, 0, 0)
	require.NoError(t, err)
	require.Equal(t, []int{4, 6, 3, 1, 2, 5}, seqs(asText), "precondition: text order differs from time order")

	asTime, err := table.QueryManyOrdered(ctx, All(), Order{Field: "$.occurred_at", Time: true}, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 4, 1, 6, 3}, seqs(asTime), "time order, skipping the value that is not a time")

	newest, err := table.QueryFirst(ctx, All(), Order{Field: "$.occurred_at", Desc: true, Time: true})
	require.NoError(t, err)
	require.NotNil(t, newest)
	assert.Equal(t, 3, newest.Seq)
}

func TestTable_QueryManyOrdered_Pagination(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t,
		event{Seq: 1, Rank: 4},
		event{Seq: 2, Rank: 2},
		event{Seq: 3, Rank: 5},
		event{Seq: 4, Rank: 1},
		event{Seq: 5, Rank: 3},
	)
	order := Order{Field: "$.rank", Desc: true}

	page, err := table.QueryManyOrdered(ctx, All(), order, 2, 1)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 5}, seqs(page))

	rest, err := table.QueryManyOrdered(ctx, All(), order, 0, 3)
	require.NoError(t, err)
	assert.Equal(t, []int{2, 4}, seqs(rest), "a limit of 0 returns every remaining row")
}

func TestTableWithTx_QueryFirst(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t, event{Seq: 1, Rank: 1})

	tx, err := table.store.Begin(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback() })

	txTable := table.WithTransaction(tx)
	require.NoError(t, txTable.Insert(ctx, event{Seq: 2, Rank: 9}))

	got, err := txTable.QueryFirst(ctx, All(), Order{Field: "$.rank", Desc: true})
	require.NoError(t, err)
	require.NotNil(t, got)
	assert.Equal(t, 2, got.Seq, "the transaction's own uncommitted row is seen")

	many, err := txTable.QueryManyOrdered(ctx, All(), Order{Field: "$.rank"}, 0, 0)
	require.NoError(t, err)
	assert.Equal(t, []int{1, 2}, seqs(many))
}

func TestTable_QueryFirst_RejectsInvalidField(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t, event{Seq: 1, Rank: 1})

	for _, field := range []string{"", "$.rank' ) -- ", "$.rank DESC"} {
		_, err := table.QueryFirst(ctx, All(), Order{Field: field})
		require.Error(t, err, "field %q must be rejected", field)

		_, err = table.QueryManyOrdered(ctx, All(), Order{Field: field, Time: true}, 0, 0)
		require.Error(t, err, "field %q must be rejected", field)
	}
}

func TestTable_CreateTimeIndex_RejectsInvalidField(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t)

	_, err := table.CreateTimeIndex(ctx)
	require.Error(t, err, "at least one field is required")

	_, err = table.CreateTimeIndex(ctx, "$.occurred_at' ) -- ")
	require.Error(t, err)
}

// helperQueryPlan returns the EXPLAIN QUERY PLAN details of query.
func helperQueryPlan(ctx context.Context, t *testing.T, store *Store, query string, args ...any) string {
	t.Helper()

	rows, err := store.db.QueryContext(ctx, "EXPLAIN QUERY PLAN "+query, args...)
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

	return plan.String()
}

// TestTable_QueryFirst_UsesIndex checks that an ordered query reads the
// field's index in order instead of sorting, for plain and time indexes in
// both directions, with a clause on another, unindexed field.
func TestTable_QueryFirst_UsesIndex(t *testing.T) {
	t.Parallel()

	ctx := context.Background()
	table := helperEventTable(ctx, t,
		event{Seq: 1, Kind: "a", Rank: 1, OccurredAt: "2026-01-01T09:00:00Z"},
		event{Seq: 2, Kind: "b", Rank: 2, OccurredAt: "2026-01-01T10:00:00Z"},
	)

	rankIndex, err := table.CreateIndex(ctx, "$.rank")
	require.NoError(t, err)
	timeIndex, err := table.CreateTimeIndex(ctx, "$.occurred_at")
	require.NoError(t, err)
	assert.Equal(t, "tidx_events_occurred_at", timeIndex)

	// A plain index on the time field must not be mistaken for the time
	// index, or used for a time order.
	textIndex, err := table.CreateIndex(ctx, "$.occurred_at")
	require.NoError(t, err)
	assert.NotEqual(t, timeIndex, textIndex)

	clause := In("$.kind", "a", "b")
	tests := []struct {
		name  string
		order Order
		index string
	}{
		{name: "plain ascending", order: Order{Field: "$.rank"}, index: rankIndex},
		{name: "plain descending", order: Order{Field: "$.rank", Desc: true}, index: rankIndex},
		{name: "time ascending", order: Order{Field: "$.occurred_at", Time: true}, index: timeIndex},
		{name: "time descending", order: Order{Field: "$.occurred_at", Desc: true, Time: true}, index: timeIndex},
		{name: "text order of a time field", order: Order{Field: "$.occurred_at", Desc: true}, index: textIndex},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			t.Parallel()

			query, err := orderedQuery(table.TableName(), clause.Clause(), test.order, 1, 0)
			require.NoError(t, err)

			plan := helperQueryPlan(ctx, t, table.store, query, clause.Values()...)
			assert.Contains(t, plan, "USING INDEX "+test.index, "plan:\n"+plan)
			assert.NotContains(t, plan, "TEMP B-TREE", "the order must come from the index, not a sort; plan:\n"+plan)
		})
	}
}
