package nosqlite

import (
	"context"
	"fmt"
)

// Order names a JSON field to order rows by, for QueryFirst and
// QueryManyOrdered.
//
// Field is a JSON path such as "$.occurred_at", validated as CreateIndex
// validates its fields. Desc orders from the largest value to the smallest.
//
// Time orders by the instant the field's text names, as SQLite's
// unixepoch(field, 'subsec') reads it, rather than by the text itself. An
// RFC 3339 timestamp sorts correctly as text only when every value has the
// same offset and precision; with Time set, "2026-01-01T10:00:00+02:00"
// sorts before "2026-01-01T09:00:00Z", as it should. Ordering is to the
// millisecond, which is unixepoch's precision.
//
// Rows whose order value is null are skipped: those without the field, a
// JSON null, and, with Time set, a value unixepoch cannot read as a time.
// Rows with equal order values come in insertion order, oldest first when
// ascending and newest first when descending.
//
// The order uses an index on the same field: one CreateIndex made for a
// plain Order, and one CreateTimeIndex made for an Order with Time set.
type Order struct {
	// Field is the JSON path to order by.
	Field string
	// Desc orders from the largest value to the smallest.
	Desc bool
	// Time orders by the time the field's text names; see Order.
	Time bool
}

// expression returns the SQL that o orders by, after validating its field.
// It is the same text CreateIndex or CreateTimeIndex indexes the field with,
// so that SQLite uses the index.
func (o Order) expression() (string, error) {
	if err := validateKeyFields([]string{o.Field}); err != nil {
		return "", fmt.Errorf("invalid order: %w", err)
	}
	if o.Time {
		return timeFieldExpressions([]string{o.Field})[0], nil
	}

	return fieldExpressions([]string{o.Field})[0], nil
}

// direction is the ORDER BY keyword for o.
func (o Order) direction() string {
	if o.Desc {
		return "DESC"
	}

	return "ASC"
}

// orderedQuery builds the SELECT statement behind QueryFirst and
// QueryManyOrdered: rows matching clauseSQL whose order value is not null,
// with clauseSQL parenthesised so that a Clause implemented elsewhere whose
// SQL has a bare OR cannot bind looser than the null check,
// in o's order. rowid breaks ties in the same direction, which lets SQLite
// read an index on the order expression, whose entries end in rowid, without
// sorting. Its parameters are clause.Values().
//
// limit and offset behave as in paginationQuery.
func orderedQuery(tableName, clauseSQL string, o Order, limit, offset uint64) (string, error) {
	expression, err := o.expression()
	if err != nil {
		return "", err
	}
	direction := o.direction()

	// #nosec G201 -- see quoteIdent
	query := fmt.Sprintf(
		"SELECT data FROM %s WHERE (%s) AND %s IS NOT NULL ORDER BY %s %s, rowid %s",
		quoteIdent(tableName), clauseSQL, expression, expression, direction, direction,
	)
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	} else {
		query += " LIMIT -1"
	}
	if offset > 0 {
		query += fmt.Sprintf(" OFFSET %d", offset)
	}

	return query, nil
}

// timeFieldExpressions renders each field as the expression a time Order
// sorts by, unixepoch(data->>'field', 'subsec'). CreateTimeIndex and Order
// must both use this text, for the reason given on fieldExpressions. Callers
// must validate fields with validateIndexFields first.
func timeFieldExpressions(fields []string) []string {
	expressions := fieldExpressions(fields)
	for i, expression := range expressions {
		expressions[i] = fmt.Sprintf("unixepoch(%s, 'subsec')", expression)
	}

	return expressions
}

// timeIndexName names a time index distinctly from the plain index
// CreateIndex would create on the same fields.
func (n *Table[T]) timeIndexName(fields ...string) string {
	return "t" + constructIndexName(n.name, fields...)
}

// CreateTimeIndex creates an index on the time each of the given fields
// names, as an Order with Time set reads it, and returns the index's name.
// It does nothing if the index already exists. The name is normally
// tidx_<table>_<fields>, with a hash suffix when that name is held by a
// different index, as for CreateIndex.
//
// QueryFirst and QueryManyOrdered use it for an Order on its first field with
// Time set. A plain CreateIndex on the same field indexes the text instead,
// which such an Order cannot use.
func (n *Table[T]) CreateTimeIndex(ctx context.Context, fields ...string) (string, error) {
	if err := validateKeyFields(fields); err != nil {
		return "", err
	}

	spec := indexSpec{table: n.name, expressions: timeFieldExpressions(fields)}

	return ensureIndex(ctx, n.store.db, n.timeIndexName(fields...), spec)
}

// QueryFirst returns the first row matching clause in the given order, or
// nil if none does. See Order for how rows are ordered, and which are
// skipped. Use it, for example, to find the newest matching row by a time
// field:
//
//	table.QueryFirst(ctx, clause, Order{Field: "$.occurred_at", Desc: true, Time: true})
//
// It returns an error, and runs nothing, when order's field is not a valid
// JSON path.
func (n *Table[T]) QueryFirst(ctx context.Context, clause Clause, order Order) (*T, error) {
	return n.ops().queryFirst(ctx, clause, order)
}

// QueryManyOrdered returns the rows matching clause in the given order, with
// pagination: limit and offset behave as in QueryManyWithPagination. See
// Order for how rows are ordered, and which are skipped.
//
// It returns an error, and runs nothing, when order's field is not a valid
// JSON path.
func (n *Table[T]) QueryManyOrdered(ctx context.Context, clause Clause, order Order, limit, offset uint64) ([]T, error) {
	return n.ops().queryManyOrdered(ctx, clause, order, limit, offset)
}

// QueryFirst returns the first row matching clause in the given order, or
// nil if none does, within the transaction. See Table.QueryFirst.
func (t *TableWithTx[T]) QueryFirst(ctx context.Context, clause Clause, order Order) (*T, error) {
	return t.ops().queryFirst(ctx, clause, order)
}

// QueryManyOrdered returns the rows matching clause in the given order, with
// pagination, within the transaction. See Table.QueryManyOrdered.
func (t *TableWithTx[T]) QueryManyOrdered(ctx context.Context, clause Clause, order Order, limit, offset uint64) ([]T, error) {
	return t.ops().queryManyOrdered(ctx, clause, order, limit, offset)
}

func (o tableOps[T]) queryFirst(ctx context.Context, clause Clause, order Order) (*T, error) {
	results, err := o.queryManyOrdered(ctx, clause, order, 1, 0)
	if err != nil {
		return nil, err
	}
	if len(results) == 0 {
		//nolint:nilnil // (nil, nil) is the "no match" contract QueryOne also has.
		return nil, nil
	}

	return &results[0], nil
}

func (o tableOps[T]) queryManyOrdered(ctx context.Context, clause Clause, order Order, limit, offset uint64) ([]T, error) {
	query, err := orderedQuery(o.name, clause.Clause(), order, limit, offset)
	if err != nil {
		return nil, err
	}

	return o.queryData(ctx, query, clause.Values()...)
}
