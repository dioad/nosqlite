// Package nosqlite provides a lightweight document store on top of SQLite,
// storing JSON-serialized values keyed by a generated table per Go type and
// queried through a fluent Clause builder.
package nosqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"regexp"
	"strings"
)

// paginationQuery builds the SELECT statement shared by Table and
// TableWithTx's QueryManyWithPagination: a query scoped by clauseSQL, with a
// stable ORDER BY and LIMIT/OFFSET applied.
//
// ORDER BY rowid gives LIMIT/OFFSET a guaranteed ordering - without it, SQL
// makes no promise about row order, and pages could silently skip or repeat
// rows if the query planner ever stops choosing a plain rowid-order scan.
//
// LIMIT is always present, using SQLite's "no limit" sentinel of -1 when the
// caller didn't request one, because SQLite rejects a bare OFFSET with no
// preceding LIMIT ("near \"OFFSET\": syntax error").
func paginationQuery(tableName, clauseSQL string, limit, offset uint64) string {
	// #nosec G201 -- see quoteIdent
	query := fmt.Sprintf("SELECT data FROM %s WHERE %s ORDER BY rowid", quoteIdent(tableName), clauseSQL)
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	} else {
		query += " LIMIT -1"
	}
	if offset > 0 {
		query += fmt.Sprintf(" OFFSET %d", offset)
	}

	return query
}

// deleteAllButNewestQuery builds the DELETE statement shared by Table and
// TableWithTx's DeleteAllButNewest. Its single parameter is the number of
// rows to keep.
//
// The subquery finds the rowid of the newest row that should be deleted (the
// keep-th row counting back from the newest), and everything at or below it
// goes. When the table holds keep rows or fewer, the subquery returns NULL,
// "rowid <= NULL" is never true, and nothing is deleted. This binds one
// parameter regardless of table size, unlike deleting by an In clause, which
// fails past SQLite's bound-variable limit.
func deleteAllButNewestQuery(tableName string) string {
	// #nosec G201 -- see quoteIdent
	return fmt.Sprintf(
		"DELETE FROM %[1]s WHERE rowid <= (SELECT rowid FROM %[1]s ORDER BY rowid DESC LIMIT 1 OFFSET ?)",
		quoteIdent(tableName),
	)
}

// queryAfterQuery builds the SELECT statement shared by Table and
// TableWithTx's QueryAfter. Its first parameter is the rowid cursor, followed
// by clauseSQL's own values.
func queryAfterQuery(tableName, clauseSQL string, limit uint64) string {
	// #nosec G201 -- see quoteIdent
	query := fmt.Sprintf("SELECT rowid, data FROM %s WHERE rowid > ? AND %s ORDER BY rowid", quoteIdent(tableName), clauseSQL)
	if limit > 0 {
		query += fmt.Sprintf(" LIMIT %d", limit)
	}

	return query
}

// scanRowIDRows decodes (rowid, data) rows into values of T, returning them
// along with the rowid of the last row read, or afterRowID if there were
// none, so the caller's cursor never moves backwards.
func scanRowIDRows[T any](rows *sql.Rows, afterRowID int64) ([]T, int64, error) {
	results := make([]T, 0)
	lastRowID := afterRowID

	for rows.Next() {
		var (
			rowID int64
			data  string
		)
		if err := rows.Scan(&rowID, &data); err != nil {
			return nil, afterRowID, fmt.Errorf("failed to scan row: %w", err)
		}
		var result T
		if err := json.Unmarshal([]byte(data), &result); err != nil {
			return nil, afterRowID, fmt.Errorf("failed to unmarshal data: %w", err)
		}
		results = append(results, result)
		lastRowID = rowID
	}

	if err := rows.Err(); err != nil {
		return nil, afterRowID, fmt.Errorf("error during row iteration: %w", err)
	}

	return results, lastRowID, nil
}

// ErrMultipleMatches is returned by Upsert when its clause matches more than
// one row, so there is no single row to replace.
var ErrMultipleMatches = errors.New("clause matches more than one row")

// ErrValueDoesNotMatchClause is returned by Upsert when the value it would
// store does not itself satisfy the clause. Storing it would leave no row
// for the clause to find, so the next Upsert with the same clause would
// insert again, adding a row on every call.
var ErrValueDoesNotMatchClause = errors.New("value does not match the upsert clause")

// valueMatchesQuery builds the statement that evaluates clauseSQL against a
// value that has not been stored: clauses only refer to the data column, so
// a one-row subquery with the value as data stands in for the table. Its
// parameters are the value's JSON, then clause.Values().
func valueMatchesQuery(clauseSQL string) string {
	// #nosec G201 -- see quoteIdent
	return "SELECT COUNT(*) FROM (SELECT ? AS data) WHERE " + clauseSQL
}

// upsertValue marshals newVal for Upsert, and checks that clause matches it,
// returning an error wrapping ErrValueDoesNotMatchClause when it does not.
func (o tableOps[T]) upsertValue(ctx context.Context, clause Clause, newVal T) (string, error) {
	b, err := json.Marshal(newVal)
	if err != nil {
		return "", fmt.Errorf("failed to marshal data: %w", err)
	}

	var matches int64
	params := append([]any{string(b)}, clause.Values()...)
	if err := o.db.QueryRowContext(ctx, valueMatchesQuery(clause.Clause()), params...).Scan(&matches); err != nil {
		return "", fmt.Errorf("failed to match value against clause: %w", err)
	}
	if matches == 0 {
		return "", fmt.Errorf("upsert into %s: %w", o.name, ErrValueDoesNotMatchClause)
	}

	return string(b), nil
}

// upsertUpdateQuery builds the UPDATE statement Upsert runs as its first
// write, after checking that the value satisfies the clause. It replaces the
// data of the row clauseSQL matches, but only when exactly one row matches:
// the subquery counts matches, stopping at two. Its parameters are the new
// data, then clause.Values() twice.
//
// Running the UPDATE before reading the table, rather than a SELECT, means
// the transaction holds SQLite's write lock before Upsert decides whether to
// insert. Under NewStore's _txlock=immediate the lock is held from BEGIN
// anyway. In a deferred transaction the value check, which reads no table,
// may still start a read snapshot; if another writer commits in between, the
// UPDATE then fails with SQLITE_BUSY rather than deciding on a stale view, so
// a duplicate is never inserted either way.
func upsertUpdateQuery(tableName, clauseSQL string) string {
	// #nosec G201 -- see quoteIdent
	return fmt.Sprintf(
		"UPDATE %[1]s SET data = ? WHERE %[2]s AND (SELECT COUNT(*) FROM (SELECT 1 FROM %[1]s WHERE %[2]s LIMIT 2)) = 1",
		quoteIdent(tableName), clauseSQL,
	)
}

// upsertCountQuery builds the statement that counts the rows clauseSQL
// matches, stopping at two, which is all Upsert needs to tell none from many.
func upsertCountQuery(tableName, clauseSQL string) string {
	// #nosec G201 -- see quoteIdent
	return fmt.Sprintf("SELECT COUNT(*) FROM (SELECT 1 FROM %s WHERE %s LIMIT 2)", quoteIdent(tableName), clauseSQL)
}

// TableWithTx represents a table within the scope of a transaction.
type TableWithTx[T any] struct {
	tx   *Transaction
	name string
}

// WithTransaction returns a TableWithTx that operates within the given transaction.
func (n *Table[T]) WithTransaction(tx *Transaction) *TableWithTx[T] {
	return &TableWithTx[T]{
		tx:   tx,
		name: n.name,
	}
}

// ops returns the table operations, run within the transaction.
func (t *TableWithTx[T]) ops() tableOps[T] {
	return tableOps[T]{db: t.tx.tx, name: t.name}
}

// Insert adds a new item to the table within the transaction.
func (t *TableWithTx[T]) Insert(ctx context.Context, data T) error {
	return t.ops().insert(ctx, data)
}

// QueryOne returns the oldest item, by insertion order, from the table that
// matches the given clause, within the transaction. See Table.QueryOne.
func (t *TableWithTx[T]) QueryOne(ctx context.Context, clause Clause) (*T, error) {
	return t.ops().queryOne(ctx, clause)
}

// QueryMany returns multiple items from the table within the transaction.
func (t *TableWithTx[T]) QueryMany(ctx context.Context, clause Clause) ([]T, error) {
	return t.QueryManyWithPagination(ctx, clause, 0, 0)
}

// QueryManyWithPagination returns multiple items from the table with pagination within the transaction.
// The limit parameter controls the maximum number of items to return.
// The offset parameter controls the number of items to skip.
// If limit is 0, all matching items are returned.
func (t *TableWithTx[T]) QueryManyWithPagination(ctx context.Context, clause Clause, limit, offset uint64) ([]T, error) {
	return t.ops().queryManyWithPagination(ctx, clause, limit, offset)
}

// All returns all items from the table within the transaction.
func (t *TableWithTx[T]) All(ctx context.Context) ([]T, error) {
	return t.QueryMany(ctx, All())
}

// UpdateWithCount changes one or more items in the table within the
// transaction that match the given clause, like Update, and additionally
// returns the number of rows affected.
func (t *TableWithTx[T]) UpdateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error) {
	return t.ops().updateWithCount(ctx, clause, newVal)
}

// Update changes one or more items in the table within the transaction.
// The new data is serialized to JSON and replaces the existing data. Use
// UpdateWithCount to also learn how many rows were affected.
func (t *TableWithTx[T]) Update(ctx context.Context, clause Clause, newVal T) error {
	_, err := t.UpdateWithCount(ctx, clause, newVal)

	return err
}

// Upsert replaces the data of the row clause matches with newVal, or inserts
// newVal as a new row when none matches, within the transaction. It reports
// whether it inserted. See Table.Upsert.
//
// When clause matches more than one row, or newVal does not satisfy clause,
// Upsert changes nothing and returns an error wrapping ErrMultipleMatches or
// ErrValueDoesNotMatchClause; the transaction is left usable.
//
//nolint:nonamedreturns // inserted is named to document what the bool means.
func (t *TableWithTx[T]) Upsert(ctx context.Context, clause Clause, newVal T) (inserted bool, err error) {
	data, err := t.ops().upsertValue(ctx, clause, newVal)
	if err != nil {
		return false, err
	}

	clauseSQL := clause.Clause()
	values := clause.Values()

	params := make([]any, 0, 1+2*len(values))
	params = append(params, data)
	params = append(params, values...)
	params = append(params, values...)
	db := t.ops().db
	result, err := db.ExecContext(ctx, upsertUpdateQuery(t.name, clauseSQL), params...)
	if err != nil {
		return false, writeError("update", err)
	}

	updated, err := result.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("failed to get rows affected: %w", err)
	}
	if updated > 0 {
		return false, nil
	}

	var matches int64
	err = db.QueryRowContext(ctx, upsertCountQuery(t.name, clauseSQL), values...).Scan(&matches)
	if err != nil {
		return false, fmt.Errorf("failed to count matching rows: %w", err)
	}
	if matches > 1 {
		return false, fmt.Errorf("upsert into %s: %w", t.name, ErrMultipleMatches)
	}

	_, err = db.ExecContext(ctx, "INSERT INTO "+quoteIdent(t.name)+" (data) VALUES (?)", data)
	if err != nil {
		return false, writeError("insert", err)
	}

	return true, nil
}

// Delete removes items from the table within the transaction.
// Returns the number of rows deleted and any error.
func (t *TableWithTx[T]) Delete(ctx context.Context, clause Clause) (int64, error) {
	return t.ops().delete(ctx, clause)
}

// DeleteAllButNewest removes every row except the newest keep rows, by
// insertion order, within the transaction. See Table.DeleteAllButNewest.
func (t *TableWithTx[T]) DeleteAllButNewest(ctx context.Context, keep uint64) (int64, error) {
	return t.ops().deleteAllButNewest(ctx, keep)
}

// QueryAfter returns up to limit rows matching clause whose rowid is greater
// than afterRowID, in insertion order, within the transaction. See
// Table.QueryAfter.
func (t *TableWithTx[T]) QueryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) ([]T, int64, error) {
	return t.ops().queryAfter(ctx, clause, afterRowID, limit)
}

// Count returns the number of items in the table within the transaction.
func (t *TableWithTx[T]) Count(ctx context.Context) (uint64, error) {
	return t.ops().count(ctx)
}

// Table represents a table in the document store.
// It uses a generic type T to represent the document structure.
type Table[T any] struct {
	store *Store

	// Name is the name of the table in SQLite, as it was when the Table was
	// created. Changing it has no effect: every operation uses the name the
	// Table was created with.
	//
	// Deprecated: Use TableName, which cannot be changed.
	Name string

	// name is the table's name in SQLite, fixed at creation, which every
	// operation uses.
	name string
}

// tableName derives the table name NewTable uses from T's type: its package
// and type name, lowercased, with "." replaced by "_" and one level of
// pointer removed, so Foo and *Foo share a table.
func tableName[T any]() string {
	t := reflect.TypeFor[T]()
	if t.Kind() == reflect.Pointer {
		t = t.Elem()
	}

	return strings.ToLower(strings.ReplaceAll(t.String(), ".", "_"))
}

// quoteIdent quotes name as a SQL identifier, doubling any backtick in it so
// that name can never end the quoting early. Every table and index name is
// interpolated into SQL through quoteIdent, so safety does not depend on how
// the name was obtained: NewNamedTable validates its name, but a name NewTable
// derives from a type may contain any character a Go type's string form can.
//
// This is also the single justification for the package's "#nosec G201 --
// see quoteIdent" comments. SQL text is built with fmt.Sprintf from:
//
//   - table and index names, always through quoteIdent;
//   - clause SQL from Clause.Clause(). Clauses built by this package bind
//     every comparison value as a "?" parameter. A JSON field path is
//     interpolated as a '...' literal only when it matches validIndexField,
//     whose characters cannot end the literal, so expression indexes match
//     (see jsonField); any other path is bound too. A Clause implemented
//     outside this package is trusted: its SQL is used as is (see Clause);
//   - index expressions from fieldExpressions, whose fields have passed
//     validateIndexFields;
//   - order expressions from Order.expression, and time index expressions
//     from timeFieldExpressions, whose fields have passed validateKeyFields;
//   - integers formatted with %d.
func quoteIdent(name string) string {
	return "`" + strings.ReplaceAll(name, "`", "``") + "`"
}

// ErrInvalidTableName is returned by NewNamedTable for a name that is not a
// plain SQL identifier.
var ErrInvalidTableName = errors.New("invalid table name")

// validTableName matches what NewNamedTable accepts: a letter or underscore,
// then letters, digits and underscores. A name is interpolated into SQL, so
// nothing else is allowed.
var validTableName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// NewTable creates a new Table with the given type T.
// It automatically creates the table in the database if it doesn't exist,
// and migrates a table created by an earlier version of nosqlite to the
// current schema unless the Store was opened with WithoutTableMigration (see
// Table.Migrate).
//
// The table is named after T's package and type, so renaming T or moving it
// to another package opens a different, empty table. Use NewNamedTable when
// the stored data has to outlive such a refactor. Names derived from
// anonymous struct types and instantiated generic types include their
// fields or type arguments, so they are long and change whenever those do;
// prefer NewNamedTable for such types. T must not be an interface type,
// which has no name to derive: NewTable returns ErrInvalidTableName.
func NewTable[T any](ctx context.Context, store *Store) (*Table[T], error) {
	if reflect.TypeFor[T]().Kind() == reflect.Interface {
		return nil, fmt.Errorf("%w: cannot derive a table name from an interface type; use NewNamedTable", ErrInvalidTableName)
	}

	return newTable[T](ctx, store, tableName[T]())
}

// NewNamedTable creates a Table for T named name, instead of after T. Like
// NewTable it creates the table if it doesn't exist and migrates an older one. The name decides where the
// data lives, so T can be renamed or moved without losing it, and two types
// can share one table's data. name must be a letter or underscore followed by
// letters, digits and underscores; anything else returns ErrInvalidTableName.
func NewNamedTable[T any](ctx context.Context, store *Store, name string) (*Table[T], error) {
	if !validTableName.MatchString(name) {
		return nil, fmt.Errorf("%w: %q", ErrInvalidTableName, name)
	}

	return newTable[T](ctx, store, name)
}

func newTable[T any](ctx context.Context, store *Store, name string) (*Table[T], error) {
	table := &Table[T]{
		store: store,
		Name:  name,
		name:  name,
	}

	err := table.CreateTable(ctx)
	if err != nil {
		return nil, err
	}

	// A read-only database (a replica, or mode=ro) cannot be migrated, but
	// its legacy table can still be read, so it is left as it is.
	if !store.skipTableMigration {
		if _, err := table.Migrate(ctx); err != nil && !isReadOnly(err) {
			return nil, err
		}
	}

	return table, nil
}

// escapeFieldName turns a field reference into a SQL-identifier-safe
// fragment for use in an index name. Fields are usually passed as SQLite
// JSON path expressions (e.g. "$.name" or "$.bar.name", as accepted by
// jsonFieldExpr); the leading "$." root is stripped since it carries no
// distinguishing information, and any remaining "." path separators are
// replaced with "__". A field with no "$." prefix (a bare key, e.g. "time",
// which jsonFieldExpr also accepts as shorthand for "$.time") is used as-is
// rather than having its only "." cut away - a field with no "." at all
// used to be reduced to "" here, silently colliding every such field's
// index name with every other one on the same table.
func escapeFieldName(field string) string {
	field = strings.TrimPrefix(field, "$.")

	a := strings.ReplaceAll(field, ".", "__")
	a = strings.ReplaceAll(a, " ", "_")

	return a
}

func joinEscapedFieldNames(fields ...string) string {
	parts := make([]string, len(fields))
	for i, field := range fields {
		parts[i] = escapeFieldName(field)
	}

	return strings.Join(parts, "_")
}

func constructIndexName(tableName string, fields ...string) string {
	joinedParts := joinEscapedFieldNames(fields...)

	return fmt.Sprintf("idx_%s_%s", tableName, joinedParts)
}

func (n *Table[T]) indexName(fields ...string) string {
	return constructIndexName(n.name, fields...)
}

// TableName returns the name of the table in SQLite.
func (n *Table[T]) TableName() string {
	return n.name
}

// CreateTable creates the table in the database if it does not already exist.
func (n *Table[T]) CreateTable(ctx context.Context) error {
	if _, err := n.store.db.ExecContext(ctx, fmt.Sprintf(createTableSQL, quoteIdent(n.name))); err != nil {
		return fmt.Errorf("failed to create table %q: %w", n.name, err)
	}

	return nil
}

// ops returns the table operations, run on the store's connection pool.
func (n *Table[T]) ops() tableOps[T] {
	return tableOps[T]{db: n.store.db, name: n.name}
}

// Count returns the number of items in the table.
func (n *Table[T]) Count(ctx context.Context) (uint64, error) {
	return n.ops().count(ctx)
}

// CreateIndexes creates multiple indexes on the table.
// Each element in the indexes slice is a slice of field names to be indexed together.
func (n *Table[T]) CreateIndexes(ctx context.Context, indexes ...[]string) ([]string, error) {
	var err error
	indexNames := make([]string, len(indexes))
	for i, fields := range indexes {
		indexNames[i], err = n.CreateIndex(ctx, fields...)
		if err != nil {
			return indexNames, fmt.Errorf("failed to create index for fields %v: %w", fields, err)
		}
	}

	return indexNames, nil
}

// validIndexField matches the characters a SQLite JSON path expression may
// legitimately contain (e.g. "$.name", "$.bar.name", or a bare "name").
// CreateIndex rejects anything else: unlike a query clause, an index column
// expression is DDL, where SQLite does not accept bound parameters ("SQL
// logic error: parameters prohibited in index expressions"), so the field
// must be validated before being interpolated into the CREATE INDEX text.
var validIndexField = regexp.MustCompile(`^[A-Za-z0-9_$.\[\]]+$`)

// validateIndexFields returns an error naming the first field that is not a
// valid SQLite JSON path per validIndexField.
func validateIndexFields(fields []string) error {
	for _, field := range fields {
		if !validIndexField.MatchString(field) {
			return fmt.Errorf("invalid index field %q: must match %s", field, validIndexField.String())
		}
	}

	return nil
}

// CreateIndex creates an index on the specified fields of the document, and
// returns the index's name. It does nothing if the index already exists.
//
// The name is normally idx_<table>_<fields>. If that name is already held by
// a different index (distinct field lists can map to the same name), a short
// hash of the index definition is appended; if no name can be used, it
// returns an error wrapping ErrIndexConflict.
func (n *Table[T]) CreateIndex(ctx context.Context, fields ...string) (string, error) {
	if err := validateKeyFields(fields); err != nil {
		return "", err
	}

	spec := indexSpec{table: n.name, expressions: fieldExpressions(fields)}

	return ensureIndex(ctx, n.store.db, n.indexName(fields...), spec)
}

// Delete removes items from the table that match the given clause.
// Returns the number of rows deleted and any error.
func (n *Table[T]) Delete(ctx context.Context, clause Clause) (int64, error) {
	return n.ops().delete(ctx, clause)
}

// DeleteAllButNewest removes every row except the newest keep rows, by
// insertion order (rowid), and returns the number of rows deleted. It is
// intended for count-based retention. A keep of 0 deletes every row.
//
// It runs as a single statement with one bound parameter, so it works on
// tables of any size and does not rely on any JSON field being unique.
func (n *Table[T]) DeleteAllButNewest(ctx context.Context, keep uint64) (int64, error) {
	return n.ops().deleteAllButNewest(ctx, keep)
}

// QueryAfter returns up to limit rows matching clause whose rowid is greater
// than afterRowID, in insertion order. A limit of 0 returns every such row.
//
// lastRowID is the rowid of the last row returned, to pass as afterRowID for
// the next page. When no rows are returned, lastRowID equals afterRowID, so a
// caller polling for new rows keeps its place. Start from an afterRowID of 0.
//
// Unlike QueryManyWithPagination's offset, this cursor is stable while rows
// are appended and older rows are deleted: no row is skipped or repeated.
//
// The cursor is the table's AUTOINCREMENT rowid, which SQLite never reuses or
// renumbers. A table created by an earlier version of nosqlite and left
// unmigrated (see WithoutTableMigration and Migrate) lacks that guarantee:
// after any delete of its highest-rowid row, the next insert reuses that
// rowid, behind a saved cursor, and VACUUM may renumber its rows.
func (n *Table[T]) QueryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) ([]T, int64, error) {
	return n.ops().queryAfter(ctx, clause, afterRowID, limit)
}

// Insert adds a new item to the table.
// The data is serialized to JSON and stored in the 'data' column.
func (n *Table[T]) Insert(ctx context.Context, data T) error {
	return n.ops().insert(ctx, data)
}

// QueryOne returns the item from the table that matches the given clause,
// or nil if none does. When several match it returns the oldest, by
// insertion order.
func (n *Table[T]) QueryOne(ctx context.Context, clause Clause) (*T, error) {
	return n.ops().queryOne(ctx, clause)
}

// All returns all items from the table.
func (n *Table[T]) All(ctx context.Context) ([]T, error) {
	return n.QueryMany(ctx, All())
}

// QueryMany returns multiple items from the table that match the given clause.
// Returns an empty slice if no items match the clause.
func (n *Table[T]) QueryMany(ctx context.Context, clause Clause) ([]T, error) {
	return n.QueryManyWithPagination(ctx, clause, 0, 0)
}

// QueryManyWithPagination returns multiple items from the table with pagination.
// The limit parameter controls the maximum number of items to return.
// The offset parameter controls the number of items to skip.
// If limit is 0, all matching items are returned.
// Returns an empty slice if no items match the clause.
func (n *Table[T]) QueryManyWithPagination(ctx context.Context, clause Clause, limit, offset uint64) ([]T, error) {
	return n.ops().queryManyWithPagination(ctx, clause, limit, offset)
}

// UpdateWithCount changes one or more items in the table that match the
// given clause, like Update, and additionally returns the number of rows
// affected.
func (n *Table[T]) UpdateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error) {
	return n.ops().updateWithCount(ctx, clause, newVal)
}

// Update changes one or more items in the table that match the given clause.
// The new data is serialized to JSON and replaces the existing data. Use
// UpdateWithCount to also learn how many rows were affected.
func (n *Table[T]) Update(ctx context.Context, clause Clause, newVal T) error {
	_, err := n.UpdateWithCount(ctx, clause, newVal)

	return err
}

// Upsert replaces the data of the row clause matches with newVal, or inserts
// newVal as a new row when none matches. It reports whether it inserted.
//
// It runs as one write transaction, so concurrent Upserts of the same key
// cannot both insert: whichever runs second sees the first one's row and
// replaces it. A replaced row keeps its rowid, unlike a Delete followed by an
// Insert, so QueryAfter cursors stay valid.
// That relies on transactions taking the write lock when they begin, which
// NewStore configures; with a *sql.DB passed to NewStoreWithDB without
// _txlock=immediate, the loser may instead fail with SQLITE_BUSY, but still
// cannot insert a duplicate.
//
// It is an error for clause to match more than one row: Upsert then changes
// nothing and returns an error wrapping ErrMultipleMatches. It is also an
// error for newVal not to satisfy clause, for example Equal("$.id", "1") with
// a newVal whose id is the number 1: the stored row would not match clause,
// so every later Upsert with it would insert another row. Upsert then
// changes nothing and returns an error wrapping ErrValueDoesNotMatchClause.
// Use
// TableWithTx.Upsert to upsert inside a transaction of your own.
//
//nolint:nonamedreturns // inserted is named to document what the bool means.
func (n *Table[T]) Upsert(ctx context.Context, clause Clause, newVal T) (inserted bool, err error) {
	tx, err := n.store.Begin(ctx)
	if err != nil {
		return false, err
	}

	inserted, err = n.WithTransaction(tx).Upsert(ctx, clause, newVal)
	if err != nil {
		if rbErr := tx.Rollback(); rbErr != nil {
			return false, errors.Join(err, rbErr)
		}

		return false, err
	}

	if err := tx.Commit(); err != nil {
		return false, err
	}

	return inserted, nil
}
