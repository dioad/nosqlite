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
	"regexp"
	"strings"

	"github.com/dioad/reflect"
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
	// #nosec G201 -- tableName is derived from the Go type name via
	// tableName[T]() or was checked against validTableName by NewNamedTable; clauseSQL comes from clause.Clause(), which embeds no
	// caller data at all, only "?" placeholders, with every field path and
	// value passed as a bound parameter via clause.Values()
	query := fmt.Sprintf("SELECT data FROM `%s` WHERE %s ORDER BY rowid", tableName, clauseSQL)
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
	// #nosec G201 -- tableName is derived from the Go type name via tableName[T]()
	return fmt.Sprintf(
		"DELETE FROM `%[1]s` WHERE rowid <= (SELECT rowid FROM `%[1]s` ORDER BY rowid DESC LIMIT 1 OFFSET ?)",
		tableName,
	)
}

// queryAfterQuery builds the SELECT statement shared by Table and
// TableWithTx's QueryAfter. Its first parameter is the rowid cursor, followed
// by clauseSQL's own values.
func queryAfterQuery(tableName, clauseSQL string, limit uint64) string {
	// #nosec G201 -- tableName is derived from the Go type name via
	// tableName[T](); clauseSQL comes from clause.Clause(), which embeds only
	// "?" placeholders and validated field-path literals
	query := fmt.Sprintf("SELECT rowid, data FROM `%s` WHERE rowid > ? AND %s ORDER BY rowid", tableName, clauseSQL)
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

// upsertUpdateQuery builds the UPDATE statement Upsert runs first. It
// replaces the data of the row clauseSQL matches, but only when exactly one
// row matches: the subquery counts matches, stopping at two. Its parameters
// are the new data, then clause.Values() twice.
//
// Running the UPDATE first, rather than a SELECT, means the transaction holds
// SQLite's write lock before Upsert decides whether to insert, even if it was
// begun as a deferred transaction.
func upsertUpdateQuery(tableName, clauseSQL string) string {
	// #nosec G201 -- tableName is derived from the Go type name via
	// tableName[T]() or was checked against validTableName by NewNamedTable;
	// clauseSQL comes from clause.Clause(), whose caller values are all bound
	// "?" parameters
	return fmt.Sprintf(
		"UPDATE `%s` SET data = ? WHERE %s AND (SELECT COUNT(*) FROM (SELECT 1 FROM `%s` WHERE %s LIMIT 2)) = 1",
		tableName, clauseSQL, tableName, clauseSQL,
	)
}

// upsertCountQuery builds the statement that counts the rows clauseSQL
// matches, stopping at two, which is all Upsert needs to tell none from many.
func upsertCountQuery(tableName, clauseSQL string) string {
	// #nosec G201 -- see upsertUpdateQuery
	return fmt.Sprintf("SELECT COUNT(*) FROM (SELECT 1 FROM `%s` WHERE %s LIMIT 2)", tableName, clauseSQL)
}

// TableWithTx represents a table within the scope of a transaction.
type TableWithTx[T any] struct {
	tx   *Transaction
	name string

	// beforeUpsertInsert is Table.beforeUpsertInsert, carried over by
	// WithTransaction.
	beforeUpsertInsert func()
}

// WithTransaction returns a TableWithTx that operates within the given transaction.
func (n *Table[T]) WithTransaction(tx *Transaction) *TableWithTx[T] {
	return &TableWithTx[T]{
		tx:                 tx,
		name:               n.Name,
		beforeUpsertInsert: n.beforeUpsertInsert,
	}
}

// Insert adds a new item to the table within the transaction.
func (t *TableWithTx[T]) Insert(ctx context.Context, data T) error {
	b, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	insertStatement := fmt.Sprintf("%s `%s` (data) VALUES (?)", "INSERT INTO", t.name)
	_, err = t.tx.Exec(ctx, insertStatement, string(b))
	if err != nil {
		return writeError("insert", err)
	}

	return nil
}

// QueryOne returns a single item from the table within the transaction.
func (t *TableWithTx[T]) QueryOne(ctx context.Context, clause Clause) (*T, error) {
	var data string

	queryStatement := fmt.Sprintf("%s data FROM `%s` WHERE %s LIMIT 1", "SELECT", t.name, clause.Clause())
	values := clause.Values()
	row := t.tx.QueryRow(ctx, queryStatement, values...)
	err := row.Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		//nolint:nilnil // (nil, nil) is the documented "no match" contract for QueryOne; a sentinel error would be a breaking API change.
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to scan row: %w", err)
	}

	var result T
	err = json.Unmarshal([]byte(data), &result)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal data: %w", err)
	}

	return &result, nil
}

// QueryMany returns multiple items from the table within the transaction.
func (t *TableWithTx[T]) QueryMany(ctx context.Context, clause Clause) ([]T, error) {
	return t.QueryManyWithPagination(ctx, clause, 0, 0)
}

// QueryManyWithPagination returns multiple items from the table with pagination within the transaction.
// The limit parameter controls the maximum number of items to return.
// The offset parameter controls the number of items to skip.
// If limit is 0, all matching items are returned.
//
// err must be named so the deferred rows.Close() below can still reach the
// caller after a successful, fully-drained iteration; Go requires every
// result in one list to be named if any is, so results is named too even
// though the defer never touches it.
//
//nolint:nonamedreturns
func (t *TableWithTx[T]) QueryManyWithPagination(ctx context.Context, clause Clause, limit, offset uint64) (results []T, err error) {
	var data string
	results = make([]T, 0)

	queryStatement := paginationQuery(t.name, clause.Clause(), limit, offset)

	rows, err := t.tx.Query(ctx, queryStatement, clause.Values()...)
	if err != nil {
		return nil, fmt.Errorf("query execution failed: %w", err)
	}
	// Named return values let this actually reach the caller: a bare
	// unnamed-return version assigning into a local err here would have no
	// effect, since return statements bind their values before deferred
	// calls run.
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	for rows.Next() {
		err = rows.Scan(&data)
		if err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		var result T
		err = json.Unmarshal([]byte(data), &result)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal data: %w", err)
		}
		results = append(results, result)
	}

	// Check for errors from iterating over rows
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error during row iteration: %w", err)
	}

	return results, nil
}

// All returns all items from the table within the transaction.
func (t *TableWithTx[T]) All(ctx context.Context) ([]T, error) {
	return t.QueryMany(ctx, All())
}

// UpdateWithCount changes one or more items in the table within the
// transaction that match the given clause, like Update, and additionally
// returns the number of rows affected.
func (t *TableWithTx[T]) UpdateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error) {
	b, err := json.Marshal(newVal)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal data: %w", err)
	}

	updateStatement := fmt.Sprintf("%s `%s` SET data = ? WHERE %s", "UPDATE", t.name, clause.Clause())
	params := append([]any{string(b)}, clause.Values()...)
	result, err := t.tx.Exec(ctx, updateStatement, params...)
	if err != nil {
		return 0, writeError("update", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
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
// When clause matches more than one row, Upsert changes nothing and returns
// an error wrapping ErrMultipleMatches; the transaction is left usable.
//
//nolint:nonamedreturns // inserted is named to document what the bool means.
func (t *TableWithTx[T]) Upsert(ctx context.Context, clause Clause, newVal T) (inserted bool, err error) {
	b, err := json.Marshal(newVal)
	if err != nil {
		return false, fmt.Errorf("failed to marshal data: %w", err)
	}

	clauseSQL := clause.Clause()
	values := clause.Values()

	params := make([]any, 0, 1+2*len(values))
	params = append(params, string(b))
	params = append(params, values...)
	params = append(params, values...)
	result, err := t.tx.Exec(ctx, upsertUpdateQuery(t.name, clauseSQL), params...)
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
	err = t.tx.QueryRow(ctx, upsertCountQuery(t.name, clauseSQL), values...).Scan(&matches)
	if err != nil {
		return false, fmt.Errorf("failed to count matching rows: %w", err)
	}
	if matches > 1 {
		return false, fmt.Errorf("upsert into %s: %w", t.name, ErrMultipleMatches)
	}

	if t.beforeUpsertInsert != nil {
		t.beforeUpsertInsert()
	}

	_, err = t.tx.Exec(ctx, fmt.Sprintf("%s `%s` (data) VALUES (?)", "INSERT INTO", t.name), string(b))
	if err != nil {
		return false, writeError("insert", err)
	}

	return true, nil
}

// Delete removes items from the table within the transaction.
// Returns the number of rows deleted and any error.
func (t *TableWithTx[T]) Delete(ctx context.Context, clause Clause) (int64, error) {
	deleteStatement := fmt.Sprintf("%s `%s` WHERE %s", "DELETE FROM", t.name, clause.Clause())
	result, err := t.tx.Exec(ctx, deleteStatement, clause.Values()...)
	if err != nil {
		return 0, fmt.Errorf("failed to delete data: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// DeleteAllButNewest removes every row except the newest keep rows, by
// insertion order, within the transaction. See Table.DeleteAllButNewest.
func (t *TableWithTx[T]) DeleteAllButNewest(ctx context.Context, keep uint64) (int64, error) {
	result, err := t.tx.Exec(ctx, deleteAllButNewestQuery(t.name), keep)
	if err != nil {
		return 0, fmt.Errorf("failed to delete data: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// QueryAfter returns up to limit rows matching clause whose rowid is greater
// than afterRowID, in insertion order, within the transaction. See
// Table.QueryAfter.
//
//nolint:nonamedreturns // err must be named so the deferred rows.Close() can reach the caller.
func (t *TableWithTx[T]) QueryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) (results []T, lastRowID int64, err error) {
	params := append([]any{afterRowID}, clause.Values()...)
	rows, err := t.tx.Query(ctx, queryAfterQuery(t.name, clause.Clause(), limit), params...)
	if err != nil {
		return nil, afterRowID, fmt.Errorf("query execution failed: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	return scanRowIDRows[T](rows, afterRowID)
}

// Count returns the number of items in the table within the transaction.
func (t *TableWithTx[T]) Count(ctx context.Context) (uint64, error) {
	var c uint64
	count := t.tx.QueryRow(ctx, fmt.Sprintf("%s COUNT(*) AS count FROM `%s`", "SELECT", t.name))
	err := count.Scan(&c)
	if err != nil {
		return 0, fmt.Errorf("failed to count rows: %w", err)
	}

	return c, nil
}

// Table represents a table in the document store.
// It uses a generic type T to represent the document structure.
type Table[T any] struct {
	store *Store

	// Name is the name of the table in SQLite.
	Name string

	// beforeUpsertInsert, when set, is called by Upsert after it has decided
	// to insert and before it does. It is a test hook, always nil outside
	// tests, that lets a test hold one Upsert inside that window while
	// another runs.
	beforeUpsertInsert func()
}

func tableName[T any]() string {
	t, _ := reflect.Name[T]()

	nameNoDots := strings.ReplaceAll(t, ".", "_")

	return strings.ToLower(nameNoDots)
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
// the stored data has to outlive such a refactor.
func NewTable[T any](ctx context.Context, store *Store) (*Table[T], error) {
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
	return constructIndexName(n.Name, fields...)
}

// CreateTable creates the table in the database if it does not already exist.
func (n *Table[T]) CreateTable(ctx context.Context) error {
	return n.createTableWithName(ctx, n.Name)
}

func (n *Table[T]) createTableWithName(ctx context.Context, tableName string) error {
	createStatement := fmt.Sprintf(createTableSQL, tableName)
	_, err := n.store.db.ExecContext(ctx, createStatement)

	return err
}

// Count returns the number of items in the table.
func (n *Table[T]) Count(ctx context.Context) (uint64, error) {
	var c uint64
	count := n.store.db.QueryRowContext(ctx, fmt.Sprintf("%s COUNT(*) AS count FROM `%s`", "SELECT", n.Name))
	err := count.Scan(&c)

	return c, err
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
	if err := validateIndexFields(fields); err != nil {
		return "", err
	}

	spec := indexSpec{table: n.Name, expressions: fieldExpressions(fields)}

	return ensureIndex(ctx, n.store.db, n.indexName(fields...), spec)
}

// Delete removes items from the table that match the given clause.
// Returns the number of rows deleted and any error.
func (n *Table[T]) Delete(ctx context.Context, clause Clause) (int64, error) {
	deleteStatement := fmt.Sprintf("%s `%s` WHERE %s", "DELETE FROM", n.Name, clause.Clause()) // #nosec G201 -- n.Name is derived from the Go type name via tableName[T]() or was checked against validTableName by NewNamedTable; clause.Clause() embeds only "?" placeholders bound via clause.Values(), except for a field path that passes validIndexField, which is interpolated as a validated literal matching CreateIndex's index expression text (see jsonField) rather than unsanitized caller data
	result, err := n.store.db.ExecContext(ctx, deleteStatement, clause.Values()...)
	if err != nil {
		return 0, fmt.Errorf("failed to delete data: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// DeleteAllButNewest removes every row except the newest keep rows, by
// insertion order (rowid), and returns the number of rows deleted. It is
// intended for count-based retention. A keep of 0 deletes every row.
//
// It runs as a single statement with one bound parameter, so it works on
// tables of any size and does not rely on any JSON field being unique.
func (n *Table[T]) DeleteAllButNewest(ctx context.Context, keep uint64) (int64, error) {
	result, err := n.store.db.ExecContext(ctx, deleteAllButNewestQuery(n.Name), keep)
	if err != nil {
		return 0, fmt.Errorf("failed to delete data: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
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
//
//nolint:nonamedreturns // err must be named so the deferred rows.Close() can reach the caller.
func (n *Table[T]) QueryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) (results []T, lastRowID int64, err error) {
	params := append([]any{afterRowID}, clause.Values()...)
	rows, err := n.store.db.QueryContext(ctx, queryAfterQuery(n.Name, clause.Clause(), limit), params...)
	if err != nil {
		return nil, afterRowID, fmt.Errorf("query execution failed: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	return scanRowIDRows[T](rows, afterRowID)
}

// Insert adds a new item to the table.
// The data is serialized to JSON and stored in the 'data' column.
func (n *Table[T]) Insert(ctx context.Context, data T) error {
	b, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	insertStatement := fmt.Sprintf("%s `%s` (data) VALUES (?)", "INSERT INTO", n.Name)
	_, err = n.store.db.ExecContext(ctx, insertStatement, string(b))
	if err != nil {
		return writeError("insert", err)
	}

	return nil
}

// QueryOne returns a single item from the table that matches the given clause.
// Returns nil if no item matches the clause.
func (n *Table[T]) QueryOne(ctx context.Context, clause Clause) (*T, error) {
	var data string

	queryStatement := fmt.Sprintf("%s data FROM `%s` WHERE %s LIMIT 1", "SELECT", n.Name, clause.Clause()) // #nosec G201 -- n.Name is derived from the Go type name via tableName[T]() or was checked against validTableName by NewNamedTable; clause.Clause() embeds only "?" placeholders bound via clause.Values(), except for a field path that passes validIndexField, which is interpolated as a validated literal matching CreateIndex's index expression text (see jsonField) rather than unsanitized caller data
	values := clause.Values()
	row := n.store.db.QueryRowContext(ctx, queryStatement, values...)
	err := row.Scan(&data)
	if errors.Is(err, sql.ErrNoRows) {
		//nolint:nilnil // (nil, nil) is the documented "no match" contract for QueryOne; a sentinel error would be a breaking API change.
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("failed to scan row: %w", err)
	}

	var result T
	err = json.Unmarshal([]byte(data), &result)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal data: %w", err)
	}

	return &result, nil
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
//
// err must be named so the deferred rows.Close() below can still reach the
// caller after a successful, fully-drained iteration; Go requires every
// result in one list to be named if any is, so results is named too even
// though the defer never touches it.
//
//nolint:nonamedreturns
func (n *Table[T]) QueryManyWithPagination(ctx context.Context, clause Clause, limit, offset uint64) (results []T, err error) {
	var data string
	results = make([]T, 0)

	queryStatement := paginationQuery(n.Name, clause.Clause(), limit, offset)

	rows, err := n.store.db.QueryContext(ctx, queryStatement, clause.Values()...)
	if err != nil {
		return nil, fmt.Errorf("query execution failed: %w", err)
	}
	// Named return values let this actually reach the caller: a bare
	// unnamed-return version assigning into a local err here would have no
	// effect, since return statements bind their values before deferred
	// calls run.
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	for rows.Next() {
		err = rows.Scan(&data)
		if err != nil {
			return nil, fmt.Errorf("failed to scan row: %w", err)
		}
		var result T
		err = json.Unmarshal([]byte(data), &result)
		if err != nil {
			return nil, fmt.Errorf("failed to unmarshal data: %w", err)
		}
		results = append(results, result)
	}

	// Check for errors from iterating over rows
	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error during row iteration: %w", err)
	}

	return results, nil
}

// UpdateWithCount changes one or more items in the table that match the
// given clause, like Update, and additionally returns the number of rows
// affected.
func (n *Table[T]) UpdateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error) {
	b, err := json.Marshal(newVal)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal data: %w", err)
	}

	updateStatement := fmt.Sprintf("%s `%s` SET data = ? WHERE %s", "UPDATE", n.Name, clause.Clause()) // #nosec G201 -- n.Name is derived from the Go type name via tableName[T]() or was checked against validTableName by NewNamedTable; clause.Clause() embeds only "?" placeholders bound via clause.Values(), except for a field path that passes validIndexField, which is interpolated as a validated literal matching CreateIndex's index expression text (see jsonField) rather than unsanitized caller data
	params := append([]any{string(b)}, clause.Values()...)
	result, err := n.store.db.ExecContext(ctx, updateStatement, params...)
	if err != nil {
		return 0, writeError("update", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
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
// nothing and returns an error wrapping ErrMultipleMatches. Use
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
