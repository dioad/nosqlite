package nosqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

// ErrDuplicateKey is returned when a write would give two rows the same key
// under a unique index, and by CreateUniqueIndex when existing rows already
// share a key.
var ErrDuplicateKey = errors.New("duplicate key")

// ErrMissingKey is returned by UpsertByKey when the value has no non-null
// value for one of the key fields. A unique index does not constrain such a
// row, so it would be inserted again on every call.
var ErrMissingKey = errors.New("value is missing a key field")

// ErrNoUniqueIndex is returned by UpsertByKey when the table has no unique
// index on exactly the given key fields. Create one with CreateUniqueIndex.
var ErrNoUniqueIndex = errors.New("no unique index on the key fields")

// sqliteConstraintUnique is SQLite's SQLITE_CONSTRAINT_UNIQUE extended
// result code.
const sqliteConstraintUnique = 2067

// noUniqueIndexMessage is the text of the error SQLite returns when an
// ON CONFLICT target matches no unique index. It has no result code of its
// own (it is a generic SQLITE_ERROR), so the message is the only way to
// recognise it.
const noUniqueIndexMessage = "does not match any PRIMARY KEY or UNIQUE constraint"

// isUniqueViolation reports whether err is SQLite rejecting a write, or a
// CREATE UNIQUE INDEX, because two rows would share a key. Like isReadOnly,
// it matches on the driver error's Code method rather than its type.
func isUniqueViolation(err error) bool {
	var coded interface{ Code() int }

	return errors.As(err, &coded) && coded.Code() == sqliteConstraintUnique
}

// writeError wraps err from an insert or update as "failed to <op> data",
// additionally wrapping ErrDuplicateKey when it was a unique index violation.
func writeError(op string, err error) error {
	if isUniqueViolation(err) {
		return fmt.Errorf("failed to %s data: %w: %w", op, ErrDuplicateKey, err)
	}

	return fmt.Errorf("failed to %s data: %w", op, err)
}

// fieldExpressions renders each field as the JSON extraction expression
// data->>'field'. CreateIndex, CreateUniqueIndex, UpsertByKey and query
// clauses (see jsonField) must all use this exact text: SQLite matches an
// expression index, and an ON CONFLICT target, by the text of the
// expression. Callers must validate fields with validateIndexFields first.
func fieldExpressions(fields []string) []string {
	expressions := make([]string, len(fields))
	for i, field := range fields {
		expressions[i] = fmt.Sprintf("data->>'%s'", field)
	}

	return expressions
}

// validateKeyFields checks fields as validateIndexFields does, and also
// requires at least one.
func validateKeyFields(fields []string) error {
	if len(fields) == 0 {
		return errors.New("at least one key field is required")
	}

	return validateIndexFields(fields)
}

// keyNotNull renders the condition that every key expression is non-null,
// which is when a unique index constrains a row.
func keyNotNull(expressions []string) string {
	conditions := make([]string, len(expressions))
	for i, expression := range expressions {
		conditions[i] = expression + " IS NOT NULL"
	}

	return strings.Join(conditions, " AND ")
}

// duplicateKeyCountQuery counts the keys that more than one row shares.
func duplicateKeyCountQuery(tableName string, expressions []string) string {
	// #nosec G201 -- tableName is derived from the Go type name via
	// tableName[T]() or was checked against validTableName by NewNamedTable;
	// expressions are built from fields checked by validateIndexFields
	return fmt.Sprintf(
		"SELECT COUNT(*) FROM (SELECT 1 FROM `%s` WHERE %s GROUP BY %s HAVING COUNT(*) > 1)",
		tableName, keyNotNull(expressions), strings.Join(expressions, ", "),
	)
}

// upsertByKeyQuery builds UpsertByKey's single statement. Its one parameter
// is the new value's JSON. The SELECT inserts nothing when a key field is
// missing; otherwise a key clash with an existing row replaces that row's
// data in place.
func upsertByKeyQuery(tableName string, expressions []string) string {
	keyOfValue := make([]string, len(expressions))
	for i, expression := range expressions {
		keyOfValue[i] = strings.Replace(expression, "data->>", "v->>", 1)
	}

	// #nosec G201 -- see duplicateKeyCountQuery
	return fmt.Sprintf(
		"INSERT INTO `%s` (data) SELECT v FROM (SELECT ? AS v) WHERE %s ON CONFLICT (%s) DO UPDATE SET data = excluded.data",
		tableName, keyNotNull(keyOfValue), strings.Join(expressions, ", "),
	)
}

// uniqueIndexName names a unique index distinctly from the plain index
// CreateIndex would create on the same fields, so that CREATE ... IF NOT
// EXISTS never mistakes one for the other.
func (n *Table[T]) uniqueIndexName(fields ...string) string {
	return "u" + constructIndexName(n.Name, fields...)
}

// CreateUniqueIndex creates a unique index on the given fields of the
// document, so the database rejects any write that would give two rows the
// same key, and returns the index's name. Several fields form one composite
// key. It does nothing if the index already exists.
//
// Rows where any key field is missing or null are not constrained: any
// number of them may exist.
//
// If existing rows already share a key, it creates nothing and returns an
// error wrapping ErrDuplicateKey that says how many keys are shared. Remove
// the duplicates first, for example with DeleteAllButNewestPerKey, and call
// it again; if other writers may add a duplicate in between, it fails the
// same way and is safe to retry.
//
// Once the index exists, Insert, Update and Upsert return an error wrapping
// ErrDuplicateKey instead of creating a duplicate, and UpsertByKey can use
// the index. Migrate keeps the index.
func (n *Table[T]) CreateUniqueIndex(ctx context.Context, fields ...string) (string, error) {
	if err := validateKeyFields(fields); err != nil {
		return "", err
	}

	indexName := n.uniqueIndexName(fields...)
	expressions := fieldExpressions(fields)

	// #nosec G201 -- see duplicateKeyCountQuery; indexName is built from the
	// same validated table name and fields
	statement := fmt.Sprintf("CREATE UNIQUE INDEX IF NOT EXISTS `%s` ON `%s` (%s)", indexName, n.Name, strings.Join(expressions, ", "))
	_, err := n.store.db.ExecContext(ctx, statement)
	if err == nil {
		return indexName, nil
	}
	if !isUniqueViolation(err) {
		return "", fmt.Errorf("failed to create unique index %s: %w", indexName, err)
	}

	var shared int64
	if countErr := n.store.db.QueryRowContext(ctx, duplicateKeyCountQuery(n.Name, expressions)).Scan(&shared); countErr != nil {
		return "", fmt.Errorf("failed to create unique index %s: %w: %w", indexName, ErrDuplicateKey, err)
	}

	return "", fmt.Errorf("failed to create unique index %s: %d keys are shared by more than one row: %w", indexName, shared, ErrDuplicateKey)
}

// DeleteAllButNewestPerKey deletes every row that shares its key with a
// newer row, keeping only the newest row (by insertion order) for each key,
// and returns the number of rows deleted. Rows with a missing or null key
// field are left alone, as CreateUniqueIndex does not constrain them.
//
// It is meant to run before CreateUniqueIndex on a table that may already
// hold duplicates. It keeps the newest row because that is the one a
// last-write-wins caller, such as one using Upsert, meant to keep; if
// another row should win, delete the unwanted rows with Delete instead.
func (n *Table[T]) DeleteAllButNewestPerKey(ctx context.Context, fields ...string) (int64, error) {
	if err := validateKeyFields(fields); err != nil {
		return 0, err
	}

	expressions := fieldExpressions(fields)
	// #nosec G201 -- see duplicateKeyCountQuery
	statement := fmt.Sprintf(
		"DELETE FROM `%s` WHERE %s AND rowid NOT IN (SELECT MAX(rowid) FROM `%s` WHERE %s GROUP BY %s)",
		n.Name, keyNotNull(expressions), n.Name, keyNotNull(expressions), strings.Join(expressions, ", "),
	)
	result, err := n.store.db.ExecContext(ctx, statement)
	if err != nil {
		return 0, fmt.Errorf("failed to delete duplicates: %w", err)
	}

	deleted, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return deleted, nil
}

// execer is the subset of *sql.DB and *sql.Tx that upsertByKey uses, so it
// can run on the store's connection pool or inside a transaction.
type execer interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
}

// upsertByKey runs UpsertByKey's statement through db.
func upsertByKey[T any](ctx context.Context, db execer, tableName string, newVal T, fields []string) error {
	if err := validateKeyFields(fields); err != nil {
		return err
	}

	b, err := json.Marshal(newVal)
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	result, err := db.ExecContext(ctx, upsertByKeyQuery(tableName, fieldExpressions(fields)), string(b))
	if err != nil {
		if strings.Contains(err.Error(), noUniqueIndexMessage) {
			return fmt.Errorf("upsert into %s by %v: %w", tableName, fields, ErrNoUniqueIndex)
		}

		return writeError("upsert", err)
	}

	written, err := result.RowsAffected()
	if err != nil {
		return fmt.Errorf("failed to get rows affected: %w", err)
	}
	if written == 0 {
		return fmt.Errorf("upsert into %s by %v: %w", tableName, fields, ErrMissingKey)
	}

	return nil
}

// UpsertByKey stores newVal as the row whose key fields equal newVal's own:
// it replaces that row's data, keeping its rowid, or inserts newVal when no
// row has that key. It runs as a single statement, with no clause to
// build: the database reads the key from newVal.
//
// It requires a unique index on exactly these fields, created with
// CreateUniqueIndex; without one it returns an error wrapping
// ErrNoUniqueIndex. If newVal has no non-null value for a key field it
// stores nothing and returns an error wrapping ErrMissingKey.
//
// Unlike Upsert it does not report whether it inserted, since SQLite gives a
// single upsert statement no way to say.
func (n *Table[T]) UpsertByKey(ctx context.Context, newVal T, fields ...string) error {
	return upsertByKey(ctx, n.store.db, n.Name, newVal, fields)
}

// UpsertByKey stores newVal as the row whose key fields equal newVal's own,
// within the transaction. See Table.UpsertByKey.
func (t *TableWithTx[T]) UpsertByKey(ctx context.Context, newVal T, fields ...string) error {
	return upsertByKey(ctx, t.tx.tx, t.name, newVal, fields)
}
