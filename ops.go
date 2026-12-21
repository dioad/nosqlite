package nosqlite

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
)

// dbtx is what table operations run on: *sql.DB for Table, *sql.Tx for
// TableWithTx, and *sql.Conn or *sql.Tx for Migrate.
type dbtx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// tableOps implements each table operation once, against db, so that Table
// and TableWithTx differ only in what they run on.
type tableOps[T any] struct {
	db   dbtx
	name string
}

func (o tableOps[T]) insert(ctx context.Context, data T) error {
	b, err := json.Marshal(data)
	if err != nil {
		return fmt.Errorf("failed to marshal data: %w", err)
	}

	insertStatement := fmt.Sprintf("%s %s (data) VALUES (?)", "INSERT INTO", quoteIdent(o.name))
	_, err = o.db.ExecContext(ctx, insertStatement, string(b))
	if err != nil {
		return writeError("insert", err)
	}

	return nil
}

func (o tableOps[T]) queryOne(ctx context.Context, clause Clause) (*T, error) {
	var data string

	queryStatement := fmt.Sprintf("%s data FROM %s WHERE %s LIMIT 1", "SELECT", quoteIdent(o.name), clause.Clause()) // #nosec G201 -- o.name is derived from the Go type name via tableName[T]() or was checked against validTableName by NewNamedTable; clause.Clause() embeds only "?" placeholders bound via clause.Values(), except for a field path that passes validIndexField, which is interpolated as a validated literal matching CreateIndex's index expression text (see jsonField) rather than unsanitized caller data
	err := o.db.QueryRowContext(ctx, queryStatement, clause.Values()...).Scan(&data)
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

// queryManyWithPagination's err must be named so the deferred rows.Close()
// can still reach the caller after a successful, fully-drained iteration;
// return statements bind their values before deferred calls run. Go
// requires every result in one list to be named if any is.
//
//nolint:nonamedreturns
func (o tableOps[T]) queryManyWithPagination(ctx context.Context, clause Clause, limit, offset uint64) (results []T, err error) {
	var data string
	results = make([]T, 0)

	rows, err := o.db.QueryContext(ctx, paginationQuery(o.name, clause.Clause(), limit, offset), clause.Values()...)
	if err != nil {
		return nil, fmt.Errorf("query execution failed: %w", err)
	}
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

	if err = rows.Err(); err != nil {
		return nil, fmt.Errorf("error during row iteration: %w", err)
	}

	return results, nil
}

func (o tableOps[T]) updateWithCount(ctx context.Context, clause Clause, newVal T) (int64, error) {
	b, err := json.Marshal(newVal)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal data: %w", err)
	}

	updateStatement := fmt.Sprintf("%s %s SET data = ? WHERE %s", "UPDATE", quoteIdent(o.name), clause.Clause()) // #nosec G201 -- see queryOne
	params := append([]any{string(b)}, clause.Values()...)
	result, err := o.db.ExecContext(ctx, updateStatement, params...)
	if err != nil {
		return 0, writeError("update", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

// execDelete runs a DELETE statement and returns the number of rows deleted.
func (o tableOps[T]) execDelete(ctx context.Context, statement string, args ...any) (int64, error) {
	result, err := o.db.ExecContext(ctx, statement, args...)
	if err != nil {
		return 0, fmt.Errorf("failed to delete data: %w", err)
	}

	rowsAffected, err := result.RowsAffected()
	if err != nil {
		return 0, fmt.Errorf("failed to get rows affected: %w", err)
	}

	return rowsAffected, nil
}

func (o tableOps[T]) delete(ctx context.Context, clause Clause) (int64, error) {
	deleteStatement := fmt.Sprintf("%s %s WHERE %s", "DELETE FROM", quoteIdent(o.name), clause.Clause()) // #nosec G201 -- see queryOne

	return o.execDelete(ctx, deleteStatement, clause.Values()...)
}

func (o tableOps[T]) deleteAllButNewest(ctx context.Context, keep uint64) (int64, error) {
	return o.execDelete(ctx, deleteAllButNewestQuery(o.name), keep)
}

//nolint:nonamedreturns // err must be named so the deferred rows.Close() can reach the caller.
func (o tableOps[T]) queryAfter(ctx context.Context, clause Clause, afterRowID int64, limit uint64) (results []T, lastRowID int64, err error) {
	params := append([]any{afterRowID}, clause.Values()...)
	rows, err := o.db.QueryContext(ctx, queryAfterQuery(o.name, clause.Clause(), limit), params...)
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

func (o tableOps[T]) count(ctx context.Context) (uint64, error) {
	var c uint64
	err := o.db.QueryRowContext(ctx, fmt.Sprintf("%s COUNT(*) AS count FROM %s", "SELECT", quoteIdent(o.name))).Scan(&c)
	if err != nil {
		return 0, fmt.Errorf("failed to count rows: %w", err)
	}

	return c, nil
}
