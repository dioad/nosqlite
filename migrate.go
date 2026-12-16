package nosqlite

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"strings"
)

// createTableSQL is the schema for every table nosqlite creates.
//
// Declaring rowid as INTEGER PRIMARY KEY AUTOINCREMENT makes it an alias for
// SQLite's own rowid, so every query that orders or filters by rowid is
// unchanged, while giving it two guarantees a plain rowid lacks: a rowid is
// never handed out twice, even after the row holding the highest one is
// deleted, and VACUUM never renumbers rows. QueryAfter's cursor and
// DeleteAllButNewest's notion of "newest" rely on both.
const createTableSQL = "CREATE TABLE IF NOT EXISTS `%s` (rowid INTEGER PRIMARY KEY AUTOINCREMENT, data jsonb)"

// migrationTableSuffix names the scratch table a migration copies rows into
// before swapping it in under the original name.
const migrationTableSuffix = "__nosqlite_migrate"

// queryer is the subset of *sql.DB and *sql.Tx that tableNeedsMigration uses,
// so it can run both before and inside the migration transaction.
type queryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// tableNeedsMigration reports whether the named table exists with the legacy
// schema, (data jsonb) with no AUTOINCREMENT rowid. A table that does not
// exist yet does not need migrating.
func tableNeedsMigration(ctx context.Context, q queryer, name string) (bool, error) {
	var schema string
	err := q.QueryRowContext(ctx, "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?", name).Scan(&schema)
	if errors.Is(err, sql.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("failed to read schema of table %q: %w", name, err)
	}

	return !strings.Contains(strings.ToUpper(schema), "AUTOINCREMENT"), nil
}

// sqliteReadOnly is SQLite's SQLITE_READONLY result code. Extended result
// codes keep it in their low byte.
const sqliteReadOnly = 8

// isReadOnly reports whether err is SQLite refusing to write because the
// database was opened read-only (for example with mode=ro, or a replica).
// It matches on the driver error's Code method rather than its concrete type,
// so it does not tie this package to one driver.
func isReadOnly(err error) bool {
	var coded interface{ Code() int }

	return errors.As(err, &coded) && coded.Code()&0xff == sqliteReadOnly
}

// Migrate upgrades a table created by an earlier version of nosqlite to the
// current schema, and reports whether it did anything. It is a no-op on a
// table that already has the current schema.
//
// NewTable calls Migrate automatically unless the Store was opened with
// WithoutTableMigration; call it directly to migrate at a time of your
// choosing instead.
//
// Older tables have a plain rowid, which SQLite may reuse after the row
// holding the highest rowid is deleted and may renumber on VACUUM. Migrate
// rebuilds the table with an AUTOINCREMENT rowid, keeping every row's
// existing rowid (so saved QueryAfter cursors stay valid) and recreating
// every index and trigger on the table. Views that select from the table
// keep working. Rowids already lost to deletion before the migration cannot
// be reserved after it: the guarantee starts from the highest rowid present
// when Migrate runs.
//
// The whole migration runs in one transaction, so it either completes or
// leaves the table untouched. It copies every row, so on a large table it
// holds the database write lock for as long as the copy takes. On a
// read-only database it returns an error; NewTable ignores that error and
// leaves the table unmigrated.
//
// Concurrent callers, including other processes, cannot both migrate the
// same table: the loser finds the table already migrated and reports false.
// That relies on transactions taking the write lock when they begin, which
// NewStore configures. With a *sql.DB passed to NewStoreWithDB without
// _txlock=immediate, the loser may instead fail with SQLITE_BUSY.
func (n *Table[T]) Migrate(ctx context.Context) (bool, error) {
	needed, err := tableNeedsMigration(ctx, n.store.db, n.Name)
	if err != nil || !needed {
		return false, err
	}

	// The rebuild needs a connection-level pragma set for its duration, so
	// it runs on one pinned connection rather than whichever the pool picks.
	conn, err := n.store.db.Conn(ctx)
	if err != nil {
		return false, fmt.Errorf("failed to get connection to migrate table %q: %w", n.Name, err)
	}
	defer func() { _ = conn.Close() }()

	// legacy_alter_table stops the final ALTER TABLE RENAME from re-parsing
	// every view and trigger in the schema. Without it, a view selecting from
	// the table fails the rename with "no such table", because at that
	// moment the original table has been dropped and the copy not yet
	// renamed into its place. With it, the view resolves the name again once
	// the rename completes.
	if _, err := conn.ExecContext(ctx, "PRAGMA legacy_alter_table = ON"); err != nil {
		return false, fmt.Errorf("failed to prepare migration of table %q: %w", n.Name, err)
	}
	defer resetLegacyAlterTable(ctx, conn)

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("failed to begin migration of table %q: %w", n.Name, err)
	}

	migrated, err := migrateTable(ctx, tx, n.Name)
	if err != nil {
		_ = tx.Rollback()

		return false, err
	}
	if !migrated {
		return false, tx.Rollback()
	}

	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("failed to commit migration of table %q: %w", n.Name, err)
	}

	return true, nil
}

// resetLegacyAlterTable turns legacy_alter_table back off on conn before it
// returns to the pool, so no other caller's ALTER TABLE runs in legacy mode.
// It ignores ctx's cancellation, since it must run even when the migration
// was cancelled. If it fails, it discards the connection instead of pooling
// it with the pragma still on.
func resetLegacyAlterTable(ctx context.Context, conn *sql.Conn) {
	if _, err := conn.ExecContext(context.WithoutCancel(ctx), "PRAGMA legacy_alter_table = OFF"); err != nil {
		_ = conn.Raw(func(any) error { return driver.ErrBadConn })
	}
}

// migrateTable performs Migrate's rebuild inside tx. It checks the schema
// again first, because another connection may have migrated the table
// between Migrate's unlocked check and tx acquiring the write lock.
func migrateTable(ctx context.Context, tx *sql.Tx, name string) (bool, error) {
	needed, err := tableNeedsMigration(ctx, tx, name)
	if err != nil || !needed {
		return false, err
	}

	dependents, err := dependentDefinitions(ctx, tx, name)
	if err != nil {
		return false, err
	}

	scratch := name + migrationTableSuffix
	// #nosec G201 -- name is derived from the Go type name via tableName[T]()
	rebuild := []string{
		fmt.Sprintf("DROP TABLE IF EXISTS `%s`", scratch),
		fmt.Sprintf(createTableSQL, scratch),
		fmt.Sprintf("INSERT INTO `%s` (rowid, data) SELECT rowid, data FROM `%s` ORDER BY rowid", scratch, name),
		fmt.Sprintf("DROP TABLE `%s`", name),
		fmt.Sprintf("ALTER TABLE `%s` RENAME TO `%s`", scratch, name),
	}
	statements := make([]string, 0, len(rebuild)+len(dependents))
	statements = append(statements, rebuild...)
	// Dropping the original table dropped its indexes and triggers; their
	// saved definitions name the original table, which the rename has
	// restored.
	statements = append(statements, dependents...)

	for _, statement := range statements {
		if _, err := tx.ExecContext(ctx, statement); err != nil {
			return false, fmt.Errorf("failed to migrate table %q: %s: %w", name, statement, err)
		}
	}

	return true, nil
}

// dependentDefinitions returns the CREATE statements for every explicit
// index and every trigger on the named table, which DROP TABLE removes along
// with it. SQLite's automatic indexes have a NULL sql and are recreated by
// the schema itself, so they are skipped.
//
// err must be named so the deferred rows.Close() can reach the caller.
//
//nolint:nonamedreturns
func dependentDefinitions(ctx context.Context, tx *sql.Tx, name string) (definitions []string, err error) {
	rows, err := tx.QueryContext(ctx, "SELECT sql FROM sqlite_master WHERE type IN ('index', 'trigger') AND tbl_name = ? AND sql IS NOT NULL", name)
	if err != nil {
		return nil, fmt.Errorf("failed to list indexes and triggers of table %q: %w", name, err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	for rows.Next() {
		var definition string
		if err := rows.Scan(&definition); err != nil {
			return nil, fmt.Errorf("failed to read index or trigger of table %q: %w", name, err)
		}
		definitions = append(definitions, definition)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to list indexes and triggers of table %q: %w", name, err)
	}

	return definitions, nil
}
