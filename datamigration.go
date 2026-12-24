package nosqlite

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// migrationsTable records the data migrations RunMigrations has applied. Its
// name is reserved: do not create a table of your own with it.
const migrationsTable = "nosqlite_migrations"

// createMigrationsTableSQL is migrationsTable's schema. The primary key makes
// a migration's record unique within its namespace.
const createMigrationsTableSQL = "CREATE TABLE IF NOT EXISTS " + migrationsTable +
	" (namespace TEXT NOT NULL, id TEXT NOT NULL, applied_at TEXT NOT NULL, PRIMARY KEY (namespace, id))"

// ErrReadOnly is returned, wrapped, by RunMigrations when a migration is
// pending on a database opened read-only, for example with mode=ro or as a
// replica, so it cannot be applied.
var ErrReadOnly = errors.New("database is read-only")

// ErrInvalidMigration is returned by RunMigrations, before anything runs,
// for an empty namespace, or a migration with an empty or repeated ID or no
// Apply func.
var ErrInvalidMigration = errors.New("invalid migration")

// readOnlyError wraps err with ErrReadOnly when it is SQLite refusing to
// write to a read-only database, and returns it unchanged otherwise.
func readOnlyError(err error) error {
	if isReadOnly(err) {
		return fmt.Errorf("%w: %w", ErrReadOnly, err)
	}

	return err
}

// MigrationFunc applies a data migration within tx, the transaction that
// also records it. It must read and write only through tx: use
// Table.WithTransaction for typed access to a table, and tx.Exec for SQL.
// A call on the Store or a Table outside tx waits for the write lock tx
// holds; on an in-memory store, which has a single connection, it waits
// forever.
type MigrationFunc func(ctx context.Context, tx *Transaction) error

// Migration is a data migration RunMigrations applies once: a change to
// stored documents, such as renaming a field or normalising a value.
type Migration struct {
	// ID identifies the migration within its namespace. RunMigrations
	// records it once applied and never runs it again, so never reuse or
	// rename one.
	ID string
	// Apply makes the change. It runs inside the transaction that records
	// the migration; see MigrationFunc.
	Apply MigrationFunc
}

// MigrationResult reports a migration RunMigrations applied.
type MigrationResult struct {
	// ID is the migration's ID.
	ID string
	// Duration is how long the migration held the write lock: from the
	// start of its transaction to its commit.
	Duration time.Duration
}

// SQL returns a MigrationFunc that executes each statement in order within
// the migration's transaction, stopping at the first that fails. Name
// tables in a statement with QuoteIdent(table.TableName()).
func SQL(statements ...string) MigrationFunc {
	return func(ctx context.Context, tx *Transaction) error {
		for i, statement := range statements {
			if _, err := tx.Exec(ctx, statement); err != nil {
				return fmt.Errorf("statement %d: %w", i+1, err)
			}
		}

		return nil
	}
}

// QuoteIdent quotes name as a SQL identifier, such as a table name, so it can
// be put into SQL text safely whatever characters it contains. Use it to
// name a Table in a migration's SQL:
//
//	"UPDATE " + nosqlite.QuoteIdent(events.TableName()) + " SET data = json_remove(data, '$.legacy')"
func QuoteIdent(name string) string {
	return quoteIdent(name)
}

// RunMigrations applies, in order, every migration in migrations that is not
// yet recorded as applied in namespace, and reports those it applied. A
// namespace, such as a service or package name, keeps one set of migrations'
// IDs apart from another's on the same database.
//
// Each migration runs in its own transaction, which also records it in the
// nosqlite_migrations table, so a crash leaves it either applied and recorded
// or neither. A recorded migration is never run again, so it need not be
// idempotent, and its code can be deleted once every database has run it.
// RunMigrations stops at the first migration that fails: that migration's
// changes are rolled back and it is not recorded, later ones do not run, and
// the error, which names it, is returned with the results of those applied
// before it.
//
// When every migration is already recorded, RunMigrations only reads the
// record and takes no write lock, so calling it on every start costs little.
// That includes a read-only database. When a migration is pending on a
// read-only database, it returns an error wrapping ErrReadOnly.
//
// Concurrent callers, including other processes using the same file, apply
// each migration once: a migration's record is written first in its
// transaction, and a caller that finds it already written skips that
// migration. A long migration holds the database write lock throughout, and
// other writers wait for it; use the reported durations to see that in a
// startup log.
//
// A migration that the caller used to run on every start, before adopting
// RunMigrations, runs once more the first time it is recorded. That is safe
// when, as such migrations must be, it is idempotent.
func (s *Store) RunMigrations(ctx context.Context, namespace string, migrations []Migration) ([]MigrationResult, error) {
	if err := validateMigrations(namespace, migrations); err != nil {
		return nil, err
	}

	applied, err := s.appliedMigrations(ctx, namespace)
	if err != nil {
		return nil, err
	}

	pending := make([]Migration, 0, len(migrations))
	for _, m := range migrations {
		if !applied[m.ID] {
			pending = append(pending, m)
		}
	}

	results := make([]MigrationResult, 0, len(pending))
	if len(pending) == 0 {
		return results, nil
	}

	if _, err := s.db.ExecContext(ctx, createMigrationsTableSQL); err != nil {
		return nil, fmt.Errorf("failed to create %s table: %w", migrationsTable, readOnlyError(err))
	}

	for _, m := range pending {
		result, ran, err := s.runMigration(ctx, namespace, m)
		if err != nil {
			return results, err
		}
		if ran {
			results = append(results, result)
		}
	}

	return results, nil
}

// validateMigrations returns an error wrapping ErrInvalidMigration for the
// first problem RunMigrations would refuse to start with.
func validateMigrations(namespace string, migrations []Migration) error {
	if namespace == "" {
		return fmt.Errorf("%w: namespace is empty", ErrInvalidMigration)
	}

	seen := make(map[string]bool, len(migrations))
	for i, m := range migrations {
		switch {
		case m.ID == "":
			return fmt.Errorf("%w: migration %d has an empty ID", ErrInvalidMigration, i)
		case seen[m.ID]:
			return fmt.Errorf("%w: migration ID %q is repeated", ErrInvalidMigration, m.ID)
		case m.Apply == nil:
			return fmt.Errorf("%w: migration %q has no Apply func", ErrInvalidMigration, m.ID)
		}
		seen[m.ID] = true
	}

	return nil
}

// appliedMigrations returns the IDs recorded as applied in namespace, without
// taking the write lock. When the record table does not exist yet, none are.
//
// err must be named so the deferred rows.Close() can reach the caller.
//
//nolint:nonamedreturns
func (s *Store) appliedMigrations(ctx context.Context, namespace string) (applied map[string]bool, err error) {
	applied = make(map[string]bool)

	_, found, err := schemaObjectSQL(ctx, s.db, migrationsTable)
	if err != nil || !found {
		return applied, err
	}

	rows, err := s.db.QueryContext(ctx, "SELECT id FROM "+migrationsTable+" WHERE namespace = ?", namespace)
	if err != nil {
		return nil, fmt.Errorf("failed to read applied migrations: %w", err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil && err == nil {
			err = closeErr
		}
	}()

	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("failed to read applied migrations: %w", err)
		}
		applied[id] = true
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("failed to read applied migrations: %w", err)
	}

	return applied, nil
}

// runMigration applies m in its own transaction, together with its record,
// and reports whether it ran: it does not when another caller recorded it
// after appliedMigrations looked.
//
// The record is inserted before Apply runs. That write takes the write lock,
// if BEGIN has not already, and doing it first means two callers can never
// both decide to apply m, whether or not the Store's transactions begin
// immediately.
//
//nolint:nonamedreturns // ran is named to document what the bool means.
func (s *Store) runMigration(ctx context.Context, namespace string, m Migration) (result MigrationResult, ran bool, err error) {
	tx, err := s.Begin(ctx)
	if err != nil {
		return MigrationResult{}, false, fmt.Errorf("migration %q: %w", m.ID, readOnlyError(err))
	}
	start := time.Now()

	committed := false
	defer func() {
		// A rollback after a failed Apply, or a panic in it, must still run;
		// its own error adds nothing to the error already being returned.
		if !committed {
			_ = tx.Rollback()
		}
	}()

	record, err := tx.Exec(ctx,
		"INSERT INTO "+migrationsTable+" (namespace, id, applied_at) VALUES (?, ?, ?) ON CONFLICT DO NOTHING",
		namespace, m.ID, start.UTC().Format(time.RFC3339Nano),
	)
	if err != nil {
		return MigrationResult{}, false, fmt.Errorf("failed to record migration %q: %w", m.ID, readOnlyError(err))
	}
	inserted, err := record.RowsAffected()
	if err != nil {
		return MigrationResult{}, false, fmt.Errorf("failed to record migration %q: %w", m.ID, err)
	}
	if inserted == 0 {
		return MigrationResult{}, false, nil
	}

	if err := m.Apply(ctx, tx); err != nil {
		return MigrationResult{}, false, fmt.Errorf("migration %q in namespace %q failed: %w", m.ID, namespace, err)
	}

	if err := tx.Commit(); err != nil {
		return MigrationResult{}, false, fmt.Errorf("migration %q: %w", m.ID, err)
	}
	committed = true

	return MigrationResult{ID: m.ID, Duration: time.Since(start)}, true, nil
}
