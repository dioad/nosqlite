package nosqlite

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
)

// ErrIndexConflict is returned by CreateIndex and CreateUniqueIndex when the
// name chosen for an index is held by a different schema object, so the
// requested index could not be created under it.
var ErrIndexConflict = errors.New("index name is held by a different schema object")

// indexSpec describes an index by what it indexes rather than by name: the
// table, whether it is unique, and its expressions in order.
type indexSpec struct {
	unique      bool
	table       string
	expressions []string
}

func (s indexSpec) keyword() string {
	if s.unique {
		return "CREATE UNIQUE INDEX"
	}

	return "CREATE INDEX"
}

// tail is the part of the CREATE INDEX statement after the index name.
func (s indexSpec) tail() string {
	return fmt.Sprintf(" ON %s (%s)", quoteIdent(s.table), strings.Join(s.expressions, ", "))
}

// statement renders the CREATE INDEX statement for s under name.
func (s indexSpec) statement(name string) string {
	return fmt.Sprintf("%s IF NOT EXISTS %s%s", s.keyword(), quoteIdent(name), s.tail())
}

// matches reports whether definition, an index's sql as SQLite stores it in
// sqlite_master, is an index described by s. SQLite stores the statement as
// written, minus IF NOT EXISTS, so the keyword and the text after the name
// identify the index whatever it is called.
func (s indexSpec) matches(definition string) bool {
	return strings.HasPrefix(definition, s.keyword()+" ") && strings.HasSuffix(definition, s.tail())
}

// disambiguate derives the name used for s when name is held by something
// else. It is deterministic, so a later call for the same index finds it.
func (s indexSpec) disambiguate(name string) string {
	sum := sha256.Sum256([]byte(s.keyword() + s.tail()))

	return name + "_" + hex.EncodeToString(sum[:4])
}

// schemaObjectSQL returns the sql of the schema object named name, and
// whether there is one. Tables, indexes, views and triggers share one
// namespace, and SQLite compares names without regard to case, so the lookup
// does too. An object with no sql, such as an automatic index, reports "".
func schemaObjectSQL(ctx context.Context, q dbtx, name string) (string, bool, error) {
	var definition sql.NullString
	err := q.QueryRowContext(ctx, "SELECT sql FROM sqlite_master WHERE name = ? COLLATE NOCASE", name).Scan(&definition)
	if errors.Is(err, sql.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("failed to look up schema object %q: %w", name, err)
	}

	return definition.String, true, nil
}

// ensureIndex creates the index s describes, named name unless that name is
// held by a different schema object, in which case it uses
// s.disambiguate(name). It returns the name the index has.
//
// Index names are derived from table and field names by a scheme that is
// readable rather than injective, so two different indexes can be given the
// same name. CREATE INDEX IF NOT EXISTS would then silently do nothing for
// the second; ensureIndex instead checks what holds the name, both before
// creating and after, and never reports success for an index that does not
// exist. An error from the CREATE statement itself is wrapped with %w, so
// the caller can still inspect it, for example with isUniqueViolation.
func ensureIndex(ctx context.Context, db *sql.DB, name string, s indexSpec) (string, error) {
	existing, found, err := schemaObjectSQL(ctx, db, name)
	if err != nil {
		return "", err
	}
	if found && !s.matches(existing) {
		name = s.disambiguate(name)
	}

	if _, err := db.ExecContext(ctx, s.statement(name)); err != nil {
		return "", fmt.Errorf("failed to create index %s: %w", name, err)
	}

	existing, found, err = schemaObjectSQL(ctx, db, name)
	if err != nil {
		return "", err
	}
	if !found || !s.matches(existing) {
		return "", fmt.Errorf("failed to create index %s: %w", name, ErrIndexConflict)
	}

	return name, nil
}
