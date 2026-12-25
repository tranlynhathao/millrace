package store

import (
	"io/fs"
	"regexp"
	"strings"
	"testing"
)

// Releases are replaced while they serve, and can be put back: the release
// before runs on the schema of the release after. So a migration may only add.
// What is no longer used is removed a release later, when nothing that reads it
// can be running any more, by adding it to removals.
var removals = map[string]string{} // migration → why it may take away

// last is the newest migration of v0.4.0, the release this rule begins at.
const last = "migrations/0009_approvals.sql"

var takes = []struct {
	what string
	sql  *regexp.Regexp
}{
	{"drops a table, column, type or function", regexp.MustCompile(`(?i)\bDROP\s+(TABLE|COLUMN|TYPE|FUNCTION|SCHEMA|VIEW)\b`)},
	{"renames something", regexp.MustCompile(`(?i)\bRENAME\b`)},
	{"changes the type of a column", regexp.MustCompile(`(?i)\bALTER\s+(COLUMN\s+)?\w+\s+(SET\s+DATA\s+)?TYPE\b`)},
	{"forbids nulls in a column that may hold them", regexp.MustCompile(`(?i)\bSET\s+NOT\s+NULL\b`)},
	{"removes rows", regexp.MustCompile(`(?i)\b(TRUNCATE|DELETE\s+FROM)\b`)},
	{"removes a value's permission", regexp.MustCompile(`(?i)\bDROP\s+CONSTRAINT\b|\bDROP\s+DEFAULT\b`)},
}

// added matches a new column that the release before would not fill.
var added = regexp.MustCompile(`(?is)\bADD\s+COLUMN\b[^,;]*\bNOT\s+NULL\b[^,;]*`)

func broken(sql string) (found []string) {
	sql = regexp.MustCompile(`--[^\n]*`).ReplaceAllString(sql, "")
	for _, rule := range takes {
		if rule.sql.MatchString(sql) {
			found = append(found, rule.what)
		}
	}
	for _, column := range added.FindAllString(sql, -1) {
		if !strings.Contains(strings.ToUpper(column), "DEFAULT") {
			found = append(found, "adds a required column without a default")
		}
	}
	return found
}

func TestMigrationsOnlyAdd(t *testing.T) {
	names, err := fs.Glob(migrations, "migrations/*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range names {
		if name <= last || removals[name] != "" {
			continue
		}
		sql, err := migrations.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		for _, what := range broken(string(sql)) {
			t.Errorf("%s %s: the release before could not run on it", name, what)
		}
	}
}

// The rule has to see what it forbids.
func TestMigrationRuleSees(t *testing.T) {
	for _, sql := range []string{
		"DROP TABLE jobs;", "ALTER TABLE jobs DROP COLUMN worker;", "ALTER TABLE jobs RENAME COLUMN tool TO kind;",
		"ALTER TABLE jobs ALTER COLUMN attempts TYPE bigint;", "ALTER TABLE jobs ALTER worker SET NOT NULL;",
		"DELETE FROM turns;", "ALTER TABLE jobs ADD COLUMN size bigint NOT NULL;", "ALTER TABLE runs DROP CONSTRAINT runs_state_check;",
	} {
		if len(broken(sql)) == 0 {
			t.Errorf("let through: %s", sql)
		}
	}
	for _, sql := range []string{
		"-- DROP TABLE is only said here\nCREATE TABLE more (id uuid PRIMARY KEY, n int NOT NULL);",
		"ALTER TABLE jobs ADD COLUMN size bigint NOT NULL DEFAULT 0, ADD COLUMN note text;",
		"CREATE INDEX jobs_size ON jobs (size);",
	} {
		if found := broken(sql); len(found) > 0 {
			t.Errorf("refused: %s: %v", sql, found)
		}
	}
}
