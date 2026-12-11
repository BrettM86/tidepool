package db

import (
	"io/fs"
	"regexp"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The migrate one-shot runs while the previous server still serves, so a
// migration from 085 on must not hold a write-blocking lock on a large
// existing outbound table for a full scan or index build:
//   - an index on one is built CONCURRENTLY IF NOT EXISTS, in a
//     NO TRANSACTION file;
//   - a CHECK on one is added NOT VALID (never inline on ADD COLUMN) and
//     validated by a NO TRANSACTION file, in its own transaction;
//   - a transactional file that alters one sets a LOCAL lock_timeout, so it
//     fails fast instead of queueing every writer behind it.
func TestMigrations_LargeOutboundTablesAreNotLockedForScans(t *testing.T) {
	const firstChecked = 85
	largeTables := `(outbound_deliveries|outbound_activities|outbound_votes)`
	createIndex := regexp.MustCompile(`^create (unique )?index .* on ` + largeTables + `\b`)
	alterTable := regexp.MustCompile(`^alter table (if exists )?` + largeTables + `\b`)
	notValidCheck := regexp.MustCompile(`add constraint (\w+) check .* not valid$`)
	validate := regexp.MustCompile(`validate constraint (\w+)`)

	files, err := fs.Glob(migrationsFS, "migrations/*.sql")
	require.NoError(t, err)
	notValid := map[string]string{}
	validated := map[string]bool{}
	for _, file := range files {
		name := strings.TrimPrefix(file, "migrations/")
		version, err := strconv.Atoi(strings.SplitN(name, "_", 2)[0])
		require.NoError(t, err, "%s has a numeric version", name)
		if version < firstChecked {
			continue
		}
		body, err := fs.ReadFile(migrationsFS, file)
		require.NoError(t, err)
		text := string(body)
		noTransaction := strings.Contains(text, "-- +goose NO TRANSACTION")
		up, _, _ := strings.Cut(text, "-- +goose Down")
		statements := upStatements(up)
		setsLockTimeout := false
		for _, statement := range statements {
			if strings.HasPrefix(statement, "set local lock_timeout") {
				setsLockTimeout = true
			}
		}
		for _, statement := range statements {
			switch {
			case createIndex.MatchString(statement):
				assert.True(t, noTransaction && strings.Contains(statement, " concurrently if not exists "),
					"%s: an index on a large outbound table is built CONCURRENTLY IF NOT EXISTS in a NO TRANSACTION file: %s",
					name, statement)
			case alterTable.MatchString(statement):
				if strings.Contains(statement, "add column") {
					assert.NotContains(t, statement, " check ",
						"%s: a new column's CHECK on a large outbound table is a separate NOT VALID constraint: %s",
						name, statement)
				}
				if strings.Contains(statement, " check ") {
					assert.True(t, strings.HasSuffix(statement, " not valid"),
						"%s: a CHECK on a large outbound table is added NOT VALID: %s", name, statement)
				}
				if m := notValidCheck.FindStringSubmatch(statement); m != nil {
					notValid[m[1]] = name
				}
				if m := validate.FindStringSubmatch(statement); m != nil {
					assert.True(t, noTransaction, "%s: %s is validated outside the adding transaction", name, m[1])
					validated[m[1]] = true
				}
				if !noTransaction {
					assert.True(t, setsLockTimeout,
						"%s alters a large outbound table and sets a LOCAL lock_timeout", name)
				}
			}
		}
	}
	for constraint, file := range notValid {
		assert.True(t, validated[constraint], "%s's NOT VALID %s is validated by a later migration", file, constraint)
	}
}

// upStatements splits an Up section into its statements, comments dropped,
// lowercased, whitespace collapsed.
func upStatements(up string) []string {
	var kept []string
	for _, line := range strings.Split(up, "\n") {
		if before, _, found := strings.Cut(line, "--"); found {
			line = before
		}
		kept = append(kept, line)
	}
	var statements []string
	for _, statement := range strings.Split(strings.Join(kept, " "), ";") {
		statement = strings.ToLower(strings.Join(strings.Fields(statement), " "))
		if statement != "" {
			statements = append(statements, statement)
		}
	}
	return statements
}
