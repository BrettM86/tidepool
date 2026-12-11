package db_test

import (
	"context"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/testutil"
)

// Round-2 Suggestion 4: a CREATE INDEX CONCURRENTLY that fails leaves an
// INVALID index, which IF NOT EXISTS skips on a rerun. 108's Up refuses to
// finish while any of its indexes is INVALID, so a rerun fails instead of
// recording 108 applied over an index that is never used.
func TestMigration108_RerunOverAnInvalidIndexFails(t *testing.T) {
	ctx := context.Background()
	conn := testutil.DB(t)
	const index = "idx_outbound_activities_inner_author"
	t.Cleanup(func() {
		_, _ = conn.ExecContext(ctx, `UPDATE pg_index SET indisvalid = true WHERE indexrelid = $1::regclass`, index)
	})
	_, err := conn.ExecContext(ctx, `UPDATE pg_index SET indisvalid = false WHERE indexrelid = $1::regclass`, index)
	require.NoError(t, err, "setup: mark the index INVALID, as a failed CONCURRENTLY build leaves it")

	var rerunErr error
	for _, statement := range upStatements108(t) {
		if _, rerunErr = conn.ExecContext(ctx, statement); rerunErr != nil {
			break
		}
	}
	require.Error(t, rerunErr, "the rerun refuses an INVALID index")
	assert.Contains(t, rerunErr.Error(), index)
}

// upStatements108 splits 108's Up section into the statements goose runs
// one by one: a StatementBegin/StatementEnd block is one statement,
// otherwise each line-ending semicolon ends one.
func upStatements108(t *testing.T) []string {
	t.Helper()
	body, err := os.ReadFile("migrations/108_concurrent_outbound_indexes.sql")
	require.NoError(t, err)
	up, _, _ := strings.Cut(string(body), "-- +goose Down")
	var statements []string
	var current strings.Builder
	inBlock := false
	for _, line := range strings.Split(up, "\n") {
		trimmed := strings.TrimSpace(line)
		switch {
		case strings.HasPrefix(trimmed, "-- +goose StatementBegin"):
			inBlock = true
			continue
		case strings.HasPrefix(trimmed, "-- +goose StatementEnd"):
			inBlock = false
			statements = append(statements, current.String())
			current.Reset()
			continue
		case strings.HasPrefix(trimmed, "--") || trimmed == "":
			continue
		}
		current.WriteString(line + "\n")
		if !inBlock && strings.HasSuffix(trimmed, ";") {
			statements = append(statements, current.String())
			current.Reset()
		}
	}
	require.Empty(t, strings.TrimSpace(current.String()), "108's Up ends on a whole statement")
	return statements
}
