package ingest

import (
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Final review r8 Suggestion 7: the reporter's identity is confidential
// moderation data. A Flag Coves refuses (400, report_rejected) or that
// cannot be filed (401, report_unfileable) is logged, and no such line names
// the reporter's DID.
func TestDirectFlagRefusalLogsNameNoReporter(t *testing.T) {
	rows := []struct {
		name    string
		reply   fakeCovesReply
		refusal string
	}{
		{name: "Coves answers 400", reply: covesReplyStatus(http.StatusBadRequest, "", ""), refusal: "report_rejected"},
		{name: "Coves answers 401", reply: covesReplyStatus(http.StatusUnauthorized, "", ""), refusal: "report_unfileable"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			w := newDirectReportWorld(t, row.reply)
			h := w.h
			bob := lemmyTestUser(h, groupFollowBobID, "bob")
			before := directRefusals(t, row.refusal)

			require.Equal(t, http.StatusAccepted, h.deliverToUserInbox(bob, lemmyFlag(lemmyFlagID("lemmy.test", 1601),
				groupFollowBobID, directPostObjectID, "spam", "Bob reports this post")))
			h.drain()

			require.Equal(t, int64(1), directRefusals(t, row.refusal)-before, "one %s refusal", row.refusal)
			bobDID := bridgedDIDOf(t, h.db, groupFollowBobID)
			require.NotEmpty(t, bobDID, "setup: bob is minted before the filing")
			var refusalLines int
			for _, line := range strings.Split(h.logs.String(), "\n") {
				if strings.Contains(line, "remote flag") {
					refusalLines++
					assert.NotContains(t, line, bobDID, "a flag refusal's log line names no reporter")
				}
			}
			assert.Positive(t, refusalLines, "the refusal is logged")
		})
	}
}
