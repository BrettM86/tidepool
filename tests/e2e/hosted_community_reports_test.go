//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// A Lemmy user follows a Coves-hosted community and reports its announced
// native post in Lemmy. Lemmy federates the report as a Flag to the Group;
// Tidepool mints the repo-less reporter and files the report with the Coves
// labeler as the reporter's DID. The community owner's report queue
// (social.coves.community.listReports) lists the post with the reason
// other, and Coves's admin_reports row for the post names the reporter's
// minted DID (docs/PROTOCOL.md "Remote reports in hosted Groups").
//
// Serial: it restarts the bridge, which every parallel scenario depends on.
func TestHostedCommunity_LemmyReportReachesTheCovesReportQueue(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	name := "rprt" + h.suffix

	hosted := h.createHostedCommunity(t, "rpown"+h.suffix, name,
		"a Coves-hosted community whose post a Lemmy user reports "+h.suffix)

	// ── Tidepool reconciles the hosted communities at start ───────────────
	h.restartTidepool(t)
	h.awaitHostedGroupServed(t, hosted)

	origin := laneBridgeScheme() + "://" + apUserHost()
	wantGroupActorID := origin + "/ap/actor/" + hosted.DID

	// ── A Lemmy user follows the community ────────────────────────────────
	reporterName := h.uniqueName(t, "hcrpt")
	reporter := h.registerUser(t, reporterName)
	communityID := followHostedCommunityAs(t, reporter, name, wantGroupActorID)
	reporterActorID := reporter.person(t, reporterName).ActorID

	// ── The owner's native post, announced to the follower ────────────────
	postTitle := "reported native post " + h.suffix
	postURI := h.covesCreatePost(t, hosted, postTitle, "a native post a Lemmy user reports "+h.suffix)
	postID := reporter.AwaitPostID(t, communityID, postTitle)

	// ── The user reports it in Lemmy ──────────────────────────────────────
	if err := reporter.reportPost(postID, "spam from a bot farm "+h.suffix); err != nil {
		t.Fatalf("report post %d (%s) in Lemmy: %v", postID, postURI, err)
	}

	// ── The report reaches the community's Coves report queue ─────────────
	h.awaitCovesReportQueueEntry(t, hosted, postURI, "other")

	reporterDID := awaitBridgedActorDID(t, openTidepoolDB(t), reporterActorID)
	got, err := runCovesSQL(fmt.Sprintf(
		"SELECT reporter_did FROM admin_reports WHERE target_uri = '%s'", strings.ReplaceAll(postURI, "'", "''")))
	if err != nil {
		t.Fatalf("read Coves admin_reports for %s: %v", postURI, err)
	}
	if got != reporterDID {
		t.Errorf("Coves admin_reports reporter_did for %s = %q, want the reporter's minted DID %q (one row)",
			postURI, got, reporterDID)
	}
}

// awaitCovesReportQueueEntry polls the hosted community's report queue
// (social.coves.community.listReports as its owner) until the entry for
// subjectURI lists wantReason among its reasons.
func (h *harness) awaitCovesReportQueueEntry(t *testing.T, hosted hostedCommunity, subjectURI, wantReason string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	var last string
	for {
		status, body, err := h.covesXRPC(http.MethodGet, "social.coves.community.listReports",
			url.Values{"community": {hosted.DID}}, nil, hosted.OwnerToken)
		switch {
		case err != nil:
			last = "error: " + err.Error()
		case status != http.StatusOK:
			last = fmt.Sprintf("status %d: %s", status, truncate(body, 300))
		default:
			var page struct {
				Reports []struct {
					Subject string   `json:"subject"`
					Reasons []string `json:"reasons"`
				} `json:"reports"`
			}
			if err := json.Unmarshal(body, &page); err != nil {
				last = "decode: " + err.Error()
				break
			}
			last = "no entry for the subject: " + truncate(body, 300)
			for _, entry := range page.Reports {
				if entry.Subject != subjectURI {
					continue
				}
				if slices.Contains(entry.Reasons, wantReason) {
					return
				}
				last = fmt.Sprintf("entry reasons %v", entry.Reasons)
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("Coves listReports of %s never listed %s with reason %q within %s (last: %s)",
				hosted.DID, subjectURI, wantReason, eventTimeout, last)
		}
		time.Sleep(time.Second)
	}
}

// runCovesSQL runs one query against the Coves AppView's database
// (coves-appview-postgres) and returns its unaligned, tuples-only output,
// trimmed.
func runCovesSQL(query string) (string, error) {
	file, err := composeFilePath()
	if err != nil {
		return "", err
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", file, "exec", "-T", "coves-appview-postgres",
		"psql", "-U", "coves", "-d", "coves", "-tAc", query)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("coves sql %q: %w\n%s", query, err, truncate(out, 1000))
	}
	return strings.TrimSpace(string(out)), nil
}
