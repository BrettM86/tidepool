//go:build e2e

package e2e

// The follow-list harness and the kill-switch scenario that drives it.
//
// installFollowList recreates the running bridge with FOLLOW_LIST_PATH pointing
// at a test-written file (docker-compose.follow-list.yml says why that is not in
// the base stack) and puts the base service back in cleanup. A scenario then
// rewrites the file and calls POST /admin/communities/reconcile, the same path an
// operator uses, with no restart in between.

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/bluesky-social/indigo/atproto/syntax"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"tidepool/internal/ingest"
)

// followListFileName is the file inside the mounted directory; the override
// file's FOLLOW_LIST_PATH names it.
const followListFileName = "communities.yaml"

// reconcileTimeout bounds one POST /admin/communities/reconcile. A sweep's adds
// can outlast the 30 seconds of the harness's client.
const reconcileTimeout = 3 * time.Minute

// followListComposeOverride locates docker-compose.follow-list.yml, which sits
// next to this source file.
func followListComposeOverride(t *testing.T) string {
	t.Helper()
	_, self, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot locate test source for compose override discovery")
	}
	return filepath.Join(filepath.Dir(self), "docker-compose.follow-list.yml")
}

// recreatedInboxRejections holds the inbox rejection lines (see
// inboxRejectionLines) of bridge containers recreateTidepool replaced on the
// mbin lane, read after each was stopped so its log is complete. A recreated
// container's log starts empty, so TestZZ_SuiteEndSweep reports these alongside
// the current container's.
var recreatedInboxRejections struct {
	sync.Mutex
	lines []string
}

// recreateTidepool replaces only the bridge container and waits for /healthz.
// --no-build keeps the image the stack came up with. On the mbin lane it first
// stops the outgoing container, so nothing it logs is lost to the recreate, and
// keeps its inbox rejection lines for the suite-end sweep. A failed stop or log
// read does not skip the recreate: its error is joined with the recreate's, so
// the bridge is never left stopped or on an override.
func recreateTidepool(ctx context.Context, env []string, composeFiles ...string) error {
	args := []string{"compose"}
	for _, file := range composeFiles {
		args = append(args, "-f", file)
	}
	var readErr error
	if lanePeerName() == "mbin" {
		readErr = keepOutgoingInboxRejections(ctx, env, args)
	}
	return errors.Join(readErr, recreateTidepoolContainers(ctx, env, args))
}

// keepOutgoingInboxRejections stops the bridge container, then appends the inbox
// rejection lines of its complete log to recreatedInboxRejections. args is the
// docker compose prefix with its -f files.
func keepOutgoingInboxRejections(ctx context.Context, env []string, args []string) error {
	stopArgs := append(slices.Clone(args), "stop", "tidepool")
	cmd := exec.CommandContext(ctx, "docker", stopArgs...)
	cmd.Env = append(composeEnv(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("stop the outgoing tidepool: %w\n%s", err, out)
	}
	logArgs := append(slices.Clone(args), "logs", "--no-color", "--no-log-prefix", "tidepool")
	cmd = exec.CommandContext(ctx, "docker", logArgs...)
	cmd.Env = append(composeEnv(), env...)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("read the outgoing tidepool log: %w\n%s", err, out)
	}
	recreatedInboxRejections.Lock()
	recreatedInboxRejections.lines = append(recreatedInboxRejections.lines, inboxRejectionLines(string(out))...)
	recreatedInboxRejections.Unlock()
	return nil
}

// recreateTidepoolContainers force-recreates tidepool and the containers that
// join its network namespace, which also starts any of them that are stopped.
// args is the docker compose prefix with its -f files.
func recreateTidepoolContainers(ctx context.Context, env []string, args []string) error {
	args = append(slices.Clone(args), "up", "-d", "--no-deps", "--no-build", "--force-recreate", "tidepool")
	cmd := exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(composeEnv(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("recreate tidepool: %w\n%s", err, out)
	}
	if err := awaitTidepoolHealthy(); err != nil {
		return err
	}
	// coves-appview-forwarder joins tidepool's network namespace by container,
	// so a recreated tidepool needs a recreated forwarder.
	args = append(args[:len(args)-1], "coves-appview-forwarder")
	cmd = exec.CommandContext(ctx, "docker", args...)
	cmd.Env = append(os.Environ(), env...)
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("recreate coves-appview-forwarder: %w\n%s", err, out)
	}
	// tidepool-tls (profiles https and piefed) joins the same namespace:
	// recreate it too and wait until https://tidepool answers through it
	// again. Left alone it keeps the removed container's namespace and a later
	// restart of it fails with "No such container".
	if tidepoolTLSActive() {
		args = append(args[:len(args)-1], "tidepool-tls")
		cmd = exec.CommandContext(ctx, "docker", args...)
		cmd.Env = append(composeEnv(), env...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("recreate tidepool-tls: %w\n%s", err, out)
		}
		if err := awaitTidepoolTLSServing(ctx); err != nil {
			return err
		}
	}
	return nil
}

// followList is a scenario's handle on the mounted file.
type followList struct {
	t           *testing.T
	path        string
	communities []string
	instances   []followListInstance
}

// followListInstance is one `instances` entry.
type followListInstance struct {
	host    string
	exclude []string
	// skipNSFW writes `skip_nsfw: true`; false leaves the key out.
	skipNSFW bool
}

// installFollowList recreates the bridge reading a follow list that names every
// community tracked right now, because the startup sweep would otherwise
// unfollow them, and restores the base service when the test ends. interval is
// the running reconciler's cadence: a scenario that must prove only the reconcile
// call applied a change passes one its run time cannot reach.
func (h *harness) installFollowList(t *testing.T, interval time.Duration) *followList {
	t.Helper()

	// t.TempDir's root is 0700 and the container runs as UID 1000, so the mounted
	// directory carries its own mode. The chmod is for a restrictive umask.
	dir := filepath.Join(t.TempDir(), "follow-list")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatalf("create follow list directory: %v", err)
	}
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatalf("chmod follow list directory: %v", err)
	}

	var tracked struct {
		Communities []adminCommunity `json:"communities"`
	}
	if err := h.adminDo(http.MethodGet, "/admin/communities", nil, &tracked); err != nil {
		t.Fatalf("snapshot tracked communities: %v", err)
	}
	list := &followList{t: t, path: filepath.Join(dir, followListFileName)}
	for _, community := range tracked.Communities {
		list.communities = append(list.communities, community.Community)
	}
	list.writeSwitches(nil, nil)

	base := composeFile(t)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
		defer cancel()
		if err := recreateTidepool(ctx, nil, base); err != nil {
			t.Errorf("restore the base tidepool service: %v", err)
		}
	})

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	env := []string{
		"TIDEPOOL_E2E_FOLLOW_LIST_DIR=" + dir,
		"TIDEPOOL_E2E_FOLLOW_LIST_INTERVAL=" + interval.String(),
	}
	if err := recreateTidepool(ctx, env, base, followListComposeOverride(t)); err != nil {
		t.Fatalf("install the follow list: %v", err)
	}
	return list
}

// writeSwitches replaces the file by atomic rename, keeping its communities and
// instances, so a sweep can never read a half-written list. A nil set omits its
// key.
func (l *followList) writeSwitches(disabledHosts, disabledCommunities []string) {
	l.t.Helper()
	var doc strings.Builder
	writeKey := func(key string, entries []string) {
		doc.WriteString(key + ":\n")
		for _, entry := range entries {
			fmt.Fprintf(&doc, "  - %q\n", entry)
		}
	}
	if len(l.communities) == 0 {
		doc.WriteString("communities: []\n")
	} else {
		writeKey("communities", l.communities)
	}
	if len(l.instances) > 0 {
		doc.WriteString("instances:\n")
		for _, instance := range l.instances {
			fmt.Fprintf(&doc, "  - host: %q\n", instance.host)
			if instance.skipNSFW {
				doc.WriteString("    skip_nsfw: true\n")
			}
			if len(instance.exclude) > 0 {
				doc.WriteString("    exclude:\n")
				for _, entry := range instance.exclude {
					fmt.Fprintf(&doc, "      - %q\n", entry)
				}
			}
		}
	}
	if len(disabledHosts) > 0 {
		writeKey("outbound_disabled_hosts", disabledHosts)
	}
	if len(disabledCommunities) > 0 {
		writeKey("outbound_disabled_communities", disabledCommunities)
	}

	temp, err := os.CreateTemp(filepath.Dir(l.path), ".follow-list-*")
	if err != nil {
		l.t.Fatalf("create follow list temp file: %v", err)
	}
	if _, err := temp.WriteString(doc.String()); err != nil {
		l.t.Fatalf("write follow list temp file: %v", err)
	}
	if err := temp.Close(); err != nil {
		l.t.Fatalf("close follow list temp file: %v", err)
	}
	// CreateTemp makes it 0600; the container reads it as UID 1000.
	if err := os.Chmod(temp.Name(), 0o644); err != nil {
		l.t.Fatalf("chmod follow list temp file: %v", err)
	}
	if err := os.Rename(temp.Name(), l.path); err != nil {
		l.t.Fatalf("rename follow list into place: %v", err)
	}
}

// reconcileFollowList runs one sweep through the admin API. The list names
// everything tracked, so an unsubscribed or failed entry means the harness
// itself dropped a community.
func (h *harness) reconcileFollowList(t *testing.T) {
	t.Helper()
	result := h.reconcileSweep(t)
	if len(result.Unsubscribed) > 0 || len(result.Failed) > 0 {
		t.Fatalf("reconcile changed tracked communities: unsubscribed %v, failed %v", result.Unsubscribed, result.Failed)
	}
}

// followListSweep is one sweep's report.
type followListSweep struct {
	Subscribed   []string `json:"subscribed"`
	Unsubscribed []string `json:"unsubscribed"`
	Failed       []string `json:"failed"`
	// Suppressed are the community AP ids the sweep did not follow because
	// they are removed.
	Suppressed []string `json:"suppressed"`
}

// reconcileSweep runs one sweep through the admin API and returns its report.
// Anything but a 2xx fails the test; judging the report is up to the caller.
func (h *harness) reconcileSweep(t *testing.T) followListSweep {
	t.Helper()
	patient := *h
	patient.http = &http.Client{Timeout: reconcileTimeout}
	var result followListSweep
	if err := patient.adminDo(http.MethodPost, "/admin/communities/reconcile", nil, &result); err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	return result
}

// trackedCommunities is the set of group ids GET /admin/communities reports,
// pending and accepted alike.
func (h *harness) trackedCommunities(t *testing.T) map[string]bool {
	t.Helper()
	var list struct {
		Communities []adminCommunity `json:"communities"`
	}
	if err := h.adminDo(http.MethodGet, "/admin/communities", nil, &list); err != nil {
		t.Fatalf("list communities: %v", err)
	}
	tracked := make(map[string]bool, len(list.Communities))
	for _, community := range list.Communities {
		tracked[community.Community] = true
	}
	return tracked
}

// instanceSweeps runs sweeps over a list with an `instances` entry. No such sweep
// may unfollow anything, and it remembers every Failed entry, because a refused
// community is reported once and then skipped.
type instanceSweeps struct {
	t      *testing.T
	h      *harness
	failed map[string]bool
}

func (s *instanceSweeps) sweep() {
	s.t.Helper()
	result := s.h.reconcileSweep(s.t)
	if len(result.Unsubscribed) > 0 {
		s.t.Fatalf("an instance sweep unfollowed %v", result.Unsubscribed)
	}
	for _, community := range result.Failed {
		s.failed[community] = true
	}
}

// until sweeps until done holds. It is bounded on time, not on sweeps: a sweep
// adds at most 20 communities, and accepted communities with unfinished backfills
// can hold listed adds for as long as their walks take.
func (s *instanceSweeps) until(want string, done func(tracked map[string]bool) bool) {
	s.t.Helper()
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	deadline := time.Now().Add(eventTimeout)
	for {
		s.sweep()
		tracked := s.h.trackedCommunities(s.t)
		if done(tracked) {
			return
		}
		if time.Now().After(deadline) {
			s.t.Fatalf("%s: not within %s; tracked %v, failed %v", want, eventTimeout, tracked, s.failed)
		}
		select {
		case <-s.t.Context().Done():
			s.t.Fatalf("%s: %v", want, s.t.Context().Err())
		case <-ticker.C:
		}
	}
}

// tidepoolContainerIdentity is the running bridge container's id and start time.
// A restart changes the start time and a recreate changes both.
func tidepoolContainerIdentity(t *testing.T) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	psCmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), "ps", "-q", "tidepool")
	psCmd.Env = composeEnv()
	out, err := psCmd.Output()
	if err != nil {
		t.Fatalf("find the tidepool container: %v", err)
	}
	id := strings.TrimSpace(string(out))
	if id == "" {
		t.Fatal("no running tidepool container")
	}
	out, err = exec.CommandContext(ctx, "docker", "inspect", "--format", "{{.Id}} {{.State.StartedAt}}", id).Output()
	if err != nil {
		t.Fatalf("inspect the tidepool container %s: %v", id, err)
	}
	return strings.TrimSpace(string(out))
}

// tidepoolLogsSince returns the bridge container's log from since on. Only the
// base compose file is passed, as in tidepoolContainerIdentity: the project
// name and the service are the base file's, and the follow-list override would
// need its directory variable set just to be parsed.
func tidepoolLogsSince(t *testing.T, since time.Time) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t),
		"logs", "--no-color", "--no-log-prefix", "--since", since.UTC().Format(time.RFC3339Nano), "tidepool")
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("read the tidepool log: %v\n%s", err, out)
	}
	return string(out)
}

// loggedLines gives the lines of a text-handler log that are msg (such as
// "post walk failed") and carry every one of fields (such as "host=lemmy")
// as a whole field.
func loggedLines(log, msg string, fields ...string) []string {
	var lines []string
	for line := range strings.Lines(log) {
		if !strings.Contains(line, `msg="`+msg+`"`) {
			continue
		}
		lineFields := strings.Fields(line)
		if !slices.ContainsFunc(fields, func(field string) bool { return !slices.Contains(lineFields, field) }) {
			lines = append(lines, line)
		}
	}
	return lines
}

// sweepFailureLogged reports whether a line of a text-handler log is the
// failure msg (such as "post walk failed") for host.
func sweepFailureLogged(log, msg, host string) bool {
	return len(loggedLines(log, msg, "host="+host)) > 0
}

// awaitSweepFailureLogged polls the bridge's log from since on until it holds
// the failure msg for host, and returns those lines. The sweep has returned
// by then; the poll covers the log driver's lag.
func awaitSweepFailureLogged(t *testing.T, since time.Time, msg, host string) []string {
	t.Helper()
	return awaitLogged(t, since, msg, "host="+host)
}

// awaitLogged polls the bridge's log from since on until it holds a msg line
// carrying every one of fields, and returns those lines; past 30 seconds it
// reports an error and returns none.
func awaitLogged(t *testing.T, since time.Time, msg string, fields ...string) []string {
	t.Helper()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(30 * time.Second)
	for {
		log := tidepoolLogsSince(t, since)
		if lines := loggedLines(log, msg, fields...); len(lines) > 0 {
			return lines
		}
		if time.Now().After(deadline) {
			t.Errorf("the tidepool log since %s holds no `%s` line with %v:\n%s",
				since.UTC().Format(time.RFC3339Nano), msg, fields, log)
			return nil
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("waiting for the %q log line: %v", msg, t.Context().Err())
		case <-ticker.C:
		}
	}
}

// awaitPostDeliveryParked polls the delivery of postURI's Create until it is
// pending, parked with errorClass, and scheduled later than after. The row is found
// through the activity's object id, so another delivery to the same community
// cannot satisfy it. It returns the row's next_attempt_at. A terminal state fails
// at once: the worker got past the park.
func (h *harness) awaitPostDeliveryParked(t *testing.T, db *sql.DB, communityDID, postURI, errorClass string, after time.Time) time.Time {
	t.Helper()
	ctx := t.Context()
	ticker := time.NewTicker(250 * time.Millisecond)
	defer ticker.Stop()
	deadline := time.Now().Add(eventTimeout)
	last := "no delivery row"
	for time.Now().Before(deadline) {
		var state, lastErrorClass, targetInbox string
		var nextAttemptAt time.Time
		err := db.QueryRowContext(ctx, `
			SELECT d.state, d.last_error_class, d.target_inbox, d.next_attempt_at
			FROM outbound_deliveries d
			JOIN outbound_activities a ON a.activity_id = d.activity_id
			WHERE a.kind = 'Create'
			  AND a.payload->'object'->>'id' LIKE '%/ap/object/' || $1
			ORDER BY d.seq DESC LIMIT 1`, strings.TrimPrefix(postURI, "at://")).
			Scan(&state, &lastErrorClass, &targetInbox, &nextAttemptAt)
		switch {
		case err == nil:
			last = fmt.Sprintf("state=%q last_error_class=%q target_inbox=%q next_attempt_at=%s",
				state, lastErrorClass, targetInbox, nextAttemptAt.Format(time.RFC3339Nano))
			if state != "pending" {
				t.Fatalf("delivery of %s left pending while it should be parked with %q: %s", postURI, errorClass, last)
			}
			if lastErrorClass == errorClass && nextAttemptAt.After(after) {
				return nextAttemptAt
			}
		case !errors.Is(err, sql.ErrNoRows):
			t.Fatalf("query the delivery of %s: %v", postURI, err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for the delivery of %s to park: %v", postURI, ctx.Err())
		case <-ticker.C:
		}
	}
	t.Fatalf("delivery of %s never parked with %q past %s within %s; last seen: %s; bridge admission: %s",
		postURI, errorClass, after.Format(time.RFC3339Nano), eventTimeout, last, h.admissionFor(communityDID, postURI))
	return time.Time{}
}

// TestFollowList_HostSwitchParksDeliveriesWithoutRestart: a host added to the
// running bridge's follow list parks a native post's delivery, and removing the
// host releases it, all on the same container. The interval is an hour, so only
// the reconcile calls can have applied either change.
func TestFollowList_HostSwitchParksDeliveriesWithoutRestart(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	lemmyHost := h.peer.Host(t)

	owner := h.peer.RegisterUser(t, h.uniqueName(t, "fl_own"))
	name := h.uniqueName(t, "fl_comm")
	community := owner.CreateCommunity(t, name, "follow list "+name)
	sub := h.subscribeCommunity(t, "!"+name+"@"+lemmyHost)
	if sub.DID == "" {
		t.Fatalf("subscribed %s but the bridge reported no community DID: %+v", name, sub)
	}

	list := h.installFollowList(t, time.Hour)
	container := tidepoolContainerIdentity(t)

	list.writeSwitches([]string{lemmyHost}, nil)
	h.reconcileFollowList(t)

	pds, _ := newNativeAccount(t, h, "flsw")
	rkey := syntax.NewTIDNow(0).String()
	title := fmt.Sprintf("follow list %s %s", h.suffix, rkey)
	const content = "held by the host switch until it clears"
	postURI, _, err := pds.createRecord(colPostV2, rkey, map[string]any{
		"$type":     colPostV2,
		"community": sub.DID,
		"title":     title,
		"content":   content,
		"createdAt": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("createRecord: %v", err)
	}
	t.Logf("wrote %s", postURI)

	db := openTidepoolDB(t)
	parkedUntil := h.awaitPostDeliveryParked(t, db, sub.DID, postURI, "switch_parked", time.Time{})
	// A later next_attempt_at on the same row means the worker claimed it again
	// and the switch refused it again.
	h.awaitPostDeliveryParked(t, db, sub.DID, postURI, "switch_parked", parkedUntil)

	if _, found, err := h.peer.ReadPost(community.ID, title); err != nil {
		t.Fatalf("read Lemmy community %d while the host is blocked: %v", community.ID, err)
	} else if found {
		t.Fatalf("post %q reached Lemmy while host %q was blocked", title, lemmyHost)
	}

	list.writeSwitches(nil, nil)
	h.reconcileFollowList(t)

	if body := h.awaitLemmyPostBody(t, community.ID, title, sub.DID, postURI); body != content {
		t.Errorf("lemmy stored body %q, want %q", body, content)
	}
	if after := tidepoolContainerIdentity(t); after != container {
		t.Errorf("the tidepool container changed between the reconciles: %q before, %q after", container, after)
	}
}

// tracksAll reports whether every community is in tracked.
func tracksAll(tracked map[string]bool, communities ...lemmyCommunity) bool {
	return !slices.ContainsFunc(communities, func(community lemmyCommunity) bool {
		return !tracked[community.APID]
	})
}

// TestFollowList_InstanceEntryFollowsEveryLocalCommunity: an `instances` entry
// for the lane's peer follows its communities, NSFW ones and later ones
// included, leaves out the excluded one and the one that opted out, logs no
// listing or post walk failure while the peer is up, and unfollows nothing
// while the peer is down. The interval is an hour, so only this test's sweeps
// run after the startup sweep, which has no `instances` entry to act on. Each
// lane first checks the listing the bridge reads, through a direct lister
// whose software is the peer's own nodeinfo answer:
//   - lemmy019: the /api/v3 page and limit limits the strict listing fixture
//     enforces are Lemmy 0.19.20's.
//   - lemmy10: past a full first page, /api/v4/community/list pages by
//     page_cursor and lists the community past page 1
//     (requireLemmy10CommunityListPages). The outage's failure lines then
//     show the running bridge reads /api/v4/community/list and
//     /api/v4/post/list.
//   - piefed, pylova: /api/alpha lists a new community and walks its post
//     (requireDirectListingFinds). These lanes run the bridge on http and the
//     peer on https, so the scenario then pins gap
//     http-bridge-instance-listing-https-peer (pinHTTPBridgeInstanceListing)
//     and ends.
//   - mbin: followMbinInstanceEntry, the same scenario over Mbin's client,
//     with an adult magazine for the NSFW one.
func TestFollowList_InstanceEntryFollowsEveryLocalCommunity(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	if h.peer.Name() == mbinLane.name {
		followMbinInstanceEntry(t, h)
		return
	}
	lemmyHost := h.peer.Host(t)
	owner := h.lemmy(t).RegisterLemmyUser(t, h.uniqueName(t, "ie_own"))

	switch h.peer.Name() {
	case "lemmy019":
		// The limits the strict listing fixture enforces have to be the pinned
		// Lemmy's. The two 200s show the 400s come from the limits.
		for _, request := range []struct {
			query string
			want  int
		}{
			{query: "page=100", want: http.StatusOK},
			{query: "page=101", want: http.StatusBadRequest},
			{query: "limit=50", want: http.StatusOK},
			{query: "limit=51", want: http.StatusBadRequest},
		} {
			response, err := h.http.Get(h.lemmy(t).URL() + "/api/v3/community/list?" + request.query)
			require.NoError(t, err, request.query)
			require.NoError(t, response.Body.Close(), request.query)
			require.Equal(t, request.want, response.StatusCode, request.query)
		}
	case "lemmy10":
		requireLemmy10CommunityListPages(t, h, owner)
	default:
		listed := requireDirectListingFinds(t, h, owner, "ie")
		if !bridgeListsLaneScheme(t, h) {
			pinHTTPBridgeInstanceListing(t, h, listed)
			return
		}
	}

	list := h.installFollowList(t, time.Hour)

	// Registered after installFollowList, so it runs before that cleanup and
	// while this list is still the running one: later scenarios must not inherit
	// a follow of every Lemmy community.
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
		for community := range h.trackedCommunities(t) {
			if !slices.Contains(list.communities, community) {
				t.Errorf("%s is still tracked after the instances entry was removed", community)
			}
		}
	})

	// Created first and so read first: once the later ones are tracked, the
	// listing has passed these two, and leaving them out is a decision. An
	// explicit entry overrides exclude, so none of these go in list.communities.
	excludedName := h.uniqueName(t, "ie_excl")
	excluded := owner.CreateCommunity(t, excludedName, "instance entry "+excludedName)
	refusedName := h.uniqueName(t, "ie_refuse")
	refused := owner.CreateCommunityWith(t, refusedName, "instance entry "+refusedName,
		lemmyCommunityOptions{Description: "opted out of bridging #nobridge"})
	plainName := h.uniqueName(t, "ie_plain")
	plain := owner.CreateCommunity(t, plainName, "instance entry "+plainName)
	nsfwName := h.uniqueName(t, "ie_nsfw")
	nsfw := owner.CreateCommunityWith(t, nsfwName, "instance entry "+nsfwName, lemmyCommunityOptions{NSFW: true})

	list.instances = []followListInstance{{
		host:    lemmyHost,
		exclude: []string{"!" + excludedName + "@" + lemmyHost},
	}}
	list.writeSwitches(nil, nil)

	// Tracked means the sweep's add took; the suite's own subscribe then closes
	// Lemmy's first-contact Accept race and waits for accepted.
	awaitAccepted := func(names ...string) {
		t.Helper()
		for _, name := range names {
			h.subscribeCommunity(t, "!"+name+"@"+lemmyHost)
		}
	}
	assertLeftOut := func() {
		t.Helper()
		tracked := h.trackedCommunities(t)
		if tracked[excluded.APID] {
			t.Errorf("excluded community %s is tracked", excluded.APID)
		}
		if tracked[refused.APID] {
			t.Errorf("#nobridge community %s is tracked", refused.APID)
		}
	}

	sweepStart := time.Now()
	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.until("the plain and NSFW communities followed and the #nobridge one refused", func(tracked map[string]bool) bool {
		return tracksAll(tracked, plain, nsfw) && sweeps.failed[refused.APID]
	})
	awaitAccepted(plainName, nsfwName)
	assertLeftOut()
	assertNoSweepFailureLogged(t, sweepStart, lemmyHost)
	if sweeps.failed[excluded.APID] {
		t.Errorf("excluded community %s was tried", excluded.APID)
	}

	lateName := h.uniqueName(t, "ie_late")
	late := owner.CreateCommunity(t, lateName, "instance entry "+lateName)
	sweeps.until("a community created after the first sweeps followed", func(tracked map[string]bool) bool {
		return tracksAll(tracked, late)
	})
	awaitAccepted(lateName)

	// Registered after the cleanup above, so Lemmy is back before that one's
	// sweep sends its Undos.
	t.Cleanup(func() { h.lemmy(t).StartContainer(t) })
	returnedName := h.uniqueName(t, "ie_outage")
	returned := owner.CreateCommunity(t, returnedName, "instance entry "+returnedName)
	before := h.trackedCommunities(t)
	h.lemmy(t).StopContainer(t)
	if err := probeHTTP(h.http, h.lemmy(t).URL()+"/api/v3/site"); err == nil {
		t.Fatal("lemmy still answers after it was stopped")
	}
	outageSweepStart := time.Now()
	sweeps.sweep()
	require.Equal(t, before, h.trackedCommunities(t), "a sweep during a Lemmy outage changed the tracked set")
	// The failure log shows real sweeps walk the host's posts too.
	postWalkFailures := awaitSweepFailureLogged(t, outageSweepStart, "post walk failed", lemmyHost)
	if h.peer.Name() == "lemmy10" {
		// The stopped container fails each request with a dial error, whose
		// text names the request URL, so the failure lines show the API the
		// running bridge reads: a bridge that took Lemmy 1.0 for 0.19 would
		// name /api/v3 here.
		communityListPath, postListPath := laneListingPaths(t, h)
		for _, failures := range []struct {
			lines []string
			path  string
		}{
			{lines: awaitSweepFailureLogged(t, outageSweepStart, "community listing failed", lemmyHost), path: communityListPath},
			{lines: postWalkFailures, path: postListPath},
		} {
			for _, line := range failures.lines {
				if !strings.Contains(line, failures.path) {
					t.Errorf("the running bridge read lemmy10 over another API than %s: %s", failures.path, line)
				}
			}
		}
	}

	h.lemmy(t).StartContainer(t)
	sweeps.until("following resumed after the outage", func(tracked map[string]bool) bool {
		return tracksAll(tracked, returned)
	})
	awaitAccepted(returnedName)
	assertLeftOut()
}

// assertNoSweepFailureLogged reports an error for every "community listing
// failed" or "post walk failed" line for host in the bridge's log since since:
// with the peer up, its listing API has to be the one the bridge reads.
func assertNoSweepFailureLogged(t *testing.T, since time.Time, host string) {
	t.Helper()
	assertNotLogged(t, since, host, "community listing failed", "post walk failed")
}

// assertNotLogged reports an error for every one of messages the bridge's log
// since since holds a line of for host.
func assertNotLogged(t *testing.T, since time.Time, host string, messages ...string) {
	t.Helper()
	log := tidepoolLogsSince(t, since)
	for _, msg := range messages {
		if sweepFailureLogged(log, msg, host) {
			t.Errorf("the tidepool log since %s holds a `%s` line for host=%s:\n%s",
				since.UTC().Format(time.RFC3339Nano), msg, host, log)
		}
	}
}

// requireDirectListingFinds creates a community of owner's with one post and
// requires that a direct lister, with the software the peer's nodeinfo
// reports, lists the community over the lane's community list API and finds
// it through a post walk over the lane's post list API, every request answered
// 200. It returns the community.
func requireDirectListingFinds(t *testing.T, h *harness, owner peer, prefix string) lemmyCommunity {
	t.Helper()
	host := h.peer.Host(t)
	communityListPath, postListPath := laneListingPaths(t, h)
	name := h.uniqueName(t, prefix+"_comm")
	community := owner.CreateCommunity(t, name, "instance entry "+name)
	owner.CreatePost(t, community.ID, "instance entry post "+h.suffix, "a local post for the post walk to find")

	transport := newRecordingLemmyTransport(t, laneOrigin(t, h))
	lister, err := ingest.NewLemmyLister(laneListerOptions(t, h, transport, "tidepool-e2e instance listing"))
	require.NoError(t, err, "build the lister")
	listing := lister.ListCommunities(t.Context(), host, ingest.ListingPosition{Sort: "Old", Page: 1})
	require.NoError(t, listing.Err, "list the communities of %s", host)
	requireExchangesOn(t, "community listing", transport.recorded(), communityListPath)
	assert.Contains(t, listing.ActorIDs, community.APID, "the community listing of %s", host)

	walk := lister.RecentPostCommunities(t.Context(), host, ingest.PostMark{})
	require.NoError(t, walk.Err, "walk the posts of %s", host)
	requireExchangesOn(t, "post walk", transport.recorded(), postListPath)
	assert.Contains(t, walk.ActorIDs, community.APID, "the post walk of %s", host)
	return community
}

// pinHTTPBridgeInstanceListing is a P pin of gap
// http-bridge-instance-listing-https-peer: an `instances` entry for an https
// peer on a lane whose bridge runs on http follows none of its communities,
// listed included. The bridge gives its lister its own scheme
// (cmd/tidepool/main.go, Scheme: cfg.BridgeScheme), so it reads
// http://<peer>/..., which handle-tls answers with a redirect to https
// (e2e/handle-tls/Caddyfile, site piefed.test), and every listed actor id is
// https and fails the lister's exact scheme match (internal/ingest
// instance_listing.go actorIDOnHost), so it is dropped as off-host. Production
// refuses BRIDGE_SCHEME=http, so the gap is dev and e2e only; the direct
// lister, which uses the peer's scheme, lists the same community
// (requireDirectListingFinds). The pin also requires the scheme-rejection
// Warn of the listing and of the post walk for the listed actor, and no
// nodeinfo discovery, listing or post walk failure for the host, so the
// scheme match is what leaves the community out.
func pinHTTPBridgeInstanceListing(t *testing.T, h *harness, listed lemmyCommunity) {
	t.Helper()
	host := h.peer.Host(t)
	list := h.installFollowList(t, time.Hour)
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
	})
	list.instances = []followListInstance{{host: host}}
	list.writeSwitches(nil, nil)
	sweepStart := time.Now()
	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.sweep()
	sweeps.sweep()
	if h.trackedCommunities(t)[listed.APID] {
		t.Errorf("P pin (http-bridge-instance-listing-https-peer): %s is tracked through the instances entry of an "+
			"http bridge; the pin flips when the bridge lists an https peer over https", listed.APID)
	}
	// Both reads reached the peer and dropped the listed community on its
	// scheme; nothing failed, so the scheme match is why it is not followed.
	for _, msg := range []string{
		"community listing dropped a result from another host",
		"post walk dropped a community from another host",
	} {
		awaitLogged(t, sweepStart, msg, "host="+host, "actor_id="+listed.APID)
	}
	assertNotLogged(t, sweepStart, host, "nodeinfo: discovery failed", "community listing failed", "post walk failed")
}

// followMbinInstanceEntry is TestFollowList_InstanceEntryFollowsEveryLocalCommunity
// on mbin: the direct listing over /api/magazines and /api/entries
// (requireDirectListingFinds), then an `instances` entry follows that
// magazine, an adult one and one created after the first sweeps, leaves out
// the excluded one and refuses the one whose description holds #nobridge,
// logs no listing or post walk failure while Mbin is up, and unfollows
// nothing while Mbin's php app is stopped.
func followMbinInstanceEntry(t *testing.T, h *harness) {
	t.Helper()
	mbin := h.mbin(t)
	host := mbin.Host(t)
	owner := mbin.RegisterMbinUser(t, h.uniqueName(t, "ie_own"))
	listed := requireDirectListingFinds(t, h, owner, "ie")
	// /api/magazines hides adult magazines unless asked to show them (mbin
	// src/Controller/Api/Magazine/MagazineRetrieveApi.php:234, ADULT_HIDE),
	// and this one has no post for the post walk to find it by.
	adultName := h.uniqueName(t, "ie_nsfw")
	adult := owner.CreateMagazine(t, adultName, "instance entry "+adultName, mbinMagazineOptions{Adult: true})
	// Mbin lists magazines newest first, so these two, created after the
	// adult one, are read before it: once the adult one is tracked the
	// listing has passed them, and leaving them out is a decision. An
	// explicit entry overrides exclude, so neither goes in list.communities.
	excludedName := h.uniqueName(t, "ie_excl")
	excluded := owner.CreateCommunity(t, excludedName, "instance entry "+excludedName)
	refusedName := h.uniqueName(t, "ie_refuse")
	refused := owner.CreateMagazine(t, refusedName, "instance entry "+refusedName,
		mbinMagazineOptions{Description: "opted out of bridging #nobridge"})

	list := h.installFollowList(t, time.Hour)
	// Registered after installFollowList, so it runs while this list is
	// still the running one: later scenarios must not inherit a follow of
	// every Mbin magazine.
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
		for community := range h.trackedCommunities(t) {
			if !slices.Contains(list.communities, community) {
				t.Errorf("%s is still tracked after the instances entry was removed", community)
			}
		}
	})
	list.instances = []followListInstance{{
		host:    host,
		exclude: []string{"!" + excludedName + "@" + host},
	}}
	list.writeSwitches(nil, nil)

	awaitAccepted := func(names ...string) {
		t.Helper()
		for _, name := range names {
			h.subscribeCommunity(t, "!"+name+"@"+host)
		}
	}
	assertLeftOut := func() {
		t.Helper()
		tracked := h.trackedCommunities(t)
		if tracked[excluded.APID] {
			t.Errorf("excluded magazine %s is tracked", excluded.APID)
		}
		if tracked[refused.APID] {
			t.Errorf("#nobridge magazine %s is tracked", refused.APID)
		}
	}

	sweepStart := time.Now()
	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.until("the listed and adult magazines followed and the #nobridge one refused", func(tracked map[string]bool) bool {
		return tracksAll(tracked, listed, adult) && sweeps.failed[refused.APID]
	})
	awaitAccepted(listed.Name, adultName)
	assertLeftOut()
	assertNoSweepFailureLogged(t, sweepStart, host)
	if sweeps.failed[excluded.APID] {
		t.Errorf("excluded magazine %s was tried", excluded.APID)
	}

	lateName := h.uniqueName(t, "ie_late")
	late := owner.CreateCommunity(t, lateName, "instance entry "+lateName)
	sweeps.until("a magazine created after the first sweeps followed", func(tracked map[string]bool) bool {
		return tracksAll(tracked, late)
	})
	awaitAccepted(lateName)

	// Registered after the cleanup above, so Mbin is back before that one's
	// sweep sends its Undos.
	t.Cleanup(func() { mbin.StartContainer(t) })
	returnedName := h.uniqueName(t, "ie_outage")
	returned := owner.CreateCommunity(t, returnedName, "instance entry "+returnedName)
	before := h.trackedCommunities(t)
	mbin.StopContainer(t)
	if err := mbin.send(http.MethodGet, "/nodeinfo/2.1", nil, nil, false); err == nil {
		t.Fatal("mbin still answers after its php app was stopped")
	}
	outageSweepStart := time.Now()
	sweeps.sweep()
	require.Equal(t, before, h.trackedCommunities(t), "a sweep during an Mbin outage changed the tracked set")
	// The failure log shows real sweeps walk the host's entries too.
	awaitSweepFailureLogged(t, outageSweepStart, "post walk failed", host)

	mbin.StartContainer(t)
	sweeps.until("following resumed after the outage", func(tracked map[string]bool) bool {
		return tracksAll(tracked, returned)
	})
	awaitAccepted(returnedName)
	assertLeftOut()
}

// requireLemmy10CommunityListPages is the lemmy10 listing check of
// TestFollowList_InstanceEntryFollowsEveryLocalCommunity. Lemmy 1.0's v3
// community list drops page (lemmy-1.0 crates/api/routes_v3/src/handlers.rs
// :693, :701), so the lister reads /api/v4/community/list, which pages by
// page_cursor. With the first sort=old page full and one community past it, a
// lister capped at two pages a read reads page 1 and then page 2 by the cursor
// page 1 gave, each later read resumes at the cursor the previous one left,
// and the reads together list every community once, the one past page 1
// included.
func requireLemmy10CommunityListPages(t *testing.T, h *harness, owner lemmyPeer) {
	t.Helper()
	lemmy := h.lemmy(t)
	lemmyHost := lemmy.Host(t)
	communityListPath, _ := laneListingPaths(t, h)

	// Fill the first sort=old page, then create the community past it.
	response, err := h.http.Get(lemmy.URL() + "/api/v4/community/list?type_=local&sort=old&show_nsfw=true&limit=50")
	require.NoError(t, err, "read the first community page")
	var firstPage struct {
		Items []json.RawMessage `json:"items"`
	}
	decodeErr := json.NewDecoder(response.Body).Decode(&firstPage)
	require.NoError(t, response.Body.Close(), "close the first community page")
	require.Equal(t, http.StatusOK, response.StatusCode, "read the first community page")
	require.NoError(t, decodeErr, "decode the first community page")
	for range 50 - len(firstPage.Items) {
		name := h.uniqueName(t, "ie_fill")
		owner.CreateCommunity(t, name, "instance entry "+name)
	}
	pastName := h.uniqueName(t, "ie_past")
	past := owner.CreateCommunity(t, pastName, "instance entry "+pastName)

	transport := newRecordingLemmyTransport(t, lemmy)
	options := laneListerOptions(t, h, transport, "tidepool-e2e instance listing")
	options.MaxPages = 2
	lister, err := ingest.NewLemmyLister(options)
	require.NoError(t, err, "build the lister")

	firstPosition := ingest.ListingPosition{Sort: "Old", Page: 1}
	start := firstPosition
	var listed []string
	for read := 1; ; read++ {
		// 50 reads of two pages is 5000 communities, far past what the lane
		// holds: a read that never ends is a cursor that never advances.
		require.LessOrEqual(t, read, 50, "the listing did not end within 50 reads")
		listing := lister.ListCommunities(t.Context(), lemmyHost, start)
		require.NoError(t, listing.Err, "read %d from %+v", read, start)
		requests := requireExchangesOn(t, fmt.Sprintf("read %d", read), transport.recorded(), communityListPath)
		for index, request := range requests {
			query := request.Query()
			for key, want := range map[string]string{"type_": "local", "sort": "old", "show_nsfw": "true", "limit": "50"} {
				assert.Equal(t, want, query.Get(key), "read %d request %d: %s", read, index+1, key)
			}
			assert.False(t, query.Has("page"), "read %d request %d sends page: %s", read, index+1, request)
			if index > 0 {
				assert.NotEmpty(t, query.Get("page_cursor"), "read %d request %d has no page_cursor", read, index+1)
			}
		}
		assert.Equal(t, start.Cursor, requests[0].Query().Get("page_cursor"), "read %d starts at the cursor it was given", read)
		if read == 1 {
			require.Len(t, requests, 2, "the first read pages past the full first page to the page cap")
		}
		listed = append(listed, listing.ActorIDs...)
		if listing.Next == firstPosition {
			break
		}
		require.NotEmpty(t, listing.Next.Cursor, "read %d stopped at the page cap without the next page's cursor", read)
		start = listing.Next
	}
	seen := make(map[string]bool, len(listed))
	for _, actorID := range listed {
		if seen[actorID] {
			t.Errorf("%s is listed twice", actorID)
		}
		seen[actorID] = true
	}
	assert.GreaterOrEqual(t, len(listed), 51, "a full first page and the community past it")
	assert.Contains(t, listed, past.APID, "the community past the first page")
}

// requireCommunityNotBridged fails the test if apID has a communities row or a
// bridged_actors row: either means a DID was minted for it.
func requireCommunityNotBridged(t *testing.T, db *sql.DB, apID string) {
	t.Helper()
	var communities, actors int
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM communities WHERE ap_group_id = $1`, apID).Scan(&communities))
	require.NoError(t, db.QueryRowContext(t.Context(),
		`SELECT count(*) FROM bridged_actors WHERE ap_actor_id = $1`, apID).Scan(&actors))
	require.Zero(t, communities, "communities rows for %s", apID)
	require.Zero(t, actors, "bridged_actors rows for %s", apID)
}

// TestFollowList_SkipNSFWLeavesNSFWCommunitiesOut: an `instances` entry for the
// real Lemmy with skip_nsfw follows its eligible communities and leaves its NSFW
// ones unfollowed with no DID, ones created after the first sweeps included,
// while an NSFW community named under communities is followed. Each NSFW
// community is created before an eligible one, so once the eligible one is
// tracked the listing has passed it. The interval is an hour, so only this
// test's sweeps run after the startup sweep.
func TestFollowList_SkipNSFWLeavesNSFWCommunitiesOut(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	lemmyHost := lemmyHostname(t)
	db := openTidepoolDB(t)

	owner := h.registerUser(t, h.uniqueName(t, "sn_own"))
	list := h.installFollowList(t, time.Hour)
	base := slices.Clone(list.communities)

	// Registered after installFollowList, so it runs before that cleanup and
	// while this list is still the running one: later scenarios must not inherit
	// a follow of every Lemmy community, nor of the named NSFW one.
	t.Cleanup(func() {
		list.instances = nil
		list.communities = base
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
		for community := range h.trackedCommunities(t) {
			if !slices.Contains(base, community) {
				t.Errorf("%s is still tracked after the instances entry was removed", community)
			}
		}
	})

	firstNSFWName := h.uniqueName(t, "sn_nsfw1")
	firstNSFW := owner.createCommunityWith(t, firstNSFWName, "skip nsfw "+firstNSFWName, lemmyCommunityOptions{NSFW: true})
	firstEligibleName := h.uniqueName(t, "sn_elig1")
	firstEligible := owner.createCommunity(t, firstEligibleName, "skip nsfw "+firstEligibleName)
	namedNSFWName := h.uniqueName(t, "sn_named")
	namedNSFW := owner.createCommunityWith(t, namedNSFWName, "skip nsfw "+namedNSFWName, lemmyCommunityOptions{NSFW: true})

	list.communities = append(list.communities, namedNSFW.APID)
	list.instances = []followListInstance{{host: lemmyHost, skipNSFW: true}}
	list.writeSwitches(nil, nil)

	// Tracked means the sweep's add took; the suite's own subscribe then closes
	// Lemmy's first-contact Accept race and waits for accepted.
	awaitAccepted := func(names ...string) {
		t.Helper()
		for _, name := range names {
			h.subscribeCommunity(t, "!"+name+"@"+lemmyHost)
		}
	}

	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.until("the eligible and the named NSFW communities followed", func(tracked map[string]bool) bool {
		return tracksAll(tracked, firstEligible, namedNSFW)
	})
	awaitAccepted(firstEligibleName, namedNSFWName)
	if h.trackedCommunities(t)[firstNSFW.APID] {
		t.Errorf("NSFW community %s is tracked", firstNSFW.APID)
	}
	requireCommunityNotBridged(t, db, firstNSFW.APID)

	secondNSFWName := h.uniqueName(t, "sn_nsfw2")
	secondNSFW := owner.createCommunityWith(t, secondNSFWName, "skip nsfw "+secondNSFWName, lemmyCommunityOptions{NSFW: true})
	secondEligibleName := h.uniqueName(t, "sn_elig2")
	secondEligible := owner.createCommunity(t, secondEligibleName, "skip nsfw "+secondEligibleName)
	sweeps.until("an eligible community created after the first sweeps followed", func(tracked map[string]bool) bool {
		return tracksAll(tracked, secondEligible)
	})
	awaitAccepted(secondEligibleName)
	tracked := h.trackedCommunities(t)
	if tracked[secondNSFW.APID] {
		t.Errorf("NSFW community %s created after the first sweeps is tracked", secondNSFW.APID)
	}
	if tracked[firstNSFW.APID] {
		t.Errorf("NSFW community %s is tracked after the later sweeps", firstNSFW.APID)
	}
	requireCommunityNotBridged(t, db, secondNSFW.APID)
	requireCommunityNotBridged(t, db, firstNSFW.APID)
}

// awaitCommunitySensitive polls Tidepool's communities row for apID until its
// stored sensitive flag is want. A query error fails at once: the row exists
// once the community is followed.
func awaitCommunitySensitive(t *testing.T, db *sql.DB, apID string, want bool) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		var sensitive bool
		if err := db.QueryRowContext(t.Context(),
			`SELECT sensitive FROM communities WHERE ap_group_id = $1`, apID).Scan(&sensitive); err != nil {
			t.Fatalf("read communities.sensitive for %s: %v", apID, err)
		}
		if sensitive == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("communities.sensitive for %s is still %v after %s, want %v", apID, sensitive, eventTimeout, want)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("await communities.sensitive for %s: %v", apID, t.Context().Err())
		case <-time.After(time.Second):
		}
	}
}

// awaitFollowAccepted polls GET /admin/communities until apID is accepted,
// sending no Follow of its own: whatever follow is in flight has to be the one
// that lands.
func (h *harness) awaitFollowAccepted(t *testing.T, apID, when string) {
	t.Helper()
	deadline := time.Now().Add(eventTimeout)
	for {
		state, ok := h.findCommunity(t, apID, apID)
		if ok && state.FollowState == "accepted" {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s %s: not accepted within %s (tracked %v, state %q)", apID, when, eventTimeout, ok, state.FollowState)
		}
		select {
		case <-t.Context().Done():
			t.Fatalf("await %s accepted %s: %v", apID, when, t.Context().Err())
		case <-time.After(time.Second):
		}
	}
}

// TestFollowList_SkipNSFWUnfollowsACommunitySwitchedToNSFW: a community the
// real Lemmy's skip_nsfw instance entry follows is edited to NSFW on Lemmy. Once
// its Update{Group} has stored the flag, a sweep unfollows it and Lemmy drops
// Tidepool as a follower. Edited back, later sweeps follow it again through the
// listing alone, and a sweep after that keeps it. The interval is an hour, so
// only this test's sweeps run after the startup sweep.
func TestFollowList_SkipNSFWUnfollowsACommunitySwitchedToNSFW(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	h := newHarness(t)
	lemmyHost := lemmyHostname(t)
	db := openTidepoolDB(t)

	owner := h.registerUser(t, h.uniqueName(t, "sw_own"))
	list := h.installFollowList(t, time.Hour)

	// Registered after installFollowList, so it runs before that cleanup and
	// while this list is still the running one: later scenarios must not inherit
	// a follow of every Lemmy community.
	t.Cleanup(func() {
		list.instances = nil
		list.writeSwitches(nil, nil)
		if result := h.reconcileSweep(t); len(result.Failed) > 0 {
			t.Errorf("removing the instances entry failed on %v", result.Failed)
		}
	})

	name := h.uniqueName(t, "sw_comm")
	community := owner.createCommunity(t, name, "switch to nsfw "+name)
	list.instances = []followListInstance{{host: lemmyHost, skipNSFW: true}}
	list.writeSwitches(nil, nil)

	sweeps := &instanceSweeps{t: t, h: h, failed: map[string]bool{}}
	sweeps.until("the community followed through the skip_nsfw instance entry", func(tracked map[string]bool) bool {
		return tracksAll(tracked, community)
	})
	// The suite's subscribe closes Lemmy's first-contact Accept race and waits
	// for accepted; the follow stays the instance entry's.
	h.subscribeCommunity(t, "!"+name+"@"+lemmyHost)
	owner.AwaitRemoteFollowers(t, community.ID, 1, "after the instance entry's follow is accepted")

	// ── Edited to NSFW: the next sweep unfollows it ──────────────────────
	nsfw := true
	owner.editCommunity(t, community.ID, lemmyCommunityEdit{NSFW: &nsfw})
	awaitCommunitySensitive(t, db, community.APID, true)

	// instanceSweeps.sweep refuses any unfollow, so this one is driven directly.
	result := h.reconcileSweep(t)
	if !slices.Contains(result.Unsubscribed, community.APID) {
		t.Fatalf("the sweep after the NSFW edit unsubscribed %v, want it to include %s", result.Unsubscribed, community.APID)
	}
	if state, ok := h.findCommunity(t, community.APID, community.APID); ok {
		t.Errorf("%s is still tracked as %q after the sweep unfollowed it", community.APID, state.FollowState)
	}
	owner.AwaitRemoteFollowers(t, community.ID, 0, "after the sweep unfollowed it")

	// ── Edited back: later sweeps follow it again through the listing ────
	notNSFW := false
	owner.editCommunity(t, community.ID, lemmyCommunityEdit{NSFW: &notNSFW})
	sweeps.until("the community followed again once it is no longer NSFW", func(tracked map[string]bool) bool {
		return tracksAll(tracked, community)
	})
	h.awaitFollowAccepted(t, community.APID, "after the listing followed it again")
	owner.AwaitRemoteFollowers(t, community.ID, 1, "after the listing followed it again")

	// ── One more sweep keeps it ──────────────────────────────────────────
	result = h.reconcileSweep(t)
	if len(result.Unsubscribed) > 0 {
		t.Errorf("the sweep after the re-follow unsubscribed %v", result.Unsubscribed)
	}
	if state, ok := h.findCommunity(t, community.APID, community.APID); !ok || state.FollowState != "accepted" {
		t.Errorf("%s after the last sweep: tracked %v, state %q, want accepted", community.APID, ok, state.FollowState)
	}
}
