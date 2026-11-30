//go:build e2e

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os/exec"
	"strings"
	"testing"
	"time"
)

// peerExec runs a command inside the running container of the compose service
// and returns its combined output and exit code. A failure to run docker
// itself fails the test.
func peerExec(t *testing.T, service string, args ...string) (string, int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "docker", append([]string{"compose", "-f", composeFile(t), "exec", "-T", service}, args...)...)
	cmd.Env = composeEnv()
	out, err := cmd.CombinedOutput()
	if err == nil {
		return string(out), 0
	}
	var exitErr *exec.ExitError
	if errors.As(err, &exitErr) && ctx.Err() == nil {
		return string(out), exitErr.ExitCode()
	}
	t.Fatalf("docker compose exec %s %s: %v\n%s", service, strings.Join(args, " "), err, out)
	return "", 0
}

// composeServicePeer is a peer that names the compose service running it:
// every lemmyPeer, and Mbin (*mbinClient).
type composeServicePeer interface {
	ComposeService() string
}

// laneComposeService is the compose service that runs the lane's peer; a peer
// that names none fails the scenario.
func laneComposeService(t *testing.T, h *harness) string {
	t.Helper()
	peer, ok := h.peer.(composeServicePeer)
	if !ok {
		t.Fatalf("peer %s names no compose service", h.peer.Name())
	}
	return peer.ComposeService()
}

// TestEgress_PeerContainerHasNoRouteOut proves the lane's peer cannot reach
// anything outside the stack: its routing table has no default route, names
// outside the stack resolve only through the in-stack CoreDNS (NXDOMAIN), and
// a connect to a public address fails with no route. The routing table is
// checked first, so a broken block fails before any packet is sent out.
func TestEgress_PeerContainerHasNoRouteOut(t *testing.T) {
	if !peerRunsScenario(t) {
		return
	}
	service := laneComposeService(t, newHarness(t))
	routes, code := peerExec(t, service, "cat", "/proc/net/route")
	if code != 0 {
		t.Fatalf("read /proc/net/route in %s: exit %d\n%s", service, code, routes)
	}
	lines := strings.Split(strings.TrimSpace(routes), "\n")
	if len(lines) < 1 || !strings.HasPrefix(lines[0], "Iface") {
		t.Fatalf("%s /proc/net/route has no header line:\n%s", service, routes)
	}
	for _, line := range lines[1:] {
		fields := strings.Fields(line)
		if len(fields) >= 2 && fields[1] == "00000000" {
			t.Fatalf("%s has a default route, so the peer can reach the internet:\n%s", service, routes)
		}
	}

	name := fmt.Sprintf("tidepool-egress-%d.example.org", time.Now().UnixNano())
	out, code := peerExec(t, service, "getent", "ahosts", name)
	if code != 2 {
		t.Errorf("getent ahosts %s in %s: exit %d, want 2 (not found)\n%s", name, service, code, out)
	}
	deadline := time.Now().Add(30 * time.Second)
	var dnsLog string
	for {
		ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
		cmd := exec.CommandContext(ctx, "docker", "compose", "-f", composeFile(t), "logs", "--no-color", "dns")
		cmd.Env = composeEnv()
		logOut, err := cmd.CombinedOutput()
		cancel()
		if err != nil {
			t.Fatalf("read the dns log: %v\n%s", err, logOut)
		}
		dnsLog = string(logOut)
		if dnsLogHasNXDOMAIN(dnsLog, name) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the dns service log has no NXDOMAIN line for %s; %s's lookup did not reach the in-stack CoreDNS\n%s", name, service, dnsLog)
		}
		time.Sleep(500 * time.Millisecond)
	}

	out, code = peerExec(t, service, "curl", "--noproxy", "*", "--silent", "--connect-timeout", "5", "-o", "/dev/null", "http://9.9.9.9/")
	if code != 7 {
		t.Errorf("curl http://9.9.9.9/ in %s: exit %d, want 7 (could not connect)\n%s", service, code, out)
	}
}

// dnsLogHasNXDOMAIN reports whether one CoreDNS log line names the query and
// its NXDOMAIN answer.
func dnsLogHasNXDOMAIN(log, name string) bool {
	for line := range strings.Lines(log) {
		if strings.Contains(line, name) && strings.Contains(line, "NXDOMAIN") {
			return true
		}
	}
	return false
}
