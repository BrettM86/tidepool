package e2e_test

// Like compose_oneshots_test.go, this file carries NO build tag: it checks
// static properties of docker-compose.e2e.yml and needs neither Docker nor the
// network. It guards the egress block around the Lemmy peer: the peer's
// containers sit on an internal network with no route out, resolve only
// through the in-stack CoreDNS, and are reachable from the host only through
// handle-tls on loopback.

import (
	"net/netip"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

const (
	defaultNetwork     = "tidepool-e2e"
	peersNetwork       = "tidepool-e2e-peers"
	peersDNSAddress    = "192.0.0.53"
	peersSubnet        = "192.0.0.0/24"
	peersIPRange       = "192.0.0.128/25"
	lemmyHostPortShort = "127.0.0.1:${LEMMY_E2E_PORT:-8541}:8541"
	// lemmy10HostPortShort is the Lemmy 1.0 lane's API through handle-tls.
	lemmy10HostPortShort = "127.0.0.1:${LEMMY10_E2E_PORT:-8543}:8543"
	// piefedHostPortShort is the PieFed lane's API through handle-tls.
	piefedHostPortShort = "127.0.0.1:${PIEFED_E2E_PORT:-8544}:8544"
	// pylovaHostPortShort is the PyLova lane's API through handle-tls.
	pylovaHostPortShort = "127.0.0.1:${PYLOVA_E2E_PORT:-8545}:8545"
	// mbinHostPortShort is the Mbin lane's https site through handle-tls.
	mbinHostPortShort = "127.0.0.1:${MBIN_E2E_PORT:-8546}:8546"
	// mbinImage is the digest-pinned Mbin image (labelled 9597a5d) that the
	// mbin and mbin-messenger services run.
	mbinImage = "ghcr.io/mbinorg/mbin@sha256:52d3f0ec16f631352d681c457705e7a78c447097da1357fd921b1cc8b3cbdcfc"
	// inboxCaptureAddress is inbox-capture's fixed address on the peers
	// network; lemmy10 reaches tidepool and coves-users through it.
	inboxCaptureAddress = "192.0.0.60"
)

// laneProfiles are the compose profiles of the e2e peer lanes, one per
// TIDEPOOL_E2E_PEER value.
var laneProfiles = []string{"lemmy019", "lemmy10", "piefed", "pylova", "mbin"}

// symfonyPrivateSubnetsIPv4 is the IPv4 half of IpUtils::PRIVATE_SUBNETS in
// symfony/http-foundation v8.1.8, as read from the copy inside
// ghcr.io/mbinorg/mbin@sha256:52d3f0ec16f631352d681c457705e7a78c447097da1357fd921b1cc8b3cbdcfc
// (extracted with docker create + docker cp, not executed). Mbin refuses to
// fetch from these ranges, so a peers subnet inside any of them would make
// Mbin unable to federate with the peers on it.
var symfonyPrivateSubnetsIPv4 = []string{
	"127.0.0.0/8",
	"10.0.0.0/8",
	"192.168.0.0/16",
	"192.0.2.0/24",
	"198.51.100.0/24",
	"203.0.113.0/24",
	"172.16.0.0/12",
	"169.254.0.0/16",
	"198.18.0.0/15",
	"0.0.0.0/8",
	"240.0.0.0/4",
	"100.64.0.0/10",
}

type composeNetwork struct {
	Name     string `yaml:"name"`
	Internal bool   `yaml:"internal"`
	IPAM     struct {
		Config []struct {
			Subnet  string `yaml:"subnet"`
			IPRange string `yaml:"ip_range"`
			Gateway string `yaml:"gateway"`
		} `yaml:"config"`
	} `yaml:"ipam"`
}

// composeServiceNetwork is one entry of a service's long-form networks map.
type composeServiceNetwork struct {
	Aliases     []string `yaml:"aliases"`
	IPv4Address string   `yaml:"ipv4_address"`
}

func loadE2ECompose(t *testing.T) composeFile {
	t.Helper()
	composePath := filepath.Join("..", "..", "docker-compose.e2e.yml")
	raw, err := os.ReadFile(composePath)
	if err != nil {
		t.Fatalf("read %s: %v", composePath, err)
	}
	var compose composeFile
	if err := yaml.Unmarshal(raw, &compose); err != nil {
		t.Fatalf("parse %s: %v", composePath, err)
	}
	return compose
}

// composeServiceNetworks normalizes a service's networks into the long form.
// The short list form carries no aliases or addresses. An absent key means the
// project's default network, which this stack does not define, so it is
// returned as an empty map.
func composeServiceNetworks(t *testing.T, serviceName string, node yaml.Node) map[string]composeServiceNetwork {
	t.Helper()
	networks := map[string]composeServiceNetwork{}
	switch node.Kind {
	case 0:
		return networks
	case yaml.SequenceNode:
		var names []string
		if err := node.Decode(&names); err != nil {
			t.Fatalf("service %q: decode short-form networks: %v", serviceName, err)
		}
		for _, name := range names {
			networks[name] = composeServiceNetwork{}
		}
		return networks
	case yaml.MappingNode:
		// A value may be null (`tidepool-e2e:` with nothing after it), which
		// decodes to the zero entry.
		var decoded map[string]*composeServiceNetwork
		if err := node.Decode(&decoded); err != nil {
			t.Fatalf("service %q: decode long-form networks: %v", serviceName, err)
		}
		for name, entry := range decoded {
			if entry == nil {
				networks[name] = composeServiceNetwork{}
				continue
			}
			networks[name] = *entry
		}
		return networks
	default:
		t.Fatalf("service %q: networks at line %d is neither a list nor a map (yaml node kind %d)", serviceName, node.Line, node.Kind)
		return nil
	}
}

// composeServiceDNS normalizes a service's dns (a string or a list) to a list.
func composeServiceDNS(t *testing.T, serviceName string, node yaml.Node) []string {
	t.Helper()
	switch node.Kind {
	case 0:
		return nil
	case yaml.ScalarNode:
		return []string{node.Value}
	case yaml.SequenceNode:
		var servers []string
		if err := node.Decode(&servers); err != nil {
			t.Fatalf("service %q: decode dns: %v", serviceName, err)
		}
		return servers
	default:
		t.Fatalf("service %q: dns at line %d is neither a string nor a list (yaml node kind %d)", serviceName, node.Line, node.Kind)
		return nil
	}
}

func sortedNetworkNames(networks map[string]composeServiceNetwork) []string {
	names := make([]string, 0, len(networks))
	for name := range networks {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func hasProfile(service composeService, profile string) bool {
	for _, p := range service.Profiles {
		if p == profile {
			return true
		}
	}
	return false
}

// hasLaneProfile reports whether the service carries any peer-lane profile.
func hasLaneProfile(service composeService) bool {
	for _, profile := range laneProfiles {
		if hasProfile(service, profile) {
			return true
		}
	}
	return false
}

// composeServiceExtraHosts normalizes a service's extra_hosts (a list of
// "host:address" or "host=address" strings, or a map) to host -> address.
func composeServiceExtraHosts(t *testing.T, serviceName string, node yaml.Node) map[string]string {
	t.Helper()
	hosts := map[string]string{}
	switch node.Kind {
	case 0:
		return hosts
	case yaml.SequenceNode:
		var entries []string
		if err := node.Decode(&entries); err != nil {
			t.Fatalf("service %q: decode extra_hosts: %v", serviceName, err)
		}
		for _, entry := range entries {
			host, address, ok := strings.Cut(entry, "=")
			if !ok {
				host, address, ok = strings.Cut(entry, ":")
			}
			if !ok {
				t.Fatalf("service %q: extra_hosts entry %q is neither host:address nor host=address", serviceName, entry)
			}
			hosts[host] = address
		}
		return hosts
	case yaml.MappingNode:
		if err := node.Decode(&hosts); err != nil {
			t.Fatalf("service %q: decode extra_hosts map: %v", serviceName, err)
		}
		return hosts
	default:
		t.Fatalf("service %q: extra_hosts at line %d is neither a list nor a map (yaml node kind %d)", serviceName, node.Line, node.Kind)
		return nil
	}
}

// peersDNSServiceAddress is the `dns` service's fixed address on the peers
// network, failing the test when it has none.
func peersDNSServiceAddress(t *testing.T, compose composeFile) string {
	t.Helper()
	dnsService, ok := compose.Services["dns"]
	if !ok {
		t.Fatal("docker-compose.e2e.yml has no `dns` service")
	}
	networks := composeServiceNetworks(t, "dns", dnsService.Networks)
	entry, ok := networks[peersNetwork]
	if !ok {
		t.Fatalf("service dns is not attached to %s (attached to: %s)", peersNetwork, strings.Join(sortedNetworkNames(networks), ", "))
	}
	if entry.IPv4Address == "" {
		t.Fatalf("service dns has no ipv4_address on %s", peersNetwork)
	}
	return entry.IPv4Address
}

// TestComposeNetwork_LanePeersIsolatedOnInternalNetwork: every service of a
// peer-lane profile (lemmy019, lemmy10, piefed, pylova, mbin) is on the internal peers network only,
// resolves only through the in-stack CoreDNS, and publishes no host port of
// its own; each lane's services carry its profile.
func TestComposeNetwork_LanePeersIsolatedOnInternalNetwork(t *testing.T) {
	compose := loadE2ECompose(t)

	lanes := []struct {
		profile  string
		services []string
	}{
		{profile: "lemmy019", services: []string{"lemmy", "lemmy-postgres", "pictrs"}},
		{profile: "lemmy10", services: []string{"lemmy10", "lemmy10-postgres", "pictrs10", "inbox-capture"}},
		{profile: "piefed", services: []string{"piefed", "piefed-postgres", "piefed-redis"}},
		{profile: "pylova", services: []string{"pylova", "pylova-postgres", "pylova-redis"}},
		{profile: "mbin", services: []string{"mbin", "mbin-messenger", "mbin-postgres", "mbin-valkey", "mbin-rabbitmq", "mbin-amqproxy"}},
	}
	for _, lane := range lanes {
		var withProfile []string
		for name, service := range compose.Services {
			if hasProfile(service, lane.profile) {
				withProfile = append(withProfile, name)
			}
		}
		sort.Strings(withProfile)
		for _, want := range lane.services {
			service, ok := compose.Services[want]
			if !ok {
				t.Errorf("docker-compose.e2e.yml has no %q service (profile %s)", want, lane.profile)
				continue
			}
			if !hasProfile(service, lane.profile) {
				t.Errorf("service %q does not carry profile %s (services with it: [%s])", want, lane.profile, strings.Join(withProfile, ", "))
			}
		}
	}

	var profiled []string
	for name, service := range compose.Services {
		if hasLaneProfile(service) {
			profiled = append(profiled, name)
		}
	}
	sort.Strings(profiled)

	network, ok := compose.Networks[peersNetwork]
	if !ok {
		t.Fatalf("docker-compose.e2e.yml defines no top-level network %s", peersNetwork)
	}
	if !network.Internal {
		t.Errorf("network %s has internal: false; the peers must have no route out", peersNetwork)
	}

	dnsAddress := peersDNSServiceAddress(t, compose)
	if dnsAddress != peersDNSAddress {
		t.Errorf("service dns has ipv4_address %q on %s, want %q", dnsAddress, peersNetwork, peersDNSAddress)
	}

	for _, name := range profiled {
		service := compose.Services[name]
		// A service in the bridge's own network namespace (tidepool-tls, the
		// TLS front the piefed lane needs) is not a peer: it has no networks
		// or dns of its own. It still must publish no ports.
		if service.NetworkMode == "service:tidepool" {
			if service.Ports.Kind != 0 {
				t.Errorf("service %q publishes ports (line %d); it shares the bridge's namespace and must not open a host route", name, service.Ports.Line)
			}
			continue
		}
		networks := composeServiceNetworks(t, name, service.Networks)
		if names := sortedNetworkNames(networks); len(names) != 1 || names[0] != peersNetwork {
			t.Errorf("service %q attaches to [%s], want only [%s]", name, strings.Join(names, ", "), peersNetwork)
		}
		servers := composeServiceDNS(t, name, service.DNS)
		if len(servers) != 1 || servers[0] != dnsAddress {
			t.Errorf("service %q has dns [%s], want exactly [%s] (the dns service on %s)", name, strings.Join(servers, ", "), dnsAddress, peersNetwork)
		}
		if service.Ports.Kind != 0 {
			t.Errorf("service %q publishes ports (line %d); the peers are reachable from the host only through handle-tls", name, service.Ports.Line)
		}
	}
}

// TestComposeNetwork_BridgeSideServicesSpanBothNetworks: the services the
// peers must reach (the bridge, its TLS front, the resolver, and relay, whose
// namespace serves the Coves AppView image proxy a native image post links)
// are on both networks, and Lemmy finds native authors' actors at coves-users.
func TestComposeNetwork_BridgeSideServicesSpanBothNetworks(t *testing.T) {
	compose := loadE2ECompose(t)

	bridgeSideServices := []string{"tidepool", "handle-tls", "dns", "relay"}
	var unexpected []string
	for name, service := range compose.Services {
		if slices.Contains(bridgeSideServices, name) || hasLaneProfile(service) {
			continue
		}
		if _, ok := composeServiceNetworks(t, name, service.Networks)[peersNetwork]; ok {
			unexpected = append(unexpected, name)
		}
	}
	sort.Strings(unexpected)
	if len(unexpected) > 0 {
		t.Errorf("services [%s] are attached to %s; only %s and services of the lane profiles [%s] may be", strings.Join(unexpected, ", "), peersNetwork, strings.Join(bridgeSideServices, ", "), strings.Join(laneProfiles, ", "))
	}

	for _, name := range bridgeSideServices {
		service, ok := compose.Services[name]
		if !ok {
			t.Errorf("docker-compose.e2e.yml has no %q service", name)
			continue
		}
		networks := composeServiceNetworks(t, name, service.Networks)
		for _, want := range []string{defaultNetwork, peersNetwork} {
			if _, ok := networks[want]; !ok {
				t.Errorf("service %q is not attached to %s (attached to: %s)", name, want, strings.Join(sortedNetworkNames(networks), ", "))
			}
		}
	}

	tidepoolNetworks := composeServiceNetworks(t, "tidepool", compose.Services["tidepool"].Networks)
	aliases := tidepoolNetworks[peersNetwork].Aliases
	found := false
	for _, alias := range aliases {
		if alias == "coves-users" {
			found = true
		}
	}
	if !found {
		t.Errorf("service tidepool has aliases [%s] on %s, want coves-users among them", strings.Join(aliases, ", "), peersNetwork)
	}
}

// TestComposeNetwork_DefaultServicesDoNotRequireProfiledServices: a service
// enabled without profiles must not require one that only runs under a
// profile, or `docker compose up` without that profile fails to resolve it.
func TestComposeNetwork_DefaultServicesDoNotRequireProfiledServices(t *testing.T) {
	compose := loadE2ECompose(t)

	var offenders []string
	for name, service := range compose.Services {
		if len(service.Profiles) > 0 {
			continue
		}
		for dependencyName, dependency := range composeDependencies(t, name, service.DependsOn) {
			target, ok := compose.Services[dependencyName]
			if !ok || len(target.Profiles) == 0 {
				continue
			}
			if dependency.Required != nil && !*dependency.Required {
				continue
			}
			offenders = append(offenders, name+" -> "+dependencyName+" (profiles "+strings.Join(target.Profiles, ", ")+")")
		}
	}
	sort.Strings(offenders)
	if len(offenders) > 0 {
		t.Errorf("default-enabled services depend on profiled services without required: false:\n  %s", strings.Join(offenders, "\n  "))
	}
}

// TestComposeNetwork_PeersAddressingAndLoopbackLemmyPort: the peers subnet is
// one Mbin will fetch from, the resolver's fixed address cannot be handed out
// dynamically, and every lane's peer API is published on loopback only.
func TestComposeNetwork_PeersAddressingAndLoopbackLemmyPort(t *testing.T) {
	compose := loadE2ECompose(t)

	network, ok := compose.Networks[peersNetwork]
	if !ok {
		t.Fatalf("docker-compose.e2e.yml defines no top-level network %s", peersNetwork)
	}
	if len(network.IPAM.Config) != 1 {
		t.Fatalf("network %s has %d ipam config entries, want 1", peersNetwork, len(network.IPAM.Config))
	}
	config := network.IPAM.Config[0]
	if config.Subnet != peersSubnet {
		t.Errorf("network %s has subnet %q, want %q", peersNetwork, config.Subnet, peersSubnet)
	}
	if config.IPRange != peersIPRange {
		t.Errorf("network %s has ip_range %q, want %q", peersNetwork, config.IPRange, peersIPRange)
	}
	subnet, err := netip.ParsePrefix(config.Subnet)
	if err != nil {
		t.Fatalf("network %s subnet %q: %v", peersNetwork, config.Subnet, err)
	}
	for _, private := range symfonyPrivateSubnetsIPv4 {
		if subnet.Overlaps(netip.MustParsePrefix(private)) {
			t.Errorf("network %s subnet %s overlaps Symfony private subnet %s", peersNetwork, subnet, private)
		}
	}

	ipRange, err := netip.ParsePrefix(config.IPRange)
	if err != nil {
		t.Fatalf("network %s ip_range %q: %v", peersNetwork, config.IPRange, err)
	}
	dnsAddress, err := netip.ParseAddr(peersDNSServiceAddress(t, compose))
	if err != nil {
		t.Fatalf("dns service address on %s: %v", peersNetwork, err)
	}
	if !subnet.Contains(dnsAddress) {
		t.Errorf("dns address %s is outside subnet %s", dnsAddress, subnet)
	}
	if ipRange.Contains(dnsAddress) {
		t.Errorf("dns address %s is inside ip_range %s, so another container can take it first", dnsAddress, ipRange)
	}

	handleTLS, ok := compose.Services["handle-tls"]
	if !ok {
		t.Fatal("docker-compose.e2e.yml has no handle-tls service")
	}
	var ports []yaml.Node
	if handleTLS.Ports.Kind != 0 {
		if err := handleTLS.Ports.Decode(&ports); err != nil {
			t.Fatalf("service handle-tls: decode ports: %v", err)
		}
	}
	var published []string
	for _, port := range ports {
		if port.Kind != yaml.ScalarNode {
			t.Errorf("service handle-tls has a long-form port entry at line %d; use the short form %q so the loopback binding is checked", port.Line, "127.0.0.1:HOST:CONTAINER")
			continue
		}
		published = append(published, port.Value)
		if !strings.HasPrefix(port.Value, "127.0.0.1:") {
			t.Errorf("service handle-tls publishes %q (line %d) without a 127.0.0.1 host address, exposing it on every host interface", port.Value, port.Line)
		}
	}
	for _, want := range []string{lemmyHostPortShort, lemmy10HostPortShort, piefedHostPortShort, pylovaHostPortShort, mbinHostPortShort} {
		if !slices.Contains(published, want) {
			t.Errorf("service handle-tls publishes [%s], want %q among them", strings.Join(published, ", "), want)
		}
	}
}

// TestComposeNetwork_Lemmy10ReachesTidepoolThroughInboxCapture: inbox-capture
// holds a fixed peers-network address that the network cannot hand out
// dynamically, and lemmy10 resolves both tidepool and coves-users to it, so
// every Lemmy 1.0 request to the bridge passes the capture proxy.
func TestComposeNetwork_Lemmy10ReachesTidepoolThroughInboxCapture(t *testing.T) {
	compose := loadE2ECompose(t)

	capture, ok := compose.Services["inbox-capture"]
	if !ok {
		t.Fatal("docker-compose.e2e.yml has no inbox-capture service")
	}
	captureNetworks := composeServiceNetworks(t, "inbox-capture", capture.Networks)
	entry, ok := captureNetworks[peersNetwork]
	if !ok {
		t.Fatalf("service inbox-capture is not attached to %s (attached to: [%s])", peersNetwork, strings.Join(sortedNetworkNames(captureNetworks), ", "))
	}
	if entry.IPv4Address != inboxCaptureAddress {
		t.Errorf("service inbox-capture has ipv4_address %q on %s, want %q", entry.IPv4Address, peersNetwork, inboxCaptureAddress)
	}
	address := netip.MustParseAddr(inboxCaptureAddress)
	if !netip.MustParsePrefix(peersSubnet).Contains(address) {
		t.Errorf("inbox-capture address %s is outside subnet %s", address, peersSubnet)
	}
	if netip.MustParsePrefix(peersIPRange).Contains(address) {
		t.Errorf("inbox-capture address %s is inside ip_range %s, so another container can take it first", address, peersIPRange)
	}

	lemmy10, ok := compose.Services["lemmy10"]
	if !ok {
		t.Fatal("docker-compose.e2e.yml has no lemmy10 service")
	}
	extraHosts := composeServiceExtraHosts(t, "lemmy10", lemmy10.ExtraHosts)
	for _, host := range []string{"tidepool", "coves-users"} {
		if got := extraHosts[host]; got != inboxCaptureAddress {
			t.Errorf("service lemmy10 extra_hosts maps %s to %q, want %q (inbox-capture)", host, got, inboxCaptureAddress)
		}
	}
}

// composeNodeScalars returns every scalar value in a raw node (a string, or a
// list of strings, as entrypoint and command take).
func composeNodeScalars(node yaml.Node) []string {
	if node.Kind == yaml.ScalarNode {
		return []string{node.Value}
	}
	var values []string
	for _, child := range node.Content {
		values = append(values, composeNodeScalars(*child)...)
	}
	return values
}

// TestComposeNetwork_HTTPSPeerHostsResolveToHandleTLS: piefed.test,
// pylova.test and mbin.test (the PieFed, PyLova and Mbin ActivityPub hosts,
// fetched by the bridge and by peers) and fixtures.test (the lanes' link and
// image fixture host, fetched by the peers) are network aliases of handle-tls
// on the peers network, and the three peer hosts also on the bridge's network,
// where Tidepool fetches their actors at https://<host>.
func TestComposeNetwork_HTTPSPeerHostsResolveToHandleTLS(t *testing.T) {
	compose := loadE2ECompose(t)

	handleTLS, ok := compose.Services["handle-tls"]
	if !ok {
		t.Fatal("docker-compose.e2e.yml has no handle-tls service")
	}
	networks := composeServiceNetworks(t, "handle-tls", handleTLS.Networks)
	rows := []struct {
		network string
		alias   string
	}{
		{network: peersNetwork, alias: "piefed.test"},
		{network: peersNetwork, alias: "fixtures.test"},
		{network: defaultNetwork, alias: "piefed.test"},
		{network: peersNetwork, alias: "pylova.test"},
		{network: defaultNetwork, alias: "pylova.test"},
		{network: peersNetwork, alias: "mbin.test"},
		{network: defaultNetwork, alias: "mbin.test"},
	}
	for _, row := range rows {
		t.Run(row.network+"/"+row.alias, func(t *testing.T) {
			entry, ok := networks[row.network]
			if !ok {
				t.Fatalf("service handle-tls is not attached to %s (attached to: [%s])", row.network, strings.Join(sortedNetworkNames(networks), ", "))
			}
			if !slices.Contains(entry.Aliases, row.alias) {
				t.Errorf("service handle-tls has aliases [%s] on %s, want %s among them", strings.Join(entry.Aliases, ", "), row.network, row.alias)
			}
		})
	}
}

// TestComposeNetwork_PiefedFamilySkipsCommunitySearchPopulation: the stock
// PieFed and PyLova entrypoints run `flask populate_community_search`, which
// fetches a community list from the internet at runtime (piefed
// entrypoint.sh:8, app/cli.py:1798-1862; pylova entrypoint.sh:9,
// app/cli.py:1066), so neither lane's service may run it. PyLova's image
// starts through ENTRYPOINT ./entrypoint.sh, which ignores command arguments
// (pylova Dockerfile, entrypoint.sh), so the pylova service must override the
// entrypoint itself; a command alone would still run the stock script.
func TestComposeNetwork_PiefedFamilySkipsCommunitySearchPopulation(t *testing.T) {
	compose := loadE2ECompose(t)

	rows := []struct {
		service string
		// wantEntrypointScript is the lane's own start script the entrypoint
		// must name; empty when the service may keep its image's entrypoint.
		wantEntrypointScript string
	}{
		{service: "piefed"},
		{service: "pylova", wantEntrypointScript: "/app/e2e-entrypoint.sh"},
	}
	for _, row := range rows {
		t.Run(row.service, func(t *testing.T) {
			service, ok := compose.Services[row.service]
			if !ok {
				t.Fatalf("docker-compose.e2e.yml has no %s service", row.service)
			}
			if service.Entrypoint.Kind == 0 && service.Command.Kind == 0 {
				t.Fatalf("service %s sets neither entrypoint nor command, so the stock entrypoint (which runs populate_community_search) runs", row.service)
			}
			if row.wantEntrypointScript != "" && !slices.Contains(composeNodeScalars(service.Entrypoint), row.wantEntrypointScript) {
				t.Errorf("service %s entrypoint %q does not run %s; the stock entrypoint (also in the image as /app/entrypoint.sh) ignores command and runs populate_community_search", row.service, composeNodeScalars(service.Entrypoint), row.wantEntrypointScript)
			}
			for _, field := range []struct {
				name string
				node yaml.Node
			}{
				{name: "entrypoint", node: service.Entrypoint},
				{name: "command", node: service.Command},
			} {
				for _, value := range composeNodeScalars(field.node) {
					if strings.Contains(value, "populate_community_search") {
						t.Errorf("service %s %s runs populate_community_search (line %d): %q", row.service, field.name, field.node.Line, value)
					}
				}
			}
		})
	}
}

// TestComposeNetwork_LanePostgresUsesNamedVolume: PyLova's stock compose
// keeps its database in a ./pgdata bind mount (pylova compose.yaml:7,44); the
// PyLova and Mbin lanes keep theirs in a named volume instead (PRD section
// 3.2): that mount must be present, and every volume on the lane's Postgres
// names a volume declared at the top level.
func TestComposeNetwork_LanePostgresUsesNamedVolume(t *testing.T) {
	compose := loadE2ECompose(t)

	rows := []struct {
		service   string
		dataMount string
	}{
		{service: "pylova-postgres", dataMount: "pylova-pgdata:/var/lib/postgresql/data"},
		{service: "mbin-postgres", dataMount: "mbin-pgdata:/var/lib/postgresql"},
	}
	for _, row := range rows {
		t.Run(row.service, func(t *testing.T) {
			service, ok := compose.Services[row.service]
			if !ok {
				t.Fatalf("docker-compose.e2e.yml has no %s service", row.service)
			}
			if !slices.Contains(service.Volumes, row.dataMount) {
				t.Errorf("service %s volumes %q lack %q; without it Postgres keeps its data in the image's anonymous volume", row.service, service.Volumes, row.dataMount)
			}
			for _, volume := range service.Volumes {
				source, _, mounted := strings.Cut(volume, ":")
				if !mounted {
					t.Errorf("service %s volume %q is anonymous, want a named volume", row.service, volume)
					continue
				}
				if strings.IndexAny(source, "./~$") == 0 {
					t.Errorf("service %s volume %q bind-mounts %q, want a named volume", row.service, volume, source)
					continue
				}
				if _, ok := compose.Volumes[source]; !ok {
					t.Errorf("service %s mounts volume %q, which is not declared under the top-level volumes", row.service, source)
				}
			}
		})
	}
}

// TestComposeNetwork_MbinRunsDigestPinnedImage: the Mbin web and messenger
// services run the one image digest the lane's upstream facts were read from.
func TestComposeNetwork_MbinRunsDigestPinnedImage(t *testing.T) {
	compose := loadE2ECompose(t)

	for _, name := range []string{"mbin", "mbin-messenger"} {
		t.Run(name, func(t *testing.T) {
			service, ok := compose.Services[name]
			if !ok {
				t.Fatalf("docker-compose.e2e.yml has no %s service", name)
			}
			if service.Image != mbinImage {
				t.Errorf("service %s image = %q, want %q", name, service.Image, mbinImage)
			}
		})
	}
}
