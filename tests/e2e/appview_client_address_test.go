package e2e

// No build tag: plain client logic, checked against httptest servers.

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
)

// realIPRecorder is a server that records the X-Real-IP of its last request.
type realIPRecorder struct {
	*httptest.Server
	mu  sync.Mutex
	got string
}

// last returns the X-Real-IP of the last request ("" for none or no header).
func (r *realIPRecorder) last() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.got
}

func recordRealIP(t *testing.T) *realIPRecorder {
	t.Helper()
	recorder := &realIPRecorder{}
	recorder.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		recorder.mu.Lock()
		defer recorder.mu.Unlock()
		recorder.got = r.Header.Get("X-Real-IP")
	}))
	t.Cleanup(recorder.Close)
	return recorder
}

func TestAppViewClientAddress_SetOnlyOnTheAppViewOrigin(t *testing.T) {
	appView := recordRealIP(t)
	other := recordRealIP(t)
	origin, err := url.Parse(appView.URL)
	if err != nil {
		t.Fatal(err)
	}
	// The suite names the AppView localhost while requests may dial 127.0.0.1.
	origin.Host = "localhost:" + origin.Port()
	client := &http.Client{Transport: appViewClientAddressTransport{origin: origin, address: "198.18.0.7"}}

	request, err := http.NewRequest(http.MethodGet, appView.URL, nil)
	if err != nil {
		t.Fatal(err)
	}
	response, err := client.Do(request)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if appView.last() != "198.18.0.7" {
		t.Errorf("AppView request X-Real-IP = %q, want 198.18.0.7", appView.last())
	}
	if request.Header.Get("X-Real-IP") != "" {
		t.Errorf("the caller's request was modified: X-Real-IP %q", request.Header.Get("X-Real-IP"))
	}

	response, err = client.Get(other.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if other.last() != "" {
		t.Errorf("request to another origin carried X-Real-IP %q, want none", other.last())
	}
}

func TestAppViewClientAddress_NilOriginSetsEveryRequest(t *testing.T) {
	server := recordRealIP(t)
	client := &http.Client{Transport: appViewClientAddressTransport{address: "198.18.0.9"}}
	response, err := client.Get(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	_ = response.Body.Close()
	if server.last() != "198.18.0.9" {
		t.Errorf("X-Real-IP = %q, want 198.18.0.9", server.last())
	}
}

func TestNextAppViewClientAddress_Distinct(t *testing.T) {
	seen := map[string]bool{}
	for range 300 {
		address := nextAppViewClientAddress()
		if seen[address] {
			t.Fatalf("address %s handed out twice", address)
		}
		seen[address] = true
	}
}

func TestAppViewClientAddress_EmptyAddressRefused(t *testing.T) {
	server := recordRealIP(t)
	client := &http.Client{Transport: appViewClientAddressTransport{}}
	response, err := client.Get(server.URL)
	if err == nil {
		_ = response.Body.Close()
		t.Fatal("a transport with no address sent the request, want an error")
	}
}
