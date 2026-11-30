// Command inbox-capture is the e2e stack's reverse proxy between the Lemmy
// 1.0 peer (lemmy10) and the bridge. lemmy10's extra_hosts point tidepool
// and coves-users at it, so every request Lemmy 1.0 sends the bridge passes
// here. Each request is forwarded to UPSTREAM_URL (default http://tidepool:80)
// with its Host header, request target and body bytes unchanged, so the
// bridge verifies the HTTP signature Lemmy made.
//
// For every POST it prints exactly one JSON line to stdout once the upstream
// has answered:
//
//	{"method":"POST","path":"<raw request URI>","host":"<Host header>",
//	 "headers":{"<Name>":["<value>",...]},"body":"<base64 of the exact bytes>",
//	 "status":<upstream status>}
//
// The suite reads these lines with `docker compose logs inbox-capture`.
// Nothing else goes to stdout; errors go to stderr. It never contacts
// anything but its configured upstream.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"os"
	"sync"
)

// capturedRequest is one stdout line. Body is []byte, which encoding/json
// writes as standard base64.
type capturedRequest struct {
	Method  string              `json:"method"`
	Path    string              `json:"path"`
	Host    string              `json:"host"`
	Headers map[string][]string `json:"headers"`
	Body    []byte              `json:"body"`
	Status  int                 `json:"status"`
}

// statusRecorder keeps the status the proxy writes. The last call wins, so a
// forwarded 1xx does not hide the final status.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

// captureLog writes one JSON line per POST; the mutex keeps concurrent lines
// whole.
type captureLog struct {
	mutex   sync.Mutex
	encoder *json.Encoder
}

func (c *captureLog) write(request capturedRequest) {
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if err := c.encoder.Encode(request); err != nil {
		log.Printf("write capture line for %s %s: %v", request.Method, request.Path, err)
	}
}

func captureHandler(upstream http.Handler, captures *captureLog) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			upstream.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(r.Body)
		if err != nil {
			log.Printf("read body of POST %s from %s: %v", r.RequestURI, r.RemoteAddr, err)
			http.Error(w, "inbox-capture could not read the request body", http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		captured := capturedRequest{
			Method:  r.Method,
			Path:    r.RequestURI,
			Host:    r.Host,
			Headers: r.Header.Clone(),
			Body:    body,
		}
		recorder := &statusRecorder{ResponseWriter: w}
		// Deferred because ReverseProxy panics when a response body copy fails.
		defer func() {
			captured.Status = recorder.status
			captures.write(captured)
		}()
		upstream.ServeHTTP(recorder, r)
	})
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	log.SetOutput(os.Stderr)
	upstreamURL, err := url.Parse(envOr("UPSTREAM_URL", "http://tidepool:80"))
	if err != nil {
		log.Fatal(fmt.Errorf("parse UPSTREAM_URL: %w", err))
	}
	// Rewrite (not Director) adds no X-Forwarded-* headers. SetURL points the
	// request at the upstream and rewrites Host to it, so the original Host is
	// put back: it is a signed header.
	// No proxy from the environment: the only upstream is the bridge.
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	upstream := &httputil.ReverseProxy{
		Transport: transport,
		Rewrite: func(request *httputil.ProxyRequest) {
			request.SetURL(upstreamURL)
			request.Out.Host = request.In.Host
		},
		ErrorLog: log.New(os.Stderr, "", log.LstdFlags),
	}
	captures := &captureLog{encoder: json.NewEncoder(os.Stdout)}
	log.Fatal(http.ListenAndServe(envOr("LISTEN", ":80"), captureHandler(upstream, captures)))
}
