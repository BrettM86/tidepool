// Command gate-peer is a minimal ActivityPub peer on the e2e stack's bridge
// network, for the host-gate scenario (tests/e2e/host_gate_test.go). It serves
// Group actors with public keys under /c/{name}, Person actors under
// /u/{name}, empty collections, nodeinfo, and under /c/{name}/post/{id} a Page
// posted to Group name by Person id; it accepts every Follow it receives by
// POSTing a signed Accept back to the bridge's inbox; and it signs and POSTs
// an Announce to the bridge's inbox on command. It never contacts anything but
// TIDEPOOL_INBOX_URL.
//
// The peer listener (PEER_LISTEN, :80) records every request it receives. The
// control listener (CONTROL_LISTEN, :3001) serves:
//
//	GET /control/requests
//	  {"requests":[{"at":"<RFC3339Nano>","method":"GET","path":"/c/x",
//	    "signed":true,"key_id":"http://tidepool/actor#main-key","status":200}]}
//	  in arrival order; at is when the request arrived.
//	POST /control/rate-limit {"path":"/c/x/post/y","count":1,"retry_after":"40"}
//	  answers the next count requests for path 429 with that Retry-After.
//	  Each call for a path replaces the previous one, so count 0 disarms it.
//	POST /control/announce {"group":"name","object":"<iri>" or {<activity>}}
//	  signs, as Group name, an Announce whose object is the given bare IRI or
//	  inline activity and POSTs it to the bridge's inbox; answers {"id":"<announce id>","status":<the
//	  bridge's status>,"body":"<the bridge's body>"}.
//	GET /healthz
//
// The records live in memory for the life of the process, so they survive a
// restart of the bridge.
package main

import (
	"bytes"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const activityJSON = "application/activity+json"

// request is one request the peer listener received.
type request struct {
	At     time.Time `json:"at"`
	Method string    `json:"method"`
	Path   string    `json:"path"`
	Signed bool      `json:"signed"`
	KeyID  string    `json:"key_id,omitempty"`
	Status int       `json:"status"`
}

// rateLimit is an armed 429 for one path.
type rateLimit struct {
	remaining  int
	retryAfter string
}

// peer is the state both listeners share.
type peer struct {
	baseURL      string
	bridgeInbox  string
	client       *http.Client
	mutex        sync.Mutex
	requests     []request
	rateLimits   map[string]*rateLimit
	keys         map[string]*rsa.PrivateKey
	activitySeen atomic.Int64
}

// key returns actorID's signing key, generating it on first use. Keys live for
// the life of the process.
func (p *peer) key(actorID string) (*rsa.PrivateKey, error) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	if key, ok := p.keys[actorID]; ok {
		return key, nil
	}
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return nil, err
	}
	p.keys[actorID] = key
	return key, nil
}

// arrive records a request and spends one armed 429 for its path if any is
// left.
func (p *peer) arrive(r *http.Request) (index int, limited bool, retryAfter string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	signature := r.Header.Get("Signature")
	if signature == "" {
		if authorization := r.Header.Get("Authorization"); strings.HasPrefix(authorization, "Signature ") {
			signature = strings.TrimPrefix(authorization, "Signature ")
		}
	}
	entry := request{
		At:     time.Now().UTC(),
		Method: r.Method,
		Path:   r.URL.RequestURI(),
		Signed: signature != "",
		KeyID:  signatureField(signature, "keyId"),
	}
	if limit := p.rateLimits[r.URL.Path]; limit != nil && limit.remaining > 0 {
		limit.remaining--
		entry.Status = http.StatusTooManyRequests
		limited, retryAfter = true, limit.retryAfter
	}
	p.requests = append(p.requests, entry)
	return len(p.requests) - 1, limited, retryAfter
}

func (p *peer) setStatus(index, status int) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.requests[index].Status = status
}

func (p *peer) snapshot() []request {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	return append([]request{}, p.requests...)
}

func (p *peer) arm(path string, count int, retryAfter string) {
	p.mutex.Lock()
	defer p.mutex.Unlock()
	p.rateLimits[path] = &rateLimit{remaining: count, retryAfter: retryAfter}
}

// signatureField reads one quoted field of a draft-cavage Signature header.
func signatureField(header, name string) string {
	for _, part := range strings.Split(header, ",") {
		key, value, found := strings.Cut(strings.TrimSpace(part), "=")
		if found && strings.EqualFold(key, name) {
			return strings.Trim(value, `"`)
		}
	}
	return ""
}

// statusRecorder keeps the status a handler writes.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(body []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(body)
}

func (p *peer) groupID(name string) string { return p.baseURL + "/c/" + name }

func writeActivity(w http.ResponseWriter, document any) {
	w.Header().Set("Content-Type", activityJSON)
	if err := json.NewEncoder(w).Encode(document); err != nil {
		log.Printf("write response: %v", err)
	}
}

func (p *peer) peerHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /.well-known/nodeinfo", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"links": []map[string]string{{
			"rel":  "http://nodeinfo.diaspora.software/ns/schema/2.1",
			"href": p.baseURL + "/nodeinfo/2.1",
		}}})
	})
	mux.HandleFunc("GET /nodeinfo/2.1", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"version":           "2.1",
			"software":          map[string]string{"name": "gate-peer", "version": "1.0.0"},
			"protocols":         []string{"activitypub"},
			"services":          map[string][]string{"inbound": {}, "outbound": {}},
			"openRegistrations": false,
			"usage":             map[string]any{"users": map[string]int{"total": 1}, "localPosts": 0},
			"metadata":          map[string]any{},
		})
	})
	mux.HandleFunc("GET /.well-known/webfinger", func(w http.ResponseWriter, r *http.Request) {
		resource := strings.TrimPrefix(r.URL.Query().Get("resource"), "acct:")
		name, _, found := strings.Cut(resource, "@")
		if !found || name == "" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/jrd+json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"subject": "acct:" + resource,
			"links": []map[string]string{{
				"rel": "self", "type": activityJSON, "href": p.groupID(name),
			}},
		})
	})
	mux.HandleFunc("GET /c/{name}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		id := p.groupID(name)
		key, err := p.key(id)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeActivity(w, map[string]any{
			"@context":          []string{"https://www.w3.org/ns/activitystreams", "https://w3id.org/security/v1"},
			"id":                id,
			"type":              "Group",
			"preferredUsername": name,
			"name":              name,
			"summary":           "gate-peer community " + name,
			"inbox":             id + "/inbox",
			"outbox":            id + "/outbox",
			"followers":         id + "/followers",
			"featured":          id + "/featured",
			"endpoints":         map[string]string{"sharedInbox": p.baseURL + "/inbox"},
			"publicKey": map[string]string{
				"id":           id + "#main-key",
				"owner":        id,
				"publicKeyPem": string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
			},
			"published": "2026-01-01T00:00:00Z",
		})
	})
	emptyCollection := func(w http.ResponseWriter, r *http.Request) {
		writeActivity(w, map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"id":           p.baseURL + r.URL.Path,
			"type":         "OrderedCollection",
			"totalItems":   0,
			"orderedItems": []any{},
		})
	}
	mux.HandleFunc("GET /c/{name}/outbox", emptyCollection)
	mux.HandleFunc("GET /c/{name}/followers", emptyCollection)
	mux.HandleFunc("GET /c/{name}/featured", emptyCollection)
	mux.HandleFunc("GET /c/{name}/moderators", emptyCollection)
	mux.HandleFunc("GET /u/{name}", func(w http.ResponseWriter, r *http.Request) {
		name := r.PathValue("name")
		id := p.baseURL + "/u/" + name
		key, err := p.key(id)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		der, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		writeActivity(w, map[string]any{
			"@context":          []string{"https://www.w3.org/ns/activitystreams", "https://w3id.org/security/v1"},
			"id":                id,
			"type":              "Person",
			"preferredUsername": name,
			"name":              name,
			"inbox":             id + "/inbox",
			"outbox":            id + "/outbox",
			"endpoints":         map[string]string{"sharedInbox": p.baseURL + "/inbox"},
			"publicKey": map[string]string{
				"id":           id + "#main-key",
				"owner":        id,
				"publicKeyPem": string(pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})),
			},
			"published": "2026-01-01T00:00:00Z",
		})
	})
	mux.HandleFunc("GET /u/{name}/outbox", emptyCollection)
	mux.HandleFunc("GET /c/{name}/post/{id}", func(w http.ResponseWriter, r *http.Request) {
		groupID := p.groupID(r.PathValue("name"))
		id := r.PathValue("id")
		writeActivity(w, map[string]any{
			"@context":     "https://www.w3.org/ns/activitystreams",
			"id":           p.baseURL + r.URL.Path,
			"type":         "Page",
			"attributedTo": p.baseURL + "/u/" + id,
			"audience":     groupID,
			"to":           []string{groupID, "https://www.w3.org/ns/activitystreams#Public"},
			"name":         "gate-peer post " + id,
			"content":      "<p>gate-peer post " + id + "</p>",
			"mediaType":    "text/html",
			"published":    "2026-01-02T00:00:00Z",
		})
	})
	inbox := func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(io.LimitReader(r.Body, 1<<20))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusAccepted)
		var activity struct {
			Type   string `json:"type"`
			Object any    `json:"object"`
		}
		if json.Unmarshal(body, &activity) != nil || activity.Type != "Follow" {
			return
		}
		groupID, _ := activity.Object.(string)
		if object, ok := activity.Object.(map[string]any); ok {
			groupID, _ = object["id"].(string)
		}
		if !strings.HasPrefix(groupID, p.baseURL+"/c/") {
			return
		}
		go p.accept(groupID, json.RawMessage(body))
	}
	mux.HandleFunc("POST /c/{name}/inbox", inbox)
	mux.HandleFunc("POST /inbox", inbox)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		index, limited, retryAfter := p.arrive(r)
		if limited {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			http.Error(w, "rate limited by gate-peer", http.StatusTooManyRequests)
			return
		}
		recorder := &statusRecorder{ResponseWriter: w}
		defer func() { p.setStatus(index, recorder.status) }()
		mux.ServeHTTP(recorder, r)
	})
}

// accept POSTs the Group's Accept of follow to the bridge, retrying a few
// times on a failed POST.
func (p *peer) accept(groupID string, follow json.RawMessage) {
	activity := map[string]any{
		"@context": "https://www.w3.org/ns/activitystreams",
		"id":       fmt.Sprintf("%s/activities/accept/%d-%d", p.baseURL, time.Now().UnixNano(), p.activitySeen.Add(1)),
		"type":     "Accept",
		"actor":    groupID,
		"object":   follow,
	}
	for attempt := 1; attempt <= 5; attempt++ {
		status, body, err := p.deliver(groupID, activity)
		if err == nil && status/100 == 2 {
			return
		}
		log.Printf("accept for %s attempt %d: status %d body %q error %v", groupID, attempt, status, body, err)
		time.Sleep(time.Second)
	}
}

// deliver signs activity as actorID and POSTs it to the bridge's inbox.
func (p *peer) deliver(actorID string, activity any) (int, string, error) {
	payload, err := json.Marshal(activity)
	if err != nil {
		return 0, "", err
	}
	key, err := p.key(actorID)
	if err != nil {
		return 0, "", err
	}
	request, err := http.NewRequest(http.MethodPost, p.bridgeInbox, bytes.NewReader(payload))
	if err != nil {
		return 0, "", err
	}
	request.Header.Set("Content-Type", activityJSON)
	if err := sign(request, payload, actorID+"#main-key", key); err != nil {
		return 0, "", err
	}
	response, err := p.client.Do(request)
	if err != nil {
		return 0, "", err
	}
	defer func() { _ = response.Body.Close() }()
	body, _ := io.ReadAll(io.LimitReader(response.Body, 4096))
	return response.StatusCode, string(body), nil
}

// sign adds Date, Digest and a draft-cavage Signature over "(request-target)
// host date digest content-type".
func sign(request *http.Request, body []byte, keyID string, key *rsa.PrivateKey) error {
	request.Header.Set("Date", time.Now().UTC().Format(http.TimeFormat))
	digest := sha256.Sum256(body)
	request.Header.Set("Digest", "SHA-256="+base64.StdEncoding.EncodeToString(digest[:]))
	host := request.URL.Host
	request.Host = host
	headers := []string{"(request-target)", "host", "date", "digest", "content-type"}
	lines := make([]string, 0, len(headers))
	for _, header := range headers {
		switch header {
		case "(request-target)":
			lines = append(lines, "(request-target): "+strings.ToLower(request.Method)+" "+request.URL.RequestURI())
		case "host":
			lines = append(lines, "host: "+host)
		default:
			lines = append(lines, header+": "+request.Header.Get(header))
		}
	}
	hashed := sha256.Sum256([]byte(strings.Join(lines, "\n")))
	signature, err := rsa.SignPKCS1v15(rand.Reader, key, crypto.SHA256, hashed[:])
	if err != nil {
		return err
	}
	request.Header.Set("Signature", fmt.Sprintf(`keyId="%s",algorithm="rsa-sha256",headers="%s",signature="%s"`,
		keyID, strings.Join(headers, " "), base64.StdEncoding.EncodeToString(signature)))
	return nil
}

func (p *peer) controlHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /control/requests", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if err := json.NewEncoder(w).Encode(map[string][]request{"requests": p.snapshot()}); err != nil {
			log.Printf("write /control/requests: %v", err)
		}
	})
	mux.HandleFunc("POST /control/rate-limit", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Path       string `json:"path"`
			Count      int    `json:"count"`
			RetryAfter string `json:"retry_after"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			http.Error(w, "decode body: "+err.Error(), http.StatusBadRequest)
			return
		}
		if body.Path == "" || body.Count < 0 {
			http.Error(w, "path is required and count must not be negative", http.StatusBadRequest)
			return
		}
		p.arm(body.Path, body.Count, body.RetryAfter)
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /control/announce", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Group  string          `json:"group"`
			Object json.RawMessage `json:"object"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.Group == "" || len(body.Object) == 0 {
			http.Error(w, "body must be {\"group\":\"name\",\"object\":\"<iri>\" or {<activity>}}", http.StatusBadRequest)
			return
		}
		groupID := p.groupID(body.Group)
		id := fmt.Sprintf("%s/activities/announce/%d-%d", p.baseURL, time.Now().UnixNano(), p.activitySeen.Add(1))
		status, response, err := p.deliver(groupID, map[string]any{
			"@context": "https://www.w3.org/ns/activitystreams",
			"id":       id,
			"type":     "Announce",
			"actor":    groupID,
			"object":   body.Object,
			"to":       []string{"https://www.w3.org/ns/activitystreams#Public"},
			"cc":       []string{groupID + "/followers"},
		})
		if err != nil {
			http.Error(w, "deliver announce: "+err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "status": status, "body": response})
	})
	return mux
}

func envOr(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func main() {
	baseURL := strings.TrimSuffix(envOr("PEER_BASE_URL", "http://gate-peer"), "/")
	if _, err := url.Parse(baseURL); err != nil {
		log.Fatal(fmt.Errorf("parse PEER_BASE_URL: %w", err))
	}
	state := &peer{
		baseURL:     baseURL,
		bridgeInbox: envOr("TIDEPOOL_INBOX_URL", "http://tidepool/inbox"),
		client:      &http.Client{Timeout: 30 * time.Second},
		rateLimits:  map[string]*rateLimit{},
		keys:        map[string]*rsa.PrivateKey{},
	}
	failed := make(chan error, 2)
	go func() {
		failed <- http.ListenAndServe(envOr("PEER_LISTEN", ":80"), state.peerHandler())
	}()
	go func() {
		failed <- http.ListenAndServe(envOr("CONTROL_LISTEN", ":3001"), state.controlHandler())
	}()
	log.Fatal(<-failed)
}
