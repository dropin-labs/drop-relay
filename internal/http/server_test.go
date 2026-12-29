package http

import (
	"bytes"
	"context"
	"encoding/json"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/dropin-labs/drop-relay/internal/buffer"
	"github.com/dropin-labs/drop-relay/internal/config"
)

func setupTestServer() (*Server, buffer.Buffer) {
	cfg := &config.Config{
		Domain:             "example.com",
		Hostname:           "mail.example.com",
		PortHTTP:           8080,
		APIKey:             "secret-test-token",
		BufferType:         "memory",
		BufferCapacity:     100,
		MaxMessageSize:     1048576,
		MaxScheduleHorizon: 30 * 24 * time.Hour,
	}
	buf := buffer.NewMemoryBuffer(100)
	srv := NewServer(cfg, buf)
	return srv, buf
}

func TestServer_AuthUnauthorized(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBufferString(`{}`))
	rec := httptest.NewRecorder()

	srv.mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("Expected 401 Unauthorized, got %d", rec.Code)
	}
}

func TestServer_FailClosedWhenAPIKeyEmpty(t *testing.T) {
	cfg := &config.Config{
		Domain:              "example.com",
		PortHTTP:            8080,
		APIKey:              "",
		AllowInsecureNoAuth: false,
		MaxMessageSize:      1048576,
	}
	buf := buffer.NewMemoryBuffer(10)
	defer buf.Close()
	srv := NewServer(cfg, buf)

	body := `{"from":"a@example.com","to":"b@example.com","subject":"Hi","text":"Body"}`
	req := httptest.NewRequest(http.MethodPost, "/v1/send", strings.NewReader(body))
	rec := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("expected fail-closed 401 when APIKey empty and AllowInsecureNoAuth=false, got %d", rec.Code)
	}

	// Explicit opt-in allows unauthenticated local testing
	cfg.AllowInsecureNoAuth = true
	req2 := httptest.NewRequest(http.MethodPost, "/v1/send", strings.NewReader(body))
	rec2 := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusAccepted {
		t.Fatalf("expected 202 when AllowInsecureNoAuth=true, got %d", rec2.Code)
	}
}

func TestServer_SendSuccess(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	payload := map[string]interface{}{
		"from":    "alerts@example.com",
		"to":      "user@example.com",
		"subject": "Test Alert",
		"text":    "Everything is fine",
		"html":    "<p>Everything is fine</p>",
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec := httptest.NewRecorder()

	srv.mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("Expected 202 Accepted, got %d (body: %s)", rec.Code, rec.Body.String())
	}

	var resp SendResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Status != "queued" || resp.ID == "" {
		t.Fatalf("Invalid response structure: %+v", resp)
	}

	depth, _ := buf.Depth(context.Background())
	if depth != 1 {
		t.Fatalf("Expected buffer depth 1, got %d", depth)
	}
}

func TestServer_AddressCanonicalizationAndCcBccValidation(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	// Display-name addresses in from/to/cc/bcc should canonicalize cleanly
	payload := map[string]interface{}{
		"from":    "Ops Team <ops@example.com>",
		"to":      []string{"Alice <alice@example.com>"},
		"cc":      []string{"Bob <bob@example.com>"},
		"bcc":     []string{"Audit <audit@example.com>"},
		"subject": "Canonical Test",
		"text":    "Hello",
		"headers": map[string]string{
			"X-Trace-ID": "trace-42",
			"Message-ID": "<custom-123@example.com>",
		},
	}
	body, _ := json.Marshal(payload)
	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusAccepted {
		t.Fatalf("expected 202 Accepted, got %d (%s)", rec.Code, rec.Body.String())
	}

	msg, err := buf.Dequeue(context.Background())
	if err != nil {
		t.Fatalf("Dequeue failed: %v", err)
	}
	if msg.From != "ops@example.com" || msg.FromName != "Ops Team" {
		t.Fatalf("unexpected canonical From/FromName: from=%q fromName=%q", msg.From, msg.FromName)
	}
	if len(msg.To) != 1 || msg.To[0] != "alice@example.com" {
		t.Fatalf("unexpected canonical To: %+v", msg.To)
	}
	if len(msg.Cc) != 1 || msg.Cc[0] != "bob@example.com" {
		t.Fatalf("unexpected canonical Cc: %+v", msg.Cc)
	}
	if len(msg.Bcc) != 1 || msg.Bcc[0] != "audit@example.com" {
		t.Fatalf("unexpected canonical Bcc: %+v", msg.Bcc)
	}
	if msg.Headers["Message-ID"] != "<custom-123@example.com>" {
		t.Fatalf("expected sanitized custom Message-ID, got %+v", msg.Headers)
	}

	// Reject malformed Cc, malformed Bcc, and non-string To elements
	badCases := []struct {
		name    string
		payload string
	}{
		{"invalid_cc", `{"from":"a@example.com","to":"b@example.com","cc":["not-an-email"],"subject":"S","text":"T"}`},
		{"invalid_bcc", `{"from":"a@example.com","to":"b@example.com","bcc":["bad"],"subject":"S","text":"T"}`},
		{"non_string_to", `{"from":"a@example.com","to":["b@example.com",123],"subject":"S","text":"T"}`},
	}
	for _, tc := range badCases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/send", strings.NewReader(tc.payload))
			req.Header.Set("Authorization", "Bearer secret-test-token")
			rec := httptest.NewRecorder()
			srv.mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("expected 422 for %s, got %d (%s)", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestServer_RejectCRLFAndProtectedHeaders(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	cases := []struct {
		name    string
		payload map[string]interface{}
	}{
		{
			name: "crlf_subject",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com",
				"subject": "Hello\r\nBcc: evil@attacker.com", "text": "Body",
			},
		},
		{
			name: "crlf_from_name",
			payload: map[string]interface{}{
				"from": "a@example.com", "from_name": "Ops\r\nX-Injected: 1",
				"to": "b@example.com", "subject": "Hi", "text": "Body",
			},
		},
		{
			name: "crlf_header_value",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"X-Test": "ok\r\nBcc: leak@evil.com"},
			},
		},
		{
			name: "invalid_header_name",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"X Bad:Name": "val"},
			},
		},
		{
			name: "protected_from_lowercase",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"from": "spoof@evil.com"},
			},
		},
		{
			name: "protected_bcc",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"Bcc": "leak@evil.com"},
			},
		},
		{
			name: "protected_content_type",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"content-type": "text/plain"},
			},
		},
		{
			name: "invalid_message_id",
			payload: map[string]interface{}{
				"from": "a@example.com", "to": "b@example.com", "subject": "Hi", "text": "Body",
				"headers": map[string]string{"Message-ID": "not-angle-bracketed"},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			body, _ := json.Marshal(tc.payload)
			req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
			req.Header.Set("Authorization", "Bearer secret-test-token")
			rec := httptest.NewRecorder()
			srv.mux.ServeHTTP(rec, req)
			if rec.Code != http.StatusUnprocessableEntity {
				t.Fatalf("expected 422 for %s, got %d (%s)", tc.name, rec.Code, rec.Body.String())
			}
		})
	}
}

func TestServer_PayloadTooLargeReturns413(t *testing.T) {
	cfg := &config.Config{
		Domain:         "example.com",
		PortHTTP:       8080,
		APIKey:         "secret-test-token",
		MaxMessageSize: 4096, // small limit to test both raw and QP-expanded 413
	}
	buf := buffer.NewMemoryBuffer(10)
	defer buf.Close()
	srv := NewServer(cfg, buf)

	// 1. Raw body > 4096 bytes -> 413
	rawLarge, _ := json.Marshal(map[string]interface{}{
		"from": "a@example.com", "to": "b@example.com", "subject": "Big",
		"text": strings.Repeat("a", 5000),
	})
	req1 := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(rawLarge))
	req1.Header.Set("Authorization", "Bearer secret-test-token")
	rec1 := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec1, req1)
	if rec1.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for raw oversized payload, got %d (%s)", rec1.Code, rec1.Body.String())
	}

	// 2. Raw JSON < 4096 bytes but UTF-8 QP expansion > 4096 bytes -> 413
	qpLarge, _ := json.Marshal(map[string]interface{}{
		"from": "a@example.com", "to": "b@example.com", "subject": "QP Big",
		"text": strings.Repeat("é", 750), // 1500 raw UTF-8 bytes -> ~4500+ QP bytes
	})
	if len(qpLarge) >= 4096 {
		t.Fatalf("test setup error: raw JSON should be < 4096, got %d", len(qpLarge))
	}
	req2 := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(qpLarge))
	req2.Header.Set("Authorization", "Bearer secret-test-token")
	rec2 := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for QP-expanded oversized payload, got %d (%s)", rec2.Code, rec2.Body.String())
	}
}

func TestGenerateMessageID_ZeroCollisionsUnderConcurrency(t *testing.T) {
	const workers = 16
	const perWorker = 6250 // 100,000 IDs total
	results := make([][]string, workers)

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			ids := make([]string, perWorker)
			for i := 0; i < perWorker; i++ {
				ids[i] = generateMessageID()
			}
			results[idx] = ids
		}(w)
	}
	wg.Wait()

	seen := make(map[string]struct{}, workers*perWorker)
	for _, batch := range results {
		for _, id := range batch {
			if _, dup := seen[id]; dup {
				t.Fatalf("duplicate message ID detected: %s", id)
			}
			seen[id] = struct{}{}
		}
	}
}

func TestServer_HealthAndReady(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	reqHealth := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	recHealth := httptest.NewRecorder()
	srv.mux.ServeHTTP(recHealth, reqHealth)
	if recHealth.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK for /healthz, got %d", recHealth.Code)
	}

	reqReady := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	recReady := httptest.NewRecorder()
	srv.mux.ServeHTTP(recReady, reqReady)
	if recReady.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK for /readyz, got %d", recReady.Code)
	}

	reqMetrics := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	recMetrics := httptest.NewRecorder()
	srv.mux.ServeHTTP(recMetrics, reqMetrics)
	if recMetrics.Code != http.StatusOK {
		t.Fatalf("Expected 200 OK for /metrics, got %d", recMetrics.Code)
	}
}

func TestServer_SendScheduled_Delay(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	payload := map[string]interface{}{
		"from":    "alerts@example.com",
		"to":      "user@example.com",
		"subject": "Delayed Email",
		"text":    "See you in 10s",
		"delay":   "10s",
	}
	body, _ := json.Marshal(payload)

	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec := httptest.NewRecorder()

	srv.mux.ServeHTTP(rec, req)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("Expected 202 Accepted, got %d (body: %s)", rec.Code, rec.Body.String())
	}

	var resp SendResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &resp); err != nil {
		t.Fatalf("Failed to parse response: %v", err)
	}

	if resp.Status != "scheduled" || resp.SendAt == nil {
		t.Fatalf("Expected status 'scheduled' with send_at, got: %+v", resp)
	}
}

func TestServer_SendScheduled_Validation(t *testing.T) {
	srv, buf := setupTestServer()
	defer buf.Close()

	// Both send_at and delay should fail with 422
	payloadBoth := map[string]interface{}{
		"from":    "alerts@example.com",
		"to":      "user@example.com",
		"subject": "Both",
		"delay":   "10s",
		"send_at": "2026-10-27T17:00:00Z",
	}
	body, _ := json.Marshal(payloadBoth)
	req := httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("Expected 422 Unprocessable Entity for both delay and send_at, got %d", rec.Code)
	}

	// Invalid delay duration
	payloadBadDelay := map[string]interface{}{
		"from":    "alerts@example.com",
		"to":      "user@example.com",
		"subject": "Bad Delay",
		"delay":   "not-a-duration",
	}
	body, _ = json.Marshal(payloadBadDelay)
	req = httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec = httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("Expected 422 for invalid delay, got %d", rec.Code)
	}

	// Delay exceeding MaxScheduleHorizon (30d)
	payloadTooFar := map[string]interface{}{
		"from":    "alerts@example.com",
		"to":      "user@example.com",
		"subject": "Way Too Far",
		"delay":   "8760h",
	}
	body, _ = json.Marshal(payloadTooFar)
	req = httptest.NewRequest(http.MethodPost, "/v1/send", bytes.NewBuffer(body))
	req.Header.Set("Authorization", "Bearer secret-test-token")
	rec = httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnprocessableEntity {
		t.Fatalf("Expected 422 for delay beyond horizon, got %d", rec.Code)
	}
}

func TestServer_ReadyzDaemonProbesAndDraining(t *testing.T) {
	// Mock Postfix :587 emitting a 220 banner
	smtpLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen smtp: %v", err)
	}
	defer smtpLn.Close()
	go func() {
		for {
			c, err := smtpLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				_, _ = conn.Write([]byte("220 mock-postfix ESMTP\r\n"))
				buf := make([]byte, 32)
				_, _ = conn.Read(buf)
			}(c)
		}
	}()

	// Mock OpenDKIM :8891 listener
	dkimLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen dkim: %v", err)
	}
	defer dkimLn.Close()
	go func() {
		for {
			c, err := dkimLn.Accept()
			if err != nil {
				return
			}
			_ = c.Close()
		}
	}()

	buf := buffer.NewMemoryBuffer(10)
	defer buf.Close()
	srv := NewServer(&config.Config{
		Domain:             "example.com",
		PortHTTP:           8080,
		APIKey:             "tok",
		SubmissionHost:     smtpLn.Addr().String(),
		OpenDKIMAddr:       dkimLn.Addr().String(),
		ReadyzCheckDaemons: true,
	}, buf)

	// 1. Both daemons healthy -> 200
	rec := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 when Postfix and OpenDKIM are healthy, got %d (%s)", rec.Code, rec.Body.String())
	}

	// 2. OpenDKIM down -> 503
	_ = dkimLn.Close()
	rec2 := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec2, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 when OpenDKIM is down, got %d (%s)", rec2.Code, rec2.Body.String())
	}

	// 3. Draining via Shutdown -> 503 even if daemon check disabled
	srv.cfg.ReadyzCheckDaemons = false
	_ = srv.Shutdown(context.Background())
	rec3 := httptest.NewRecorder()
	srv.mux.ServeHTTP(rec3, httptest.NewRequest(http.MethodGet, "/readyz", nil))
	if rec3.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503 while draining, got %d (%s)", rec3.Code, rec3.Body.String())
	}
}

func TestServer_MetricsQueueDepthSelfUpdatesWithoutHealthz(t *testing.T) {
	// Verify creating multiple servers never panics on duplicate Prometheus registration
	srv1, buf1 := setupTestServer()
	_ = srv1
	_ = buf1.Close()

	srv, buf := setupTestServer()
	defer buf.Close()

	scrapeMetrics := func() string {
		t.Helper()
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
		if rec.Code != http.StatusOK {
			t.Fatalf("GET /metrics failed: %d", rec.Code)
		}
		return rec.Body.String()
	}

	assertMetric := func(body, line string) {
		t.Helper()
		if !strings.Contains(body, line) {
			t.Fatalf("expected /metrics to contain %q, body snippet:\n%s", line, body)
		}
	}

	// 1. Initial empty state (never calling /healthz)
	m0 := scrapeMetrics()
	assertMetric(m0, "relay_queue_depth 0")
	assertMetric(m0, "relay_queue_ready 0")
	assertMetric(m0, "relay_queue_scheduled 0")

	// 2. Send 1 immediate + 1 scheduled message via POST /v1/send
	send := func(payload string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/send", strings.NewReader(payload))
		req.Header.Set("Authorization", "Bearer secret-test-token")
		rec := httptest.NewRecorder()
		srv.mux.ServeHTTP(rec, req)
		if rec.Code != http.StatusAccepted {
			t.Fatalf("POST /v1/send failed: %d (%s)", rec.Code, rec.Body.String())
		}
		var resp SendResponse
		_ = json.Unmarshal(rec.Body.Bytes(), &resp)
		return resp.ID
	}

	immID := send(`{"from":"a@example.com","to":"b@example.com","subject":"Now","text":"Hi"}`)
	schedID := send(`{"from":"a@example.com","to":"b@example.com","subject":"Later","text":"Hi","delay":"1h"}`)

	m1 := scrapeMetrics()
	assertMetric(m1, "relay_queue_depth 2")
	assertMetric(m1, "relay_queue_ready 1")
	assertMetric(m1, "relay_queue_scheduled 1")

	// 3. Dequeue & Ack immediate message -> GaugeFunc must drop automatically without /healthz!
	msg, err := buf.Dequeue(context.Background())
	if err != nil || msg.ID != immID {
		t.Fatalf("Dequeue immediate failed: msg=%v err=%v", msg, err)
	}
	if err := buf.Ack(context.Background(), msg.ID); err != nil {
		t.Fatalf("Ack immediate failed: %v", err)
	}

	m2 := scrapeMetrics()
	assertMetric(m2, "relay_queue_depth 1")
	assertMetric(m2, "relay_queue_ready 0")
	assertMetric(m2, "relay_queue_scheduled 1")

	// 4. Ack scheduled message -> all gauges return to 0 without /healthz!
	if err := buf.Ack(context.Background(), schedID); err != nil {
		t.Fatalf("Ack scheduled failed: %v", err)
	}

	m3 := scrapeMetrics()
	assertMetric(m3, "relay_queue_depth 0")
	assertMetric(m3, "relay_queue_ready 0")
	assertMetric(m3, "relay_queue_scheduled 0")
}
