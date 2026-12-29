package http

import (
	"bufio"
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/mail"
	"net/textproto"
	"strings"
	"sync/atomic"
	"time"

	"github.com/dropin-labs/drop-relay/internal/buffer"
	"github.com/dropin-labs/drop-relay/internal/config"
	"github.com/dropin-labs/drop-relay/internal/metrics"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// protectedHeaders lists structural or spoofable headers callers cannot override via POST /v1/send.
var protectedHeaders = map[string]struct{}{
	"from":                      {},
	"to":                        {},
	"cc":                        {},
	"bcc":                       {},
	"date":                      {},
	"mime-version":              {},
	"content-type":              {},
	"content-transfer-encoding": {},
	"dkim-signature":            {},
	"received":                  {},
	"return-path":               {},
	"sender":                    {},
}

// Server implements the HTTP ingestion and observability API.
type Server struct {
	cfg      *config.Config
	buffer   buffer.Buffer
	mux      *http.ServeMux
	server   *http.Server
	draining atomic.Bool
}

// SendRequest represents the payload for POST /v1/send.
type SendRequest struct {
	From     string            `json:"from"`
	FromName string            `json:"from_name,omitempty"`
	To       interface{}       `json:"to"` // accepts string or []string
	Cc       []string          `json:"cc,omitempty"`
	Bcc      []string          `json:"bcc,omitempty"`
	Subject  string            `json:"subject"`
	Text     string            `json:"text,omitempty"`
	HTML     string            `json:"html,omitempty"`
	Headers  map[string]string `json:"headers,omitempty"`
	SendAt   string            `json:"send_at,omitempty"`
	Delay    string            `json:"delay,omitempty"`
}

// SendResponse represents the response returned after enqueuing.
type SendResponse struct {
	ID        string     `json:"id"`
	Status    string     `json:"status"`
	SendAt    *time.Time `json:"send_at,omitempty"`
	Timestamp time.Time  `json:"timestamp"`
}

// ErrorResponse defines standard JSON error responses.
type ErrorResponse struct {
	Error   string `json:"error"`
	Details string `json:"details,omitempty"`
}

// NewServer initializes the HTTP server with configured routes and security middleware.
func NewServer(cfg *config.Config, buf buffer.Buffer) *Server {
	mux := http.NewServeMux()
	s := &Server{
		cfg:    cfg,
		buffer: buf,
		mux:    mux,
	}

	metrics.BindQueueStats(func() metrics.QueueStats {
		if buf == nil {
			return metrics.QueueStats{}
		}
		if sp, ok := buf.(buffer.StatsProvider); ok {
			st, err := sp.Stats(context.Background())
			if err != nil {
				return metrics.QueueStats{}
			}
			return metrics.QueueStats{
				Total:     st.Total,
				Ready:     st.Ready,
				Scheduled: st.Scheduled,
			}
		}
		d, err := buf.Depth(context.Background())
		if err != nil {
			return metrics.QueueStats{}
		}
		return metrics.QueueStats{
			Total: d,
			Ready: d,
		}
	})

	mux.HandleFunc("POST /v1/send", s.authMiddleware(s.handleSend))
	mux.HandleFunc("GET /healthz", s.handleHealthz)
	mux.HandleFunc("GET /readyz", s.handleReadyz)
	mux.Handle("GET /metrics", promhttp.Handler())

	s.server = &http.Server{
		Addr:              fmt.Sprintf(":%d", cfg.PortHTTP),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return s
}

// ListenAndServe runs the HTTP server.
func (s *Server) ListenAndServe() error {
	return s.server.ListenAndServe()
}

// Close immediately closes the HTTP server.
func (s *Server) Close() error {
	s.draining.Store(true)
	return s.server.Close()
}

// Shutdown marks the server as draining and gracefully drains in-flight HTTP requests.
func (s *Server) Shutdown(ctx context.Context) error {
	s.draining.Store(true)
	return s.server.Shutdown(ctx)
}

// authMiddleware enforces fail-closed Bearer token authentication via RELAY_API_KEY.
func (s *Server) authMiddleware(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if s.cfg.APIKey == "" {
			if s.cfg.AllowInsecureNoAuth {
				next(w, r)
				return
			}
			s.jsonError(w, http.StatusUnauthorized, "Unauthorized: API authentication is not configured")
			metrics.IngestedTotal.WithLabelValues("http", "unauthorized").Inc()
			return
		}

		authHeader := r.Header.Get("Authorization")
		expected := "Bearer " + s.cfg.APIKey
		if subtle.ConstantTimeCompare([]byte(authHeader), []byte(expected)) != 1 {
			s.jsonError(w, http.StatusUnauthorized, "Unauthorized: Invalid or missing API key")
			metrics.IngestedTotal.WithLabelValues("http", "unauthorized").Inc()
			return
		}
		next(w, r)
	}
}

func (s *Server) handleSend(w http.ResponseWriter, r *http.Request) {
	if s.cfg.MaxMessageSize > 0 {
		r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxMessageSize)
	}

	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			s.jsonError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("Payload exceeds maximum allowed size (%d bytes)", s.cfg.MaxMessageSize))
			metrics.IngestedTotal.WithLabelValues("http", "rejected_payload_size").Inc()
			return
		}
		s.jsonError(w, http.StatusBadRequest, "Failed reading request payload")
		metrics.IngestedTotal.WithLabelValues("http", "read_error").Inc()
		return
	}

	var req SendRequest
	if err := json.Unmarshal(body, &req); err != nil {
		s.jsonError(w, http.StatusBadRequest, "Invalid JSON payload: "+err.Error())
		metrics.IngestedTotal.WithLabelValues("http", "malformed_json").Inc()
		return
	}

	// Validate & canonicalize From
	parsedFrom, err := parseStrictAddress(req.From)
	if err != nil {
		s.jsonError(w, http.StatusUnprocessableEntity, "Invalid email address in 'from': "+err.Error())
		metrics.IngestedTotal.WithLabelValues("http", "invalid_from").Inc()
		return
	}

	fromName := strings.TrimSpace(req.FromName)
	if fromName == "" && parsedFrom.Name != "" {
		fromName = strings.TrimSpace(parsedFrom.Name)
	}
	if containsHeaderControl(fromName) {
		s.jsonError(w, http.StatusUnprocessableEntity, "Field 'from_name' must not contain CR, LF, or NUL characters")
		metrics.IngestedTotal.WithLabelValues("http", "invalid_header").Inc()
		return
	}
	if containsHeaderControl(req.Subject) {
		s.jsonError(w, http.StatusUnprocessableEntity, "Field 'subject' must not contain CR, LF, or NUL characters")
		metrics.IngestedTotal.WithLabelValues("http", "invalid_header").Inc()
		return
	}

	// Normalize & validate To recipients
	rawRecipients, err := extractRecipients(req.To)
	if err != nil || len(rawRecipients) == 0 {
		s.jsonError(w, http.StatusUnprocessableEntity, "Field 'to' must contain at least one valid email address")
		metrics.IngestedTotal.WithLabelValues("http", "invalid_to").Inc()
		return
	}
	recipients := make([]string, 0, len(rawRecipients))
	for _, rawTo := range rawRecipients {
		parsed, err := parseStrictAddress(rawTo)
		if err != nil {
			s.jsonError(w, http.StatusUnprocessableEntity, fmt.Sprintf("Invalid recipient email '%s': %v", rawTo, err))
			metrics.IngestedTotal.WithLabelValues("http", "invalid_to").Inc()
			return
		}
		recipients = append(recipients, parsed.Address)
	}

	// Normalize & validate Cc recipients
	var ccRecipients []string
	if len(req.Cc) > 0 {
		ccRecipients = make([]string, 0, len(req.Cc))
		for _, rawCc := range req.Cc {
			parsed, err := parseStrictAddress(rawCc)
			if err != nil {
				s.jsonError(w, http.StatusUnprocessableEntity, fmt.Sprintf("Invalid cc email '%s': %v", rawCc, err))
				metrics.IngestedTotal.WithLabelValues("http", "invalid_cc").Inc()
				return
			}
			ccRecipients = append(ccRecipients, parsed.Address)
		}
	}

	// Normalize & validate Bcc recipients
	var bccRecipients []string
	if len(req.Bcc) > 0 {
		bccRecipients = make([]string, 0, len(req.Bcc))
		for _, rawBcc := range req.Bcc {
			parsed, err := parseStrictAddress(rawBcc)
			if err != nil {
				s.jsonError(w, http.StatusUnprocessableEntity, fmt.Sprintf("Invalid bcc email '%s': %v", rawBcc, err))
				metrics.IngestedTotal.WithLabelValues("http", "invalid_bcc").Inc()
				return
			}
			bccRecipients = append(bccRecipients, parsed.Address)
		}
	}

	// Validate & canonicalize custom headers (block CWE-93 CRLF injection & spoofing)
	sanitizedHeaders, err := validateCustomHeaders(req.Headers)
	if err != nil {
		s.jsonError(w, http.StatusUnprocessableEntity, err.Error())
		metrics.IngestedTotal.WithLabelValues("http", "invalid_header").Inc()
		return
	}

	// Validate & parse scheduling (send_at or delay)
	if req.SendAt != "" && req.Delay != "" {
		s.jsonError(w, http.StatusUnprocessableEntity, "Cannot specify both 'send_at' and 'delay'")
		return
	}

	var sendAt time.Time
	now := time.Now().UTC()
	if req.Delay != "" {
		d, err := time.ParseDuration(req.Delay)
		if err != nil || d < 0 {
			s.jsonError(w, http.StatusUnprocessableEntity, "Invalid duration in 'delay'; must be valid duration format (e.g. '10s', '5m', '1h')")
			return
		}
		if s.cfg.MaxScheduleHorizon > 0 && d > s.cfg.MaxScheduleHorizon {
			s.jsonError(w, http.StatusUnprocessableEntity, fmt.Sprintf("Field 'delay' exceeds maximum allowed schedule horizon (%s)", s.cfg.MaxScheduleHorizon))
			return
		}
		if d > 0 {
			sendAt = now.Add(d)
		}
	} else if req.SendAt != "" {
		t, err := time.Parse(time.RFC3339, req.SendAt)
		if err != nil {
			s.jsonError(w, http.StatusUnprocessableEntity, "Invalid timestamp in 'send_at'; expected RFC 3339 format (e.g. '2026-10-27T16:00:00Z')")
			return
		}
		sendAt = t.UTC()
		if s.cfg.MaxScheduleHorizon > 0 && sendAt.Sub(now) > s.cfg.MaxScheduleHorizon {
			s.jsonError(w, http.StatusUnprocessableEntity, fmt.Sprintf("Field 'send_at' exceeds maximum allowed schedule horizon (%s)", s.cfg.MaxScheduleHorizon))
			return
		}
	}

	// Normalize HTML Document Structure
	htmlBody := strings.TrimSpace(req.HTML)
	if htmlBody != "" && !strings.HasPrefix(strings.ToLower(htmlBody), "<!doctype html") && !strings.HasPrefix(strings.ToLower(htmlBody), "<html") {
		htmlBody = fmt.Sprintf("<!DOCTYPE html><html lang=\"en\"><head><meta charset=\"utf-8\"><meta name=\"viewport\" content=\"width=device-width,initial-scale=1\"></head><body style=\"margin:0;padding:0;\">%s</body></html>", htmlBody)
	}

	// Normalize Text CRLF line endings
	textBody := strings.ReplaceAll(req.Text, "\r\n", "\n")
	textBody = strings.ReplaceAll(textBody, "\n", "\r\n")

	// Zero-allocation MIME / Quoted-Printable expanded-size guard against downstream Postfix 552
	if s.cfg.MaxMessageSize > 0 && estimateMIMESize(&req, sanitizedHeaders, htmlBody, textBody) > s.cfg.MaxMessageSize {
		s.jsonError(w, http.StatusRequestEntityTooLarge, fmt.Sprintf("Encoded MIME message exceeds maximum allowed size (%d bytes)", s.cfg.MaxMessageSize))
		metrics.IngestedTotal.WithLabelValues("http", "rejected_payload_size").Inc()
		return
	}

	// Collision-free message ID (millisecond hex + 128-bit CSPRNG)
	msgID := generateMessageID()

	msg := &buffer.Message{
		ID:         msgID,
		From:       parsedFrom.Address,
		FromName:   fromName,
		To:         recipients,
		Cc:         ccRecipients,
		Bcc:        bccRecipients,
		Subject:    req.Subject,
		Text:       textBody,
		HTML:       htmlBody,
		Headers:    sanitizedHeaders,
		SendAt:     sendAt,
		EnqueuedAt: time.Now().UTC(),
	}

	if err := s.buffer.Enqueue(r.Context(), msg); err != nil {
		if errors.Is(err, buffer.ErrBufferFull) {
			s.jsonError(w, http.StatusServiceUnavailable, "Relay spool buffer full; backpressure active")
			metrics.IngestedTotal.WithLabelValues("http", "buffer_full").Inc()
			return
		}
		s.jsonError(w, http.StatusInternalServerError, "Failed to spool message: "+err.Error())
		metrics.IngestedTotal.WithLabelValues("http", "enqueue_error").Inc()
		return
	}

	metrics.IngestedTotal.WithLabelValues("http", "accepted").Inc()

	status := "queued"
	var respSendAt *time.Time
	if !sendAt.IsZero() && sendAt.After(time.Now().UTC()) {
		status = "scheduled"
		respSendAt = &sendAt
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(SendResponse{
		ID:        msgID,
		Status:    status,
		SendAt:    respSendAt,
		Timestamp: msg.EnqueuedAt,
	})
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	depth, err := s.buffer.Depth(r.Context())
	if err != nil {
		s.jsonError(w, http.StatusServiceUnavailable, "Spool buffer unavailable: "+err.Error())
		return
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]interface{}{
		"status":       "ok",
		"buffer_depth": depth,
		"buffer_type":  s.cfg.BufferType,
	})
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	if s.draining.Load() {
		s.jsonError(w, http.StatusServiceUnavailable, "Relay is shutting down")
		return
	}

	if _, err := s.buffer.Depth(r.Context()); err != nil {
		s.jsonError(w, http.StatusServiceUnavailable, "Spool buffer not ready: "+err.Error())
		return
	}

	if s.cfg.ReadyzCheckDaemons {
		probeCtx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()

		if s.cfg.SubmissionHost != "" {
			if err := probeSMTPBanner(probeCtx, s.cfg.SubmissionHost); err != nil {
				s.jsonError(w, http.StatusServiceUnavailable, "Postfix submission not ready: "+err.Error())
				return
			}
		}
		if s.cfg.OpenDKIMAddr != "" {
			if err := probeTCP(probeCtx, s.cfg.OpenDKIMAddr); err != nil {
				s.jsonError(w, http.StatusServiceUnavailable, "OpenDKIM milter not ready: "+err.Error())
				return
			}
		}
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(map[string]string{
		"status": "ready",
	})
}

// probeSMTPBanner checks SMTP availability cleanly (reads 220 banner and sends QUIT)
// to avoid noisy "lost connection after CONNECT" log lines in Postfix.
func probeSMTPBanner(ctx context.Context, addr string) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	defer conn.Close()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}

	br := bufio.NewReader(conn)
	line, err := br.ReadString('\n')
	if err != nil {
		return fmt.Errorf("failed reading SMTP banner: %w", err)
	}
	if !strings.HasPrefix(line, "220") {
		return fmt.Errorf("unexpected SMTP banner: %s", strings.TrimSpace(line))
	}
	_, _ = conn.Write([]byte("QUIT\r\n"))
	return nil
}

func probeTCP(ctx context.Context, addr string) error {
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return err
	}
	return conn.Close()
}

func (s *Server) jsonError(w http.ResponseWriter, code int, message string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(ErrorResponse{Error: message})
}

func generateMessageID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return fmt.Sprintf("msg_%x_%s", time.Now().UTC().UnixMilli(), hex.EncodeToString(b[:]))
}

func parseStrictAddress(raw string) (*mail.Address, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, fmt.Errorf("address is required")
	}
	if containsHeaderControl(trimmed) {
		return nil, fmt.Errorf("address must not contain CR, LF, or NUL characters")
	}
	addr, err := mail.ParseAddress(trimmed)
	if err != nil {
		return nil, err
	}
	if containsHeaderControl(addr.Address) || containsHeaderControl(addr.Name) {
		return nil, fmt.Errorf("parsed address contains forbidden control characters")
	}
	at := strings.LastIndex(addr.Address, "@")
	if at <= 0 || at == len(addr.Address)-1 {
		return nil, fmt.Errorf("missing local or domain part")
	}
	if strings.ContainsAny(addr.Address, " \t<>") {
		return nil, fmt.Errorf("address contains invalid characters")
	}
	return addr, nil
}

func containsHeaderControl(s string) bool {
	return strings.ContainsAny(s, "\r\n\x00")
}

func isValidHeaderName(name string) bool {
	if name == "" {
		return false
	}
	// RFC 5322 ftext: printable US-ASCII characters (33..126) except ':' (58)
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c < 33 || c > 126 || c == ':' {
			return false
		}
	}
	return true
}

func isValidMessageID(v string) bool {
	trimmed := strings.TrimSpace(v)
	if len(trimmed) < 5 || !strings.HasPrefix(trimmed, "<") || !strings.HasSuffix(trimmed, ">") {
		return false
	}
	inner := trimmed[1 : len(trimmed)-1]
	if strings.ContainsAny(inner, " \t\r\n\x00<>") {
		return false
	}
	at := strings.IndexByte(inner, '@')
	return at > 0 && at < len(inner)-1 && strings.LastIndexByte(inner, '@') == at
}

func validateCustomHeaders(raw map[string]string) (map[string]string, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	out := make(map[string]string, len(raw))
	for k, v := range raw {
		if !isValidHeaderName(k) {
			return nil, fmt.Errorf("invalid header name %q: must conform to RFC 5322 field-name", k)
		}
		if containsHeaderControl(v) {
			return nil, fmt.Errorf("header %q value must not contain CR, LF, or NUL characters", k)
		}
		lower := strings.ToLower(k)
		if _, blocked := protectedHeaders[lower]; blocked {
			return nil, fmt.Errorf("header %q is protected and cannot be overridden", k)
		}
		if lower == "message-id" {
			if !isValidMessageID(v) {
				return nil, fmt.Errorf("invalid Message-ID header format; expected <id@domain>")
			}
			out["Message-ID"] = strings.TrimSpace(v)
			continue
		}
		canon := textproto.CanonicalMIMEHeaderKey(k)
		out[canon] = v
	}
	return out, nil
}

func estimateMIMESize(req *SendRequest, headers map[string]string, htmlBody, textBody string) int64 {
	// Base headers and multipart boundary overhead
	var est int64 = 1024
	est += int64(len(req.From) + len(req.FromName) + len(req.Subject))
	for k, v := range headers {
		est += int64(len(k) + len(v) + 4)
	}
	est += estimateQPBytes(textBody)
	est += estimateQPBytes(htmlBody)
	return est
}

func estimateQPBytes(s string) int64 {
	if len(s) == 0 {
		return 0
	}
	var n int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c == '=' || c > 126 || (c < 32 && c != '\r' && c != '\n' && c != '\t') {
			n += 3
		} else {
			n++
		}
	}
	n += (n / 73) * 3
	return n
}

func extractRecipients(raw interface{}) ([]string, error) {
	switch v := raw.(type) {
	case string:
		trimmed := strings.TrimSpace(v)
		if trimmed == "" {
			return nil, fmt.Errorf("empty recipient")
		}
		return []string{trimmed}, nil
	case []interface{}:
		out := make([]string, 0, len(v))
		for _, item := range v {
			s, ok := item.(string)
			if !ok {
				return nil, fmt.Errorf("recipient list must contain only strings")
			}
			trimmed := strings.TrimSpace(s)
			if trimmed == "" {
				return nil, fmt.Errorf("recipient list contains empty entry")
			}
			out = append(out, trimmed)
		}
		return out, nil
	case []string:
		out := make([]string, 0, len(v))
		for _, item := range v {
			trimmed := strings.TrimSpace(item)
			if trimmed == "" {
				return nil, fmt.Errorf("recipient list contains empty entry")
			}
			out = append(out, trimmed)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("invalid recipient type")
	}
}
