package dispatcher

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/mail"
	"net/smtp"
	"net/textproto"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/dropin-labs/drop-relay/internal/buffer"
	"github.com/dropin-labs/drop-relay/internal/config"
	"github.com/dropin-labs/drop-relay/internal/metrics"
)

const (
	defaultDispatcherConcurrency = 6
	defaultSMTPTimeout           = 30 * time.Second
	defaultSessionMaxLife        = 5 * time.Minute
	defaultSessionIdleTTL        = 30 * time.Second
	defaultSessionMaxMsgs        = 100
	defaultSessionNoopAfter      = 10 * time.Second
)

// smtpSession holds a single worker's reusable SMTP connection and underlying net.Conn
// so strict per-transaction deadlines remain enforceable across STARTTLS upgrades.
type smtpSession struct {
	client    *smtp.Client
	rawConn   net.Conn
	createdAt time.Time
	lastUsed  time.Time
	msgCount  int
}

// Dispatcher processes spooled messages from the buffer and delivers them to the submission port.
type Dispatcher struct {
	cfg              *config.Config
	buffer           buffer.Buffer
	concurrency      int
	smtpTimeout      time.Duration
	sessionMaxLife   time.Duration
	sessionIdleTTL   time.Duration
	sessionMaxMsgs   int
	sessionNoopAfter time.Duration

	wg          sync.WaitGroup
	ctx         context.Context
	cancel      context.CancelFunc
	abortCtx    context.Context
	abortCancel context.CancelFunc
}

// NewDispatcher initializes the background delivery worker pool.
func NewDispatcher(cfg *config.Config, buf buffer.Buffer, concurrency int) *Dispatcher {
	if concurrency <= 0 {
		if cfg != nil && cfg.DispatcherConcurrency > 0 {
			concurrency = cfg.DispatcherConcurrency
		} else {
			concurrency = defaultDispatcherConcurrency
		}
	}
	timeout := defaultSMTPTimeout
	if cfg != nil && cfg.SMTPTimeout > 0 {
		timeout = cfg.SMTPTimeout
	}
	ctx, cancel := context.WithCancel(context.Background())
	abortCtx, abortCancel := context.WithCancel(context.Background())
	return &Dispatcher{
		cfg:              cfg,
		buffer:           buf,
		concurrency:      concurrency,
		smtpTimeout:      timeout,
		sessionMaxLife:   defaultSessionMaxLife,
		sessionIdleTTL:   defaultSessionIdleTTL,
		sessionMaxMsgs:   defaultSessionMaxMsgs,
		sessionNoopAfter: defaultSessionNoopAfter,
		ctx:              ctx,
		cancel:           cancel,
		abortCtx:         abortCtx,
		abortCancel:      abortCancel,
	}
}

// Start begins processing messages concurrently in background goroutines.
func (d *Dispatcher) Start() {
	for i := 0; i < d.concurrency; i++ {
		d.wg.Add(1)
		go d.worker(i)
	}
}

// Wait blocks until all workers exit or the timeout expires.
func (d *Dispatcher) Wait(timeout time.Duration) bool {
	done := make(chan struct{})
	go func() {
		d.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return true
	case <-time.After(timeout):
		return false
	}
}

// Stop signals workers to stop dequeuing new messages, allows active in-flight
// SMTP transactions to finish cleanly within the grace period, and forcibly aborts
// any wedged sockets only if the drain budget expires.
func (d *Dispatcher) Stop(timeout time.Duration) {
	d.cancel()
	if timeout <= 0 {
		d.abortCancel()
		return
	}

	drainTimeout := timeout
	var forceBudget time.Duration
	if timeout > 2*time.Second {
		forceBudget = 2 * time.Second
		drainTimeout = timeout - forceBudget
	} else if timeout > 200*time.Millisecond {
		forceBudget = 200 * time.Millisecond
		drainTimeout = timeout - forceBudget
	}

	if d.Wait(drainTimeout) {
		d.abortCancel()
		return
	}
	d.abortCancel()
	if forceBudget > 0 {
		d.Wait(forceBudget)
	}
}

func (d *Dispatcher) worker(_ int) {
	defer d.wg.Done()

	var sess *smtpSession
	defer func() {
		d.closeSession(sess)
	}()

	for {
		select {
		case <-d.ctx.Done():
			return
		default:
		}

		// When holding an open pooled SMTP session, bound Dequeue by remaining idle TTL
		// so idle workers send a clean QUIT and release Postfix smtpd slots instead of
		// pinning connections until Postfix's 5m smtpd_timeout fires.
		dequeueCtx := d.ctx
		var cancelDequeue context.CancelFunc
		var idleBound bool
		if sess != nil {
			remaining := d.sessionIdleTTL - time.Since(sess.lastUsed)
			if remaining <= 0 {
				d.closeSession(sess)
				sess = nil
			} else {
				dequeueCtx, cancelDequeue = context.WithTimeout(d.ctx, remaining)
				idleBound = true
			}
		}

		msg, err := d.buffer.Dequeue(dequeueCtx)
		idleExpired := idleBound && dequeueCtx.Err() == context.DeadlineExceeded && d.ctx.Err() == nil
		if cancelDequeue != nil {
			cancelDequeue()
		}

		if err != nil {
			if d.ctx.Err() != nil || errors.Is(err, buffer.ErrBufferClosed) {
				return
			}
			if idleExpired {
				d.closeSession(sess)
				sess = nil
				continue
			}
			// Idle or transient dequeue error: avoid holding stale connections indefinitely
			if sess != nil && time.Since(sess.lastUsed) >= d.sessionIdleTTL {
				d.closeSession(sess)
				sess = nil
			}
			select {
			case <-d.ctx.Done():
				return
			case <-time.After(50 * time.Millisecond):
			}
			continue
		}

		if msg == nil {
			continue
		}

		// Safeguard against slightly early dequeued scheduled messages (jitter <= 200ms).
		// Never Ack prematurely before durable re-enqueue.
		if !msg.SendAt.IsZero() && time.Now().UTC().Before(msg.SendAt) {
			delay := time.Until(msg.SendAt)
			if delay > 0 && delay <= 200*time.Millisecond {
				select {
				case <-d.ctx.Done():
					return
				case <-time.After(delay):
				}
			} else if delay > 200*time.Millisecond {
				_ = d.buffer.Nack(context.Background(), msg.ReceiptID(), fmt.Errorf("scheduled delivery not yet due (%s remaining)", delay))
				continue
			}
		}

		start := time.Now()
		var deliverErr error
		sess, deliverErr = d.deliverWithSession(sess, msg)
		duration := time.Since(start)
		metrics.DeliveryDuration.Observe(duration.Seconds())

		if deliverErr != nil {
			code, permanent := classifySMTPError(deliverErr)
			reason := "smtp_transient"
			nackErr := deliverErr
			if permanent {
				reason = "smtp_permanent"
				nackErr = buffer.MarkPermanent(deliverErr)
			}
			metrics.DeliveryFailuresTotal.WithLabelValues(reason).Inc()
			log.Printf("[ERROR] SMTP delivery failed: msg_id=%s attempt=%d permanent=%t smtp_code=%d latency_ms=%d err=%v",
				msg.ID, msg.Attempts+1, permanent, code, duration.Milliseconds(), deliverErr)

			if err := d.buffer.Nack(context.Background(), msg.ReceiptID(), nackErr); err != nil && !errors.Is(err, buffer.ErrPermanent) {
				log.Printf("[WARN] Buffer Nack returned error for msg_id=%s: %v", msg.ID, err)
			}
		} else {
			metrics.DeliveredTotal.WithLabelValues("sent").Inc()
			if err := d.buffer.Ack(context.Background(), msg.ReceiptID()); err != nil {
				log.Printf("[WARN] Buffer Ack returned error for msg_id=%s: %v", msg.ID, err)
			}
		}
	}
}

func (d *Dispatcher) deliverWithSession(sess *smtpSession, msg *buffer.Message) (*smtpSession, error) {
	rawBytes := msg.Raw
	if len(rawBytes) == 0 {
		var err error
		rawBytes, err = d.buildMIMEMessage(msg)
		if err != nil {
			return sess, buffer.MarkPermanent(fmt.Errorf("failed to build MIME payload: %w", err))
		}
	}

	reused := false
	if sess != nil {
		if d.isSessionReusable(sess) {
			reused = true
		} else {
			d.closeSession(sess)
			sess = nil
		}
	}

	if sess == nil {
		var err error
		sess, err = d.dialSession()
		if err != nil {
			return nil, err
		}
	}

	err := d.sendOnSession(sess, msg, rawBytes)
	if err == nil {
		return sess, nil
	}

	// Always destroy a session after any transaction error so dirty SMTP state is never reused.
	d.closeSession(sess)
	sess = nil

	// If a reused idle session died (e.g., server closed idle worker) and this is NOT an SMTP
	// protocol rejection, transparently retry once on a fresh connection.
	if reused && !isSMTPProtocolError(err) && d.ctx.Err() == nil {
		freshSess, dialErr := d.dialSession()
		if dialErr != nil {
			return nil, dialErr
		}
		if retryErr := d.sendOnSession(freshSess, msg, rawBytes); retryErr != nil {
			d.closeSession(freshSess)
			return nil, retryErr
		}
		return freshSess, nil
	}

	return nil, err
}

func (d *Dispatcher) isSessionReusable(sess *smtpSession) bool {
	if sess == nil || sess.client == nil || sess.rawConn == nil {
		return false
	}
	now := time.Now()
	if sess.msgCount >= d.sessionMaxMsgs {
		return false
	}
	if now.Sub(sess.createdAt) >= d.sessionMaxLife {
		return false
	}
	if now.Sub(sess.lastUsed) >= d.sessionIdleTTL {
		return false
	}
	if now.Sub(sess.lastUsed) >= d.sessionNoopAfter {
		probeTimeout := 5 * time.Second
		if d.smtpTimeout < probeTimeout {
			probeTimeout = d.smtpTimeout
		}
		_ = sess.rawConn.SetDeadline(now.Add(probeTimeout))
		err := sess.client.Noop()
		_ = sess.rawConn.SetDeadline(time.Time{})
		if err != nil {
			return false
		}
	}
	return true
}

func (d *Dispatcher) dialSession() (*smtpSession, error) {
	host, _, err := net.SplitHostPort(d.cfg.SubmissionHost)
	if err != nil {
		host = d.cfg.SubmissionHost
	}

	txCtx, txCancel := context.WithTimeout(d.ctx, d.smtpTimeout)
	defer txCancel()

	dialer := &net.Dialer{Timeout: d.smtpTimeout}
	rawConn, err := dialer.DialContext(txCtx, "tcp", d.cfg.SubmissionHost)
	if err != nil {
		return nil, fmt.Errorf("failed to connect to submission host %s: %w", d.cfg.SubmissionHost, err)
	}

	deadline := time.Now().Add(d.smtpTimeout)
	_ = rawConn.SetDeadline(deadline)

	// Abort hung handshake immediately if dispatcher context is cancelled.
	stopCancel := context.AfterFunc(d.ctx, func() {
		_ = rawConn.SetDeadline(time.Now())
		_ = rawConn.Close()
	})
	defer stopCancel()

	client, err := smtp.NewClient(rawConn, host)
	if err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("failed to create SMTP client: %w", err)
	}

	heloHost := strings.TrimSpace(d.cfg.Hostname)
	if heloHost == "" {
		heloHost = "localhost"
	}
	if err := client.Hello(heloHost); err != nil {
		_ = rawConn.Close()
		return nil, fmt.Errorf("EHLO %s rejected: %w", heloHost, err)
	}

	// Opportunistic or Enforced STARTTLS
	if ok, _ := client.Extension("STARTTLS"); ok {
		tlsConfig := &tls.Config{
			ServerName:         host,
			MinVersion:         tls.VersionTLS12,
			InsecureSkipVerify: d.shouldSkipTLSVerify(host),
		}
		if err = client.StartTLS(tlsConfig); err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("failed STARTTLS negotiation: %w", err)
		}
	}

	// Cyrus SASL Authentication if configured and advertised
	if d.cfg.SMTPUser != "" && d.cfg.SMTPPass != "" {
		if ok, _ := client.Extension("AUTH"); ok {
			auth := smtp.PlainAuth("", d.cfg.SMTPUser, d.cfg.SMTPPass, host)
			if err = client.Auth(auth); err != nil {
				_ = rawConn.Close()
				return nil, fmt.Errorf("SASL authentication rejected for %s: %w", d.cfg.SMTPUser, err)
			}
		}
	}

	_ = rawConn.SetDeadline(time.Time{})
	now := time.Now()
	return &smtpSession{
		client:    client,
		rawConn:   rawConn,
		createdAt: now,
		lastUsed:  now,
		msgCount:  0,
	}, nil
}

func (d *Dispatcher) sendOnSession(sess *smtpSession, msg *buffer.Message, rawBytes []byte) error {
	_ = sess.rawConn.SetDeadline(time.Now().Add(d.smtpTimeout))

	// Unblock wedged network I/O only when force-abort fires after the graceful drain window.
	stopCancel := context.AfterFunc(d.abortCtx, func() {
		_ = sess.rawConn.SetDeadline(time.Now())
		_ = sess.rawConn.Close()
	})
	defer stopCancel()

	if err := sess.client.Mail(msg.From); err != nil {
		return fmt.Errorf("MAIL FROM <%s> rejected: %w", msg.From, err)
	}

	allRecipients := deduplicateRecipients(msg.To, msg.Cc, msg.Bcc)
	for _, rcpt := range allRecipients {
		if err := sess.client.Rcpt(rcpt); err != nil {
			return fmt.Errorf("RCPT TO <%s> rejected: %w", rcpt, err)
		}
	}

	w, err := sess.client.Data()
	if err != nil {
		return fmt.Errorf("DATA command rejected: %w", err)
	}

	if _, err = w.Write(rawBytes); err != nil {
		_ = w.Close()
		return fmt.Errorf("failed writing message payload: %w", err)
	}

	if err = w.Close(); err != nil {
		return fmt.Errorf("DATA finalization rejected: %w", err)
	}

	_ = sess.rawConn.SetDeadline(time.Time{})
	sess.msgCount++
	sess.lastUsed = time.Now()
	return nil
}

func (d *Dispatcher) closeSession(sess *smtpSession) {
	if sess == nil {
		return
	}
	if sess.rawConn != nil {
		// Short deadline prevents Quit() from hanging on half-open sockets.
		_ = sess.rawConn.SetDeadline(time.Now().Add(2 * time.Second))
	}
	if sess.client != nil {
		_ = sess.client.Quit()
	}
	if sess.rawConn != nil {
		_ = sess.rawConn.Close()
	}
}

func (d *Dispatcher) shouldSkipTLSVerify(host string) bool {
	if d.cfg != nil && d.cfg.SubmissionTLSInsecureSet {
		return d.cfg.SubmissionTLSInsecure
	}
	return isLoopbackHost(host)
}

func isLoopbackHost(host string) bool {
	h := strings.Trim(strings.ToLower(strings.TrimSpace(host)), "[]")
	if h == "localhost" {
		return true
	}
	if ip := net.ParseIP(h); ip != nil {
		return ip.IsLoopback()
	}
	return false
}

func isSMTPProtocolError(err error) bool {
	var tpErr *textproto.Error
	return errors.As(err, &tpErr)
}

// classifySMTPError extracts SMTP response code and classifies 5xx responses as permanent.
func classifySMTPError(err error) (code int, permanent bool) {
	if buffer.IsPermanent(err) {
		return 0, true
	}
	var tpErr *textproto.Error
	if errors.As(err, &tpErr) {
		if tpErr.Code >= 500 && tpErr.Code <= 599 {
			return tpErr.Code, true
		}
		return tpErr.Code, false
	}
	return 0, false
}

func (d *Dispatcher) buildMIMEMessage(msg *buffer.Message) ([]byte, error) {
	var buf bytes.Buffer

	// Format From header safely via net/mail (handles quotes, backslashes, and RFC 2047)
	cleanFrom := stripHeaderControls(strings.TrimSpace(msg.From))
	fromHeader := cleanFrom
	if msg.FromName != "" {
		cleanName := stripHeaderControls(strings.TrimSpace(msg.FromName))
		if cleanName != "" {
			fromHeader = (&mail.Address{Name: cleanName, Address: cleanFrom}).String()
		}
	}

	headers := make(map[string]string)
	for k, v := range msg.Headers {
		if !isValidMIMEHeaderName(k) {
			continue
		}
		lower := strings.ToLower(k)
		if isProtectedHeader(lower) {
			continue
		}
		cleanVal := stripHeaderControls(v)
		if lower == "message-id" {
			headers["Message-ID"] = cleanVal
			continue
		}
		headers[textproto.CanonicalMIMEHeaderKey(k)] = cleanVal
	}

	headers["From"] = fromHeader
	headers["To"] = stripHeaderControls(strings.Join(msg.To, ", "))
	if len(msg.Cc) > 0 {
		headers["Cc"] = stripHeaderControls(strings.Join(msg.Cc, ", "))
	}
	headers["Subject"] = encodeHeaderWord(stripHeaderControls(msg.Subject))
	headers["Date"] = time.Now().UTC().Format(time.RFC1123Z)
	if _, ok := headers["Message-ID"]; !ok {
		headers["Message-ID"] = fmt.Sprintf("<%s@%s>", stripHeaderControls(msg.ID), stripHeaderControls(d.cfg.Domain))
	}
	headers["MIME-Version"] = "1.0"

	// Multipart Alternative if both HTML and Text exist
	if msg.HTML != "" && msg.Text != "" {
		mpWriter := multipart.NewWriter(&buf)
		headers["Content-Type"] = fmt.Sprintf("multipart/alternative; boundary=\"%s\"", mpWriter.Boundary())

		writeSortedHeaders(&buf, headers)
		buf.WriteString("\r\n")

		// Text Part (Quoted-Printable for robust non-ASCII & line wrapping)
		textHeader := make(textproto.MIMEHeader)
		textHeader.Set("Content-Type", "text/plain; charset=UTF-8")
		textHeader.Set("Content-Transfer-Encoding", "quoted-printable")
		partText, err := mpWriter.CreatePart(textHeader)
		if err != nil {
			return nil, err
		}
		if _, err := partText.Write(encodeQuotedPrintable(msg.Text)); err != nil {
			return nil, err
		}

		// HTML Part (Quoted-Printable for robust non-ASCII & line wrapping)
		htmlHeader := make(textproto.MIMEHeader)
		htmlHeader.Set("Content-Type", "text/html; charset=UTF-8")
		htmlHeader.Set("Content-Transfer-Encoding", "quoted-printable")
		partHTML, err := mpWriter.CreatePart(htmlHeader)
		if err != nil {
			return nil, err
		}
		if _, err := partHTML.Write(encodeQuotedPrintable(msg.HTML)); err != nil {
			return nil, err
		}

		if err := mpWriter.Close(); err != nil {
			return nil, err
		}
		return buf.Bytes(), nil
	}

	// Single-part HTML
	if msg.HTML != "" {
		headers["Content-Type"] = "text/html; charset=UTF-8"
		headers["Content-Transfer-Encoding"] = "quoted-printable"
		writeSortedHeaders(&buf, headers)
		buf.WriteString("\r\n")
		buf.Write(encodeQuotedPrintable(msg.HTML))
		return buf.Bytes(), nil
	}

	// Single-part Plain Text
	headers["Content-Type"] = "text/plain; charset=UTF-8"
	headers["Content-Transfer-Encoding"] = "quoted-printable"
	writeSortedHeaders(&buf, headers)
	buf.WriteString("\r\n")
	buf.Write(encodeQuotedPrintable(msg.Text))
	return buf.Bytes(), nil
}

func writeSortedHeaders(buf *bytes.Buffer, headers map[string]string) {
	keys := make([]string, 0, len(headers))
	for k := range headers {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		buf.WriteString(k)
		buf.WriteString(": ")
		buf.WriteString(headers[k])
		buf.WriteString("\r\n")
	}
}

func deduplicateRecipients(groups ...[]string) []string {
	seen := make(map[string]struct{})
	var out []string
	for _, grp := range groups {
		for _, r := range grp {
			trimmed := strings.TrimSpace(r)
			if trimmed == "" {
				continue
			}
			key := strings.ToLower(trimmed)
			if _, ok := seen[key]; ok {
				continue
			}
			seen[key] = struct{}{}
			out = append(out, trimmed)
		}
	}
	return out
}

func stripHeaderControls(s string) string {
	return strings.Map(func(r rune) rune {
		if r == '\r' || r == '\n' || r == 0 {
			return -1
		}
		return r
	}, s)
}

func isValidMIMEHeaderName(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if c < 33 || c > 126 || c == ':' {
			return false
		}
	}
	return true
}

func isProtectedHeader(lower string) bool {
	switch lower {
	case "from", "to", "cc", "bcc", "date", "mime-version",
		"content-type", "content-transfer-encoding",
		"dkim-signature", "received", "return-path", "sender":
		return true
	default:
		return false
	}
}

// encodeHeaderWord encodes a header string using RFC 2047 Q-Encoding if it contains non-ASCII or control runes.
func encodeHeaderWord(s string) string {
	s = stripHeaderControls(s)
	if isPrintableASCII(s) {
		return s
	}
	return mime.QEncoding.Encode("utf-8", s)
}

// isPrintableASCII returns true if all bytes in s are printable 7-bit US-ASCII (0x20..0x7E) or tab.
func isPrintableASCII(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c < 0x20 && c != '\t') || c > 0x7E {
			return false
		}
	}
	return true
}

// encodeQuotedPrintable encodes string payload into quoted-printable bytes conforming to RFC 2045/5322.
func encodeQuotedPrintable(s string) []byte {
	var buf bytes.Buffer
	qp := quotedprintable.NewWriter(&buf)
	_, _ = qp.Write([]byte(s))
	_ = qp.Close()
	return buf.Bytes()
}
