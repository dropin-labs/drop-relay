package dispatcher

import (
	"bufio"
	"bytes"
	"context"
	"mime"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dropin-labs/drop-relay/internal/buffer"
	"github.com/dropin-labs/drop-relay/internal/config"
)

func TestBuildMIMEMessage_ASCII(t *testing.T) {
	d := &Dispatcher{cfg: &config.Config{Domain: "example.com"}}
	msg := &buffer.Message{
		ID:       "msg_123",
		From:     "sender@example.com",
		FromName: "Alice Sender",
		To:       []string{"recipient@example.com"},
		Subject:  "Standard ASCII Subject",
		Text:     "Hello world, plain ASCII text.",
		HTML:     "<p>Hello world, plain ASCII text.</p>",
	}

	raw, err := d.buildMIMEMessage(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	content := string(raw)
	if !strings.Contains(content, "Subject: Standard ASCII Subject\r\n") {
		t.Errorf("expected clean ASCII subject, got:\n%s", content)
	}
	if !strings.Contains(content, `From: "Alice Sender" <sender@example.com>`) {
		t.Errorf("expected clean ASCII from header, got:\n%s", content)
	}
	if !strings.Contains(content, "Content-Transfer-Encoding: quoted-printable") {
		t.Errorf("expected quoted-printable transfer encoding, got:\n%s", content)
	}
}

func TestBuildMIMEMessage_UnicodeAndEmojis(t *testing.T) {
	d := &Dispatcher{cfg: &config.Config{Domain: "example.com"}}
	msg := &buffer.Message{
		ID:       "msg_unicode",
		From:     "ops@example.rw",
		FromName: "Équipe Développeur 🚀",
		To:       []string{"client@target.rw"},
		Subject:  "Muraho neza! Rendez-vous à 15h 🚀",
		Text:     "Muraho! Ibi ni ubutumwa burimo inyuguti zidasanzwe: é, è, à, î, cyangwa ubutumwa bw'ikinyarwanda.",
		HTML:     "<p>Muraho! Ibi ni ubutumwa burimo inyuguti zidasanzwe: <strong>é, è, à, î</strong> 🚀.</p>",
	}

	raw, err := d.buildMIMEMessage(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	content := string(raw)

	// Verify RFC 2047 Q-Encoding in Subject
	if !strings.Contains(content, "Subject: =?utf-8?q?") && !strings.Contains(content, "Subject: =?utf-8?Q?") {
		t.Errorf("expected RFC 2047 Q-encoded subject, got:\n%s", content)
	}

	// Verify From header RFC 2047 encoding for non-ASCII display name
	if !strings.Contains(content, "=?utf-8?q?") && !strings.Contains(content, "=?utf-8?Q?") {
		t.Errorf("expected RFC 2047 encoded From header, got:\n%s", content)
	}

	// Verify Quoted-Printable encoding in body
	if !strings.Contains(content, "Content-Transfer-Encoding: quoted-printable") {
		t.Errorf("expected quoted-printable transfer encoding")
	}

	// Decode the Subject to ensure it preserves the exact original string
	var subjectLine string
	for _, line := range strings.Split(content, "\r\n") {
		if strings.HasPrefix(line, "Subject: ") {
			subjectLine = strings.TrimPrefix(line, "Subject: ")
			break
		}
	}

	dec := new(mime.WordDecoder)
	decodedSubject, err := dec.DecodeHeader(subjectLine)
	if err != nil {
		t.Fatalf("failed decoding subject header '%s': %v", subjectLine, err)
	}

	if decodedSubject != msg.Subject {
		t.Errorf("decoded subject mismatch.\nGot:  %s\nWant: %s", decodedSubject, msg.Subject)
	}
}

func TestBuildMIMEMessage_SinglePartQuotedPrintable(t *testing.T) {
	d := &Dispatcher{cfg: &config.Config{Domain: "example.com"}}
	msg := &buffer.Message{
		ID:      "msg_single",
		From:    "sender@example.com",
		To:      []string{"recipient@example.com"},
		Subject: "Single Part Test",
		Text:    "Ceci est un test avec des caractères accentués: café, été, naïve.",
	}

	raw, err := d.buildMIMEMessage(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	content := string(raw)
	if !strings.Contains(content, "Content-Transfer-Encoding: quoted-printable") {
		t.Errorf("expected quoted-printable in single part text")
	}
	// Quoted-printable encodes é as =C3=A9
	if !bytes.Contains(raw, []byte("=C3=A9")) {
		t.Errorf("expected quoted-printable representation =C3=A9 in payload:\n%s", content)
	}
}

func TestBuildMIMEMessage_HardeningAndFromEscaping(t *testing.T) {
	d := &Dispatcher{cfg: &config.Config{Domain: "example.com"}}
	msg := &buffer.Message{
		ID:       "msg_safe_1",
		From:     "sender@example.com",
		FromName: `Ops \ "Team"` + "\r\nX-Evil: 1",
		To:       []string{"alice@example.com"},
		Subject:  "Clean\r\nBcc: leak@evil.com",
		Text:     "Hello",
		Headers: map[string]string{
			"from":         "spoof@evil.com",
			"bcc":          "leak@evil.com",
			"content-type": "text/evil",
			"x-custom":     "ok\r\nX-Injected: bad",
		},
	}

	raw, err := d.buildMIMEMessage(msg)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	content := string(raw)
	if strings.Contains(content, "spoof@evil.com") || strings.Contains(content, "\r\nBcc:") || strings.Contains(content, "\r\nX-Injected:") || strings.Contains(content, "\r\nX-Evil:") {
		t.Fatalf("header injection or protected header spoofing leaked into MIME output:\n%s", content)
	}
	if !strings.Contains(content, "X-Custom: okX-Injected: bad\r\n") {
		t.Fatalf("expected sanitized canonical X-Custom header, got:\n%s", content)
	}
	// Backslash + quotes in FromName must be RFC 5322 escaped by net/mail.Address
	if !strings.Contains(content, `From: "Ops \\ \"Team\"X-Evil: 1" <sender@example.com>`) {
		t.Fatalf("expected properly escaped From display name, got:\n%s", content)
	}
}

func TestDeduplicateRecipients(t *testing.T) {
	got := deduplicateRecipients(
		[]string{"Alice@Example.com", "bob@example.com"},
		[]string{"alice@example.com", "carol@example.com"},
		[]string{"BOB@example.com", " "},
	)
	if len(got) != 3 {
		t.Fatalf("expected 3 unique recipients, got %v", got)
	}
}

type mockSMTPServer struct {
	ln       net.Listener
	conns    atomic.Int32
	msgs     atomic.Int32
	quits    atomic.Int32
	heloSeen sync.Map
	mu       sync.Mutex
	rcptResp func(attempt int) string
	attempt  int
	hang     bool
	wg       sync.WaitGroup
}

func startMockSMTPServer(t *testing.T, hang bool, rcptResp func(attempt int) string) *mockSMTPServer {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("failed listening mock SMTP: %v", err)
	}
	s := &mockSMTPServer{
		ln:       ln,
		rcptResp: rcptResp,
		hang:     hang,
	}
	s.wg.Add(1)
	go s.serve()
	t.Cleanup(func() {
		_ = ln.Close()
		s.wg.Wait()
	})
	return s
}

func (s *mockSMTPServer) serve() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		s.conns.Add(1)
		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer c.Close()
			if s.hang {
				// Hold socket open without sending banner until closed by client timeout/cancel
				buf := make([]byte, 16)
				_, _ = c.Read(buf)
				return
			}
			s.handleConn(c)
		}(conn)
	}
}

func (s *mockSMTPServer) handleConn(c net.Conn) {
	rw := bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c))
	writeLine := func(line string) error {
		_, err := rw.WriteString(line + "\r\n")
		if err != nil {
			return err
		}
		return rw.Flush()
	}

	if err := writeLine("220 mock.local ESMTP ready"); err != nil {
		return
	}
	for {
		line, err := rw.ReadString('\n')
		if err != nil {
			return
		}
		trimmed := strings.TrimRight(line, "\r\n")
		upper := strings.ToUpper(trimmed)
		switch {
		case strings.HasPrefix(upper, "EHLO "):
			s.heloSeen.Store(strings.TrimSpace(trimmed[5:]), true)
			_ = writeLine("250-mock.local")
			_ = writeLine("250 PIPELINING")
		case strings.HasPrefix(upper, "HELO "):
			s.heloSeen.Store(strings.TrimSpace(trimmed[5:]), true)
			_ = writeLine("250 mock.local")
		case strings.HasPrefix(upper, "NOOP"):
			_ = writeLine("250 OK")
		case strings.HasPrefix(upper, "RSET"):
			_ = writeLine("250 OK")
		case strings.HasPrefix(upper, "MAIL FROM:"):
			_ = writeLine("250 OK")
		case strings.HasPrefix(upper, "RCPT TO:"):
			s.mu.Lock()
			s.attempt++
			att := s.attempt
			s.mu.Unlock()
			if s.rcptResp != nil {
				_ = writeLine(s.rcptResp(att))
			} else {
				_ = writeLine("250 OK")
			}
		case upper == "DATA":
			_ = writeLine("354 End data with <CR><LF>.<CR><LF>")
			for {
				dl, err := rw.ReadString('\n')
				if err != nil {
					return
				}
				if dl == ".\r\n" || dl == ".\n" {
					break
				}
			}
			s.msgs.Add(1)
			_ = writeLine("250 OK queued")
		case upper == "QUIT":
			s.quits.Add(1)
			_ = writeLine("221 Bye")
			return
		default:
			_ = writeLine("502 Command not implemented")
		}
	}
}

func TestDispatcher_PersistentConnectionReuseAndHello(t *testing.T) {
	srv := startMockSMTPServer(t, false, nil)
	buf := buffer.NewMemoryBuffer(32)
	defer buf.Close()

	cfg := &config.Config{
		Domain:                "example.com",
		Hostname:              "mail.example.com",
		SubmissionHost:        srv.ln.Addr().String(),
		DispatcherConcurrency: 1,
		SMTPTimeout:           5 * time.Second,
	}

	disp := NewDispatcher(cfg, buf, 1)
	disp.Start()
	defer disp.Stop(2 * time.Second)

	for i := 0; i < 5; i++ {
		if err := buf.Enqueue(context.Background(), &buffer.Message{
			ID:      "reuse_" + string(rune('a'+i)),
			From:    "sender@example.com",
			To:      []string{"rcpt@example.com"},
			Subject: "Reuse Test",
			Text:    "Hello",
		}); err != nil {
			t.Fatalf("Enqueue %d: %v", i, err)
		}
	}

	deadline := time.Now().Add(3 * time.Second)
	for srv.msgs.Load() < 5 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.msgs.Load() != 5 {
		t.Fatalf("expected 5 delivered messages, got %d", srv.msgs.Load())
	}
	if srv.conns.Load() != 1 {
		t.Fatalf("expected 1 reused TCP connection across 5 messages, got %d", srv.conns.Load())
	}
	if _, ok := srv.heloSeen.Load("mail.example.com"); !ok {
		t.Fatalf("expected EHLO mail.example.com to be sent")
	}
}

func TestDispatcher_SocketDeadlineAbortsHungServer(t *testing.T) {
	srv := startMockSMTPServer(t, true, nil)
	buf := buffer.NewMemoryBuffer(10)
	defer buf.Close()

	cfg := &config.Config{
		Domain:                "example.com",
		Hostname:              "mail.example.com",
		SubmissionHost:        srv.ln.Addr().String(),
		DispatcherConcurrency: 1,
		SMTPTimeout:           150 * time.Millisecond,
	}

	disp := NewDispatcher(cfg, buf, 1)
	start := time.Now()
	_, err := disp.deliverWithSession(nil, &buffer.Message{
		ID:      "hung_1",
		From:    "a@example.com",
		To:      []string{"b@example.com"},
		Subject: "Timeout test",
		Text:    "Body",
	})
	elapsed := time.Since(start)
	if err == nil {
		t.Fatalf("expected timeout error against hung SMTP server")
	}
	if elapsed > 2*time.Second {
		t.Fatalf("expected prompt deadline abort (~150ms), took %v", elapsed)
	}
}

func TestDispatcher_5xxDeadLettersImmediatelyAnd4xxRetries(t *testing.T) {
	// 1. 550 permanent error dead-letters immediately with 0 retries
	tmpDir1 := t.TempDir()
	disk1, err := buffer.NewDiskBufferWithOptions(tmpDir1, buffer.DiskBufferOptions{
		ReadyCapacity: 10, ScheduledCapacity: 10, MaxAttempts: 5,
	})
	if err != nil {
		t.Fatalf("disk1: %v", err)
	}
	defer disk1.Close()

	srv5xx := startMockSMTPServer(t, false, func(_ int) string {
		return "550 5.1.1 User unknown"
	})
	disp1 := NewDispatcher(&config.Config{
		Domain: "example.com", Hostname: "mail.example.com",
		SubmissionHost: srv5xx.ln.Addr().String(), SMTPTimeout: 2 * time.Second,
	}, disk1, 1)
	disp1.Start()
	defer disp1.Stop(2 * time.Second)

	if err := disk1.Enqueue(context.Background(), &buffer.Message{
		ID: "perm_550", From: "a@example.com", To: []string{"bad@example.com"}, Subject: "S", Text: "T",
	}); err != nil {
		t.Fatalf("enqueue perm_550: %v", err)
	}

	dlqPath := filepath.Join(tmpDir1, "spool", "dead-letter", "perm_550.json")
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(dlqPath); err == nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if _, err := os.Stat(dlqPath); err != nil {
		t.Fatalf("expected 550 error to move message immediately to dead-letter: %v", err)
	}
	if srv5xx.conns.Load() != 1 {
		t.Fatalf("expected exactly 1 attempt (no retries) for 550 error, got %d", srv5xx.conns.Load())
	}

	// 2. 421 transient error retries and succeeds on attempt 2
	tmpDir2 := t.TempDir()
	disk2, err := buffer.NewDiskBufferWithOptions(tmpDir2, buffer.DiskBufferOptions{
		ReadyCapacity: 10, ScheduledCapacity: 10, MaxAttempts: 3,
	})
	if err != nil {
		t.Fatalf("disk2: %v", err)
	}
	defer disk2.Close()

	srv4xx := startMockSMTPServer(t, false, func(att int) string {
		if att == 1 {
			return "421 4.7.0 Try again later"
		}
		return "250 OK"
	})
	disp2 := NewDispatcher(&config.Config{
		Domain: "example.com", Hostname: "mail.example.com",
		SubmissionHost: srv4xx.ln.Addr().String(), SMTPTimeout: 2 * time.Second,
	}, disk2, 1)
	disp2.Start()
	defer disp2.Stop(2 * time.Second)

	if err := disk2.Enqueue(context.Background(), &buffer.Message{
		ID: "temp_421", From: "a@example.com", To: []string{"ok@example.com"}, Subject: "S", Text: "T",
	}); err != nil {
		t.Fatalf("enqueue temp_421: %v", err)
	}

	deadline = time.Now().Add(3 * time.Second)
	for srv4xx.msgs.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if srv4xx.msgs.Load() != 1 {
		t.Fatalf("expected transient 421 message to succeed on retry, delivered=%d", srv4xx.msgs.Load())
	}
}

func TestDispatcher_TLSVerifyPolicy(t *testing.T) {
	d := &Dispatcher{cfg: &config.Config{}}
	if !d.shouldSkipTLSVerify("127.0.0.1") || !d.shouldSkipTLSVerify("localhost") || !d.shouldSkipTLSVerify("::1") {
		t.Fatalf("expected loopback hosts to allow self-signed submission cert by default")
	}
	if d.shouldSkipTLSVerify("smtp.remote.example.com") {
		t.Fatalf("expected non-loopback submission host to enforce TLS certificate verification by default")
	}

	d.cfg.SubmissionTLSInsecure = true
	d.cfg.SubmissionTLSInsecureSet = true
	if !d.shouldSkipTLSVerify("smtp.remote.example.com") {
		t.Fatalf("expected explicit SubmissionTLSInsecure=true override to be honored")
	}
}

func TestDispatcher_GracefulStopFinishesInFlightData(t *testing.T) {
	dataEntered := make(chan struct{}, 1)
	releaseData := make(chan struct{})
	var delivered atomic.Int32

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer ln.Close()

	go func() {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		defer c.Close()
		rw := bufio.NewReadWriter(bufio.NewReader(c), bufio.NewWriter(c))
		writeLine := func(s string) {
			_, _ = rw.WriteString(s + "\r\n")
			_ = rw.Flush()
		}
		writeLine("220 slow.local ESMTP")
		for {
			line, err := rw.ReadString('\n')
			if err != nil {
				return
			}
			upper := strings.ToUpper(strings.TrimRight(line, "\r\n"))
			switch {
			case strings.HasPrefix(upper, "EHLO "):
				writeLine("250 slow.local")
			case strings.HasPrefix(upper, "MAIL FROM:"), strings.HasPrefix(upper, "RCPT TO:"):
				writeLine("250 OK")
			case upper == "DATA":
				writeLine("354 Go ahead")
				for {
					dl, err := rw.ReadString('\n')
					if err != nil {
						return
					}
					if dl == ".\r\n" || dl == ".\n" {
						break
					}
				}
				select {
				case dataEntered <- struct{}{}:
				default:
				}
				<-releaseData
				delivered.Add(1)
				writeLine("250 OK queued")
			case upper == "QUIT":
				writeLine("221 Bye")
				return
			}
		}
	}()

	tmpDir := t.TempDir()
	diskBuf, err := buffer.NewDiskBuffer(tmpDir, 10)
	if err != nil {
		t.Fatalf("NewDiskBuffer: %v", err)
	}
	defer diskBuf.Close()

	disp := NewDispatcher(&config.Config{
		Domain:         "example.com",
		Hostname:       "mail.example.com",
		SubmissionHost: ln.Addr().String(),
		SMTPTimeout:    5 * time.Second,
	}, diskBuf, 1)
	disp.Start()

	if err := diskBuf.Enqueue(context.Background(), &buffer.Message{
		ID: "inflight_graceful", From: "a@example.com", To: []string{"b@example.com"}, Subject: "S", Text: "Body",
	}); err != nil {
		t.Fatalf("Enqueue: %v", err)
	}

	// Wait until the message is mid-DATA inside Postfix, then initiate Stop()
	select {
	case <-dataEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for worker to enter DATA phase")
	}

	stopDone := make(chan struct{})
	go func() {
		disp.Stop(2 * time.Second)
		close(stopDone)
	}()

	// Hold briefly to verify Stop() does NOT immediately kill the active socket
	time.Sleep(100 * time.Millisecond)
	close(releaseData)

	select {
	case <-stopDone:
	case <-time.After(3 * time.Second):
		t.Fatalf("Stop() did not finish after releasing in-flight DATA")
	}

	if delivered.Load() != 1 {
		t.Fatalf("expected in-flight DATA transaction to finish cleanly, delivered=%d", delivered.Load())
	}
	if depth, _ := diskBuf.Depth(context.Background()); depth != 0 {
		t.Fatalf("expected in-flight message to be Acked cleanly (depth=0), got depth=%d", depth)
	}
}

func TestDispatcher_ClosesIdleSessionCleanlyAfterIdleTTL(t *testing.T) {
	srv := startMockSMTPServer(t, false, nil)
	buf := buffer.NewMemoryBuffer(16)
	defer buf.Close()

	cfg := &config.Config{
		Domain:                "example.com",
		Hostname:              "mail.example.com",
		SubmissionHost:        srv.ln.Addr().String(),
		DispatcherConcurrency: 1,
		SMTPTimeout:           2 * time.Second,
	}

	disp := NewDispatcher(cfg, buf, 1)
	disp.sessionIdleTTL = 120 * time.Millisecond
	disp.Start()
	defer disp.Stop(2 * time.Second)

	// 1. Send first message -> opens pooled session
	if err := buf.Enqueue(context.Background(), &buffer.Message{
		ID: "idle_1", From: "a@example.com", To: []string{"b@example.com"}, Subject: "S1", Text: "Body 1",
	}); err != nil {
		t.Fatalf("Enqueue 1: %v", err)
	}

	deadline := time.Now().Add(2 * time.Second)
	for srv.msgs.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.msgs.Load() != 1 || srv.conns.Load() != 1 {
		t.Fatalf("expected 1 msg on 1 conn, got msgs=%d conns=%d", srv.msgs.Load(), srv.conns.Load())
	}

	// 2. Stay idle past sessionIdleTTL -> worker must send clean QUIT proactively without needing a new message
	deadline = time.Now().Add(2 * time.Second)
	for srv.quits.Load() < 1 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if srv.quits.Load() != 1 {
		t.Fatalf("expected worker to send clean QUIT after sessionIdleTTL, got quits=%d", srv.quits.Load())
	}

	// 3. Send second message -> worker seamlessly dials a fresh session and delivers
	if err := buf.Enqueue(context.Background(), &buffer.Message{
		ID: "idle_2", From: "a@example.com", To: []string{"b@example.com"}, Subject: "S2", Text: "Body 2",
	}); err != nil {
		t.Fatalf("Enqueue 2: %v", err)
	}

	deadline = time.Now().Add(2 * time.Second)
	for srv.msgs.Load() < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if srv.msgs.Load() != 2 || srv.conns.Load() != 2 {
		t.Fatalf("expected 2 msgs across 2 conns after idle reap, got msgs=%d conns=%d", srv.msgs.Load(), srv.conns.Load())
	}
}
