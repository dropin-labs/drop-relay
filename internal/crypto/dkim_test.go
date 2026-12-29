package crypto

import (
	"bytes"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestGenerateDKIMKeyPair(t *testing.T) {
	keyPath := filepath.Join(t.TempDir(), "relay.private")

	pubB64, dnsRecord, err := GenerateDKIMKeyPair(keyPath, "relay", "example.com")
	if err != nil {
		t.Fatalf("GenerateDKIMKeyPair failed: %v", err)
	}

	if pubB64 == "" {
		t.Errorf("Expected non-empty public key")
	}

	if !strings.HasPrefix(dnsRecord, "v=DKIM1; k=rsa; p=") {
		t.Errorf("Unexpected DNS TXT record format: %s", dnsRecord)
	}

	chunked := FormatChunkedTXT(dnsRecord)
	if !strings.Contains(chunked, "\" \"") {
		t.Errorf("Expected chunked TXT to contain split segments, got: %s", chunked)
	}

	keyData, err := os.ReadFile(keyPath)
	if err != nil || !strings.Contains(string(keyData), "-----BEGIN RSA PRIVATE KEY-----") {
		t.Errorf("Private key file not written properly: %v", err)
	}

	info, err := os.Stat(keyPath)
	if err != nil {
		t.Fatalf("Stat failed: %v", err)
	}
	if info.Mode().Perm() != 0400 {
		t.Errorf("Expected mode 0400, got %o", info.Mode().Perm())
	}
}

func TestGenerateDKIMKeyPair_ExistenceGuardAndForceOverwrite(t *testing.T) {
	dir := t.TempDir()
	keyPath := filepath.Join(dir, "relay._domainkey.example.com.private")

	pub1, _, err := GenerateDKIMKeyPair(keyPath, "relay", "example.com")
	if err != nil {
		t.Fatalf("initial GenerateDKIMKeyPair failed: %v", err)
	}
	origBytes, err := os.ReadFile(keyPath)
	if err != nil {
		t.Fatalf("read initial key: %v", err)
	}

	// Default (force=false) must refuse to overwrite existing key
	if _, _, err := GenerateDKIMKeyPair(keyPath, "relay", "example.com"); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected os.ErrExist when key already exists, got: %v", err)
	}
	afterBlocked, _ := os.ReadFile(keyPath)
	if !bytes.Equal(origBytes, afterBlocked) {
		t.Fatalf("existing key was modified despite O_EXCL refusal")
	}

	// force=true must atomically replace existing 0400 key even as non-root
	pub2, _, err := GenerateDKIMKeyPairWithOptions(keyPath, "relay", "example.com", true)
	if err != nil {
		t.Fatalf("force overwrite of 0400 key failed: %v", err)
	}
	if pub2 == "" || pub2 == pub1 {
		t.Fatalf("expected newly generated public key on force overwrite")
	}
	newBytes, err := os.ReadFile(keyPath)
	if err != nil || !strings.Contains(string(newBytes), "-----BEGIN RSA PRIVATE KEY-----") {
		t.Fatalf("overwritten key invalid: %v", err)
	}
	if bytes.Equal(origBytes, newBytes) {
		t.Fatalf("expected key bytes to change after force overwrite")
	}
	info, err := os.Stat(keyPath)
	if err != nil || info.Mode().Perm() != 0400 {
		t.Fatalf("expected mode 0400 after force overwrite, got %v (err=%v)", info.Mode().Perm(), err)
	}

	// Verify no orphaned .tmp files remain
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("expected exactly 1 file in key dir, found %d", len(entries))
	}
}
