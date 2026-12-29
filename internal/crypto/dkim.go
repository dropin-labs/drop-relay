package crypto

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/pem"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// GenerateDKIMKeyPair generates a 2048-bit RSA keypair, saves the private key to path
// using O_EXCL (refusing to overwrite an existing key), and returns the Base64 public key
// along with the formatted DNS TXT record.
func GenerateDKIMKeyPair(privateKeyPath, selector, domain string) (pubB64 string, dnsRecord string, err error) {
	return GenerateDKIMKeyPairWithOptions(privateKeyPath, selector, domain, false)
}

// GenerateDKIMKeyPairWithOptions generates a 2048-bit RSA keypair and writes it to privateKeyPath.
// When force is false, O_EXCL prevents accidentally overwriting an existing active key.
// When force is true, the key is written to a 0400 sibling temp file and atomically renamed,
// allowing safe replacement of existing 0400 keys even when invoked as a non-root user.
func GenerateDKIMKeyPairWithOptions(privateKeyPath, selector, domain string, force bool) (pubB64 string, dnsRecord string, err error) {
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		return "", "", fmt.Errorf("failed to generate RSA key: %w", err)
	}

	privASN1 := x509.MarshalPKCS1PrivateKey(key)
	privBlock := &pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: privASN1,
	}

	if privateKeyPath != "" {
		if err := writePrivateKeyFile(privateKeyPath, privBlock, force); err != nil {
			return "", "", err
		}
	}

	pubASN1, err := x509.MarshalPKIXPublicKey(&key.PublicKey)
	if err != nil {
		return "", "", fmt.Errorf("failed to marshal public key: %w", err)
	}

	pubB64 = base64.StdEncoding.EncodeToString(pubASN1)
	dnsRecord = fmt.Sprintf("v=DKIM1; k=rsa; p=%s", pubB64)
	return pubB64, dnsRecord, nil
}

func writePrivateKeyFile(privateKeyPath string, privBlock *pem.Block, force bool) error {
	dir := filepath.Dir(privateKeyPath)
	if err := os.MkdirAll(dir, 0750); err != nil {
		return fmt.Errorf("failed to create directory for dkim key: %w", err)
	}

	if !force {
		f, err := os.OpenFile(privateKeyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0400)
		if err != nil {
			if errors.Is(err, os.ErrExist) {
				return fmt.Errorf("DKIM private key already exists at %s (pass -force to overwrite): %w", privateKeyPath, err)
			}
			return fmt.Errorf("failed to write private key: %w", err)
		}
		if err := pem.Encode(f, privBlock); err != nil {
			_ = f.Close()
			_ = os.Remove(privateKeyPath)
			return fmt.Errorf("failed to pem-encode private key: %w", err)
		}
		if err := f.Sync(); err != nil {
			_ = f.Close()
			_ = os.Remove(privateKeyPath)
			return fmt.Errorf("failed to sync private key: %w", err)
		}
		return f.Close()
	}

	tmp, err := os.CreateTemp(dir, ".dkim-*.tmp")
	if err != nil {
		return fmt.Errorf("failed to create temporary dkim key file: %w", err)
	}
	tmpPath := tmp.Name()
	cleanupTmp := func() {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
	}

	if err := tmp.Chmod(0400); err != nil {
		cleanupTmp()
		return fmt.Errorf("failed to chmod temporary dkim key: %w", err)
	}
	if err := pem.Encode(tmp, privBlock); err != nil {
		cleanupTmp()
		return fmt.Errorf("failed to pem-encode private key: %w", err)
	}
	if err := tmp.Sync(); err != nil {
		cleanupTmp()
		return fmt.Errorf("failed to sync temporary dkim key: %w", err)
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to close temporary dkim key: %w", err)
	}
	if err := os.Rename(tmpPath, privateKeyPath); err != nil {
		_ = os.Remove(tmpPath)
		return fmt.Errorf("failed to replace existing private key: %w", err)
	}
	return nil
}

// FormatChunkedTXT formats a DNS TXT string into RFC 4408 compliant 255-character chunked segments.
func FormatChunkedTXT(record string) string {
	const chunkSize = 250
	if len(record) <= chunkSize {
		return fmt.Sprintf("\"%s\"", record)
	}

	var chunks []string
	for len(record) > 0 {
		end := chunkSize
		if len(record) < end {
			end = len(record)
		}
		chunks = append(chunks, fmt.Sprintf("\"%s\"", record[:end]))
		record = record[end:]
	}
	return strings.Join(chunks, " ")
}
