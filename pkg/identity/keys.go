// Package identity is every credential fluxq uses once it leaves a laptop: who
// a user is, who a site agent is, and what a user actually asked to run.
//
// There are no shared secrets after enrollment. Each party holds an Ed25519
// private key that never leaves the machine it was made on, and proves itself
// by signing:
//
//   - a REQUEST (request.go): the owner's CLI and every site agent sign each
//     HTTP call. A captured request cannot be replayed (timestamp + nonce) or
//     redirected to another endpoint (method and path are signed).
//   - a JOBSPEC (jobspec.go): the user signs the work itself. The control plane
//     routes signed work but cannot mint it, so compromising the control plane
//     does not let an attacker run their own commands on a site.
//
// This package has no fluxq imports on purpose: the site agent and the control
// plane must agree on these bytes exactly, and nothing else should be able to
// change them.
package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

const (
	pubPrefix  = "ed25519:"
	privPrefix = "fluxq-ed25519-private:"
)

// GenerateKey makes a new keypair.
func GenerateKey() (ed25519.PublicKey, ed25519.PrivateKey, error) {
	return ed25519.GenerateKey(rand.Reader)
}

// KeyID is the short stable name of a public key: what a principal is called
// in logs, policy files and signed statements. It is derived from the key, so
// it cannot be claimed by anyone who does not hold the key.
func KeyID(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return "k_" + hex.EncodeToString(sum[:12])
}

// EncodePublic renders a public key as one line of text ("ed25519:<base64>").
func EncodePublic(pub ed25519.PublicKey) string {
	return pubPrefix + base64.StdEncoding.EncodeToString(pub)
}

// maxKeyFile bounds a file read as a key. A key is one short line.
const maxKeyFile = 4096

// ParsePublicOrFile is ParsePublic for a command-line flag: the value may be
// the key itself or a path to a file that holds one. It must only ever be
// given what the local operator typed. Anything that arrived over the network
// goes to ParsePublic, which never touches the filesystem.
func ParsePublicOrFile(s string) (ed25519.PublicKey, error) {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, pubPrefix) {
		return ParsePublic(s)
	}
	info, err := os.Stat(s)
	if err != nil || !info.Mode().IsRegular() || info.Size() > maxKeyFile {
		return nil, fmt.Errorf("not a fluxq public key (want %q<base64> or a file holding one)", pubPrefix)
	}
	blob, err := os.ReadFile(s)
	if err != nil {
		return nil, err
	}
	return ParsePublic(string(blob))
}

// ParsePublic reads EncodePublic's form, and only that: the text of a key.
func ParsePublic(s string) (ed25519.PublicKey, error) {
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, pubPrefix) {
		return nil, fmt.Errorf("not a fluxq public key (want %q<base64>)", pubPrefix)
	}
	raw, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, pubPrefix))
	if err != nil {
		return nil, fmt.Errorf("public key: %w", err)
	}
	if len(raw) != ed25519.PublicKeySize {
		return nil, fmt.Errorf("public key: want %d bytes, got %d", ed25519.PublicKeySize, len(raw))
	}
	return ed25519.PublicKey(raw), nil
}

// SavePrivate writes a private key readable only by its owner. It refuses to
// overwrite: replacing a key silently orphans whatever was enrolled with it.
func SavePrivate(path string, priv ed25519.PrivateKey) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return err
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.WriteString(privPrefix + base64.StdEncoding.EncodeToString(priv.Seed()) + "\n")
	return err
}

// LoadPrivate reads a key written by SavePrivate. A key file that other users
// on the machine can read is refused: login nodes are shared, and a key that
// was readable has to be treated as copied.
func LoadPrivate(path string) (ed25519.PrivateKey, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, err
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%s is readable by other users (mode %04o); chmod 600 it, and rotate the key if it was exposed",
			path, info.Mode().Perm())
	}
	blob, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	s := strings.TrimSpace(string(blob))
	if !strings.HasPrefix(s, privPrefix) {
		return nil, errors.New("not a fluxq private key file")
	}
	seed, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, privPrefix))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("private key file is damaged")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// RandomToken returns n random bytes as URL-safe text.
func RandomToken(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic("identity: no randomness: " + err.Error())
	}
	return base64.RawURLEncoding.EncodeToString(b)
}

// HashToken is how a secret is stored at rest: the server keeps only this, so
// a copy of its database does not hold anything that can be presented.
func HashToken(secret string) string {
	sum := sha256.Sum256([]byte(secret))
	return hex.EncodeToString(sum[:])
}
