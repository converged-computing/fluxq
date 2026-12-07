package api

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"

	"github.com/converged-computing/fluxq/pkg/jobspec"
)

type jobspecT = jobspec.Jobspec

var errDenied = errors.New("denied")

// identityHash is the hash a heartbeat carries for its graph.
func identityHash(raw []byte) string {
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
