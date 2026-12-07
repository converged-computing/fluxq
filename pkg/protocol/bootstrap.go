package protocol

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
)

const bootstrapPrefix = "fqe1."

// Bootstrap is what the owner carries to a site to enroll its agent: where the
// control plane is, which TLS key it must present, and a single-use secret.
// It is one string so it can be pasted into an ssh session.
type Bootstrap struct {
	URL    string `json:"u"`
	Pin    string `json:"p,omitempty"`
	Secret string `json:"s"`
}

func (b Bootstrap) Encode() string {
	raw, _ := json.Marshal(b)
	return bootstrapPrefix + base64.RawURLEncoding.EncodeToString(raw)
}

func DecodeBootstrap(s string) (Bootstrap, error) {
	var b Bootstrap
	s = strings.TrimSpace(s)
	if !strings.HasPrefix(s, bootstrapPrefix) {
		return b, errors.New("not a fluxq enrollment token")
	}
	raw, err := base64.RawURLEncoding.DecodeString(strings.TrimPrefix(s, bootstrapPrefix))
	if err != nil || json.Unmarshal(raw, &b) != nil || b.URL == "" || b.Secret == "" {
		return Bootstrap{}, errors.New("enrollment token is damaged")
	}
	return b, nil
}
