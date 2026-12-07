package protocol

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"
	"time"
)

func TestBootstrapTokenRoundTrips(t *testing.T) {
	in := Bootstrap{URL: "https://control.example.org:8443", Pin: "sha256:abc=", Secret: "s3cret"}
	token := in.Encode()
	if !strings.HasPrefix(token, "fqe1.") || strings.ContainsAny(token, " \n+/=") {
		t.Fatalf("a token must be one pasteable word: %q", token)
	}
	out, err := DecodeBootstrap("  " + token + "\n") // as pasted into a terminal
	if err != nil {
		t.Fatal(err)
	}
	if out != in {
		t.Fatalf("token did not round-trip: %+v != %+v", out, in)
	}
	// A pin is optional (a control plane behind a public CA).
	out, err = DecodeBootstrap(Bootstrap{URL: "https://c", Secret: "s"}.Encode())
	if err != nil || out.Pin != "" {
		t.Fatalf("a token without a pin must decode: %+v %v", out, err)
	}
}

func TestDamagedBootstrapTokensAreRefused(t *testing.T) {
	enc := func(v any) string {
		raw, _ := json.Marshal(v)
		return "fqe1." + base64.RawURLEncoding.EncodeToString(raw)
	}
	good := Bootstrap{URL: "https://c", Secret: "s"}.Encode()
	for name, token := range map[string]string{
		"empty":           "",
		"no prefix":       strings.TrimPrefix(good, "fqe1."),
		"other version":   "fqe2." + strings.TrimPrefix(good, "fqe1."),
		"not base64":      "fqe1.!!!!",
		"not json":        "fqe1." + base64.RawURLEncoding.EncodeToString([]byte("hello")),
		"truncated":       good[:len(good)-6],
		"no url":          enc(map[string]string{"s": "secret"}),
		"no secret":       enc(map[string]string{"u": "https://c"}),
		"wrong json type": enc([]string{"https://c", "secret"}),
	} {
		if b, err := DecodeBootstrap(token); err == nil {
			t.Errorf("%s: must not decode, got %+v", name, b)
		}
	}
}

func TestPackWrapsABodyInAnEnvelope(t *testing.T) {
	at := time.Date(2026, 1, 2, 3, 4, 5, 0, time.FixedZone("x", 3600))
	env, err := Pack(TypeAccept, "agt_1", 7, at, Accept{Work: "job-1", Attempt: 2, Native: "f123"})
	if err != nil {
		t.Fatal(err)
	}
	if env.V != Version || env.Type != TypeAccept || env.Agent != "agt_1" || env.Seq != 7 {
		t.Fatalf("envelope fields: %+v", env)
	}
	if env.SentAt.Location() != time.UTC || !env.SentAt.Equal(at) {
		t.Errorf("sent_at must be the same instant, in UTC: %v", env.SentAt)
	}
	var got Accept
	if err := json.Unmarshal(env.Body, &got); err != nil || got.Work != "job-1" || got.Attempt != 2 || got.Native != "f123" {
		t.Fatalf("body did not round-trip: %+v %v", got, err)
	}
	// The whole envelope survives the wire.
	wire, _ := json.Marshal(Batch{V: Version, Agent: "agt_1", Ack: 3, Messages: []Envelope{env}})
	var back Batch
	if err := json.Unmarshal(wire, &back); err != nil || len(back.Messages) != 1 || back.Ack != 3 || back.Messages[0].Seq != 7 {
		t.Fatalf("batch did not round-trip: %+v %v", back, err)
	}
	if _, err := Pack(TypeUpdate, "a", 1, at, make(chan int)); err == nil {
		t.Error("a body that cannot be encoded must be an error")
	}
}

func TestAllocClusterName(t *testing.T) {
	if got := AllocCluster("hazel", "a1"); got != "hazel.a1" {
		t.Errorf("allocation cluster name: %q", got)
	}
}

func TestCleanMakesTextSafeToPrint(t *testing.T) {
	for in, want := range map[string]string{
		"plain":                 "plain",
		"  padded \n":           "padded",
		"a\x1b[2Jb":             "a [2Jb",
		"a\u202eb":              "a b",
		"line\nFAKE":            "line FAKE",
		"bad\xffbyte":           "bad byte",
		"":                      "",
		strings.Repeat("é", 10): "ééé...",
	} {
		max := 64
		if strings.HasPrefix(in, "é") {
			max = 7 // cuts inside the fourth character
		}
		if got := Clean(in, max); got != want {
			t.Errorf("Clean(%q) = %q, want %q", in, got, want)
		}
	}
}
