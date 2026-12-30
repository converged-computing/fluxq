package main

import (
	"bytes"
	"reflect"
	"strings"
	"testing"

	"github.com/converged-computing/fluxq/pkg/siteagent"
)

func TestThePolicyCanBeAnsweredFor(t *testing.T) {
	// Every question answered, one of them wrongly first.
	p := siteagent.DefaultPolicy("ed25519:x")
	var out bytes.Buffer
	askPolicy(strings.NewReader("2\nsoon\n30m\n8\n\npdebug, pbatch\nguests\ny\n"), &out, &p, nil)
	want := siteagent.Policy{Principals: []string{"ed25519:x"}, MaxNodes: 2, MaxWalltimeS: 1800, MaxActiveJobs: 8,
		Queues: []string{"pdebug", "pbatch"}, Banks: []string{"guests"}, SendOutput: true}
	if !reflect.DeepEqual(p, want) {
		t.Errorf("answered:\n got %+v\nwant %+v", p, want)
	}
	if !strings.Contains(out.String(), "a duration such as") {
		t.Errorf("an answer that cannot be read is said to be so and asked again:\n%s", out.String())
	}
	// Enter for everything, and input that ends early: the defaults stand.
	for _, in := range []string{"\n\n\n\n\n\n\n", "", "\n\n"} {
		p := siteagent.DefaultPolicy("ed25519:x")
		askPolicy(strings.NewReader(in), &bytes.Buffer{}, &p, nil)
		if !reflect.DeepEqual(p, siteagent.DefaultPolicy("ed25519:x")) {
			t.Errorf("input %q changed the defaults: %+v", in, p)
		}
	}
	// A name that is not one is refused, and "-" empties a list.
	p = siteagent.DefaultPolicy("ed25519:x")
	p.Queues = []string{"old"}
	askPolicy(strings.NewReader("\n\n\n\np debug;rm\n-\n"), &bytes.Buffer{}, &p, nil)
	if len(p.Queues) != 0 {
		t.Errorf("queues after a bad name and then -: %v", p.Queues)
	}
}
