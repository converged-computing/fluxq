package jobspec

import (
	"encoding/json"
	"testing"
)

func TestHoldTermsAreNamespacedAndOnlyNumbers(t *testing.T) {
	js := New("j", "", nil, 1, 1, 0, nil)
	if l, w, x := js.HoldTerms(); l != nil || w != nil || x != nil {
		t.Fatalf("terms from nothing: %v %v %v", l, w, x)
	}
	if js.Attributes == nil {
		js.Attributes = &Attributes{}
	}
	js.Attributes.User = map[string]any{
		"price": 3.0, // not under hold: not a term
		"hold": map[string]any{
			"limits":  map[string]any{"price": 40.0, "bad": -1.0, "word": "x"},
			"weights": map[string]any{"price": 1, "wait_s": 0.005},
			"extras":  map[string]any{"bids": map[string]any{"k": "v"}, "flat": 1},
		},
	}
	l, w, x := js.HoldTerms()
	if len(l) != 1 || l["price"] != 40 || len(w) != 2 || w["wait_s"] != 0.005 || len(x) != 1 || x["bids"]["k"] != "v" {
		t.Fatalf("limits %v weights %v extras %v", l, w, x)
	}
}

// One jobspec is the same parallel program at every site: its ranks are its
// slots, as Flux reads it.
func TestRanksAreTheJobspecsSlots(t *testing.T) {
	parse := func(s string) Jobspec {
		var j Jobspec
		if err := json.Unmarshal([]byte(s), &j); err != nil {
			t.Fatal(err)
		}
		return j
	}
	perCore := parse(`{"version":1,"resources":[{"type":"node","count":4,"with":[{"type":"slot","count":16,"label":"default","with":[{"type":"core","count":1}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}]}`)
	if slots, c := perCore.Slots(); slots != 64 || c != 1 || perCore.Ranks() != 64 || perCore.CoresPerNode() != 16 || perCore.Nodes() != 4 {
		t.Errorf("4 nodes of 16 one-core slots: %d slots of %d cores, %d ranks, %d cores a node", slots, c, perCore.Ranks(), perCore.CoresPerNode())
	}
	perNode := parse(`{"version":1,"resources":[{"type":"node","count":4,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":16}]}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"per_slot":1}}]}`)
	if slots, c := perNode.Slots(); slots != 4 || c != 16 || perNode.Ranks() != 4 || perNode.CoresPerNode() != 16 {
		t.Errorf("4 nodes of one 16-core slot: %d slots of %d cores, %d ranks", slots, c, perNode.Ranks())
	}
	total := parse(`{"version":1,"resources":[{"type":"slot","count":8,"label":"default","with":[{"type":"core","count":2}]}],
	 "tasks":[{"command":["lmp"],"slot":"default","count":{"total":5}}]}`)
	if total.Ranks() != 5 {
		t.Errorf("a stated total is the ranks: %d", total.Ranks())
	}
}
