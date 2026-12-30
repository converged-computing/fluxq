package protocol

import (
	"fmt"

	"github.com/converged-computing/fluxq/pkg/graph"
)

// Limits on the text in a graph an agent sends: a vertex's id, type and
// names, and the names and values of its properties and paths.
const (
	MaxGraphText = 256
	MaxGraphPath = 4096
)

// SafeGraph refuses a graph whose text could not be shown safely. The graph's names are kept exactly (they are how vertices refer to
// each other), so unlike other agent text it is refused, not rewritten.
func SafeGraph(g *graph.JGF) error {
	text := func(what, s string, max int) error {
		if len(s) > max {
			return fmt.Errorf("%s is %d bytes long (limit %d)", what, len(s), max)
		}
		if Clean(s, max) != s {
			return fmt.Errorf("%s holds control characters or bytes that are not text", what)
		}
		return nil
	}
	for _, v := range g.Graph.Nodes {
		m := v.Metadata
		for what, s := range map[string]string{"a vertex id": v.ID, "a vertex type": m.Type, "a vertex basename": m.Basename,
			"a vertex name": m.Name, "a vertex unit": m.Unit} {
			if err := text(what, s, MaxGraphText); err != nil {
				return err
			}
		}
		for _, kv := range []map[string]string{m.Properties, m.Paths} {
			for k, val := range kv {
				if err := text("a vertex property name", k, MaxGraphText); err != nil {
					return err
				}
				if err := text("a vertex property", val, MaxGraphPath); err != nil {
					return err
				}
			}
		}
	}
	for _, e := range g.Graph.Edges {
		for what, s := range map[string]string{"an edge source": e.Source, "an edge target": e.Target,
			"an edge subsystem": e.Metadata.Subsystem, "an edge name": e.Metadata.Name} {
			if err := text(what, s, MaxGraphText); err != nil {
				return err
			}
		}
	}
	return nil
}
