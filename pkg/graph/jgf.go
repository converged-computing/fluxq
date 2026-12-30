package graph

import (
	"encoding/json"
	"os"
	"sort"
)

// JGF is the JSON Graph Format Fluxion uses for resource graphs (the same
// schema as flux-sched's tiny.json / fluxion-quantum's exports). Modeling it
// directly means our exports load unchanged into real Fluxion, and the sim
// matcher traverses the exact structure the reapi bindings would.
type JGF struct {
	Graph JGFGraph `json:"graph"`
}

type JGFGraph struct {
	Nodes []Vertex `json:"nodes"`
	Edges []Edge   `json:"edges"`
}

type Vertex struct {
	ID       string     `json:"id"`
	Metadata VertexMeta `json:"metadata"`
}

// VertexMeta is a pragmatic subset of Fluxion vertex metadata. Size lets a
// single vertex stand for N units of its type (e.g. a core vertex size=64),
// so a homogeneous cluster stays compact. Properties carries cluster-level
// attributes (manager, handle) on the root, matching where Fluxion keeps them.
type VertexMeta struct {
	Type       string            `json:"type"`
	Basename   string            `json:"basename,omitempty"`
	Name       string            `json:"name,omitempty"`
	ID         int               `json:"id"`
	UniqID     int               `json:"uniq_id"`
	Rank       int               `json:"rank"`
	Size       int               `json:"size"`
	Unit       string            `json:"unit"`
	Exclusive  bool              `json:"exclusive"`
	Properties map[string]string `json:"properties,omitempty"`
	Paths      map[string]string `json:"paths,omitempty"`
}

// Edge is directed parent->child. Subsystem names the space the edge belongs
// to ("containment" is dominant); auxiliary subsystems reuse the same schema.
type Edge struct {
	Source   string   `json:"source"`
	Target   string   `json:"target"`
	Metadata EdgeMeta `json:"metadata,omitempty"`
}

type EdgeMeta struct {
	Subsystem string `json:"subsystem,omitempty"`
	Name      string `json:"name,omitempty"`
}

// index returns id->vertex and parent->children adjacency.
func (g *JGF) index() (map[string]*Vertex, map[string][]string) {
	byID := make(map[string]*Vertex, len(g.Graph.Nodes))
	for i := range g.Graph.Nodes {
		byID[g.Graph.Nodes[i].ID] = &g.Graph.Nodes[i]
	}
	children := map[string][]string{}
	for _, e := range g.Graph.Edges {
		children[e.Source] = append(children[e.Source], e.Target)
	}
	return byID, children
}

// TypePaths lists what a descriptive graph holds, a line for each vertex
// with nothing under it: the types from the root's child down to it, joined
// with "/". A software graph reads as its modules do ("modules/gcc/12.1.0").
// What such a vertex says of itself (its properties) follows on its line,
// in order of name: "work  value=/usr/workspace/me". The root itself (the
// cluster) is left out. Sorted.
func (g *JGF) TypePaths() []string {
	byID, children := g.index()
	hasParent := map[string]bool{}
	for _, kids := range children {
		for _, k := range kids {
			hasParent[k] = true
		}
	}
	var out []string
	var walk func(id, path string, depth int)
	walk = func(id, path string, depth int) {
		v := byID[id]
		if v == nil || depth > 64 { // a graph with a loop in it ends here
			return
		}
		if depth > 0 {
			if path != "" {
				path += "/"
			}
			path += v.Metadata.Type
		}
		if len(children[id]) == 0 {
			if path != "" {
				names := make([]string, 0, len(v.Metadata.Properties))
				for name := range v.Metadata.Properties {
					names = append(names, name)
				}
				sort.Strings(names)
				for _, name := range names {
					path += "  " + name + "=" + v.Metadata.Properties[name]
				}
				out = append(out, path)
			}
			return
		}
		for _, k := range children[id] {
			walk(k, path, depth+1)
		}
	}
	for i := range g.Graph.Nodes {
		if id := g.Graph.Nodes[i].ID; !hasParent[id] {
			walk(id, "", 0)
		}
	}
	sort.Strings(out)
	return out
}

// verticesOfType returns every vertex whose metadata.Type matches.
func (g *JGF) verticesOfType(t string) []*Vertex {
	var out []*Vertex
	for i := range g.Graph.Nodes {
		if g.Graph.Nodes[i].Metadata.Type == t {
			out = append(out, &g.Graph.Nodes[i])
		}
	}
	return out
}

// find returns the first vertex satisfying pred (a satisfy traversal).
func (g *JGF) find(pred func(Vertex) bool) *Vertex {
	for i := range g.Graph.Nodes {
		if pred(g.Graph.Nodes[i]) {
			return &g.Graph.Nodes[i]
		}
	}
	return nil
}

func loadJGF(path string) (*JGF, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var g JGF
	if err := json.Unmarshal(b, &g); err != nil {
		return nil, err
	}
	return &g, nil
}

func writeJGF(path string, g *JGF) error {
	b, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, b, 0o644)
}

// Exported traversal helpers for use by the matcher package.

// IndexExported returns id->vertex and parent->children adjacency.
func (g *JGF) IndexExported() (map[string]*Vertex, map[string][]string) { return g.index() }

// VerticesOfTypeExported returns all vertices of a given metadata type.
func (g *JGF) VerticesOfTypeExported(t string) []*Vertex { return g.verticesOfType(t) }

// FindExported returns the first vertex satisfying pred (a satisfy traversal).
func (g *JGF) FindExported(pred func(Vertex) bool) *Vertex { return g.find(pred) }

// JSON renders the JGF graph as a JSON string (what reapi InitContext expects).
func (g *JGF) JSON() (string, error) {
	b, err := json.MarshalIndent(g, "", "  ")
	if err != nil {
		return "", err
	}
	return string(b), nil
}

// SingletonSubsystem builds a one-value descriptive subsystem graph: a cluster
// root with a single typed child, matched by requires[sub] = [{type: value}].
// Every path must end in its own vertex name or Fluxion loads it without
// matching it.
func SingletonSubsystem(subsystem, valueType string) *JGF {
	// Each path ends in its own vertex name: Fluxion builds the graph from paths,
	// and a mismatch loads without error but never matches.
	b := &jgfBuilder{g: &JGF{}}
	rootName := subsystem
	leafName := valueType + "0"
	rootPath := "/" + rootName
	root := b.add(Vertex{Metadata: meta("cluster", "cluster", rootName, 0, rootPath)})
	leaf := b.add(Vertex{Metadata: meta(valueType, valueType, leafName, 0,
		rootPath+"/"+leafName)})
	b.edge(root, leaf)
	return b.g
}
