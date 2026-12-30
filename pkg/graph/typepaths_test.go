package graph

import (
	"fmt"
	"reflect"
	"testing"
)

func TestTypePathsReadAsModulesDo(t *testing.T) {
	g := &JGF{}
	add := func(kind string, parent int) int {
		id := len(g.Graph.Nodes)
		g.Graph.Nodes = append(g.Graph.Nodes, Vertex{ID: fmt.Sprint(id), Metadata: VertexMeta{Type: kind}})
		if parent >= 0 {
			g.Graph.Edges = append(g.Graph.Edges, Edge{Source: fmt.Sprint(parent), Target: fmt.Sprint(id)})
		}
		return id
	}
	root := add("cluster", -1)
	modules := add("modules", root)
	gcc := add("gcc", modules)
	add("13.2.0", gcc)
	add("12.1.0", gcc)
	add("git", modules)                        // a module with no version
	add("3.27.4", add("tools/cmake", modules)) // a name with a "/" in it
	want := []string{"modules/gcc/12.1.0", "modules/gcc/13.2.0", "modules/git", "modules/tools/cmake/3.27.4"}
	if got := g.TypePaths(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	// A graph that is only its root has nothing to list, and one with a loop
	// in it comes to an end.
	if got := (&JGF{Graph: g.Graph}).TypePaths(); len(got) != 4 {
		t.Fatalf("%v", got)
	}
	bare := &JGF{}
	bare.Graph.Nodes = []Vertex{{ID: "0", Metadata: VertexMeta{Type: "cluster"}}}
	if got := bare.TypePaths(); len(got) != 0 {
		t.Fatalf("a root alone: %v", got)
	}
	loop := &JGF{}
	loop.Graph.Nodes = []Vertex{{ID: "0", Metadata: VertexMeta{Type: "cluster"}}, {ID: "1", Metadata: VertexMeta{Type: "a"}}, {ID: "2", Metadata: VertexMeta{Type: "b"}}}
	loop.Graph.Edges = []Edge{{Source: "0", Target: "1"}, {Source: "1", Target: "2"}, {Source: "2", Target: "1"}}
	_ = loop.TypePaths()
}

// What a vertex says of itself is on its line: a site's preferences are a
// graph of names, each with its value.
func TestTypePathsShowWhatALeafSaysOfItself(t *testing.T) {
	g := &JGF{}
	g.Graph.Nodes = []Vertex{
		{ID: "0", Metadata: VertexMeta{Type: "cluster", Properties: map[string]string{"left": "out"}}},
		{ID: "1", Metadata: VertexMeta{Type: "work", Properties: map[string]string{"value": "/usr/workspace/me"}}},
		{ID: "2", Metadata: VertexMeta{Type: "queue", Properties: map[string]string{"under": "30 minutes", "name": "pdebug"}}},
		{ID: "3", Metadata: VertexMeta{Type: "plain"}},
	}
	g.Graph.Edges = []Edge{{Source: "0", Target: "1"}, {Source: "0", Target: "2"}, {Source: "0", Target: "3"}}
	want := []string{"plain", "queue  name=pdebug  under=30 minutes", "work  value=/usr/workspace/me"}
	if got := g.TypePaths(); !reflect.DeepEqual(got, want) {
		t.Fatalf("got %q, want %q", got, want)
	}
}
