package main

// `fluxq cluster subsystem from-flux` derives a containment subsystem from the
// flux instance the command is run inside (the RV1 resource set from
// `flux resource R`) and attaches it to a registered cluster. This is how you
// point fluxq at a real local flux broker instead of a hand-authored JGF:
//
//	flux start                         # (in the devcontainer)
//	fluxq cluster register --name local --manager flux-uri
//	export FLUXQ_SECRET=<printed>
//	fluxq cluster subsystem from-flux --cluster local
//
// RV1 is the authoritative resource description (what Fluxion itself consumes),
// so we read it rather than scraping `flux resource list` text.

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"strings"

	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// fluxContainmentGroups runs `flux resource R` and folds RV1 into NodeSpec
// groups. The parsing is shared with the site agent.
func fluxContainmentGroups() ([]graph.NodeSpec, error) {
	out, err := exec.Command("flux", "resource", "R").Output()
	if err != nil {
		return nil, fmt.Errorf("run `flux resource R` (are you inside a flux instance? try `flux start`): %w", err)
	}
	return siteagent.ParseRV1(out)
}

func subsystemFromFlux(args []string) error {
	fs := flag.NewFlagSet("cluster subsystem from-flux", flag.ExitOnError)
	server := serverFlag(fs)
	secret := secretFlag(fs)
	cluster := fs.String("cluster", "", "registered cluster to attach containment to")
	capsCSV := fs.String("caps", "", "optional capability properties on the root, comma-separated")
	print := fs.Bool("print", false, "print the derived containment JGF and exit (do not post)")
	_ = fs.Parse(args)

	groups, err := fluxContainmentGroups()
	if err != nil {
		return err
	}
	var caps []string
	if *capsCSV != "" {
		caps = strings.Split(*capsCSV, ",")
	}
	name := *cluster
	if name == "" {
		name = "local"
	}
	handle := os.Getenv("FLUX_URI")
	if handle == "" {
		handle = "flux-uri://" + name
	}
	jgf := graph.BuildContainment(name, graph.FluxURI, handle, groups, caps)
	raw, err := jgf.JSON()
	if err != nil {
		return err
	}

	total := 0
	shape := make([]string, 0, len(groups))
	for _, g := range groups {
		total += g.Count
		shape = append(shape, fmt.Sprintf("%d×%dcore", g.Count, g.Cores))
	}

	if *print {
		fmt.Println(raw)
		fmt.Fprintf(os.Stderr, "# derived from local flux: %d node(s) [%s]\n", total, strings.Join(shape, ", "))
		return nil
	}
	if *cluster == "" {
		return fmt.Errorf("usage: fluxq cluster subsystem from-flux --cluster C [--caps a,b] [--print] --secret S")
	}
	body := map[string]any{"descriptive": false, "graph": json.RawMessage(raw)}
	out, _, err := httpDoAuth("POST", *server+"/v1/clusters/"+*cluster+"/subsystems/containment", *secret, body)
	if err != nil {
		return err
	}
	fmt.Printf("registered containment from local flux: %d node(s) [%s] — %s\n",
		total, strings.Join(shape, ", "), strings.TrimSpace(string(out)))
	return nil
}
