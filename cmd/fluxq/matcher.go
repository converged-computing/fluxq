package main

import (
	"fmt"
	"log"
	"strings"

	"github.com/converged-computing/fluxq/pkg/matcher"
)

// Engines, by the name given to --matcher and --feasibility.
//
//	sim        the offline dev double (whole nodes, no toolchain)
//	fluxion    real Fluxion through flux-sched's reapi (needs -tags fluxion)
//	foldmatch  Fluxion's rules on a folded graph, pure Go
//	matchbox   feasibility only: node shapes across the whole fleet at once.
//	           "matchbox:twostage" (or exhaustive, quotient) picks its algorithm
const engineHelp = "sim | fluxion | foldmatch"

// newEngine builds one engine. Every engine can answer feasibility; all but
// matchbox can also place.
func newEngine(name string) (matcher.Feasibility, matcher.Placement, error) {
	kind, option, _ := strings.Cut(name, ":")
	switch kind {
	case "sim":
		m := matcher.NewSim(nil)
		return m, m, nil
	case "fluxion":
		m, err := newFluxion()
		if err != nil {
			return nil, nil, err
		}
		return m, m, nil
	case "foldmatch":
		m, err := matcher.NewFold(nil)
		if err != nil {
			return nil, nil, err
		}
		return m, m, nil
	case "matchbox":
		m, err := matcher.NewMatchbox(nil, option)
		return m, nil, err
	}
	return nil, nil, fmt.Errorf("unknown engine %q (want %s, and matchbox for --feasibility)", name, engineHelp)
}

// buildMatcher assembles the match seam. placement decides and records
// allocations on clusters the control plane owns. feasibility answers "where
// could this run" for every cluster; when empty the placement engine answers
// that too.
func buildMatcher(logger *log.Logger, placement, feasibility string) (matcher.Matcher, error) {
	if placement == "" {
		placement = defaultEngine
	}
	pf, pp, err := newEngine(placement)
	if err != nil {
		return nil, fmt.Errorf("--matcher: %w", err)
	}
	if pp == nil {
		return nil, fmt.Errorf("--matcher %s: it answers feasibility only; give it to --feasibility and pick %s here", placement, engineHelp)
	}
	note := ""
	if placement == "sim" {
		note = " (DEV DOUBLE, not Fluxion)"
	}
	if feasibility == "" || feasibility == placement {
		logger.Printf("matcher: %s%s for feasibility and placement", placement, note)
		return matcher.Compose(pf, pp), nil
	}
	ff, _, err := newEngine(feasibility)
	if err != nil {
		return nil, fmt.Errorf("--feasibility: %w", err)
	}
	logger.Printf("matcher: %s decides where a job could run; %s%s allocates on clusters we own", feasibility, placement, note)
	return matcher.Compose(ff, pp), nil
}
