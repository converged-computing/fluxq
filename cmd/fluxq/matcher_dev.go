//go:build !fluxion

package main

import (
	"fmt"

	"github.com/converged-computing/fluxq/pkg/matcher"
)

// defaultEngine (default build) is the OFFLINE DEV DOUBLE. It is not Fluxion.
// Build with -tags fluxion in the flux-sched devcontainer to use real Fluxion.
const defaultEngine = "sim"

func newFluxion() (matcher.Matcher, error) {
	return nil, fmt.Errorf("fluxion is not compiled in (build with -tags fluxion in the flux-sched devcontainer)")
}
