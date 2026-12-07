//go:build fluxion

package main

import "github.com/converged-computing/fluxq/pkg/matcher"

// defaultEngine (-tags fluxion) is REAL Fluxion (flux-sched reapi bindings).
const defaultEngine = "fluxion"

func newFluxion() (matcher.Matcher, error) { return matcher.NewFluxion(nil) }
