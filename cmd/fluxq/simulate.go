package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/converged-computing/fluxq/pkg/simulate"
)

// runSimulate plays a scenario file through the real control plane and real
// site agents, with made-up sites and a clock moved by hand (pkg/simulate).
// It talks to no server and no scheduler.
func runSimulate(args []string) error {
	fs := flag.NewFlagSet("simulate", flag.ExitOnError)
	scenario := fs.String("scenario", "", "scenario file (YAML); see examples/simulate")
	out := fs.String("out", "", "directory to write summary.json and jobs.jsonl into (made if missing)")
	seed := fs.Int64("seed", 0, "use this seed instead of the scenario's")
	matcherKind := fs.String("matcher", "", "match engine, as for serve: "+engineHelp)
	feasibilityKind := fs.String("feasibility", "", "engine that decides where a job could run, as for serve")
	asJSON := fs.Bool("json", false, "print the whole result as JSON instead of the summary")
	verbose := fs.Bool("verbose", false, "print the control plane's and the agents' log lines (many)")
	_ = fs.Parse(args)
	if *scenario == "" {
		return fmt.Errorf("usage: fluxq simulate --scenario FILE [--out DIR] [--seed N] [--matcher M] [--feasibility F] [--json] [--verbose]")
	}
	sc, err := simulate.Load(*scenario)
	if err != nil {
		return err
	}
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "seed" {
			sc.Seed = *seed
		}
	})
	logger := log.New(io.Discard, "", 0)
	if *verbose {
		logger = log.New(os.Stderr, "", 0)
	}
	engine, err := buildMatcher(logger, *matcherKind, *feasibilityKind)
	if err != nil {
		return err
	}
	began := time.Now()
	opt := simulate.Options{Matcher: engine, Logger: logger}
	// Progress is for a person watching; it is not written into a pipe or a file.
	if info, err := os.Stderr.Stat(); err == nil && info.Mode()&os.ModeCharDevice != 0 && !*asJSON {
		opt.Progress = func(simulated time.Duration, finished, arrived, total int) {
			fmt.Fprintf(os.Stderr, "\r  %s simulated, %d of %d jobs arrived, %d finished ", simulated.Round(time.Minute), arrived, total, finished)
		}
	}
	res, err := simulate.Run(sc, opt)
	if opt.Progress != nil {
		fmt.Fprint(os.Stderr, "\r\033[K")
	}
	if err != nil {
		return err
	}
	if *out != "" {
		if err := os.MkdirAll(*out, 0o755); err != nil {
			return err
		}
		blob, err := json.MarshalIndent(res.Summary, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(filepath.Join(*out, "summary.json"), append(blob, '\n'), 0o644); err != nil {
			return err
		}
		f, err := os.Create(filepath.Join(*out, "jobs.jsonl"))
		if err != nil {
			return err
		}
		enc := json.NewEncoder(f)
		for _, j := range res.Jobs {
			if err := enc.Encode(j); err != nil {
				f.Close()
				return err
			}
		}
		if err := f.Close(); err != nil {
			return err
		}
	}
	if *asJSON {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(res)
	}
	fmt.Printf("SIMULATION (seed %d): real control plane and agents, made-up sites and work\n\n", sc.Seed)
	fmt.Print(res.Text())
	fmt.Fprintf(os.Stderr, "\n(%s of real time", time.Since(began).Round(10*time.Millisecond))
	if *out != "" {
		fmt.Fprintf(os.Stderr, "; results in %s", *out)
	}
	fmt.Fprintln(os.Stderr, ")")
	return nil
}
