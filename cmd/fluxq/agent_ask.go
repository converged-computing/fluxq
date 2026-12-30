package main

import (
	"bufio"
	"fmt"
	"io"
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/converged-computing/fluxq/pkg/provisioner"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

var policyName = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$`)

// askPolicy asks for the limits in a site's policy, one line each. Enter
// keeps what is there, an answer that cannot be read is asked again, and
// the end of input keeps everything not yet answered.
//
// offers, when there are any, are what a provisioner's cloud sells: the
// questions about a scheduler's queues are then left out, and what the agent
// may create is asked instead (the policy's provision section). Without an
// answer to those it may create nothing.
func askPolicy(in io.Reader, out io.Writer, p *siteagent.Policy, offers []provisioner.Offer) {
	lines := bufio.NewScanner(in)
	ask := func(question, shown string, take func(string) error) {
		for {
			fmt.Fprintf(out, "%s [%s]: ", question, shown)
			if !lines.Scan() {
				fmt.Fprintln(out)
				return
			}
			answer := strings.TrimSpace(lines.Text())
			if answer == "" {
				return
			}
			err := take(answer)
			if err == nil {
				return
			}
			fmt.Fprintf(out, "  %v\n", err)
		}
	}
	count := func(to *int, least int) func(string) error {
		return func(s string) error {
			n, err := strconv.Atoi(s)
			if err != nil || n < least || n > 1_000_000 {
				return fmt.Errorf("a whole number, %d or more", least)
			}
			*to = n
			return nil
		}
	}
	names := func(to *[]string) func(string) error {
		return func(s string) error {
			if s == "-" || strings.EqualFold(s, "none") {
				*to = []string{}
				return nil
			}
			var list []string
			for _, n := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
				if !policyName.MatchString(n) {
					return fmt.Errorf("%q is not a name a scheduler takes (letters, digits, . _ -); several are separated by commas", n)
				}
				list = append(list, n)
			}
			*to = list
			return nil
		}
	}
	list := func(l []string, empty string) string {
		if len(l) == 0 {
			return empty
		}
		return strings.Join(l, ",")
	}

	fmt.Fprintln(out, "\nThe site's policy: what this agent will run here. Enter keeps the value in brackets.")
	ask("Most nodes one job may use", strconv.Itoa(p.MaxNodes), count(&p.MaxNodes, 1))
	ask("Longest one job may run (such as 30m, 2h)", (time.Duration(p.MaxWalltimeS) * time.Second).String(), func(s string) error {
		d, err := time.ParseDuration(s)
		if err != nil || d < time.Second || d > 30*24*time.Hour {
			return fmt.Errorf("a duration such as 30m or 2h")
		}
		p.MaxWalltimeS = int(d / time.Second)
		return nil
	})
	ask("Most jobs queued or running here at once through this agent", strconv.Itoa(p.MaxActiveJobs), count(&p.MaxActiveJobs, 1))
	ask("Most GPUs per node a job may ask for (0: no GPU jobs)", strconv.Itoa(p.MaxGPUsPerNode), count(&p.MaxGPUsPerNode, 0))
	if len(offers) > 0 {
		askProvision(ask, out, p, offers)
	} else {
		askQueues(ask, p, list, names)
	}
	ask("Let the end of each finished job's output leave this site, so `fluxq log` shows it where the job was submitted? y or n",
		map[bool]string{true: "y", false: "n"}[p.SendOutput], func(s string) error {
			switch strings.ToLower(s) {
			case "y", "yes":
				p.SendOutput = true
			case "n", "no":
				p.SendOutput = false
			default:
				return fmt.Errorf("y or n")
			}
			return nil
		})
	if p.Queues == nil {
		p.Queues = []string{}
	}
	if p.Banks == nil {
		p.Banks = []string{}
	}
}

type asker func(question, shown string, take func(string) error)

// askQueues asks where a scheduler's jobs go.
func askQueues(ask asker, p *siteagent.Policy, list func([]string, string) string, names func(*[]string) func(string) error) {
	ask("Queue (Slurm: partition) for jobs; several with commas, the first is where a job that names none goes; - for none",
		list(p.Queues, "the scheduler's default"), names(&p.Queues))
	ask("Bank (Slurm: account) to charge; several with commas, the first is used for a job that names none; - for none",
		list(p.Banks, "the scheduler's default"), names(&p.Banks))
}

// askProvision asks what a provisioner may create. The defaults are every
// type its cloud sells, as many instances as a job here may have nodes, and
// the price of that many of the dearest type.
func askProvision(ask asker, out io.Writer, p *siteagent.Policy, offers []provisioner.Offer) {
	v := p.Provision
	if v == nil {
		v = &siteagent.ProvisionPolicy{MaxInstances: p.MaxNodes, MaxSpendPerJob: 5}
		dearest := 0.0
		for _, o := range offers {
			v.Types = append(v.Types, o.Type)
			dearest = max(dearest, o.PricePerHour)
		}
		v.MaxPricePerHour = math.Ceil(dearest * float64(max(p.MaxNodes, 1)))
	}
	sold := map[string]bool{}
	fmt.Fprintln(out, "\nWhat this agent may create. Its cloud sells:")
	for _, o := range offers {
		sold[o.Type] = true
		fmt.Fprintf(out, "  %-28s %3d cores  $%.4f an hour\n", o.Type, o.Cores, o.PricePerHour)
	}
	ask("Instance types it may create, with commas; all for every one", strings.Join(v.Types, ","), func(s string) error {
		var list []string
		if strings.EqualFold(s, "all") {
			for _, o := range offers {
				list = append(list, o.Type)
			}
		}
		for _, n := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' }) {
			if len(list) == len(offers) {
				break
			}
			if !sold[n] {
				return fmt.Errorf("%q is not one its cloud sells", n)
			}
			list = append(list, n)
		}
		if len(list) == 0 {
			return fmt.Errorf("at least one type")
		}
		v.Types = list
		return nil
	})
	dollars := func(to *float64) func(string) error {
		return func(s string) error {
			d, err := strconv.ParseFloat(strings.TrimPrefix(s, "$"), 64)
			if err != nil || d <= 0 || d > 1e6 {
				return fmt.Errorf("dollars, more than 0")
			}
			*to = d
			return nil
		}
	}
	ask("Most instances it may hold for one job at once", strconv.Itoa(v.MaxInstances), func(s string) error {
		n, err := strconv.Atoi(s)
		if err != nil || n < 1 || n > 100_000 {
			return fmt.Errorf("a whole number, 1 or more")
		}
		v.MaxInstances = n
		return nil
	})
	ask("Most one job's instances together may cost an hour, in dollars", strconv.FormatFloat(v.MaxPricePerHour, 'f', -1, 64), dollars(&v.MaxPricePerHour))
	ask("Most that may be spent on one job, counting instances that came and were let go, in dollars", strconv.FormatFloat(v.MaxSpendPerJob, 'f', -1, 64), dollars(&v.MaxSpendPerJob))
	p.Provision = v
}
