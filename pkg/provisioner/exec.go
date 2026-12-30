package provisioner

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/converged-computing/fluxq/pkg/protocol"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

// ExecCloud is a Cloud that asks a program to do each step. The program is
// where the provider's own commands and the user's cloud credentials are;
// nothing here knows which provider it is. It is called as
//
//	program request <id> <dir> <price an hour>   the fleet is <dir>/fleet.json
//	program delivery <id> <dir>                  prints a Delivery
//	program run <id> <dir>                       the job is <dir>/job.json
//	program job <id> <dir>                       prints an execJob
//	program release <id> <dir>                   prints a Bill
//
// where <dir> is a directory of this request's own, kept between calls: the
// program's place for whatever it must remember. request and run start
// something and return; delivery and job say how far it has got. Every call
// must return promptly, since the agent's loop waits on it. A step that
// fails exits non-zero with the reason on standard error.
//
// A request's directory outlives the agent, so an agent that stops while it
// holds instances can still ask after them and release them.
type ExecCloud struct {
	Label   string
	Program string
	// Dir holds one directory per request.
	Dir string
	// Types are what the program can create, with their prices.
	Types []Offer
	// Timeout bounds one call. Zero is two minutes.
	Timeout time.Duration
	Now     func() time.Time

	mu sync.Mutex
	n  int
}

// ErrProgram is a cloud program that could not be run at all: missing, not
// executable. It is the provisioner's own fault, not the cloud's answer, so
// it is not written down as a refusal of any fleet.
var ErrProgram = errors.New("the cloud program could not be run")

// execJob is what the program says of the job on a fleet.
type execJob struct {
	// State is one of the protocol's: pending, running, completed, failed.
	State  string `json:"state"`
	Code   int    `json:"code"`
	Signal int    `json:"signal"`
	Detail string `json:"detail,omitempty"`
	// Cause, for a failed job: exit, timeout, node or alloc, as a site
	// agent's backends say it.
	Cause string `json:"cause,omitempty"`
}

func (c *ExecCloud) Name() string {
	if c.Label != "" {
		return c.Label
	}
	return filepath.Base(c.Program)
}

func (c *ExecCloud) Offers() []Offer { return append([]Offer(nil), c.Types...) }

func (c *ExecCloud) now() time.Time {
	if c.Now != nil {
		return c.Now()
	}
	return time.Now()
}

func (c *ExecCloud) dir(id string) (string, error) {
	if id == "" || strings.ContainsAny(id, "/\\") || strings.HasPrefix(id, ".") {
		return "", fmt.Errorf("not a request id: %q", id)
	}
	return filepath.Join(c.Dir, id), nil
}

// call runs one step and returns what it printed.
func (c *ExecCloud) call(step, id string, more ...string) ([]byte, error) {
	dir, err := c.dir(id)
	if err != nil {
		return nil, err
	}
	if _, err := os.Stat(dir); err != nil {
		return nil, fmt.Errorf("no request %s here", id)
	}
	limit := c.Timeout
	if limit <= 0 {
		limit = 2 * time.Minute
	}
	ctx, cancel := context.WithTimeout(context.Background(), limit)
	defer cancel()
	cmd := exec.CommandContext(ctx, c.Program, append([]string{step, id, dir}, more...)...)
	// A program that is killed may leave children holding its output open.
	cmd.WaitDelay = 500 * time.Millisecond
	var out, errs bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &errs
	err = cmd.Run()
	if ctx.Err() != nil {
		return nil, fmt.Errorf("%s %s: no answer in %s", c.Name(), step, limit)
	}
	var exit *exec.ExitError
	if err != nil && !errors.As(err, &exit) {
		return nil, fmt.Errorf("%w: %s: %v", ErrProgram, c.Program, err)
	}
	if err != nil {
		why := strings.TrimSpace(errs.String())
		if why == "" {
			why = err.Error()
		}
		return nil, fmt.Errorf("%s %s: %s", c.Name(), step, why)
	}
	return out.Bytes(), nil
}

func (c *ExecCloud) price(f Fleet) (float64, error) {
	by := map[string]float64{}
	for _, o := range c.Types {
		by[o.Type] = o.PricePerHour
	}
	total := 0.0
	for _, g := range f {
		p, ok := by[g.Type]
		if !ok {
			return 0, fmt.Errorf("%s does not sell %s", c.Name(), g.Type)
		}
		total += p * float64(g.Count)
	}
	return total, nil
}

func (c *ExecCloud) Request(f Fleet) (string, error) {
	if f.Instances() < 1 {
		return "", errors.New("an empty fleet")
	}
	price, err := c.price(f)
	if err != nil {
		return "", err
	}
	c.mu.Lock()
	c.n++
	id := fmt.Sprintf("r%s-%d", c.now().UTC().Format("20060102T150405"), c.n)
	c.mu.Unlock()
	dir, err := c.dir(id)
	if err != nil {
		return "", err
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	raw, _ := json.MarshalIndent(f, "", "  ")
	if err := os.WriteFile(filepath.Join(dir, "fleet.json"), raw, 0o600); err != nil {
		return "", err
	}
	if _, err := c.call("request", id, fmt.Sprintf("%.4f", price)); err != nil {
		return "", err
	}
	return id, nil
}

func (c *ExecCloud) Delivery(id string) (Delivery, error) {
	out, err := c.call("delivery", id)
	if err != nil {
		return Delivery{}, err
	}
	var d Delivery
	if err := json.Unmarshal(out, &d); err != nil {
		return Delivery{}, fmt.Errorf("%s delivery: %w", c.Name(), err)
	}
	return d, nil
}

func (c *ExecCloud) Run(id string, job []byte) error {
	dir, err := c.dir(id)
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, "job.json"), job, 0o600); err != nil {
		return err
	}
	_, err = c.call("run", id)
	return err
}

func (c *ExecCloud) Job(id string) (siteagent.JobStatus, error) {
	out, err := c.call("job", id)
	if err != nil {
		return siteagent.JobStatus{}, err
	}
	var j execJob
	if err := json.Unmarshal(out, &j); err != nil {
		return siteagent.JobStatus{}, fmt.Errorf("%s job: %w", c.Name(), err)
	}
	st := siteagent.JobStatus{State: j.State, Detail: j.Detail, Cause: j.Cause}
	switch j.State {
	case protocol.WorkPending, protocol.WorkRunning:
	case protocol.WorkCompleted, protocol.WorkFailed:
		st.Exit = &protocol.Exit{Code: j.Code, Signal: j.Signal}
	default:
		return siteagent.JobStatus{}, fmt.Errorf("%s job: state %q", c.Name(), j.State)
	}
	return st, nil
}

func (c *ExecCloud) Release(id string) (Bill, error) {
	out, err := c.call("release", id)
	if err != nil {
		return Bill{}, err
	}
	var b Bill
	if err := json.Unmarshal(out, &b); err != nil {
		return Bill{}, fmt.Errorf("%s release: %w", c.Name(), err)
	}
	return b, nil
}
