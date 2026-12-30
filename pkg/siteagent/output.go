package siteagent

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"time"
)

// A job's output, for whoever submitted it. Nothing can be fetched from a
// site (the agent only pulls), so when a job ends the agent sends the end of
// what it wrote with the news that it ended. It is bounded, and it happens
// only where the site says so in policy.json (send_output): by default what
// jobs write stays where it was written.

// MaxOutput is the most of a job's output that leaves the site: the last
// this many bytes.
const MaxOutput = 64 << 10

// Outputter is a backend that can read what a finished job wrote.
type Outputter interface {
	// Output returns the end of the job's output, at most max bytes, and
	// whether there was more before it.
	Output(native string, max int) (out []byte, cut bool, err error)
}

// Tail keeps the last max bytes of what a job wrote, from the start of a
// line where it can, and says whether there was more before it. It is for a
// backend outside this package that reads a job's output itself.
func Tail(b []byte, max int) ([]byte, bool) { return tailOf(b, max) }

// tailOf keeps the last max bytes, from the start of a line where it can.
func tailOf(b []byte, max int) ([]byte, bool) {
	if len(b) <= max {
		return b, false
	}
	b = b[len(b)-max:]
	if i := bytes.IndexByte(b, '\n'); i >= 0 && i < len(b)-1 {
		b = b[i+1:]
	}
	return b, true
}

// Output reads what the job wrote from Flux's own record of it
// (`flux job attach` of a job that is over prints it and returns). Standard
// output and standard error come back as one stream.
func (f Flux) Output(native string, max int) ([]byte, bool, error) {
	bin, timeout := f.Bin, f.Timeout
	if bin == "" {
		bin = "flux"
	}
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, bin, "job", "attach", native)
	if f.URI != "" {
		cmd.Env = append(os.Environ(), "FLUX_URI="+f.URI)
	}
	// attach exits as the job did, so a failed job is not an error here.
	// What matters is whether anything was read.
	var buf capped
	buf.max = 4 * max
	cmd.Stdout, cmd.Stderr = &buf, &buf
	err := cmd.Run()
	if buf.Len() == 0 && err != nil && ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	out, cut := tailOf(buf.Bytes(), max)
	return out, cut || buf.dropped, nil
}

// capped keeps the last max bytes written to it.
type capped struct {
	bytes.Buffer
	max     int
	dropped bool
}

func (c *capped) Write(p []byte) (int, error) {
	n, _ := c.Buffer.Write(p)
	if c.Len() > 2*c.max {
		keep := append([]byte(nil), c.Bytes()[c.Len()-c.max:]...)
		c.Reset()
		_, _ = c.Buffer.Write(keep)
		c.dropped = true
	}
	return n, nil
}

// Output reads the file Slurm wrote the job's output to: the one Slurm
// names for the job while it still remembers it, and slurm-<id>.out where
// the agent was started otherwise.
func (s Slurm) Output(native string, max int) ([]byte, bool, error) {
	if !slurmJobID.MatchString(native) {
		return nil, false, os.ErrInvalid
	}
	path := "slurm-" + native + ".out"
	if out, err := s.run(nil, "scontrol", "show", "job", "--oneliner", native); err == nil {
		if p := slurmFields(string(out))["StdOut"]; filepath.IsAbs(p) {
			path = p
		}
	}
	return tailFile(path, max)
}

func tailFile(path string, max int) ([]byte, bool, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, false, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil || !info.Mode().IsRegular() {
		return nil, false, os.ErrInvalid
	}
	from := max64(info.Size()-int64(max)-1, 0)
	if _, err := f.Seek(from, io.SeekStart); err != nil {
		return nil, false, err
	}
	b, err := io.ReadAll(io.LimitReader(f, int64(max)+1))
	if err != nil {
		return nil, false, err
	}
	out, cut := tailOf(b, max)
	return out, cut || from > 0, nil
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
