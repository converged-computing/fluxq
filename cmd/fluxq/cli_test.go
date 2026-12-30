package main

// These tests run the commands a person types, in the order the README gives
// them, against a control plane started the way `fluxq serve` starts it. The
// site's scheduler is a real Flux instance started for the test.

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/converged-computing/fluxq/internal/fluxtest"
	"github.com/converged-computing/fluxq/pkg/graph"
	"github.com/converged-computing/fluxq/pkg/identity"
	"github.com/converged-computing/fluxq/pkg/siteagent"
)

const hostnameJob = `{"version":1,
 "resources":[{"type":"node","count":1,"with":[{"type":"slot","count":1,"label":"default","with":[{"type":"core","count":1}]}]}],
 "tasks":[{"command":["hostname"],"slot":"default","count":{"per_slot":1}}],
 "attributes":{"system":{"duration":60,"job":{"name":"hostname"}}}}`

// run calls one command and returns what it printed.
func run(t *testing.T, cmd func([]string) error, args ...string) (string, error) {
	t.Helper()
	old := os.Stdout
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	os.Stdout = w
	out := make(chan string)
	go func() {
		blob, _ := io.ReadAll(r)
		out <- string(blob)
	}()
	err = cmd(args)
	w.Close()
	os.Stdout = old
	return <-out, err
}

// must is run for a command that has to work.
func must(t *testing.T, cmd func([]string) error, args ...string) string {
	t.Helper()
	out, err := run(t, cmd, args...)
	if err != nil {
		t.Fatalf("fluxq %s: %v\n%s", strings.Join(args, " "), err, out)
	}
	return out
}

// eventually retries a check that depends on the server's own loops.
func eventually(t *testing.T, what string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for !check() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for: %s", what)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

// startServe runs `fluxq serve` with these flags until the test ends.
func startServe(t *testing.T, args ...string) {
	t.Helper()
	done := make(chan struct{})
	stopped := make(chan error, 1)
	go func() { stopped <- serve(args, done) }()
	t.Cleanup(func() {
		close(done)
		select {
		case err := <-stopped:
			if err != nil {
				t.Errorf("serve: %v", err)
			}
		case <-time.After(15 * time.Second):
			t.Error("serve did not shut down")
		}
	})
	select {
	case err := <-stopped:
		t.Fatalf("serve exited at once: %v", err)
	case <-time.After(50 * time.Millisecond):
	}
}

func waitHealthy(t *testing.T, client *http.Client, url string) {
	t.Helper()
	eventually(t, "the control plane to answer", func() bool {
		resp, err := client.Get(url + "/healthz")
		if err != nil {
			return false
		}
		resp.Body.Close()
		return resp.StatusCode == http.StatusOK
	})
}

func writeFile(t *testing.T, path, content string) string {
	t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatal(err)
	}
	return path
}

// isolate points every setting the client reads at this test's own directory.
func isolate(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	for _, k := range []string{"FLUXQ_KEY", "FLUXQ_PIN", "FLUXQ_CACERT", "FLUXQ_SECRET", "FLUXQ_ENROLL_TOKEN", "FLUX_URI"} {
		t.Setenv(k, "")
	}
	return dir
}

// The whole hardened path as the README walks it: key, serve with TLS, enroll,
// agent init and run, signed submit, an allocation, revoke.
func TestHardenedWalkthrough(t *testing.T) {
	dir := isolate(t)
	// The site is a real Flux instance. The agent commands below find it the
	// way an agent on a login node does: through the flux on the PATH.
	site := fluxtest.Start(t, 4)
	t.Setenv("FLUX_URI", site.URI)
	var err error

	// 1. The user's key.
	keyPath := filepath.Join(dir, "keys", "user.key")
	out := must(t, runKey, "generate", "--out", keyPath)
	pub := regexp.MustCompile(`ed25519:\S+`).FindString(out)
	if pub == "" || !strings.Contains(out, "key id:") {
		t.Fatalf("key generate must print the public key:\n%s", out)
	}
	if _, err := run(t, runKey, "generate", "--out", keyPath); err == nil {
		t.Fatal("key generate must never overwrite a key")
	}
	if info, err := os.Stat(keyPath); err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("the user key must be 0600: %v", err)
	}
	t.Setenv("FLUXQ_KEY", keyPath)

	// 2. The control plane, for that key, on a self-signed certificate.
	addr := freeAddr(t)
	url := "https://" + addr
	tlsDir := filepath.Join(dir, "tls")
	startServe(t, "--owner-key", pub, "--tls-auto", tlsDir, "--public-url", url, "--addr", addr,
		"--queue", "sqlite", "--dsn", "file:"+filepath.Join(dir, "q.db")+"?_txlock=immediate",
		"--heartbeat", "1s", "--matcher", "sim")
	var pin string
	eventually(t, "the TLS certificate", func() bool {
		pin, err = identity.PinOfFile(filepath.Join(tlsDir, "tls.crt"))
		return err == nil
	})
	t.Setenv("FLUXQ_PIN", pin)
	client, err := apiClient()
	if err != nil {
		t.Fatal(err)
	}
	waitHealthy(t, client, url)
	S := []string{"--server", url}

	// Without the pin the self-signed server is not trusted; without the key
	// it does not answer.
	t.Setenv("FLUXQ_PIN", "")
	if _, err := run(t, runAgents, S...); err == nil {
		t.Fatal("a self-signed control plane must not be trusted without its pin")
	}
	t.Setenv("FLUXQ_PIN", pin)
	t.Setenv("FLUXQ_KEY", "")
	if _, err := run(t, runAgents, S...); err == nil || !strings.Contains(err.Error(), "401") {
		t.Fatalf("a hardened control plane must refuse an unsigned client: %v", err)
	}
	t.Setenv("FLUXQ_KEY", keyPath)

	// 3. Invite the site.
	if _, err := run(t, runEnroll, S...); err == nil {
		t.Error("enroll needs a cluster name")
	}
	out = must(t, runEnroll, append(S, "--cluster", "hazel", "--manager", "flux", "--allocations")...)
	token := regexp.MustCompile(`fqe1\.[A-Za-z0-9_-]+`).FindString(out)
	if token == "" {
		t.Fatalf("enroll must print a token:\n%s", out)
	}

	// 4. On the site.
	agentDir := filepath.Join(dir, "agent")
	if _, err := run(t, runAgent, "init", "--dir", agentDir, "--token", token); err == nil {
		t.Error("agent init needs the principal")
	}
	out = must(t, runAgent, "init", "--dir", agentDir, "--token", token, "--principal", pub)
	if !strings.Contains(out, `cluster "hazel"`) || !strings.Contains(out, "policy.json") {
		t.Fatalf("agent init:\n%s", out)
	}
	cfg, err := siteagent.ReadConfig(agentDir)
	if err != nil || cfg.Pin != pin || cfg.URL != url {
		t.Fatalf("the agent must have taken the URL and the pin from the token: %+v %v", cfg, err)
	}
	if _, err := run(t, runAgent, "init", "--dir", filepath.Join(dir, "again"), "--token", token, "--principal", pub); err == nil {
		t.Fatal("an enrollment token must work once")
	}
	// init leaves an options file with everything commented out, so the
	// agent runs on its defaults until the owner edits it.
	// What jobs write stays at the site unless its policy lets it leave.
	sitePolicy, _, err := siteagent.LoadPolicy(siteagent.PolicyPath(agentDir))
	if err != nil || sitePolicy.SendOutput {
		t.Fatalf("a new policy keeps output at the site: %+v %v", sitePolicy, err)
	}
	sitePolicy.SendOutput = true
	if err := siteagent.SavePolicy(siteagent.PolicyPath(agentDir), sitePolicy); err != nil {
		t.Fatal(err)
	}
	optionsFile := siteagent.OptionsPath(agentDir)
	if blob, err := os.ReadFile(optionsFile); err != nil || string(blob) != siteagent.OptionsTemplate {
		t.Fatalf("agent init must write the options template: %v", err)
	}
	if out := must(t, runAgent, "options", "--dir", agentDir); !strings.Contains(out, "wait:               scheduler") ||
		!strings.Contains(out, "decline_over_wait:  0s") || !strings.Contains(out, "scheduler:          flux") {
		t.Fatalf("agent options, with the template untouched:\n%s", out)
	}
	out = must(t, runAgent, "run", "--dir", agentDir, "--once")
	if !strings.Contains(out, "wait estimate scheduler; takes all that policy allows") {
		t.Fatalf("agent run must say what it is running with:\n%s", out)
	}
	// What the owner writes there is what the agent runs with ...
	writeFile(t, optionsFile, "wait: windowed\ndecline_over_wait: 30m\n")
	if out := must(t, runAgent, "run", "--dir", agentDir, "--once"); !strings.Contains(out, "wait estimate windowed; declines work that would wait over 30m0s") {
		t.Fatalf("agent run must take its options from the file:\n%s", out)
	}
	// ... a flag overrides the file for one run, and another file can be named ...
	if out := must(t, runAgent, "run", "--dir", agentDir, "--once", "--wait", "fcfs", "--decline-over-wait", "0"); !strings.Contains(out, "wait estimate fcfs; takes all that policy allows") {
		t.Fatalf("a flag must override the options file:\n%s", out)
	}
	other := writeFile(t, filepath.Join(dir, "other.yaml"), "decline_over_wait: 1h\n")
	if out := must(t, runAgent, "run", "--dir", agentDir, "--once", "--config", other); !strings.Contains(out, "wait estimate scheduler; declines work that would wait over 1h0m0s") {
		t.Fatalf("--config must name the options file:\n%s", out)
	}
	// ... and a file the agent cannot make sense of stops it from starting.
	writeFile(t, optionsFile, "wiat: windowed\n")
	if _, err := run(t, runAgent, "run", "--dir", agentDir, "--once"); err == nil || !strings.Contains(err.Error(), "wiat") {
		t.Fatalf("a misspelt option must be refused, naming it: %v", err)
	}
	if _, err := run(t, runAgent, "run", "--dir", agentDir, "--once", "--config", filepath.Join(dir, "missing.yaml")); err == nil {
		t.Fatal("a --config file that does not exist must be refused")
	}
	writeFile(t, optionsFile, siteagent.OptionsTemplate)
	must(t, runAgent, "run", "--dir", agentDir, "--once")

	// 5. Back on the user's machine.
	out = must(t, runAgents, S...)
	if !strings.Contains(out, "hazel") || !strings.Contains(out, cfg.Agent) || !strings.Contains(out, "ok") {
		t.Fatalf("agents must list hazel as ok:\n%s", out)
	}
	if out := must(t, clusterList, S...); !strings.Contains(out, "hazel") || !strings.Contains(out, "agent") {
		t.Fatalf("the site must be in the fleet, dispatched through its agent:\n%s", out)
	}
	jobFile := writeFile(t, filepath.Join(dir, "job.json"), hostnameJob)
	if out := must(t, runSatisfy, append(S, "--file", jobFile)...); !strings.Contains(out, "hazel") {
		t.Fatalf("satisfy must offer hazel:\n%s", out)
	}
	// The same answer as JSON, for a program that chooses.
	var offered []struct {
		Cluster string `json:"cluster"`
	}
	if out := must(t, runSatisfy, append(S, "--json", "--file", jobFile)...); json.Unmarshal([]byte(out), &offered) != nil ||
		len(offered) == 0 || offered[0].Cluster != "hazel" {
		t.Fatalf("satisfy --json must be JSON that offers hazel:\n%s", out)
	}
	// --why also says what a site that cannot run the job lacks: here the
	// site has said nothing of its software.
	needs := writeFile(t, filepath.Join(dir, "needs.json"), strings.Replace(hostnameJob, `"version":1,`,
		`"version":1,"requires":{"software":[{"type":"lammps","count":1}]},`, 1))
	if out := must(t, runSatisfy, append(S, "--why", "--file", needs)...); !strings.Contains(out, "hazel: cannot run it; what it lacks: software") {
		t.Fatalf("satisfy --why must say what hazel lacks:\n%s", out)
	}
	if out := must(t, runSatisfy, append(S, "--why", "--file", jobFile)...); !strings.Contains(out, "hazel") || strings.Contains(out, "lacks") {
		t.Fatalf("satisfy --why for a job hazel can run:\n%s", out)
	}
	// How the control plane chooses is read, and changed while it runs: an
	// experiment sets one rule against another without a restart.
	if out := must(t, runRule, S...); !strings.Contains(out, "scorer: default") {
		t.Fatalf("rule must show the rule it was started with:\n%s", out)
	}
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--unknown-wait", "none", "--forget")...)...); !strings.Contains(out, "scorer: wait") ||
		!strings.Contains(out, "forgot what was learned of 1 sites") {
		t.Fatalf("rule set must change the rule and say what it forgot:\n%s", out)
	}
	if out := must(t, runRule, S...); !strings.Contains(out, "scorer: wait") {
		t.Fatalf("the rule that was set must be the one in force:\n%s", out)
	}
	if _, err := run(t, runRule, append([]string{"set"}, append(S, "--scorer", "fastest")...)...); err == nil || !strings.Contains(err.Error(), "fastest") {
		t.Fatalf("a rule that does not exist must be refused, naming it: %v", err)
	}
	// What decides which waiting jobs go is changed the same way, and stays
	// as it is when a change of rule does not name it.
	if out := must(t, runRule, S...); !strings.Contains(out, "hold:   backfill") {
		t.Fatalf("rule must show the hold the control plane was started with:\n%s", out)
	}
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--hold", "fcfs")...)...); !strings.Contains(out, "hold:   fcfs") {
		t.Fatalf("rule set --hold must change the hold:\n%s", out)
	}
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "spread")...)...); !strings.Contains(out, "scorer: spread") || !strings.Contains(out, "hold:   fcfs") {
		t.Fatalf("a change of rule that names no hold must leave the hold:\n%s", out)
	}
	if _, err := run(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--hold", "lottery")...)...); err == nil || !strings.Contains(err.Error(), "lottery") {
		t.Fatalf("a hold that does not exist must be refused, naming it: %v", err)
	}
	if out := must(t, runRule, S...); !strings.Contains(out, "scorer: spread") || !strings.Contains(out, "hold:   fcfs") {
		t.Fatalf("a change that was refused must change nothing:\n%s", out)
	}
	// The wait a site is ranked on can be the control plane's own estimate,
	// which is learned from the event log: a rule says what stretch of the
	// log it starts from.
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--wait-from", "mixed", "--history", "none")...)...); !strings.Contains(out, "each counted by its record at the site") ||
		!strings.Contains(out, "the estimate of waits starts from nothing") {
		t.Fatalf("rule set --wait-from mixed --history none:\n%s", out)
	}
	if _, err := run(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--history", "9..2")...)...); err == nil || !strings.Contains(err.Error(), "9..2") {
		t.Fatalf("a history that is not a stretch of the log must be refused, naming it: %v", err)
	}
	if _, err := run(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--wait-from", "guess")...)...); err == nil || !strings.Contains(err.Error(), "guess") {
		t.Fatalf("a wait source that does not exist must be refused, naming it: %v", err)
	}
	// When a job that has not started is taken back to be placed again is
	// part of the rule too, and like the rest it is off unless named.
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "cost", "--wait-value", "20", "--wait-from", "mixed", "--move-after", "3m", "--patience", "15m")...)...); !strings.Contains(out, "moves:  a job not started after 3m0s is moved") ||
		!strings.Contains(out, "a job not started after 15m0s is taken back") {
		t.Fatalf("rule set --move-after --patience:\n%s", out)
	}
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait")...)...); !strings.Contains(out, "moves:  a job stays where it is placed") {
		t.Fatalf("a rule that names no move must leave jobs where they are placed:\n%s", out)
	}
	if _, err := run(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--move-after", "10m", "--patience", "5m")...)...); err == nil || !strings.Contains(err.Error(), "patience") {
		t.Fatalf("a patience shorter than move-after must be refused: %v", err)
	}
	markBefore := strings.TrimSpace(must(t, runEvents, append(S, "--head")...))
	if n, err := strconv.Atoi(markBefore); err != nil || n <= 0 {
		t.Fatalf("events --head must print the newest event's number: %q", markBefore)
	}
	must(t, runRule, append([]string{"set"}, append(S, "--scorer", "default", "--hold", "backfill")...)...)
	out = must(t, runSubmit, append(S, "--file", jobFile)...)
	id := regexp.MustCompile(`job-\d+`).FindString(out)
	if id == "" {
		t.Fatalf("submit must print the job id:\n%s", out)
	}

	// The agent collects the offer and hands the signed jobspec to flux,
	// which runs it.
	eventually(t, "the job to reach the site's scheduler", func() bool {
		must(t, runAgent, "run", "--dir", agentDir, "--once")
		return len(site.Jobs()) > 0
	})
	inFlux := site.Jobs()[0]
	var held struct {
		Tasks      []struct{ Command []string }
		Attributes struct {
			User struct {
				Fluxq struct{ Work string }
			}
		}
	}
	if err := json.Unmarshal(site.Jobspec(inFlux.ID), &held); err != nil || len(held.Tasks) != 1 ||
		strings.Join(held.Tasks[0].Command, " ") != "hostname" || held.Attributes.User.Fluxq.Work != id {
		t.Fatalf("flux was not given the signed job, tagged with its work id:\n%s", site.Jobspec(inFlux.ID))
	}
	if res := site.WaitResult(inFlux.ID); res != "COMPLETED" {
		t.Fatalf("the job ended %s in flux", res)
	}
	eventually(t, "the job to be reported complete", func() bool {
		must(t, runAgent, "run", "--dir", agentDir, "--once")
		return strings.Contains(must(t, runJobs, S...), "COMPLETED")
	})
	// The job that ran is in the log, and the estimate of waits is learned
	// from the log: all of it, or a stretch of it, at any time.
	markAfter := strings.TrimSpace(must(t, runEvents, append(S, "--head")...))
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--wait-from", "mixed", "--history", "all")...)...); !strings.Contains(out, "learned again from") ||
		strings.Contains(out, "from 0 events") {
		t.Fatalf("rule set --history all after a job has run:\n%s", out)
	}
	if out := must(t, runSatisfy, append(S, "--json", "--file", jobFile)...); !strings.Contains(out, "the control plane's estimate") {
		t.Fatalf("with --wait-from mixed and a job seen to run, satisfy must rank hazel on the control plane's estimate:\n%s", out)
	}
	if out := must(t, runRule, append([]string{"set"}, append(S, "--scorer", "wait", "--wait-from", "mixed", "--history", markBefore+".."+markAfter)...)...); !strings.Contains(out, "learned again from") ||
		strings.Contains(out, "from 0 events") {
		t.Fatalf("rule set --history FROM..TO over the job that ran:\n%s", out)
	}
	must(t, runRule, append([]string{"set"}, append(S, "--scorer", "default", "--history", "all")...)...)
	if out := must(t, runJob, append(S, id)...); !strings.Contains(out, "hazel") {
		t.Errorf("job %s must say where it ran:\n%s", id, out)
	}
	// What the job wrote came back with the news that it ended.
	host, _ := os.Hostname()
	if out := must(t, runLog, append(S, id)...); host == "" || !strings.Contains(out, host) {
		t.Errorf("fluxq log must show what the job wrote at the site (hostname: %q):\n%s", host, out)
	}

	// The site pauses its agent, which is still pulling, and resumes it.
	if out := must(t, runAgent, "pause", "--dir", agentDir, "--reason", "maintenance"); !strings.Contains(out, "paused") {
		t.Errorf("agent pause:\n%s", out)
	}
	must(t, runAgent, "run", "--dir", agentDir, "--once")
	if out := must(t, runAgents, S...); !strings.Contains(out, "paused at the site") {
		t.Fatalf("agents must show the site as paused:\n%s", out)
	}
	if out := must(t, runAgent, "resume", "--dir", agentDir); !strings.Contains(out, "resumed") {
		t.Errorf("agent resume:\n%s", out)
	}
	must(t, runAgent, "run", "--dir", agentDir, "--once")
	if out := must(t, runAgents, S...); strings.Contains(out, "paused") {
		t.Fatalf("agents must show the site taking work again:\n%s", out)
	}
	if _, err := run(t, runAgent, "pause"); err == nil {
		t.Error("agent pause needs a directory")
	}

	// 6. An allocation made at the site joins the fleet as a cluster of its own.
	out = must(t, runAgent, "alloc", "--dir", agentDir, "--nodes", "2", "--time", "5m")
	batch := site.WaitCount(2)[1] // the allocation is a batch job at the site
	if batch.Name != "fluxq-a1" || !strings.Contains(out, batch.ID) || !strings.Contains(out, "hazel.a1") {
		t.Fatalf("agent alloc should name the site's batch job %+v:\n%s", batch, out)
	}
	site.WaitState(batch.ID, "RUN")
	if out := must(t, runAgent, "allocs", "--dir", agentDir); !strings.Contains(out, "hazel.a1") || !strings.Contains(out, "active") {
		t.Fatalf("agent allocs:\n%s", out)
	}
	eventually(t, "the allocation to join the fleet", func() bool {
		must(t, runAgent, "run", "--dir", agentDir, "--once")
		return strings.Contains(must(t, clusterList, S...), "hazel.a1")
	})
	if out := must(t, runAgents, S...); !strings.Contains(out, "hazel.a1") {
		t.Errorf("agents must list the allocation under its agent:\n%s", out)
	}
	must(t, runAgent, "release", "--dir", agentDir, "--name", "a1")
	if res := site.WaitResult(batch.ID); res != "CANCELED" {
		t.Errorf("releasing the allocation should end its batch job; it ended %s", res)
	}
	if _, err := run(t, runAgent, "release", "--dir", agentDir, "--name", "a1"); err == nil {
		t.Error("releasing an allocation twice must be an error")
	}
	eventually(t, "the released allocation to leave the fleet", func() bool {
		must(t, runAgent, "run", "--dir", agentDir, "--once")
		return !strings.Contains(must(t, clusterList, S...), "hazel.a1")
	})

	if out := must(t, runCancel, append(S, "all")...); !strings.Contains(out, "cancelled") {
		t.Errorf("cancel all:\n%s", out)
	}

	// A signed request is never sent in the clear to another machine.
	if _, err := run(t, runAgents, "--server", "http://control.example.org:8080"); err == nil || !strings.Contains(err.Error(), "plain http") {
		t.Errorf("a signed request over plain http to a remote host must be refused, got %v", err)
	}

	// 7. Cut the agent off.
	if _, err := run(t, runAgent, "revoke"); err == nil {
		t.Error("agent revoke needs an id")
	}
	must(t, runAgent, append([]string{"revoke"}, append(S, "--id", cfg.Agent)...)...)
	if _, err := run(t, runAgent, "run", "--dir", agentDir, "--once"); err == nil {
		t.Fatal("a revoked agent must be refused")
	}
	if out := must(t, clusterList, S...); strings.Contains(out, "hazel") {
		t.Errorf("a revoked agent's cluster must leave the fleet:\n%s", out)
	}
	if out := must(t, runAgents, S...); !strings.Contains(out, "revoked") {
		t.Errorf("a revoked agent stays listed, as revoked:\n%s", out)
	}
}

// The open prototype server, driven through the cluster and job commands.
func TestOpenServerWalkthrough(t *testing.T) {
	dir := isolate(t)
	addr := freeAddr(t)
	url := "http://" + addr
	startServe(t, "--dev", "--addr", addr, "--matcher", "sim")
	waitHealthy(t, http.DefaultClient, url)
	S := []string{"--server", url}

	if out := must(t, runManagers, S...); !strings.Contains(out, "flux-operator") {
		t.Fatalf("managers:\n%s", out)
	}
	if out := must(t, clusterList, S...); !strings.Contains(out, "no clusters") {
		t.Fatalf("an empty fleet:\n%s", out)
	}
	if _, err := run(t, runCluster, append([]string{"register"}, S...)...); err == nil {
		t.Error("cluster register needs a name and a manager")
	}
	out := must(t, runCluster, append([]string{"register", "--name", "alpha", "--manager", "flux-operator"}, S...)...)
	m := regexp.MustCompile(`secret: (\S+)`).FindStringSubmatch(out)
	if m == nil || !strings.Contains(out, "the cluster is empty") {
		t.Fatalf("cluster register must print the secret:\n%s", out)
	}
	secret := m[1]

	g := graph.BuildContainment("alpha", graph.FluxOperator, "flux-operator://alpha", []graph.NodeSpec{{Count: 3, Cores: 8}}, nil)
	raw, err := g.JSON()
	if err != nil {
		t.Fatal(err)
	}
	jgf := writeFile(t, filepath.Join(dir, "containment.json"), string(raw))
	sub := func(args ...string) []string {
		return append(append([]string{"subsystem"}, args...), S...)
	}
	if _, err := run(t, runCluster, sub("register", "--cluster", "alpha", "--file", jgf, "--descriptive=false", "--secret", "wrong")...); err == nil {
		t.Fatal("a subsystem edit with the wrong secret must be refused")
	}
	must(t, runCluster, sub("register", "--cluster", "alpha", "--file", jgf, "--descriptive=false", "--secret", secret)...)
	// The secret can also come from the environment, and the name from the file.
	t.Setenv("FLUXQ_SECRET", secret)
	arch := writeFile(t, filepath.Join(dir, "architecture.json"), string(raw))
	must(t, runCluster, sub("register", "--cluster", "alpha", "--file", arch)...)
	if out := must(t, clusterList, S...); !strings.Contains(out, "alpha") || !strings.Contains(out, "architecture") {
		t.Fatalf("cluster list:\n%s", out)
	}
	must(t, runCluster, sub("unregister", "--cluster", "alpha", "--name", "architecture")...)
	for _, bad := range [][]string{{}, {"nope"}, sub(), sub("nope"), sub("register"), sub("unregister")} {
		if _, err := run(t, runCluster, bad...); err == nil {
			t.Errorf("fluxq cluster %v must be a usage error", bad)
		}
	}

	jobFile := writeFile(t, filepath.Join(dir, "job.json"), hostnameJob)
	if out := must(t, runSatisfy, append(S, "--file", jobFile)...); !strings.Contains(out, "alpha") {
		t.Fatalf("satisfy:\n%s", out)
	}
	if _, err := run(t, runSubmit, S...); err == nil {
		t.Error("submit needs a file")
	}
	if _, err := run(t, runSubmit, append(S, "--file", filepath.Join(dir, "missing.json"))...); err == nil {
		t.Error("submit of a missing file must be an error")
	}
	id := regexp.MustCompile(`job-\d+`).FindString(must(t, runSubmit, append(S, "--file", jobFile)...))
	if id == "" {
		t.Fatal("submit must print the job id")
	}
	eventually(t, "the emulated job to complete", func() bool {
		return strings.Contains(must(t, runJobs, S...), "COMPLETED")
	})
	if out := must(t, runJob, append(S, "--id", id)...); !strings.Contains(out, "alpha") {
		t.Errorf("job:\n%s", out)
	}
	must(t, runLog, append(S, id)...)
	for name, cmd := range map[string]func([]string) error{"job": runJob, "log": runLog, "cancel": runCancel} {
		if _, err := run(t, cmd, S...); err == nil {
			t.Errorf("fluxq %s needs an id", name)
		}
		if _, err := run(t, cmd, append(S, "job-9999")...); err == nil {
			t.Errorf("fluxq %s of an unknown job must be an error", name)
		}
	}
	second := regexp.MustCompile(`job-\d+`).FindString(must(t, runSubmit, append(S, "--file", jobFile)...))
	if out := must(t, runCancel, append(S, second)...); !strings.Contains(out, second) {
		t.Errorf("cancel:\n%s", out)
	}
	must(t, runCancel, append(S, "all")...)

	// An open server hosts no agents.
	if _, err := run(t, runEnroll, append(S, "--cluster", "hazel")...); err == nil {
		t.Error("an open server must not hand out enrollment tokens")
	}
	if _, err := run(t, runAgents, S...); err == nil {
		t.Error("an open server has no agents to list")
	}

	if _, err := run(t, runCluster, append([]string{"unregister"}, S...)...); err == nil {
		t.Error("cluster unregister needs a name")
	}
	must(t, runCluster, append([]string{"unregister", "--name", "alpha"}, S...)...)
	if out := must(t, clusterList, S...); strings.Contains(out, "alpha") {
		t.Errorf("an unregistered cluster must be gone:\n%s", out)
	}
	// Nothing is listening here.
	if _, err := run(t, runJobs, "--server", "http://"+freeAddr(t)); err == nil {
		t.Error("a server that is not there must be an error")
	}
}

func TestAgentCommandUsage(t *testing.T) {
	isolate(t)
	empty := t.TempDir()
	for _, args := range [][]string{
		{}, {"nope"}, {"init"}, {"run"}, {"alloc"}, {"allocs"}, {"release"}, {"revoke"},
		{"run", "--dir", empty}, {"alloc", "--dir", empty}, {"allocs", "--dir", empty},
		{"init", "--dir", empty, "--token", "not-a-token", "--principal", "ed25519:AAAA"},
	} {
		if _, err := run(t, runAgent, args...); err == nil {
			t.Errorf("fluxq agent %v must be an error", args)
		}
	}
	for _, args := range [][]string{{}, {"nope"}} {
		if _, err := run(t, runKey, args...); err == nil {
			t.Errorf("fluxq key %v must be an error", args)
		}
	}
	if !contains([]string{"a", "b"}, "b") || contains([]string{"a"}, "b") {
		t.Error("contains")
	}
}

// A key file that others can read stops the client; it is not skipped.
func TestClientRefusesAnExposedKey(t *testing.T) {
	dir := isolate(t)
	if priv, id, err := userKey(); priv != nil || id != "" || err != nil {
		t.Fatalf("with no key configured the client is unsigned: %v %q %v", priv, id, err)
	}
	keyPath := filepath.Join(dir, "user.key")
	must(t, runKey, "generate", "--out", keyPath)
	t.Setenv("FLUXQ_KEY", keyPath)
	if priv, id, err := userKey(); priv == nil || !strings.HasPrefix(id, "k_") || err != nil {
		t.Fatalf("the key must load: %q %v", id, err)
	}
	if err := os.Chmod(keyPath, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := userKey(); err == nil {
		t.Fatal("a key others can read must be refused")
	}
	if _, err := run(t, runJobs, "--server", "http://127.0.0.1:1"); err == nil || !strings.Contains(err.Error(), "user key") {
		t.Errorf("a command must stop on an exposed key rather than go unsigned: %v", err)
	}
	// The default location is used when it exists.
	t.Setenv("FLUXQ_KEY", "")
	must(t, runKey, "generate")
	if priv, _, err := userKey(); priv == nil || err != nil {
		t.Errorf("a key at the default path must be found: %v", err)
	}
	if !strings.HasPrefix(defaultKeyPath(), dir) {
		t.Errorf("the default key path must be under the home directory: %s", defaultKeyPath())
	}
}

func TestBuildMatcher(t *testing.T) {
	logger := log.New(io.Discard, "", 0)
	for _, c := range []struct{ placement, feasibility string }{
		{"sim", ""}, {"sim", "sim"}, {"foldmatch", ""}, {"foldmatch", "matchbox"},
		{"sim", "matchbox:twostage"}, {"sim", "foldmatch"},
	} {
		m, err := buildMatcher(logger, c.placement, c.feasibility)
		if err != nil || m == nil {
			t.Errorf("--matcher %q --feasibility %q: %v", c.placement, c.feasibility, err)
		}
	}
	for _, c := range []struct{ placement, feasibility, why string }{
		{"nope", "", "--matcher"},
		{"sim", "nope", "--feasibility"},
		{"matchbox", "", "feasibility only"},
		{"sim", "matchbox:nope", "--feasibility"},
	} {
		if _, err := buildMatcher(logger, c.placement, c.feasibility); err == nil || !strings.Contains(err.Error(), c.why) {
			t.Errorf("--matcher %q --feasibility %q: want an error about %q, got %v", c.placement, c.feasibility, c.why, err)
		}
	}
}

// Every connection is bounded, and a long poll still fits inside the bounds.
func TestServerTimeouts(t *testing.T) {
	for _, hb := range []time.Duration{0, time.Second, 5 * time.Minute} {
		srv := newHTTPServer(":0", http.NewServeMux(), hb)
		if srv.ReadHeaderTimeout <= 0 || srv.ReadTimeout <= 0 || srv.IdleTimeout <= 0 || srv.MaxHeaderBytes <= 0 {
			t.Errorf("heartbeat %s: every timeout must be set: %+v", hb, srv)
		}
		if srv.WriteTimeout <= hb {
			t.Errorf("heartbeat %s: the write timeout (%s) must outlast a long poll", hb, srv.WriteTimeout)
		}
		if srv.TLSConfig == nil || srv.TLSConfig.MinVersion < 0x0303 {
			t.Errorf("heartbeat %s: TLS 1.2 is the floor", hb)
		}
	}
}

func TestServeRefusesUnsafeFlags(t *testing.T) {
	dir := isolate(t)
	pub, _, _ := identity.GenerateKey()
	key := identity.EncodePublic(pub)
	done := make(chan struct{})
	close(done)
	for name, args := range map[string][]string{
		"hardened without TLS":            {"--owner-key", key, "--addr", freeAddr(t), "--matcher", "sim"},
		"a bad owner key":                 {"--owner-key", "nobody", "--insecure-http", "--addr", freeAddr(t), "--matcher", "sim"},
		"an unknown queue":                {"--queue", "nope", "--matcher", "sim"},
		"an unknown matcher":              {"--matcher", "nope"},
		"an address with no port":         {"--addr", ":", "--matcher", "sim"},
		"an address that is no address":   {"--addr", "8443", "--matcher", "sim"},
		"a public URL with an empty port": {"--owner-key", key, "--insecure-http", "--public-url", "https://192.0.2.1:", "--addr", freeAddr(t), "--matcher", "sim"},
		"a public URL with no host":       {"--owner-key", key, "--insecure-http", "--public-url", "control.example.org", "--addr", freeAddr(t), "--matcher", "sim"},
		"a missing fleet dir":             {"--fleet", filepath.Join(dir, "missing"), "--addr", freeAddr(t), "--matcher", "sim"},
	} {
		if err := serve(args, done); err == nil {
			t.Errorf("%s: serve must refuse to start", name)
		}
	}
	// The owner key may be given as a file, and plain HTTP only when asked for.
	keyFile := writeFile(t, filepath.Join(dir, "owner.pub"), key+"\n")
	if err := serve([]string{"--owner-key", keyFile, "--insecure-http", "--addr", freeAddr(t), "--matcher", "sim"}, done); err != nil {
		t.Errorf("serve with a key file and --insecure-http: %v", err)
	}
	if got := hostsOf("https://control.example.org:8443/x"); fmt.Sprint(got) != "[control.example.org]" {
		t.Errorf("hostsOf: %v", got)
	}
	if got := hostsOf(""); got != nil {
		t.Errorf("hostsOf of nothing: %v", got)
	}
}

// Every client command finds the server the same way: --server, else
// $FLUXQ_SERVER, else this machine.
func TestServerDefault(t *testing.T) {
	const env, flagged = "https://control.example.org:8443", "https://other.example.org:1"
	servers := func(args ...string) []string {
		fs := flag.NewFlagSet("x", flag.ContinueOnError)
		f := serverFlag(fs)
		if err := fs.Parse(args); err != nil {
			t.Fatal(err)
		}
		a, _ := idArg(args)
		b, _ := serverAndArg(args)
		return []string{*f, a, b}
	}
	check := func(want string, args ...string) {
		t.Helper()
		for i, got := range servers(args...) {
			if got != want {
				t.Errorf("parser %d with %v: server %q, want %q", i, args, got, want)
			}
		}
	}
	t.Setenv("FLUXQ_SERVER", "")
	check("http://localhost:8080")
	t.Setenv("FLUXQ_SERVER", env)
	check(env)
	check(flagged, "--server", flagged)
}

// How the site estimates and decides is chosen when its agent is started, and
// a choice that does not exist is refused before anything runs.
func TestAgentRunRefusesUnknownChoices(t *testing.T) {
	dir := filepath.Join(isolate(t), "agent")
	for name, args := range map[string][]string{
		"an unknown wait estimator": {"run", "--dir", dir, "--once", "--wait", "oracle"},
		"a negative wait limit":     {"run", "--dir", dir, "--once", "--decline-over-wait", "-5m"},
	} {
		err := runAgent(args)
		if err == nil || strings.Contains(err.Error(), "not an enrolled agent directory") {
			t.Errorf("%s: want the flag refused, got %v", name, err)
		}
	}
}
