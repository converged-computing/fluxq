"""The control plane, from Python: what `fluxq` does at a terminal, as calls.

Everything goes through the `fluxq` program, so there is one client that
signs requests and jobs and checks the server's key, and this is a thin layer
over it. The program reads where the control plane is and who you are from
the environment, as it does at a terminal: $FLUXQ_SERVER, $FLUXQ_KEY,
$FLUXQ_PIN or $FLUXQ_CACERT.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import tempfile
from typing import Any, Optional

# States a job does not leave.
OVER = ("COMPLETED", "FAILED", "CANCELLED")


class ControlError(RuntimeError):
    """`fluxq` could not be run, or said no."""


class Control:
    def __init__(self, binary: Optional[str] = None, server: Optional[str] = None):
        self.binary = binary or os.environ.get("FLUXQ_BIN") or shutil.which("fluxq") or "fluxq"
        self.server = server

    def run(self, *args: str, timeout: Optional[float] = None, check: bool = True) -> str:
        """Run one fluxq command and return what it printed."""
        cmd = [self.binary, *args]
        if self.server:
            cmd += ["--server", self.server]
        try:
            done = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        except FileNotFoundError:
            raise ControlError(f"{self.binary} was not found (set FLUXQ_BIN, or put fluxq on PATH)")
        if check and done.returncode != 0:
            said = (done.stderr or done.stdout).strip()
            raise ControlError(f"fluxq {' '.join(args[:2])}: {said or 'exit %d' % done.returncode}")
        return done.stdout

    # ---- what is there ----

    def clusters(self) -> list[dict]:
        """Every cluster of the fleet: name, manager, nodes, and for each of
        its subsystems the set of things in it."""
        return json.loads(self.run("cluster", "list", "--json") or "[]")

    def has(self, cluster: str, subsystem: str = "software") -> list[str]:
        """What one cluster says it has, a line each: 'modules/gcc/12.1.0'.
        Empty when the cluster reports no such subsystem."""
        try:
            out = self.run("cluster", "subsystem", "show", "--cluster", cluster, "--name", subsystem)
        except ControlError as err:
            if "has no" in str(err):
                return []
            raise
        return [line for line in out.splitlines() if line]

    def preferences(self, cluster: str) -> str:
        """How the owner of the account at a cluster's site wants work
        submitted and run there, in their words (the site's preferences.md).
        Empty when the site has none."""
        try:
            return self.run("cluster", "preferences", "--cluster", cluster)
        except ControlError as err:
            if "has no" in str(err):
                return ""
            raise

    def satisfy(self, jobspec: dict) -> dict:
        """Which clusters could run a job, ranked, and what each of the
        others lacks: {"candidates": [...], "trace": {"rejected": [...]}}."""
        with _file(jobspec) as path:
            return json.loads(self.run("satisfy", "--json", "--why", "--file", path))

    # ---- jobs ----

    def submit(self, jobspec: dict, sites: Optional[list[str]] = None) -> str:
        """Sign and submit a job, for any site or only the ones named.
        Returns its id."""
        args = ["submit"]
        if sites:
            args += ["--site", ",".join(sites)]
        with _file(jobspec) as path:
            out = self.run(*args, "--file", path)
        for line in reversed(out.splitlines()):
            line = line.strip()
            if line.startswith("{"):
                return json.loads(line)["id"]
        raise ControlError(f"fluxq submit gave no job id: {out.strip()!r}")

    def job(self, job_id: str) -> dict:
        return json.loads(self.run("job", job_id, "--json"))

    def wait(self, job_id: str, timeout_s: float) -> dict:
        """Wait for a job to be over, and return it. One that is not over at
        the limit is cancelled, and returned as it then is."""
        try:
            # Follows the event log, with no polling; exits when the job ends.
            self.run(
                "events", "--job", job_id, "--follow", "--until-done", timeout=timeout_s, check=False
            )
        except subprocess.TimeoutExpired:
            self.cancel(job_id)
        return self.job(job_id)

    def log(self, job_id: str) -> str:
        """What the job wrote, as far as the site lets it leave: the end of
        it (64 KB), and nothing where the site's policy keeps output there."""
        return self.run("log", job_id, check=False)

    def cancel(self, job_id: str) -> None:
        self.run("cancel", job_id, check=False)


class _file:
    """A jobspec as a file for the length of one command."""

    def __init__(self, doc: Any):
        self.doc = doc

    def __enter__(self) -> str:
        fd, self.path = tempfile.mkstemp(prefix="fluxq-job-", suffix=".json")
        with os.fdopen(fd, "w") as f:
            json.dump(self.doc, f)
        return self.path

    def __exit__(self, *exc) -> None:
        os.unlink(self.path)
