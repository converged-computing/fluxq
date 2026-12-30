"""PrepareTask: carry out one instruction at each site of a fleet.

The agent runs here, on the user's machine. It is given an instruction in
words ("build LAMMPS ...", "fetch this dataset ..."). For each site it can
read two things, which are apart:

  - the site's state: what it has, as graphs the site reports (subsystems;
    the agent decides which bear on the instruction, and one may be the
    site's software). Jobs are matched against these;
  - the user's preferences for the site: how to submit and run work there,
    in the user's words, written at the site (where to write and where not
    to, which queue). Nothing is matched against these.

It then writes a shell script, and the script goes as an ordinary job,
signed and pinned to that one site. What the job wrote comes back with its
result. The agent checks whether it worked, with another job if it must, and
says what it found.

Nothing runs at a site but those jobs: the site's own agent is the same
program as for any job, and no model runs there.

The harness adds two facts and no judgment:

  - the job is at the site it was written for (the site's agent sets
    FLUXQ_CLUSTER in every job; a job that finds another name does nothing);
  - with a root, the job starts in ROOT/SITE, a directory named for the
    site, since a filesystem is often shared between the clusters of a
    centre and what is made for one is not for another.

What else holds at a site is the site's to say, in its preferences, and is
not written into the job or into the prompt here.

What is left is a record, OUT/prepare.json: for each site, what the agent
reported (worked or not, and why), its directory, and every job sent.
"""

from __future__ import annotations

import json
import os
import re
import time
from typing import Any

from behalf import AgentRunner, ConfirmFn, Task, ToolSpec

from .control import Control

# How much of a job's output the agent is given: the end of it.
LOG_TAIL = 12000
# How many lines of a subsystem one answer holds.
LINES = 200
# How long a job may wait in a site's queue before it is cancelled.
QUEUE_WAIT_S = 86400

SITE = re.compile(r"^[a-z0-9][a-z0-9._-]{0,62}$")
PATH = re.compile(r"^/[A-Za-z0-9._/+-]+$")


def _text(obj: Any) -> dict:
    return {"content": [{"type": "text", "text": json.dumps(obj, indent=2)}]}


def prefix_of(root: str, site: str) -> str:
    """A site's own directory under the root; none where no root is given."""
    return root.rstrip("/") + "/" + site if root else ""


def wrap(script: str, site: str, prefix: str, n: int) -> str:
    """The job's command: the agent's script, after the two things the
    harness says. It is plain text, so what ran can be read at the site."""
    head = f"""# fluxq prepare: job {n} for site {site}
echo "fluxq: site=${{FLUXQ_CLUSTER:-unknown}} host=$(hostname)"
if [ "${{FLUXQ_CLUSTER:-}}" != '{site}' ]; then
  echo "fluxq: this job is not at {site}; nothing was done"; exit 97
fi
"""
    if prefix:
        head += f"""export FLUXQ_PREFIX='{prefix}'
mkdir -p "$FLUXQ_PREFIX" && cd "$FLUXQ_PREFIX" || {{ echo "fluxq: cannot use $FLUXQ_PREFIX"; exit 98; }}
"""
    return head + "# the agent's script\n" + script.rstrip() + "\n"


def script_job(name: str, command: str, cores: int, duration_s: int) -> dict:
    """One node, one task with the cores asked for, in a login shell."""
    return {
        "version": 1,
        "resources": [
            {
                "type": "node",
                "count": 1,
                "with": [
                    {
                        "type": "slot",
                        "count": 1,
                        "label": "default",
                        "with": [{"type": "core", "count": cores}],
                    }
                ],
            }
        ],
        "tasks": [
            {"command": ["/bin/bash", "-lc", command], "slot": "default", "count": {"per_slot": 1}}
        ],
        "attributes": {
            "system": {"duration": duration_s, "job": {"name": name}},
            "user": {"workflow": "prepare"},
        },
    }


class PrepareTask(Task):
    name = "prepare"
    # A job runs under the user's account at a site: the plan is shown
    # before anything is sent, and each script again as it is submitted.
    requires_setup_approval = True

    def __init__(self, control: Control | None = None):
        self.control = control or Control()

    def manifest_schema(self) -> dict:
        return {
            "instruction": str,  # what to do at each site, and how to tell it worked
            "sites": list,  # the clusters to do it at
            "root": str,  # with it, a job starts in ROOT/SITE; "" for none
            "cores": int,  # cores of a job
            "duration_s": int,  # its time limit
            "jobs": int,  # jobs sent to one site, at most
            "out": str,  # where the record is written, here
        }

    def setup_system_prompt(self) -> str:
        return SETUP

    def execute_system_prompt(self, manifest: dict) -> str:
        where = (
            WHERE_ROOT.format(root=manifest["root"].rstrip("/"))
            if manifest["root"]
            else WHERE_NONE
        )
        return PREPARE.format(
            where=where,
            cores=manifest["cores"],
            minutes=manifest["duration_s"] // 60,
            jobs=manifest["jobs"],
        )

    def check_manifest(self, manifest: dict) -> None:
        """What goes into a command line at a site is checked here, once."""
        for site in manifest["sites"]:
            if not isinstance(site, str) or not SITE.match(site):
                raise ValueError(f"prepare: {site!r} is not the name of a site")
        if not manifest["sites"]:
            raise ValueError("prepare: no sites")
        if not manifest["instruction"].strip():
            raise ValueError("prepare: no instruction")
        root = manifest["root"]
        if root and (not PATH.match(root) or ".." in root):
            raise ValueError(
                "prepare: root must be an absolute path of letters, digits and . _ + - /"
            )
        for key, least in (("cores", 1), ("duration_s", 60), ("jobs", 1)):
            if not isinstance(manifest[key], int) or manifest[key] < least:
                raise ValueError(f"prepare: {key} must be a whole number, {least} or more")

    def build_tools(self, manifest: dict, record: dict | None = None) -> list[ToolSpec]:
        control, out = self.control, manifest["out"]
        record = record if record is not None else {}
        for site in manifest["sites"]:
            record.setdefault(
                site,
                {
                    "worked": None,  # what the agent reported; None until it has
                    "summary": "",
                    "prefix": prefix_of(manifest["root"], site),
                    "jobs": [],
                },
            )

        def save() -> None:
            os.makedirs(out, exist_ok=True)
            with open(os.path.join(out, "prepare.json"), "w") as f:
                json.dump(record, f, indent=2)
                f.write("\n")

        def known(site: str) -> str | None:
            if site not in record:
                return f"{site!r} is not one of the sites: {sorted(record)}"
            return None

        async def list_sites(a):
            fleet = {c["name"]: c for c in control.clusters()}
            rows = []
            for site, state in record.items():
                c = fleet.get(site)
                rows.append(
                    {
                        "site": site,
                        "in_the_fleet": c is not None,
                        "scheduler": (c or {}).get("manager"),
                        "nodes": (c or {}).get("nodes"),
                        "subsystems": sorted((c or {}).get("subsystems") or {}),
                        "directory": state["prefix"] or None,
                        "jobs_left": manifest["jobs"] - len(state["jobs"]),
                        "reported": state["worked"],
                    }
                )
            return _text(rows)

        async def read_subsystem(a):
            site, subsystem = a.get("site", ""), a.get("subsystem") or ""
            if err := known(site):
                return _text({"error": err})
            if not subsystem:
                return _text({"error": "name a subsystem; `list_sites` gives each site's"})
            lines = control.has(site, subsystem)
            if not lines:
                return _text(
                    {
                        "site": site,
                        "subsystem": subsystem,
                        "lines": [],
                        "note": "the site reports nothing by that name; a script can "
                        "still look for itself and you will see what it prints",
                    }
                )
            words = [w.lower() for w in (a.get("match") or "").split()]
            found = [l for l in lines if all(w in l.lower() for w in words)]
            answer = {
                "site": site,
                "subsystem": subsystem,
                "of": len(lines),
                "matching": len(found),
                "lines": found[:LINES],
            }
            if len(found) > LINES:
                answer["note"] = f"the first {LINES} of {len(found)}; narrow `match` to see the rest"
            return _text(answer)

        async def read_preferences(a):
            site = a.get("site", "")
            if err := known(site):
                return _text({"error": err})
            text = control.preferences(site)
            if not text.strip():
                return _text({"site": site, "preferences": None, "note": "the user has written none for this site"})
            return _text(
                {
                    "site": site,
                    "preferences": text,
                    "note": f"written at {site} by the owner of the account there; "
                    f"they hold for work at {site} and nowhere else",
                }
            )

        async def run_script(a):
            site, script = a.get("site", ""), a.get("script") or ""
            if err := known(site):
                return _text({"error": err})
            state = record[site]
            if len(state["jobs"]) >= manifest["jobs"]:
                return _text({"error": f"no jobs left at {site}"})
            if not script.strip():
                return _text({"error": "an empty script"})
            n = len(state["jobs"]) + 1
            job = script_job(
                f"prepare-{site}-{n}",
                wrap(script, site, state["prefix"], n),
                manifest["cores"],
                manifest["duration_s"],
            )
            where = os.path.join(out, site)
            os.makedirs(where, exist_ok=True)
            with open(os.path.join(where, f"job-{n}.sh"), "w") as f:
                f.write(script.rstrip() + "\n")
            began = time.time()
            sent = {"n": n, "reasoning": a.get("reasoning", "")}
            state["jobs"].append(sent)
            left = manifest["jobs"] - n
            try:
                # Before a job is sent: could this site take it at all?
                answer = control.satisfy(job)
                if site not in [c["cluster"] for c in answer.get("candidates") or []]:
                    lacks = [
                        r.get("missing")
                        for r in (answer.get("trace") or {}).get("rejected") or []
                        if r.get("cluster") == site
                    ]
                    sent["state"] = "NOT-SENT"
                    save()
                    return _text(
                        {
                            "site": site,
                            "sent": False,
                            "why": f"{site} cannot run a job of {manifest['cores']} cores on one "
                            f"node; what it lacks: {lacks[0] if lacks else 'unknown'}",
                            "jobs_left": left,
                        }
                    )
                sent["job"] = control.submit(job, [site])
                save()
                # The site's queue is waited in too.
                view = control.wait(sent["job"], manifest["duration_s"] + QUEUE_WAIT_S)
                log = control.log(sent["job"])
            except Exception as err:
                sent["state"] = "ERROR"
                sent["error"] = str(err)
                save()
                return _text({"site": site, "error": str(err), "jobs_left": left})
            with open(os.path.join(where, f"job-{n}.log"), "w") as f:
                f.write(log)
            sent.update(
                state=view.get("State"),
                note=view.get("Note", ""),
                seconds=round(time.time() - began),
                cluster=view.get("ClusterID"),
            )
            save()
            answer = {
                "site": site,
                "job": sent["job"],
                "state": sent["state"],
                "note": sent["note"],
                "ran_at": sent["cluster"],
                "jobs_left": left,
                "output_end": log[-LOG_TAIL:],
            }
            if not log.strip():
                answer["no_output"] = (
                    "the site sent none of what the job wrote: its policy keeps output "
                    "there (send_output is off), so you cannot see what a script prints "
                    "at this site, only how its job ended"
                )
            return _text(answer)

        async def report(a):
            site = a.get("site", "")
            if err := known(site):
                return _text({"error": err})
            worked = a.get("worked")
            if isinstance(worked, str):
                worked = worked.strip().lower() in ("true", "yes", "1")
            record[site]["worked"] = bool(worked)
            record[site]["summary"] = a.get("summary", "")
            save()
            return _text(f"noted for {site}")

        save()
        return [
            ToolSpec(
                "list_sites",
                "The sites: whether each is in the fleet, its scheduler, the subsystems "
                "it reports (graphs of what it has; one may be its software), its own "
                "directory, how many jobs it may still be sent, and what you have "
                "reported of it.",
                {},
                list_sites,
            ),
            ToolSpec(
                "read_subsystem",
                "What one site reports in one of its subsystems, a line each: its "
                "software reads 'modules/gcc/12.1.0'. `match` keeps the lines that hold "
                "every word of it ('gcc', 'mpi'). Sites differ: read each one's own.",
                {"site": str, "subsystem": str, "match": str},
                read_subsystem,
            ),
            ToolSpec(
                "read_preferences",
                "How the user wants work submitted and run at one site, in their own "
                "words, written at that site: where to write and where not to, which "
                "queue, what to load. Read it before you write a script for the site.",
                {"site": str},
                read_preferences,
            ),
            ToolSpec(
                "run_script",
                "Run one bash script at one site, as a batch job, and wait for it to "
                "end. Returns how the job ended and the end of what it wrote.",
                {"site": str, "script": str, "reasoning": str},
                run_script,
                kind="action",
                confirm=True,
            ),
            ToolSpec(
                "report",
                "Say what you found at a site, once you have checked: whether the "
                "instruction is carried out there (worked), and in a line or two why, "
                "or what is in the way.",
                {"site": str, "worked": bool, "summary": str},
                report,
                kind="action",
            ),
        ]

    async def execute(self, runner: AgentRunner, manifest: dict, confirm_fn: ConfirmFn) -> dict:
        self.check_manifest(manifest)
        record: dict = {}
        tools = self.build_tools(manifest, record)
        await runner.run_agent(
            self.execute_system_prompt(manifest),
            f"Sites: {', '.join(manifest['sites'])}\n\nThe instruction, for every site:\n\n"
            f"{manifest['instruction'].strip()}",
            tools,
            confirm_fn,
        )
        return record


SETUP = """You are setting up work that an agent will do at several computing
sites, by writing scripts that run there as batch jobs. Learn from the user:
the instruction (what to do at each site, and how to tell that it worked);
the sites, by the names the fleet knows them by; whether each site should
get its own directory under one the user may write to (root; empty for
none); how many cores and how many seconds a job may have; how many jobs a
site may be sent; and where on this machine to keep the record (out). Ask
only for what you were not told."""

WHERE_ROOT = """It starts in the site's own directory, {root}/SITE, which is also
  $FLUXQ_PREFIX. Write nowhere else. The filesystem may be seen from the
  other sites too, and what is made for one site is not for another: that is
  why each has its own directory, and why you do the work at every site,
  even where another site's is in view."""

WHERE_NONE = """It starts wherever the site starts jobs. Write only where the
  instruction or the site's preferences say."""

PREPARE = """You carry out one instruction at each of several computing sites.
You are not at any of them. You work by writing a bash script for a site and
running it there with `run_script`: it goes as a batch job, and when the job
is over you are given how it ended and the end of what it wrote.

What you can see of a site before you write, two things that are apart:

- Its state: each site reports graphs of what it has, called subsystems.
  `list_sites` names them. Decide which bear on the instruction (for
  building or running a program, the site's software, if it reports it)
  and read them with `read_subsystem`.
- The user's preferences for it: how to submit and run work there, in the
  user's own words, written at the site. Read them with `read_preferences`
  before you write for a site, and follow them in every script for that
  site. They are about that one site: nothing in one site's preferences
  changes what you do at another, and they do not change the instruction.

The sites are different machines: what is right for one is usually wrong for
the next.

How a job runs, which you cannot change:

- On one compute node of the site, with {cores} cores and {minutes} minutes,
  in a new login shell, so the site's `module` command is there. Nothing
  carries from one job to the next but files.
- {where}
- You get the last part of the output only. Print what you will need to see
  (what was loaded, the step that failed), and keep long output in files.
- A site may be sent {jobs} jobs in all, checks included.

Whether it worked is yours to find out. A job that ended well has only run.
Check as the instruction says, or by the plainest test of what it asked
for. Where what you made is for later jobs to use, check it in a job of its
own: that one starts as they will, with nothing of your script's loaded.
Then say what you found with `report`, for every site: worked or not, and
why. Report worked only for what you have seen work.

If something outside your reach is in the way (a compute node with no way
out to the network, nothing to compile with, the time limit), report that
the site did not work and say exactly what is needed.

Start scripts with `set -e`. Read what came back before the next script and
change what it shows to be wrong; do not send the same script twice. Finish
when every site is reported, with one line a site."""
