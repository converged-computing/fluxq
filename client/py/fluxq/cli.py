"""fluxq — Python client. A subcommand dispatcher; `select` authors jobspecs by
choosing the best container per application. Structured so more subcommands
(submit, clusters, ...) slot in as the client grows.
"""

from __future__ import annotations

import argparse
import importlib.util
import json
import os
import sys

import anyio
from behalf import make_runner, run_task

from .prepare import PrepareTask
from .control import Control
from .jobspec import save_jobspecs
from .select import SelectorTask

# backend -> the SDK module that must be importable to use it.
_BACKEND_SDK = {"claude": "claude_agent_sdk", "aws": "strands", "gemini": "google.adk"}
_BACKEND_ORDER = ["claude", "aws", "gemini"]


def _installed(module: str) -> bool:
    # find_spec raises (not returns None) for a dotted name whose parent package
    # is missing, e.g. "google.adk" when google isn't installed at all.
    try:
        return importlib.util.find_spec(module) is not None
    except (ImportError, ValueError):
        return False


def available_backends() -> list[str]:
    return [b for b in _BACKEND_ORDER if _installed(_BACKEND_SDK[b])]


def resolve_backend(explicit: str | None) -> str:
    """Use the requested backend, or the first one whose SDK is installed. No
    hard default on claude — if you installed [aws], that's what you get."""
    if explicit:
        return explicit
    found = available_backends()
    if not found:
        raise SystemExit(
            "no agent backend installed — pip install fluxq-client[aws] "
            "(or [claude] / [gemini])"
        )
    return found[0]


def _add_select(sub) -> None:
    s = sub.add_parser(
        "select", help="choose the best container per app and author jobspecs"
    )
    s.add_argument(
        "--backend",
        choices=list(_BACKEND_SDK),
        default=None,
        help="agent backend (default: the first installed one)",
    )
    s.add_argument("--model", default=None, help="model name for the chosen backend")
    s.add_argument(
        "--manifest", help="saved run manifest JSON (skips the conversation)"
    )
    s.add_argument(
        "--manifests-dir", default="manifests", help="root of the manifest tree"
    )
    s.add_argument(
        "--clusters", help="clusters JSON file OR a fluxq base URL (GET /v1/clusters)"
    )
    s.add_argument(
        "--vocabulary",
        default="vocabulary.json",
        help="the scheduling ontology (a file). Authoring must not depend on the "
        "fleet, so this is fixed input rather than something read from a server",
    )
    s.add_argument("--goal", default="Choose the best container per application.")
    s.add_argument(
        "--out-dir", default="jobspecs", help="where to write the jobspec tree"
    )
    s.add_argument(
        "--duration", type=int, default=3600, help="default job duration (seconds)"
    )
    s.set_defaults(func=cmd_select)


def cmd_select(args) -> None:
    backend = resolve_backend(args.backend)
    manifest = (
        json.load(open(args.manifest))
        if args.manifest
        else {
            "manifests_dir": args.manifests_dir,
            "clusters": args.clusters,
            "vocabulary": args.vocabulary,
            "goal": args.goal,
            "out_dir": args.out_dir,
            "duration_s": args.duration,
        }
    )
    # A run manifest may name its own vocabulary; the flag fills it in when not.
    manifest.setdefault("vocabulary", args.vocabulary)
    outcome = anyio.run(
        run_task, SelectorTask(), make_runner(backend, args.model), manifest
    )
    paths = save_jobspecs(outcome.result or [], args.out_dir)
    print(f"\nwrote {len(paths)} jobspec(s) under {args.out_dir}/ (backend: {backend})")
    for path in paths:
        print(f"  {path}")


def _add_prepare(sub) -> None:
    s = sub.add_parser(
        "prepare",
        help="carry out an instruction at each site: the agent writes scripts, the sites run them as jobs",
    )
    s.add_argument("--backend", choices=list(_BACKEND_SDK), default=None)
    s.add_argument("--model", default=None, help="model name for the chosen backend")
    s.add_argument("--manifest", help="saved run manifest JSON (skips the conversation)")
    s.add_argument("--instruction", help="what to do at each site, and how to tell it worked")
    s.add_argument("--instruction-file", help="the instruction, in a file")
    s.add_argument("--sites", help="the clusters to do it at, comma-separated")
    s.add_argument("--root", default="", help="a directory at the sites; with it, a job starts in ROOT/SITE")
    s.add_argument("--cores", type=int, default=16, help="cores of a job")
    s.add_argument("--duration", type=int, default=3600, help="its time limit (seconds)")
    s.add_argument("--jobs", type=int, default=5, help="jobs sent to one site, at most")
    s.add_argument("--out", default="prepared", help="where the record is written, here")
    s.add_argument("--fluxq", help="the fluxq program (default: $FLUXQ_BIN, else on PATH)")
    s.add_argument(
        "--yes",
        action="store_true",
        help="do not ask before the plan is run or before each job is sent",
    )
    s.set_defaults(func=cmd_prepare)


def cmd_prepare(args) -> None:
    backend = resolve_backend(args.backend)
    instruction = args.instruction
    if args.instruction_file:
        instruction = open(args.instruction_file).read()
    manifest = None
    if args.manifest:
        manifest = json.load(open(args.manifest))
    elif instruction and args.sites:
        manifest = {
            "instruction": instruction,
            "sites": [s for s in args.sites.split(",") if s],
            "root": args.root,
            "cores": args.cores,
            "duration_s": args.duration,
            "jobs": args.jobs,
            "out": args.out,
        }
    # With neither a manifest nor an instruction and sites, the agent asks
    # for what is missing first.
    always = lambda *a: True
    outcome = anyio.run(
        lambda: run_task(
            PrepareTask(Control(binary=args.fluxq)),
            make_runner(backend, args.model),
            manifest,
            **({"confirm_fn": always, "approve_fn": always} if args.yes else {}),
        )
    )
    if not outcome.approved:
        print("not run")
        return
    record = outcome.result or {}
    out = outcome.manifest["out"]
    print(f"\nrecord: {os.path.join(out, 'prepare.json')} (backend: {backend})")
    said = {True: "worked", False: "did NOT work", None: "not reported"}
    for site, state in record.items():
        print(f"  {site}: {said[state['worked']]}, {len(state['jobs'])} job(s). {state['summary']}")
    if not all(state["worked"] for state in record.values()):
        raise SystemExit(1)


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="fluxq", description="fluxq Python client")
    sub = p.add_subparsers(dest="cmd", required=True)
    _add_select(sub)
    _add_prepare(sub)
    return p


def main(argv=None) -> None:
    args = build_parser().parse_args(argv)
    args.func(args)


def select_entry(argv=None) -> None:
    """Console-script entry `fluxq-select` — the select subcommand directly."""
    main(["select", *(sys.argv[1:] if argv is None else argv)])


if __name__ == "__main__":
    main()
