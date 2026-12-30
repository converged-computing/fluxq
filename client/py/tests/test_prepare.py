import asyncio
import json
import os
import stat
import subprocess
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__))))
from fluxq.control import Control, ControlError
from fluxq.prepare import PrepareTask, prefix_of, script_job, wrap


def manifest(tmp_path, **over):
    m = {
        "instruction": "make a program, as bin/lmp",
        "sites": ["hazel", "birch"],
        "root": str(tmp_path / "shared"),
        "cores": 2,
        "duration_s": 300,
        "jobs": 2,
        "out": str(tmp_path / "out"),
    }
    m.update(over)
    return m


# ---- the job's command, run for real ----

GOOD = "set -e\nmkdir -p bin\necho made for $FLUXQ_CLUSTER in $PWD\n"


def run_wrapped(tmp_path, script, site="hazel", at="hazel", root=True):
    prefix = prefix_of(str(tmp_path / "shared") if root else "", site)
    return run_at(tmp_path, wrap(script, site, prefix, 1), at) + (prefix,)


def run_at(tmp_path, command, at="hazel", home=None, **more):
    # The job starts in the home directory, as one sent by sbatch from there would.
    home = home or str(tmp_path / "home")
    os.makedirs(home, exist_ok=True)
    env = dict(os.environ, FLUXQ_CLUSTER=at, HOME=home, **more)
    done = subprocess.run(["/bin/bash", "-lc", command], capture_output=True, text=True, env=env, cwd=home)
    return done.returncode, done.stdout + done.stderr


def test_a_script_runs_in_its_sites_own_directory(tmp_path):
    code, out, prefix = run_wrapped(tmp_path, GOOD)
    assert code == 0, out
    assert "made for hazel in " + prefix in out and os.path.isdir(prefix + "/bin")


def test_the_job_ends_as_the_script_does(tmp_path):
    code, out, _ = run_wrapped(tmp_path, "set -e\necho compiling\nfalse\necho not reached\n")
    assert code == 1 and "compiling" in out and "not reached" not in out
    assert run_wrapped(tmp_path, "exit 7\n")[0] == 7


def test_a_job_at_another_site_does_nothing(tmp_path):
    code, out, prefix = run_wrapped(tmp_path, GOOD, site="hazel", at="birch")
    assert code == 97 and "not at hazel" in out
    assert not os.path.exists(prefix)


def test_with_no_root_the_script_runs_where_the_job_starts(tmp_path):
    code, out = run_at(tmp_path, wrap('echo "prefix=[${FLUXQ_PREFIX:-}] in $PWD"\n', "hazel", "", 1))
    assert code == 0 and "prefix=[] in %s/home" % tmp_path in out


def test_the_script_may_hold_anything(tmp_path):
    script = GOOD + "echo \"quotes ' and $HOME\"\ncat <<'EOF'\nEOF\n"
    code, out, _ = run_wrapped(tmp_path, script)
    assert code == 0, out


def test_the_job_is_one_node_in_a_login_shell():
    job = script_job("prepare-hazel-1", "true", 8, 600)
    node = job["resources"][0]
    assert node["type"] == "node" and node["count"] == 1
    assert node["with"][0]["count"] == 1 and node["with"][0]["with"][0] == {"type": "core", "count": 8}
    assert job["tasks"][0]["command"] == ["/bin/bash", "-lc", "true"]
    assert job["attributes"]["system"]["duration"] == 600


# ---- the task's tools, against a control plane that is made up ----


class FakeControl:
    def __init__(self, ends, has=None, can=True, log="the end of the log\n"):
        self.ends, self._has, self.can, self._log = list(ends), has or {}, can, log
        self.submitted = []

    def clusters(self):
        return [{"name": "hazel", "manager": "flux", "nodes": 4, "subsystems": {"software": ["gcc"], "storage": ["lustre"]}}]

    def has(self, cluster, subsystem="software"):
        return self._has.get((cluster, subsystem), [])

    def preferences(self, cluster):
        return self._has.get((cluster, "preferences"), "")

    def satisfy(self, job):
        if self.can:
            return {"candidates": [{"cluster": "hazel"}, {"cluster": "birch"}], "trace": {"rejected": []}}
        return {"candidates": [], "trace": {"rejected": [{"cluster": "hazel", "missing": ["containment"]}]}}

    def submit(self, job, sites=None):
        self.submitted.append((job, sites))
        return "job-%04d" % len(self.submitted)

    def wait(self, job_id, timeout_s):
        state, cluster = self.ends.pop(0)
        return {"ID": job_id, "State": state, "ClusterID": cluster, "Note": "note"}

    def log(self, job_id):
        return self._log


def tools_of(tmp_path, control, **over):
    record = {}
    task = PrepareTask(control)
    m = manifest(tmp_path, **over)
    task.check_manifest(m)
    tools = {t.name: t for t in task.build_tools(m, record)}

    def call(name, **args):
        return json.loads(asyncio.run(tools[name].handler(args))["content"][0]["text"])

    return call, record, tools, m


def test_a_script_goes_as_a_job_to_its_site_and_what_it_wrote_comes_back(tmp_path):
    control = FakeControl([("FAILED", "hazel"), ("COMPLETED", "hazel")])
    call, record, tools, m = tools_of(tmp_path, control)
    first = call("run_script", site="hazel", script="false")
    assert first["state"] == "FAILED" and first["jobs_left"] == 1 and "end of the log" in first["output_end"]
    second = call("run_script", site="hazel", script="true")
    assert second["state"] == "COMPLETED" and second["ran_at"] == "hazel"
    # Pinned to the one site, with the site's own directory in the command.
    job, sites = control.submitted[1]
    assert sites == ["hazel"]
    assert "export FLUXQ_PREFIX='%s/shared/hazel'" % tmp_path in job["tasks"][0]["command"][2]
    # What was sent and what came back are kept here.
    assert open(os.path.join(m["out"], "hazel", "job-2.sh")).read() == "true\n"
    saved = json.load(open(os.path.join(m["out"], "prepare.json")))
    assert [j["state"] for j in saved["hazel"]["jobs"]] == ["FAILED", "COMPLETED"]


def test_whether_it_worked_is_what_the_agent_reports(tmp_path):
    control = FakeControl([("COMPLETED", "hazel")])
    call, record, _, m = tools_of(tmp_path, control)
    # A job that ended well has only run: nothing is said of the site yet.
    call("run_script", site="hazel", script="true")
    assert record["hazel"]["worked"] is None
    call("report", site="hazel", worked=True, summary="lmp -h runs in a new shell")
    call("report", site="birch", worked="false", summary="no compiler")
    saved = json.load(open(os.path.join(m["out"], "prepare.json")))
    assert saved["hazel"]["worked"] is True and saved["hazel"]["summary"].startswith("lmp -h")
    assert saved["birch"]["worked"] is False and saved["birch"]["prefix"].endswith("/shared/birch")
    assert "error" in call("report", site="elsewhere", worked=True)


def test_jobs_run_out(tmp_path):
    control = FakeControl([("FAILED", "hazel")] * 5)
    call, _, _, _ = tools_of(tmp_path, control)
    call("run_script", site="hazel", script="a")
    call("run_script", site="hazel", script="b")
    assert "no jobs left" in call("run_script", site="hazel", script="c")["error"]
    assert len(control.submitted) == 2


def test_a_job_the_site_cannot_run_is_not_sent(tmp_path):
    control = FakeControl([], can=False)
    call, _, _, _ = tools_of(tmp_path, control)
    answer = call("run_script", site="hazel", script="true")
    assert answer["sent"] is False and "containment" in answer["why"]
    assert control.submitted == []


def test_only_the_named_sites_and_a_real_script(tmp_path):
    call, _, _, _ = tools_of(tmp_path, FakeControl([]))
    assert "error" in call("run_script", site="elsewhere", script="true")
    assert "error" in call("run_script", site="hazel", script="  \n")
    assert "error" in call("read_subsystem", site="elsewhere", subsystem="software")


def test_a_site_that_keeps_its_output_is_said(tmp_path):
    control = FakeControl([("COMPLETED", "hazel")], log="")
    call, _, _, _ = tools_of(tmp_path, control)
    assert "send_output" in call("run_script", site="hazel", script="true")["no_output"]


def test_the_agent_reads_the_subsystem_it_names(tmp_path):
    has = {
        ("hazel", "software"): ["modules/gcc/12.1.0", "modules/gcc/13.2.0", "modules/openmpi/4.1.2"],
        ("hazel", "storage"): ["lustre/p1"],
    }
    call, _, _, _ = tools_of(tmp_path, FakeControl([], has=has))
    assert call("list_sites")[0]["subsystems"] == ["software", "storage"]
    assert call("read_subsystem", site="hazel", subsystem="software", match="GCC 13")["lines"] == ["modules/gcc/13.2.0"]
    assert call("read_subsystem", site="hazel", subsystem="storage")["lines"] == ["lustre/p1"]
    assert call("read_subsystem", site="birch", subsystem="software")["lines"] == []
    assert "error" in call("read_subsystem", site="hazel")


def test_running_asks_first_and_looking_does_not(tmp_path):
    _, _, tools, _ = tools_of(tmp_path, FakeControl([]))
    assert tools["run_script"].kind == "action" and tools["run_script"].confirm
    assert tools["list_sites"].kind == "read" and tools["read_subsystem"].kind == "read"
    assert PrepareTask.requires_setup_approval


def test_the_prompt_says_where_a_job_starts(tmp_path):
    task = PrepareTask(FakeControl([]))
    assert "/shared/SITE" in task.execute_system_prompt(manifest(tmp_path))
    assert "FLUXQ_PREFIX" not in task.execute_system_prompt(manifest(tmp_path, root=""))


def test_the_agent_reads_a_sites_preferences_apart_from_its_state(tmp_path):
    has = {("hazel", "preferences"): "Work under /usr/workspace/me.\nNever write in the home directory.\n", ("hazel", "software"): ["modules/gcc/13.2.0"]}
    call, _, tools, _ = tools_of(tmp_path, FakeControl([], has=has))
    answer = call("read_preferences", site="hazel")
    assert "Never write in the home directory." in answer["preferences"] and "nowhere else" in answer["note"]
    assert call("read_preferences", site="birch")["preferences"] is None
    assert "error" in call("read_preferences", site="elsewhere")
    assert tools["read_preferences"].kind == "read"
    # State is read another way, and holds none of it.
    assert call("read_subsystem", site="hazel", subsystem="software")["lines"] == ["modules/gcc/13.2.0"]


def test_what_holds_at_a_site_is_the_sites_to_say_and_not_the_prompts(tmp_path):
    task = PrepareTask(FakeControl([]))
    for m in (manifest(tmp_path), manifest(tmp_path, root="")):
        prompt = task.execute_system_prompt(m)
        assert "read_preferences" in prompt and "home directory" not in prompt


@pytest.mark.parametrize(
    "over",
    [
        {"sites": ["hazel; rm -rf /"]},
        {"sites": []},
        {"instruction": "  "},
        {"root": "relative/path"},
        {"root": "/work/it's"},
        {"root": "/work/../etc"},
        {"cores": 0},
        {"jobs": 0},
    ],
)
def test_what_goes_into_a_command_at_a_site_is_checked(tmp_path, over):
    with pytest.raises(ValueError):
        PrepareTask(FakeControl([])).check_manifest(manifest(tmp_path, **over))


# ---- the fluxq program, stood in for by a script ----


def fake_fluxq(tmp_path, body):
    path = tmp_path / "fluxq"
    path.write_text("#!/bin/sh\n" + body)
    path.chmod(path.stat().st_mode | stat.S_IXUSR)
    return Control(binary=str(path))


def test_submit_gives_the_job_id_and_names_the_sites(tmp_path):
    control = fake_fluxq(
        tmp_path,
        'echo "$@" > "%s/args"\necho "signed; may run only on: hazel" >&2\n'
        'echo \'{"id":"job-0007","principal":"k_1"}\'\n' % tmp_path,
    )
    assert control.submit({"version": 1}, ["hazel", "birch"]) == "job-0007"
    args = (tmp_path / "args").read_text().split()
    assert args[:3] == ["submit", "--site", "hazel,birch"] and args[3] == "--file"


def test_a_site_with_no_preferences_has_none(tmp_path):
    control = fake_fluxq(tmp_path, 'echo "birch has no preferences (they are written at the site)" >&2; exit 1\n')
    assert control.preferences("birch") == ""
    control = fake_fluxq(tmp_path, 'echo "$@" > "%s/args"; printf "Work under /p.\\nNot in HOME.\\n"\n' % tmp_path)
    assert control.preferences("hazel") == "Work under /p.\nNot in HOME.\n"
    assert (tmp_path / "args").read_text().split() == ["cluster", "preferences", "--cluster", "hazel"]


def test_a_site_with_no_such_subsystem_has_nothing_and_other_failures_are_raised(tmp_path):
    control = fake_fluxq(tmp_path, 'echo "birch has no software subsystem (see `fluxq cluster list`)" >&2; exit 1\n')
    assert control.has("birch") == []
    control = fake_fluxq(tmp_path, 'echo "401 Unauthorized: bad signature" >&2; exit 1\n')
    with pytest.raises(ControlError, match="401"):
        control.has("birch")
    with pytest.raises(ControlError, match="not found"):
        Control(binary=str(tmp_path / "nothing-here")).clusters()
