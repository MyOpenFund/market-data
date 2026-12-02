"""Release workflow: RELEASE_TOKEN for the tag and the release, and no second release.

The github-release job pushes the tag with a fine-grained token (RELEASE_TOKEN): the job token
may not create a tag whose history changes .github/workflows/. A tag pushed with such a token
starts the workflow again (`push: tags`), so the `trigger` job must stop that run before it
builds, publishes or releases. These tests run the workflow's own shell steps against a stub
`gh` and a local git remote.
"""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

REPO = Path(__file__).resolve().parents[1]
RELEASE = REPO / ".github" / "workflows" / "release.yml"
MARK = "Created by the release workflow"
SECRET = "${{ secrets.RELEASE_TOKEN }}"


def _workflow() -> dict:
    # PyYAML reads the bare key `on` as the boolean True.
    data = yaml.safe_load(RELEASE.read_text(encoding="utf-8"))
    data["on"] = data.pop(True, data.get("on"))
    return data


def _needs(job: dict) -> list[str]:
    needs = job.get("needs", [])
    return [needs] if isinstance(needs, str) else list(needs)


def _step(job: str, name: str) -> dict:
    steps = [s for s in _workflow()["jobs"][job]["steps"] if s.get("name") == name]
    assert len(steps) == 1, (job, name)
    return steps[0]


def _tools() -> None:
    for tool in ("bash", "jq", "git"):
        if shutil.which(tool) is None:
            if os.environ.get("CI"):  # never pass vacuously in CI
                pytest.fail(f"needs {tool}")
            pytest.skip(f"needs {tool}")


def _bash(run: str, env: dict, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["bash", "-e", "-o", "pipefail", "-c", run],
        env=env,
        cwd=cwd,
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


def _stub_gh(tmp_path: Path, ref: str | None = None, annotation: str | None = None) -> Path:
    """A `gh` answering the two tag lookups (None = HTTP 404); any other call fails."""
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    for name, body in (("ref", ref), ("annotation", annotation)):
        (tmp_path / f"{name}.json").write_text("FAIL" if body is None else body, encoding="utf-8")
    stub = bin_dir / "gh"
    stub.write_text(
        "#!/bin/sh\n"
        'echo "$*" >> "' + str(tmp_path / "calls") + '"\n'
        'case "$2" in\n'
        '  */git/ref/tags/*) f="' + str(tmp_path / "ref.json") + '" ;;\n'
        '  */git/tags/*) f="' + str(tmp_path / "annotation.json") + '" ;;\n'
        '  *) echo "unexpected gh call: $*" >&2; exit 2 ;;\n'
        "esac\n"
        'if [ "$(cat "$f")" = FAIL ]; then echo "gh: Not Found (HTTP 404)" >&2; exit 1; fi\n'
        'cat "$f"\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    return bin_dir


def _run_trigger(tmp_path: Path, event: str, ref: str | None = None, annotation: str | None = None):
    _tools()
    bin_dir = _stub_gh(tmp_path, ref, annotation)
    output = tmp_path / "output"
    output.write_text("", encoding="utf-8")
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "GITHUB_REPOSITORY": "MyOpenFund/example",
        "GITHUB_OUTPUT": str(output),
        "GH_TOKEN": "dummy",
        "EVENT": event,
        "TAG": "v9.9.9",
        "TAG_MARK": _workflow()["env"]["TAG_MARK"],
    }
    result = _bash(_step("trigger", "Skip a tag created by a release run")["run"], env)
    values = dict(line.split("=", 1) for line in output.read_text(encoding="utf-8").splitlines())
    return result, values


def _annotated(message: str) -> tuple[str, str]:
    ref = json.dumps({"ref": "refs/tags/v9.9.9", "object": {"type": "tag", "sha": "a" * 40}})
    return ref, json.dumps({"tag": "v9.9.9", "message": message})


# ---- structure ---------------------------------------------------------------


def test_the_mark_is_one_workflow_value_used_by_the_tag_and_the_check():
    workflow = _workflow()
    assert workflow["env"]["TAG_MARK"] == MARK
    tag_run = next(
        s for s in workflow["jobs"]["github-release"]["steps"] if "git push" in s.get("run", "")
    )
    assert (
        '-m "$TAG_MARK, run $GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID."'
        in tag_run["run"]
    )
    check = _step("trigger", "Skip a tag created by a release run")["run"]
    assert '*"$TAG_MARK"*)' in check


def test_every_job_but_the_check_waits_for_it_and_a_skipped_build_skips_them_all():
    jobs = _workflow()["jobs"]
    assert jobs["trigger"]["permissions"] == {"contents": "read"}
    assert "needs" not in jobs["trigger"]
    assert jobs["build"]["needs"] == "trigger"
    assert jobs["build"]["if"] == "needs.trigger.outputs.release == 'true'"
    assert jobs["trigger"]["outputs"]["release"] == "${{ steps.origin.outputs.release }}"

    def ancestors(name: str) -> set[str]:
        found: set[str] = set()
        for parent in _needs(jobs[name]):
            found |= {parent} | ancestors(parent)
        return found

    for name, job in jobs.items():
        if name in ("trigger", "build"):
            continue
        assert "build" in ancestors(name), name
        # a status function would let the job run after a skipped build
        condition = str(job.get("if", ""))
        for function in ("always()", "cancelled()", "failure()", "success()"):
            assert function not in condition, (name, condition)


def test_the_release_job_uses_the_release_token_and_never_the_job_token():
    job = _workflow()["jobs"]["github-release"]
    assert job["permissions"] == {"contents": "read"}
    assert job["steps"][0]["name"] == "Require the release token"
    assert job["steps"][0]["env"]["RELEASE_TOKEN"] == SECRET
    checkout = [s for s in job["steps"] if s.get("uses", "").startswith("actions/checkout@")]
    assert len(checkout) == 1
    assert checkout[0]["with"]["token"] == SECRET
    release = next(s for s in job["steps"] if "gh release create" in s.get("run", ""))
    assert release["env"]["GH_TOKEN"] == SECRET
    text = yaml.safe_dump(job)
    assert "github.token" not in text and "GITHUB_TOKEN" not in text
    assert re.findall(r"\$\{\{[^}]*RELEASE_TOKEN[^}]*\}\}", text) == [SECRET] * 3  # no fallback


def test_the_build_checks_the_token_before_any_checkout_or_install():
    steps = _workflow()["jobs"]["build"]["steps"]
    names = [s.get("name") for s in steps]
    check = names.index("Check the release token")
    step = steps[check]
    assert step["if"] == "github.event_name == 'push' || inputs.target == 'pypi'"
    assert step["env"] == {"RELEASE_TOKEN": SECRET}
    for i, other in enumerate(steps):
        if "uses" in other or "pip install" in other.get("run", ""):
            assert check < i, other


def test_pypi_and_testpypi_uploads_skip_existing_files():
    steps = {s["name"]: s for s in _workflow()["jobs"]["publish"]["steps"] if "name" in s}
    assert steps["Publish to PyPI"]["with"]["skip-existing"] is True
    assert steps["Publish to TestPyPI"]["with"]["skip-existing"] is True


def test_the_header_says_why_the_token_and_the_guard_exist():
    header = RELEASE.read_text(encoding="utf-8").split("\non:", 1)[0]
    for words in ("RELEASE_TOKEN", "Workflows read/write", "never", "`trigger` job", "skip"):
        assert words in header, words


# ---- the trigger check, run --------------------------------------------------


def test_a_dispatch_releases_without_reading_any_tag(tmp_path):
    result, values = _run_trigger(tmp_path, "workflow_dispatch")
    assert result.returncode == 0, result.stderr
    assert values == {"release": "true"}
    assert not (tmp_path / "calls").exists()


def test_a_tag_with_the_mark_stops_the_run(tmp_path):
    ref, annotation = _annotated(f"v9.9.9\n\n{MARK}, run https://github.com/x/y/actions/runs/1.\n")
    result, values = _run_trigger(tmp_path, "push", ref, annotation)
    assert result.returncode == 0, result.stderr
    assert values == {"release": "false"}
    assert "created by a release run" in result.stdout


def test_a_tag_pushed_by_hand_releases(tmp_path):
    ref, annotation = _annotated("v9.9.9\n")
    result, values = _run_trigger(tmp_path, "push", ref, annotation)
    assert result.returncode == 0, result.stderr
    assert values == {"release": "true"}


def test_a_lightweight_tag_releases(tmp_path):
    ref = json.dumps({"ref": "refs/tags/v9.9.9", "object": {"type": "commit", "sha": "b" * 40}})
    result, values = _run_trigger(tmp_path, "push", ref)
    assert result.returncode == 0, result.stderr
    assert values == {"release": "true"}
    assert "git/tags/" not in (tmp_path / "calls").read_text(encoding="utf-8")


def test_the_check_fails_closed_when_the_tag_cannot_be_read(tmp_path):
    result, values = _run_trigger(tmp_path, "push")
    assert result.returncode == 1
    assert values == {}
    assert "HTTP 404" in result.stdout + result.stderr
    assert "cannot check the origin" in result.stdout


def test_the_check_fails_closed_when_the_annotation_cannot_be_read(tmp_path):
    ref, _ = _annotated("")
    result, values = _run_trigger(tmp_path, "push", ref, None)
    assert result.returncode == 1
    assert values == {}


@pytest.mark.parametrize(
    "ref",
    [
        "<html>Service unavailable</html>",
        "",
        "{}",
        json.dumps({"ref": "refs/tags/v9.9.9"}),
        json.dumps({"object": {"type": None, "sha": "a" * 40}}),
        json.dumps({"object": {"type": "tree", "sha": "a" * 40}}),
        json.dumps({"object": {"type": "tag"}}),
    ],
)
def test_the_check_fails_closed_on_an_unexpected_tag_lookup(tmp_path, ref):
    result, values = _run_trigger(tmp_path, "push", ref, json.dumps({"message": "v9.9.9"}))
    assert result.returncode == 1, result.stdout
    assert values == {}


@pytest.mark.parametrize(
    "annotation",
    ["not json", "{}", json.dumps({"message": None}), json.dumps({"message": 3})],
)
def test_the_check_fails_closed_on_an_unexpected_annotation(tmp_path, annotation):
    ref, _ = _annotated("")
    result, values = _run_trigger(tmp_path, "push", ref, annotation)
    assert result.returncode == 1, result.stdout
    assert values == {}


def test_an_empty_hand_annotation_releases(tmp_path):
    ref, annotation = _annotated("")
    result, values = _run_trigger(tmp_path, "push", ref, annotation)
    assert result.returncode == 0, result.stdout + result.stderr
    assert values == {"release": "true"}


def _git(*args: str, cwd: Path, env: dict) -> str:
    return subprocess.run(
        ["git", *args], cwd=cwd, env=env, capture_output=True, text=True, check=True, timeout=60
    ).stdout.strip()


def test_the_tag_the_release_job_pushes_stops_the_run_it_starts(tmp_path):
    """End to end: run the tag step against a local remote, then feed its tag to the check."""
    _tools()
    env = {
        "PATH": os.environ["PATH"],
        "HOME": str(tmp_path),
        "GIT_CONFIG_NOSYSTEM": "1",
        "GIT_CONFIG_GLOBAL": str(tmp_path / "gitconfig"),
    }
    origin, work = tmp_path / "origin.git", tmp_path / "work"
    _git("init", "-q", "--bare", str(origin), cwd=tmp_path, env=env)
    _git("init", "-q", str(work), cwd=tmp_path, env=env)
    _git(
        "-c",
        "user.name=t",
        "-c",
        "user.email=t@example.invalid",
        "commit",
        "-q",
        "--allow-empty",
        "-m",
        "release me",
        cwd=work,
        env=env,
    )
    _git("remote", "add", "origin", str(origin), cwd=work, env=env)
    sha = _git("rev-parse", "HEAD", cwd=work, env=env)
    _git("push", "-q", "origin", "HEAD:refs/heads/main", cwd=work, env=env)

    tag_step = next(
        s for s in _workflow()["jobs"]["github-release"]["steps"] if "git push" in s.get("run", "")
    )
    step_env = env | {
        "TAG": "v9.9.9",
        "SHA": sha,
        "TAG_MARK": _workflow()["env"]["TAG_MARK"],
        "GITHUB_ACTOR_ID": "1",
        "GITHUB_ACTOR": "release-actor",
        "GITHUB_SERVER_URL": "https://github.com",
        "GITHUB_REPOSITORY": "MyOpenFund/example",
        "GITHUB_RUN_ID": "42",
    }
    pushed = _bash(tag_step["run"], step_env, cwd=work)
    assert pushed.returncode == 0, pushed.stdout + pushed.stderr
    again = _bash(tag_step["run"], step_env, cwd=work)  # a re-run finds it and pushes nothing
    assert again.returncode == 0 and "nothing to push" in again.stdout

    message = _git("for-each-ref", "--format=%(contents)", "refs/tags/v9.9.9", cwd=origin, env=env)
    assert _git("rev-parse", "v9.9.9^{}", cwd=origin, env=env) == sha
    ref, annotation = _annotated(message + "\n")
    check_dir = tmp_path / "check"
    check_dir.mkdir()
    result, values = _run_trigger(check_dir, "push", ref, annotation)
    assert result.returncode == 0, result.stderr
    assert values == {"release": "false"}


# ---- the token checks, run ---------------------------------------------------


def _run_token_step(
    tmp_path: Path, job: str, name: str, token: str, gh_status: int = 0, probe: str = "HTTP 422"
):
    """Stub `gh`: the repository read exits `gh_status`; the write probe answers `probe`
    (an error text, or "created" for an accepted POST)."""
    _tools()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir(exist_ok=True)
    stub = bin_dir / "gh"
    stub.write_text(
        "#!/bin/sh\n"
        f'[ "$GH_TOKEN" = "{token}" ] || {{ echo "wrong token" >&2; exit 3; }}\n'
        f"[ {gh_status} -eq 0 ] || "
        f"{{ echo 'gh: Bad credentials (HTTP 401)' >&2; exit {gh_status}; }}\n"
        'if [ "$2" = "-X" ] && [ "$3" = POST ]; then\n'
        '  case "$4" in */git/refs) ;; *) echo "unexpected: $*" >&2; exit 2 ;; esac\n'
        '  case "$*" in *sha=0000000000000000000000000000000000000000*) ;; '
        '*) echo "probe with a real sha: $*" >&2; exit 2 ;; esac\n'
        f'  [ "{probe}" = created ] && {{ echo "{{}}"; exit 0; }}\n'
        f'  echo "gh: probe refused ({probe})" >&2; exit 1\n'
        "fi\n"
        'echo \'{"full_name": "MyOpenFund/example"}\'\n',
        encoding="utf-8",
    )
    stub.chmod(0o755)
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}",
        "GITHUB_REPOSITORY": "MyOpenFund/example",
        "RELEASE_TOKEN": token,
    }
    return _bash(_step(job, name)["run"], env)


def test_a_missing_token_stops_the_build_before_publishing(tmp_path):
    result = _run_token_step(tmp_path, "build", "Check the release token", "")
    assert result.returncode == 1
    assert "RELEASE_TOKEN is missing" in result.stdout and "Nothing was published" in result.stdout


def test_a_token_that_cannot_read_the_repository_stops_the_build(tmp_path):
    result = _run_token_step(
        tmp_path, "build", "Check the release token", "dummy-token", gh_status=1
    )
    assert result.returncode == 1
    assert "expired, revoked" in result.stdout and "HTTP 401" in result.stdout
    assert "dummy-token" not in result.stdout + result.stderr


def test_a_working_token_passes_the_build_check(tmp_path):
    result = _run_token_step(tmp_path, "build", "Check the release token", "dummy-token")
    assert result.returncode == 0, result.stdout + result.stderr
    assert "may write its refs" in result.stdout


@pytest.mark.parametrize("probe", ["HTTP 403", "HTTP 404", "HTTP 401"])
def test_a_token_that_may_not_write_refs_stops_the_build(tmp_path, probe):
    result = _run_token_step(
        tmp_path, "build", "Check the release token", "dummy-token", probe=probe
    )
    assert result.returncode == 1
    assert "Contents: Read and write" in result.stdout and probe in result.stdout
    assert "dummy-token" not in result.stdout + result.stderr


def test_an_accepted_write_probe_stops_the_build(tmp_path):
    result = _run_token_step(
        tmp_path, "build", "Check the release token", "dummy-token", probe="created"
    )
    assert result.returncode == 1
    assert "never should be" in result.stdout


def test_the_release_job_stops_without_the_token(tmp_path):
    result = _run_token_step(tmp_path, "github-release", "Require the release token", "")
    assert result.returncode == 1
    assert "RELEASE_TOKEN is missing" in result.stdout
    ok = _run_token_step(tmp_path, "github-release", "Require the release token", "dummy-token")
    assert ok.returncode == 0
