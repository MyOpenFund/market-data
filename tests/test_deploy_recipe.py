"""The NAS recipe stays consistent with the daily-job configuration and leaks nothing."""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest
import yaml

from market_data.daily.config import _SPEC

ROOT = Path(__file__).resolve().parent.parent
COMPOSE = ROOT / "deploy" / "nas" / "compose.yaml"
ENV_EXAMPLE = ROOT / "deploy" / "nas" / ".env.example"
README = ROOT / "README.md"
DAILY_VARS = sorted(v for v, *_ in _SPEC.values() if v.startswith("MOF_DAILY_"))
SECRET_WORDS = ("KEY", "PASSWORD", "TOKEN", "SALT", "NTFY_URL")


def _compose() -> dict:
    return yaml.safe_load(COMPOSE.read_text())


def _env_lines() -> list[tuple[str, str]]:
    out = []
    for line in ENV_EXAMPLE.read_text().splitlines():
        if line.strip() and not line.startswith("#"):
            name, _, value = line.partition("=")
            out.append((name, value))
    return out


def test_compose_parses_with_hardening() -> None:
    svc = _compose()["services"]["daily"]
    assert svc["restart"] == "unless-stopped"
    assert svc["read_only"] is True
    assert svc["cap_drop"] == ["ALL"]
    assert "no-new-privileges:true" in svc["security_opt"]
    assert svc["user"] == "${UID_GID:?set}"
    assert svc["environment"]["HOME"] == "/tmp"
    assert _compose()["networks"]["open-data-store_default"]["external"] is True


def test_secrets_are_required_references_never_literals() -> None:
    env = _compose()["services"]["daily"]["environment"]
    for name, value in env.items():
        if any(w in name for w in SECRET_WORDS):
            assert ":?" in str(value), f"{name} must be a required reference"
    for name in ("MASSIVE_API_KEY", "TIINGO_API_KEY", "OPENFIGI_API_KEY", "NTFY_URL"):
        assert re.fullmatch(r"\$\{" + name + r":\?[^}]+\}", env[name])
    assert ":?" in env["OPEN_DATA_STORE_CATALOG"]


def test_no_empty_default_for_daily_vars_in_compose() -> None:
    text = COMPOSE.read_text()
    assert not re.search(r"MOF_DAILY_\w+\s*:\s*\$\{[^}]*:-\}", text)
    assert not re.search(r"MOF_DAILY_\w+\s*:\s*\"?\s*\"?\s*$", text, re.M)


def test_env_example_secrets_are_empty() -> None:
    lines = _env_lines()
    assert lines
    for name, value in lines:
        if any(w in name for w in SECRET_WORDS) or name.endswith("_DIR") or name == "UID_GID":
            assert value == "", name
    assert dict(lines)["MOF_DAILY_PRICE_PRECEDENCE"] == "private_history massive tiingo"
    assert dict(lines)["MOF_DAILY_SNAPSHOT_PRECEDENCE"] == "private_history"


def test_env_example_has_no_empty_daily_values() -> None:
    for name, value in _env_lines():
        if name.startswith("MOF_DAILY_"):
            assert value.strip(), name


@pytest.mark.parametrize("var", DAILY_VARS)
def test_every_daily_var_is_documented(var: str) -> None:
    assert f"`{var}`" in README.read_text()
    assert var in ENV_EXAMPLE.read_text()


def test_other_documented_variables() -> None:
    env = ENV_EXAMPLE.read_text()
    compose = COMPOSE.read_text()
    for var in ("MOF_MARKET_VOLUME_ROUNDING", "DAILY_CRON", "NTFY_URL"):
        assert var in env
    assert "MOF_MARKET_MANUAL_MAPPING" in compose
    assert "# MOF_MARKET_MANUAL_MAPPING" in compose
    assert "MOF_MARKET_EXCEPTIONS" in compose


def _tracked_files() -> list[Path]:
    try:
        out = subprocess.run(
            ["git", "ls-files"], cwd=ROOT, check=True, capture_output=True, text=True
        ).stdout
    except (OSError, subprocess.CalledProcessError):
        pytest.skip("not a git checkout")
    return [ROOT / p for p in out.splitlines() if (ROOT / p).is_file()]


def test_no_host_path_ip_or_topic_in_tracked_files() -> None:
    pattern = re.compile(r"/mnt/|\b100\.\d{1,3}\.\d{1,3}\.\d{1,3}\b|ntfy\.sh/")
    bad = []
    for path in _tracked_files():
        if path == Path(__file__).resolve():
            continue
        try:
            text = path.read_text(encoding="utf-8")
        except UnicodeDecodeError:
            continue
        if pattern.search(text):
            bad.append(str(path.relative_to(ROOT)))
    assert not bad, bad


def test_image_pins_supercronic_checksum_and_non_root() -> None:
    text = (ROOT / "Dockerfile").read_text()
    assert re.search(r"SUPERCRONIC_SHA256_AMD64=[0-9a-f]{64}", text)
    assert re.search(r"SUPERCRONIC_SHA256_ARM64=[0-9a-f]{64}", text)
    assert "USER 3001:3002" in text


def test_image_workflow_actions_are_pinned_by_sha() -> None:
    text = (ROOT / ".github" / "workflows" / "image.yml").read_text()
    uses = re.findall(r"uses:\s*(\S+)", text)
    assert uses
    for u in uses:
        assert re.fullmatch(r"[\w./-]+@[0-9a-f]{40}", u), u
    assert text.count("packages: write") == 1


def test_catalog_string_mirrors_the_store_publish_service() -> None:
    value = _compose()["services"]["daily"]["environment"]["OPEN_DATA_STORE_CATALOG"]
    assert value.startswith("postgres:")
    assert "user=lake_publisher" in value
    assert "host=catalog" in value
    assert "${OPEN_DATA_STORE_CATALOG_DB:?" in value
    assert "OPEN_DATA_STORE_CATALOG_DB" in ENV_EXAMPLE.read_text()


def test_catalog_password_goes_through_pgpassword_only() -> None:
    # as the store stack: libpq reads PGPASSWORD, so no password sits in the catalogue string
    env = _compose()["services"]["daily"]["environment"]
    assert "password" not in env["OPEN_DATA_STORE_CATALOG"].lower()
    assert env["PGPASSWORD"] == "${OPEN_DATA_STORE_PUBLISHER_PASSWORD:?set}"


def test_compose_mounts_and_tmpfs() -> None:
    svc = _compose()["services"]["daily"]
    assert svc["tmpfs"] == ["/tmp:exec"]
    targets = {v.rsplit(":", 1)[1] for v in svc["volumes"]}
    assert targets == {"/data", "/private"}


def test_dockerfile_pg16_and_pinned_store_version() -> None:
    text = (ROOT / "Dockerfile").read_text()
    assert "postgresql-client-16" in text
    assert "signed-by=" in text
    assert "ARG OPEN_DATA_STORE_VERSION=0.5.0" in text
    assert "myopenfund-open-data-store==${OPEN_DATA_STORE_VERSION}" in text
    assert "must equal the store stack's version" in (ROOT / "deploy/nas/README.md").read_text()


def test_dockerignore_excludes_nested_env() -> None:
    assert "**/.env" in (ROOT / ".dockerignore").read_text().splitlines()


def test_pr_job_does_not_push() -> None:
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "image.yml").read_text())
    steps = wf["jobs"]["build"]["steps"]
    assert any(s.get("with", {}).get("push") is False for s in steps)


def test_cron_default_follows_the_publication_probes_everywhere() -> None:
    default = "30 4 * * 2-6"  # 04:30 Paris, after the session is published (by 20:20 ET)
    paths = (
        "Dockerfile",
        "docker/entrypoint.sh",
        "deploy/nas/README.md",
        "deploy/nas/.env.example",
        "README.md",
    )
    for path in paths:
        text = (ROOT / path).read_text()
        assert default in text, path
        for stale in ("30 3 * * 2-6", "30 6 * * 2-6", "to confirm from the publication probes"):
            assert stale not in " ".join(text.split()), (path, stale)
    assert "20:20 ET (probe 2026-12-11)" in (ROOT / "deploy/nas/README.md").read_text()


@pytest.mark.parametrize("cron", ["30 4 * * 2-6; reboot", "30 4 * * 2-6\nx", "@daily"])
def test_entrypoint_refuses_a_bad_cron_as_a_configuration_error(cron, tmp_path) -> None:
    env = {"PATH": "/usr/bin:/bin", "DAILY_CRON": cron, "CRONTAB_FILE": str(tmp_path / "c")}
    out = subprocess.run(
        ["sh", str(ROOT / "docker/entrypoint.sh")], env=env, capture_output=True, text=True
    )
    assert out.returncode == 1  # the 0 ok / 3 degraded / 1 error contract: never argparse's 2
    assert "DAILY_CRON: invalid characters" in out.stderr
    assert not (tmp_path / "c").exists()


def test_image_home_is_tmp() -> None:
    assert re.search(r"^\s*HOME=/tmp", (ROOT / "Dockerfile").read_text(), re.M)


def test_nas_readme_uses_dockge_not_compose_run() -> None:
    text = (ROOT / "deploy/nas/README.md").read_text()
    assert "docker compose run" not in text
    assert "Dockge" in text and "market-data daily --check" in text
    assert "docker compose run" not in COMPOSE.read_text()


def test_image_builds_pull_through_the_docker_hub_mirror() -> None:
    """Anonymous Docker Hub pulls from runners are refused or rate-limited at times: the
    builder and the Dockerfile's base image come through mirror.gcr.io (same digests)."""
    wf = yaml.safe_load((ROOT / ".github" / "workflows" / "image.yml").read_text())
    for job in ("build", "push"):
        steps = wf["jobs"][job]["steps"]
        buildx = [s for s in steps if s.get("uses", "").startswith("docker/setup-buildx-action@")]
        assert len(buildx) == 1, job
        opts = buildx[0]["with"]
        assert opts["driver-opts"] == "image=mirror.gcr.io/moby/buildkit:buildx-stable-1", job
        assert '[registry."docker.io"]' in opts["buildkitd-config-inline"], job
        assert 'mirrors = ["mirror.gcr.io"]' in opts["buildkitd-config-inline"], job
