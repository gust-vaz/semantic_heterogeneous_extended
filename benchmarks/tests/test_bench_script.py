import os
import re
import subprocess

SCRIPT = "bench.sh"


def _read():
    with open(SCRIPT) as handle:
        return handle.read()


def test_script_exists_and_is_executable():
    assert os.path.exists(SCRIPT)
    assert os.access(SCRIPT, os.X_OK)


def test_help_lists_every_experiment_and_exits_zero():
    done = subprocess.run(["bash", SCRIPT, "--help"], capture_output=True, text=True)
    assert done.returncode == 0
    for token in ["b1", "b2", "b3", "b4", "all", "--profile", "--deployments",
                  "--keep-going", "--corpus"]:
        assert token in done.stdout


def test_help_lists_every_corpus():
    out = subprocess.run(["bash", SCRIPT, "--help"], capture_output=True, text=True).stdout
    for corpus in ["synthetic", "real", "real_indexed", "real_transition"]:
        assert corpus in out


def test_unknown_experiment_fails_with_a_clear_message():
    done = subprocess.run(["bash", SCRIPT, "b9"], capture_output=True, text=True)
    assert done.returncode != 0
    assert "b9" in (done.stdout + done.stderr)


def test_missing_experiment_argument_fails():
    done = subprocess.run(["bash", SCRIPT], capture_output=True, text=True)
    assert done.returncode != 0


def test_default_deployment_sweeps_match_the_spec():
    text = _read()
    assert re.search(r"b1\)\s*echo\s+\"single,rs3,rs5\"", text)
    assert re.search(r"b4\)\s*echo\s+\"single,rs3\"", text)


def test_script_passes_the_git_sha_into_the_container():
    assert "BENCH_GIT_SHA" in _read()


def test_script_tears_down_with_volumes_and_traps_interrupts():
    text = _read()
    assert "down -v" in text
    assert "trap" in text


def test_script_uses_strict_bash_mode():
    assert "set -euo pipefail" in _read()


def test_script_checks_for_docker_before_running_anything():
    text = _read()
    assert "command -v docker" in text
    assert "docker compose version" in text


def test_an_absolute_out_path_is_refused_before_anything_starts():
    """--out is interpreted inside the runner container, where the repo is
    mounted at /app. An absolute host path is written inside the container and
    lost with it - silently discarding the results and the resume state that
    lets an interrupted campaign continue."""
    done = subprocess.run(["bash", SCRIPT, "b1", "--out", "/tmp/somewhere"],
                          capture_output=True, text=True)
    assert done.returncode != 0
    assert "/tmp/somewhere" in done.stderr
    assert "container" in done.stderr


def test_a_repo_relative_out_path_is_accepted():
    # reaches the docker check rather than the argument check
    done = subprocess.run(["bash", SCRIPT, "b1", "--out", "results-x", "--help"],
                          capture_output=True, text=True)
    assert done.returncode == 0
