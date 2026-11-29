"""The mount guard (airflow/bin/mount-guard, ADR-040), run for real with short
intervals. Temp files stand in for the bind mounts, and a local HTTP server
stands in for the alert webhook. Docker isn't needed: the restart itself is
Docker's job; these tests check that the guard exits, parks and alerts
exactly when it should."""
import json
import os
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

GUARD = Path(__file__).resolve().parents[1] / "airflow" / "bin" / "mount-guard"


@pytest.fixture
def webhook():
    received = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            received.append(json.loads(self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.end_headers()

        def log_message(self, *args):
            pass

    server = HTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}/hook", received
    server.shutdown()


@pytest.fixture
def mounts(tmp_path):
    dag, csv = tmp_path / "dags" / "jobpipe_daily.py", tmp_path / "project" / "config" / "companies.csv"
    for f in (dag, csv):
        f.parent.mkdir(parents=True)
        f.write_text("x")
    return dag, csv


def guard_env(tmp_path, mounts, **extra):
    return {
        **os.environ,
        "JOBPIPE_MOUNT_SENTINELS": ":".join(str(m) for m in mounts),
        "JOBPIPE_GUARD_STATE": str(tmp_path / "state"),
        "JOBPIPE_GUARD_ENV_FILE": str(tmp_path / "project" / ".env"),
        "JOBPIPE_GUARD_INTERVAL": "1",
        "JOBPIPE_GUARD_GRACE": "1",
        "JOBPIPE_GUARD_MAX_RESTARTS": "2",
        "JOBPIPE_ALERT_WEBHOOK_URL": "",
        **extra,
    }


def wait_for(cond, timeout=10):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if cond():
            return True
        time.sleep(0.1)
    return False


def test_check_passes_with_mounts_and_names_whats_missing(tmp_path, mounts):
    env = guard_env(tmp_path, mounts)
    assert subprocess.run([GUARD, "check"], env=env).returncode == 0
    mounts[1].unlink()
    r = subprocess.run([GUARD, "check"], env=env, capture_output=True, text=True)
    assert r.returncode == 1 and "companies.csv" in r.stderr


def test_run_execs_the_command_and_keeps_its_exit_code(tmp_path, mounts):
    r = subprocess.run([GUARD, "run", "sh", "-c", "exit 7"], env=guard_env(tmp_path, mounts))
    assert r.returncode == 7


def test_watcher_stops_main_process_when_mounts_vanish(tmp_path, mounts, webhook):
    url, received = webhook
    p = subprocess.Popen([GUARD, "run", "sleep", "60"], env=guard_env(tmp_path, mounts, JOBPIPE_ALERT_WEBHOOK_URL=url),
                         stderr=subprocess.PIPE, text=True)
    time.sleep(1.5)
    assert p.poll() is None, "should keep running while the mounts are there"
    mounts[0].unlink()
    p.wait(timeout=10)
    assert p.returncode == -signal.SIGTERM  # stopped -> Docker's restart policy takes over
    assert "disappeared" in p.stderr.read()
    assert wait_for(lambda: received) and "jobpipe_daily.py" in received[0]["text"]
    assert received[0]["content"] == received[0]["text"]  # Slack reads text, Discord content


def test_watcher_exits_when_main_process_ends_on_its_own(tmp_path, mounts):
    # Otherwise an orphaned watcher could later signal an unrelated process
    # that reused the PID.
    marker = "mount-guard-test-" + tmp_path.name
    subprocess.run([GUARD, "run", "sh", "-c", f"exit 0 # {marker}"], env=guard_env(tmp_path, mounts))
    def watcher_alive():
        out = subprocess.run(["pgrep", "-f", marker], capture_output=True, text=True).stdout
        return bool(out.strip())
    assert wait_for(lambda: not watcher_alive(), timeout=5)


def test_term_ignored_falls_back_to_kill(tmp_path, mounts):
    # A main process stuck on a dead mount may not react to TERM.
    p = subprocess.Popen([GUARD, "run", "sh", "-c", "trap '' TERM; while :; do sleep 1; done"],
                         env=guard_env(tmp_path, mounts))
    time.sleep(1.2)
    mounts[1].unlink()
    p.wait(timeout=10)
    assert p.returncode == -signal.SIGKILL


def test_missing_at_start_exits_then_parks_after_the_cap(tmp_path, mounts, webhook):
    url, received = webhook
    mounts[0].unlink()
    env = guard_env(tmp_path, mounts, JOBPIPE_ALERT_WEBHOOK_URL=url)
    for _ in range(2):  # MAX_RESTARTS=2: two quick exits let Docker try a restart
        r = subprocess.run([GUARD, "run", "sleep", "60"], env=env, capture_output=True, text=True, timeout=10)
        assert r.returncode == 1
    assert not received, "plain failed starts don't alert; only parking does"

    p = subprocess.Popen([GUARD, "run", "sleep", "60"], env=env, stderr=subprocess.PIPE, text=True)
    assert wait_for(lambda: received), "parking sends one alert"
    assert "force-recreate" in received[0]["text"]
    assert p.poll() is None, "parked: stays up instead of restart-looping"
    p.send_signal(signal.SIGTERM)  # `docker stop` still works
    assert p.wait(timeout=5) == 0


def test_healthy_start_resets_the_counter(tmp_path, mounts):
    env = guard_env(tmp_path, mounts)
    mounts[0].unlink()
    subprocess.run([GUARD, "run", "true"], env=env, capture_output=True)
    assert (tmp_path / "state" / "failed_starts").read_text().strip() == "1"
    mounts[0].write_text("x")
    assert subprocess.run([GUARD, "run", "true"], env=env).returncode == 0
    assert not (tmp_path / "state" / "failed_starts").exists()


def test_webhook_url_read_from_env_file_with_quotes(tmp_path, mounts, webhook):
    url, received = webhook
    (tmp_path / "project" / ".env").write_text(f'# comment\nJOBPIPE_ALERT_WEBHOOK_URL="{url}"\n')
    p = subprocess.Popen([GUARD, "run", "sleep", "60"], env=guard_env(tmp_path, mounts))
    time.sleep(1.2)
    mounts[0].unlink()  # .env lives "in the mount" too: the URL was read at start
    (tmp_path / "project" / ".env").unlink()
    p.wait(timeout=10)
    assert wait_for(lambda: received)
