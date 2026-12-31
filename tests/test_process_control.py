"""Process-control helpers: alive checks and PID bookkeeping (no Spark, Kafka or Streamlit)."""

import os
import subprocess
import sys
import time

import config
import process_control as pc


def test_pid_alive_sees_this_process_and_rejects_dead_or_invalid_ones():
    assert pc._pid_alive(os.getpid())
    assert not pc._pid_alive(0) and not pc._pid_alive(-5)
    child = subprocess.Popen([sys.executable, "-c", "pass"])
    child.wait()
    assert not pc._pid_alive(child.pid)


def test_alive_pids_returns_only_recorded_processes_that_are_running(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "DATA_DIR", tmp_path)
    mode = "synthetic"
    live = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
    try:
        pc.pid_file(mode, "bronze").parent.mkdir(parents=True, exist_ok=True)
        pc.pid_file(mode, "bronze").write_text(str(live.pid))
        pc.pid_file(mode, "silver").write_text("999999")  # recorded but long gone
        pc.pid_file(mode, "gold").write_text("not-a-number")
        started = time.time()
        found = pc.alive_pids()
        assert found == {live.pid}
        assert time.time() - started < 2
        statuses = {s.name: s.running for s in pc.pipeline_status(mode, found)}
        assert statuses == {"bronze": True, "silver": False, "gold": False}
    finally:
        live.kill()
        live.wait()
