"""Start, stop and inspect the pipeline processes the dashboard manages (no Streamlit imports).

Each pipeline ("mode") runs as separate OS processes whose PIDs are recorded under
`<data dir>/modes/<mode>/pids/<name>.pid`; logs go to `.../logs/<name>.log`.
"""

import os
import socket
import subprocess
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import config

PY = sys.executable
SRC = Path(__file__).resolve().parent
STREAM_SCRIPTS = {"bronze": "bronze_stream.py", "silver": "silver_stream.py", "gold": "gold_stream.py"}
FEED_NAME = "feed"


@dataclass
class ProcStatus:
    name: str
    running: bool
    uptime_s: float | None


def child_env(mode: str) -> dict:
    """Environment that points a child process at the mode's own topic, data folder and alert profile."""
    spec = config.MODES[mode]
    return {
        **os.environ,
        "LAKEHOUSE_DATA_DIR": str(config.mode_dir(mode)),
        "KAFKA_TOPIC": spec["topic"],
        "ALERT_PROFILE": spec["profile"],
    }


def pid_file(mode: str, name: str) -> Path:
    return config.mode_dir(mode) / "pids" / f"{name}.pid"


def _pid_alive(pid: int) -> bool:
    """Whether one process is still running. Asks the OS about that PID only (microseconds); listing every process
    with `tasklist` took 5 to 120 seconds on a busy Windows machine and stalled every page load."""
    if pid <= 0:
        return False
    if os.name == "nt":
        import ctypes
        from ctypes import wintypes

        kernel32 = ctypes.WinDLL("kernel32", use_last_error=True)
        kernel32.OpenProcess.restype = wintypes.HANDLE
        kernel32.OpenProcess.argtypes = [wintypes.DWORD, wintypes.BOOL, wintypes.DWORD]
        kernel32.GetExitCodeProcess.argtypes = [wintypes.HANDLE, ctypes.POINTER(wintypes.DWORD)]
        kernel32.CloseHandle.argtypes = [wintypes.HANDLE]
        handle = kernel32.OpenProcess(0x1000, False, pid)  # PROCESS_QUERY_LIMITED_INFORMATION
        if not handle:
            return False
        try:
            code = wintypes.DWORD()
            return bool(kernel32.GetExitCodeProcess(handle, ctypes.byref(code))) and code.value == 259  # STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)  # signal 0 only checks existence on POSIX (never use it on Windows: it terminates)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def alive_pids() -> set[int]:
    """PIDs of the managed processes (every mode, streams and feed) that are still running."""
    found = set()
    for mode in config.MODES:
        for name in (*STREAM_SCRIPTS, FEED_NAME):
            pid = _read_pid(mode, name)
            if pid is not None and _pid_alive(pid):
                found.add(pid)
    return found


def _read_pid(mode: str, name: str) -> int | None:
    f = pid_file(mode, name)
    try:
        return int(f.read_text().strip()) if f.exists() else None
    except ValueError:
        return None


def is_running(mode: str, name: str, alive: set[int]) -> bool:
    pid = _read_pid(mode, name)
    return pid is not None and pid in alive


def status(mode: str, name: str, alive: set[int]) -> ProcStatus:
    running = is_running(mode, name, alive)
    uptime = time.time() - pid_file(mode, name).stat().st_mtime if running else None
    return ProcStatus(name, running, uptime)


def start_process(mode: str, name: str, script: str, args: list[str] | None = None) -> None:
    base = config.mode_dir(mode)
    (base / "logs").mkdir(parents=True, exist_ok=True)
    (base / "pids").mkdir(parents=True, exist_ok=True)
    with open(base / "logs" / f"{name}.log", "ab") as log:
        proc = subprocess.Popen(
            [PY, str(SRC / script), *(args or [])],
            stdout=log,
            stderr=subprocess.STDOUT,
            cwd=str(config.BASE_DIR),
            env=child_env(mode),
        )
    pid_file(mode, name).write_text(str(proc.pid))


def stop_process(mode: str, name: str) -> None:
    f = pid_file(mode, name)
    pid = _read_pid(mode, name)
    if pid is not None:
        if os.name == "nt":
            subprocess.run(["taskkill", "/PID", str(pid), "/T", "/F"], capture_output=True)
        else:
            subprocess.run(["kill", "-TERM", str(pid)], capture_output=True)
    f.unlink(missing_ok=True)


def feed_args(mode: str, option: str) -> list[str]:
    return ["--source", config.MODES[mode]["source"], "--option", (option or "").strip()]


def start_pipeline(mode: str, feed_option: str = "", alive: set[int] | None = None) -> list[str]:
    """Start the three streams (and, for a live mode, its feed) that are not already running. Returns what started."""
    alive = alive if alive is not None else alive_pids()
    started = []
    for name, script in STREAM_SCRIPTS.items():
        if not is_running(mode, name, alive):
            start_process(mode, name, script)
            started.append(name)
    if config.MODES[mode]["group"] == "live" and not is_running(mode, FEED_NAME, alive):
        start_process(mode, FEED_NAME, "live_feeds.py", feed_args(mode, feed_option))
        started.append(FEED_NAME)
    return started


def stop_pipeline(mode: str) -> None:
    for name in (*STREAM_SCRIPTS, FEED_NAME):
        stop_process(mode, name)


def pipeline_status(mode: str, alive: set[int]) -> list[ProcStatus]:
    names = [*STREAM_SCRIPTS, *([FEED_NAME] if config.MODES[mode]["group"] == "live" else [])]
    return [status(mode, n, alive) for n in names]


def running_modes(alive: set[int]) -> list[str]:
    """Modes with at least one managed process alive."""
    return [m for m in config.MODES if any(is_running(m, n, alive) for n in (*STREAM_SCRIPTS, FEED_NAME))]


def kafka_reachable(timeout: float = 0.6) -> bool:
    host, _, port = config.KAFKA_BOOTSTRAP_SERVERS.split(",")[0].rpartition(":")
    try:
        with socket.create_connection((host or "127.0.0.1", int(port or 9092)), timeout=timeout):
            return True
    except OSError:
        return False


def tail(mode: str, name: str, lines: int = 15) -> str:
    f = config.mode_dir(mode) / "logs" / f"{name}.log"
    if not f.exists():
        return "(no log yet)"
    text = f.read_text(errors="replace").splitlines()
    text = [t for t in text if "BlockManager" not in t and "Inbox" not in t and not t.startswith("\tat ")]
    return "\n".join(text[-lines:])


def format_duration(seconds: float | None) -> str:
    if seconds is None:
        return ""
    if seconds < 90:
        return f"{seconds:.0f}s"
    if seconds < 5400:
        return f"{seconds / 60:.0f} min"
    if seconds < 172800:
        return f"{seconds / 3600:.1f} h"
    return f"{seconds / 86400:.1f} d"
