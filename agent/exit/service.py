"""Run the local worker independently of a chat on macOS."""

import os
import plistlib
import re
import subprocess
import sys

from agent.shared.config import AGENT_DIR

LABEL = "in.binbot.exit-params"
PLIST = AGENT_DIR / "worker.plist"
LOG = AGENT_DIR / "worker.log"


def service_status() -> dict:
    if sys.platform != "darwin":
        return {"installed": False, "running": False, "mode": "foreground-only"}
    result = subprocess.run(
        ["launchctl", "print", f"gui/{os.getuid()}/{LABEL}"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    pid = re.search(r"\bpid = (\d+)", result.stdout)
    directory = re.search(r"^\s*working directory = (.+)$", result.stdout, re.MULTILINE)
    current_checkout = (
        directory is not None
        and directory.group(1).strip() == str(AGENT_DIR.parent)
        and re.search(r"^\s*agent\.exit\.main\s*$", result.stdout, re.MULTILINE)
        is not None
    )
    conflict = result.returncode == 0 and not current_checkout
    return {
        "installed": result.returncode == 0,
        "running": "state = running" in result.stdout and current_checkout,
        "pid": int(pid.group(1)) if pid and current_checkout else None,
        "conflicting_service": conflict,
        "conflicting_pid": int(pid.group(1)) if pid and conflict else None,
        "log": str(LOG),
    }


def start_service() -> dict:
    if sys.platform != "darwin":
        raise RuntimeError("Use 'listen' in the foreground on this platform")
    status = service_status()
    if status.get("conflicting_service"):
        raise RuntimeError(
            "The exit-params launchd label belongs to another checkout or the legacy worker. "
            "Inspect it and explicitly stop it before starting the Binquant listener."
        )
    if status["running"]:
        return status
    if status["installed"]:
        stop_service()
    environment = {"PATH": os.environ.get("PATH", "/usr/bin:/bin")}
    payload = {
        "Label": LABEL,
        "ProgramArguments": [sys.executable, "-m", "agent.exit.main", "listen"],
        "WorkingDirectory": str(AGENT_DIR.parent),
        "EnvironmentVariables": environment,
        "StandardOutPath": str(LOG),
        "StandardErrorPath": str(LOG),
        "RunAtLoad": True,
        "KeepAlive": False,
    }
    with PLIST.open("wb") as stream:
        plistlib.dump(payload, stream)
    result = subprocess.run(
        ["launchctl", "bootstrap", f"gui/{os.getuid()}", str(PLIST)],
        capture_output=True,
        timeout=10,
    )
    if result.returncode:
        raise RuntimeError(
            f"launchctl could not start the worker (exit {result.returncode})"
        )
    return service_status()


def stop_service() -> None:
    if sys.platform != "darwin":
        raise RuntimeError("Stop the foreground worker with Ctrl+C")
    if not service_status()["installed"]:
        return
    result = subprocess.run(
        ["launchctl", "bootout", f"gui/{os.getuid()}/{LABEL}"],
        capture_output=True,
        timeout=10,
    )
    if result.returncode:
        raise RuntimeError(
            f"launchctl could not stop the worker (exit {result.returncode})"
        )
