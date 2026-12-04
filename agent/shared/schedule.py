"""Independent local launchd schedules for entry and exit assessments."""

import argparse
import asyncio
import json
import os
import plistlib
import re
import signal
import subprocess
import sys
from fcntl import LOCK_EX, LOCK_NB, flock
from shutil import which
from time import time
from uuid import UUID

from agent.shared.config import RUNTIME_DIR, REPOSITORY_DIR, load_config
from agent.shared.decision_runner import Workflow, assess_once

INTERVAL_SECONDS = 15 * 60
SCHEDULE_DIR = RUNTIME_DIR / "schedules"


def schedule_status(workflow: Workflow) -> dict:
    label = f"in.binquant.{workflow}-assessments"
    status = {
        "workflow": workflow,
        "scheduled": False,
        "assessing": False,
        "interval_seconds": INTERVAL_SECONDS,
        "log": str(SCHEDULE_DIR / f"{workflow}.log"),
    }
    if sys.platform != "darwin":
        return status
    result = subprocess.run(
        ["launchctl", "print", f"gui/{os.getuid()}/{label}"],
        capture_output=True,
        text=True,
        timeout=10,
    )
    matches_checkout = (
        re.search(
            r"^\s*working directory = " + re.escape(str(REPOSITORY_DIR)) + r"\s*$",
            result.stdout,
            re.MULTILINE,
        )
        is not None
        and re.search(r"^\s*agent\.shared\.schedule\s*$", result.stdout, re.MULTILINE)
        is not None
    )
    status.update(
        scheduled=result.returncode == 0 and matches_checkout,
        assessing="state = running" in result.stdout and matches_checkout,
        conflicting_service=result.returncode == 0 and not matches_checkout,
    )
    last = SCHEDULE_DIR / f"{workflow}-result.json"
    if last.exists():
        status["last_run"] = json.loads(last.read_text())
    plist = SCHEDULE_DIR / f"{workflow}.plist"
    if status["scheduled"] and plist.exists():
        with plist.open("rb") as stream:
            status["arguments"] = plistlib.load(stream)["ProgramArguments"]
    return status


def start_schedule(
    workflow: Workflow,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
    notify: bool = False,
) -> dict:
    if sys.platform != "darwin":
        raise RuntimeError("Background schedules currently require macOS launchd")
    if which("codex") is None:
        raise RuntimeError("Install and log in to the Codex CLI first")
    if load_config() != load_config(include_environment=False):
        raise RuntimeError(
            "Background schedules read env files; save shell overrides in agent/.env first"
        )
    arguments = [sys.executable, "-m", "agent.shared.schedule", workflow]
    if symbol:
        arguments.extend(("--symbol", symbol))
    if bot_id:
        arguments.extend(("--bot-id", str(bot_id)))
    if notify:
        arguments.append("--notify")
    status = schedule_status(workflow)
    if status.get("conflicting_service"):
        raise RuntimeError(
            "The schedule belongs to another checkout; inspect it before changing it"
        )
    if status["scheduled"]:
        if status.get("arguments") != arguments:
            raise RuntimeError(
                "This skill is already scheduled with different options; stop it before changing scope or delivery"
            )
        return status
    SCHEDULE_DIR.mkdir(parents=True, exist_ok=True)
    label = f"in.binquant.{workflow}-assessments"
    log = str(SCHEDULE_DIR / f"{workflow}.log")
    payload = {
        "Label": label,
        "ProgramArguments": arguments,
        "WorkingDirectory": str(REPOSITORY_DIR),
        "EnvironmentVariables": {"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
        "StandardOutPath": log,
        "StandardErrorPath": log,
        "RunAtLoad": True,
        "StartInterval": INTERVAL_SECONDS,
        "KeepAlive": False,
    }
    plist = SCHEDULE_DIR / f"{workflow}.plist"
    with plist.open("wb") as stream:
        plistlib.dump(payload, stream)
    result = subprocess.run(
        ["launchctl", "bootstrap", f"gui/{os.getuid()}", str(plist)],
        capture_output=True,
        timeout=10,
    )
    if result.returncode:
        raise RuntimeError(f"Could not start the schedule (exit {result.returncode})")
    return schedule_status(workflow)


def stop_schedule(workflow: Workflow) -> dict:
    if sys.platform != "darwin":
        raise RuntimeError("Background schedules currently require macOS launchd")
    status = schedule_status(workflow)
    if status.get("conflicting_service"):
        raise RuntimeError(
            "The schedule belongs to another checkout; refusing to stop it"
        )
    if status["scheduled"]:
        result = subprocess.run(
            [
                "launchctl",
                "bootout",
                f"gui/{os.getuid()}/in.binquant.{workflow}-assessments",
            ],
            capture_output=True,
            timeout=10,
        )
        if result.returncode:
            raise RuntimeError(
                f"Could not stop the schedule (exit {result.returncode})"
            )
    return schedule_status(workflow)


async def run_tick(args: argparse.Namespace) -> None:
    task = asyncio.current_task()
    assert task is not None
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    started = time()
    try:
        results = await assess_once(
            args.workflow, symbol=args.symbol, bot_id=args.bot_id, notify=args.notify
        )
        result = {"started_at": started, "finished_at": time(), "results": results}
    except Exception as error:
        result = {
            "started_at": started,
            "finished_at": time(),
            "error": type(error).__name__,
        }
    output = SCHEDULE_DIR / f"{args.workflow}-result.json"
    temporary = output.with_suffix(".tmp")
    temporary.write_text(json.dumps(result, allow_nan=False, indent=2))
    temporary.replace(output)
    print(json.dumps(result), flush=True)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", choices=("entry", "exit"))
    parser.add_argument("--symbol", type=str.upper)
    parser.add_argument("--bot-id", type=UUID)
    parser.add_argument("--notify", action="store_true")
    args = parser.parse_args()
    SCHEDULE_DIR.mkdir(parents=True, exist_ok=True)
    with (SCHEDULE_DIR / f"{args.workflow}.lock").open("w") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            print("Assessment already running; skipped", flush=True)
            return
        try:
            asyncio.run(run_tick(args))
        except asyncio.CancelledError:
            print("Assessment stopped", flush=True)


if __name__ == "__main__":
    main()
