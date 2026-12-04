"""Independent local schedules for recurring entry and exit assessments."""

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
from pathlib import Path
from shutil import which
from time import time
from uuid import UUID

from agent.shared.config import RUNTIME_DIR, REPOSITORY_DIR, load_config
from agent.shared.decision_runner import Workflow, assess_once

INTERVAL_SECONDS = 15 * 60
SCHEDULE_DIR = RUNTIME_DIR / "schedules"
SYSTEMD_UNIT_DIR = Path.home() / ".config/systemd/user"


def _systemd_names(workflow: Workflow) -> tuple[str, str]:
    stem = f"binquant-{workflow}-assessments"
    return f"{stem}.service", f"{stem}.timer"


def _systemd_run(*arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["systemctl", "--user", *arguments],
        capture_output=True,
        text=True,
        timeout=10,
    )


def _linux_schedule_status(workflow: Workflow) -> dict:
    service, timer = _systemd_names(workflow)
    unit_file = SYSTEMD_UNIT_DIR / service
    timer_file = SYSTEMD_UNIT_DIR / timer
    result = _systemd_run(
        "show",
        timer,
        "--property=LoadState,ActiveState,SubState",
    )
    properties = dict(
        line.split("=", 1) for line in result.stdout.splitlines() if "=" in line
    )
    service_result = _systemd_run(
        "show",
        service,
        "--property=LoadState,ActiveState,SubState",
    )
    service_properties = dict(
        line.split("=", 1) for line in service_result.stdout.splitlines() if "=" in line
    )
    unit_text = unit_file.read_text() if unit_file.exists() else ""
    timer_text = timer_file.read_text() if timer_file.exists() else ""
    matches_checkout = (
        f"WorkingDirectory={REPOSITORY_DIR}" in unit_text.splitlines()
        and "agent.shared.schedule" in unit_text
        and _unit_quote(workflow) in unit_text
        and f"Unit={service}" in timer_text.splitlines()
    )
    installed = properties.get("LoadState") not in (
        None,
        "not-found",
    ) or service_properties.get("LoadState") not in (None, "not-found")
    status = {
        "workflow": workflow,
        "scheduled": properties.get("ActiveState") == "active" and matches_checkout,
        "assessing": service_properties.get("ActiveState") in {"active", "activating"}
        and matches_checkout,
        "interval_seconds": INTERVAL_SECONDS,
        "log": str(SCHEDULE_DIR / f"{workflow}.log"),
        "conflicting_service": installed and not matches_checkout,
    }
    arguments_file = SCHEDULE_DIR / f"{workflow}-arguments.json"
    if status["scheduled"] and arguments_file.exists():
        status["arguments"] = json.loads(arguments_file.read_text())
    return status


def schedule_status(workflow: Workflow) -> dict:
    if sys.platform == "linux":
        status = _linux_schedule_status(workflow)
    elif sys.platform == "darwin":
        label = f"in.binquant.{workflow}-assessments"
        status = {
            "workflow": workflow,
            "scheduled": False,
            "assessing": False,
            "interval_seconds": INTERVAL_SECONDS,
            "log": str(SCHEDULE_DIR / f"{workflow}.log"),
        }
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
            and re.search(
                r"^\s*agent\.shared\.schedule\s*$", result.stdout, re.MULTILINE
            )
            is not None
        )
        status.update(
            scheduled=result.returncode == 0 and matches_checkout,
            assessing="state = running" in result.stdout and matches_checkout,
            conflicting_service=result.returncode == 0 and not matches_checkout,
        )
    else:
        return {
            "workflow": workflow,
            "scheduled": False,
            "assessing": False,
            "interval_seconds": INTERVAL_SECONDS,
            "log": str(SCHEDULE_DIR / f"{workflow}.log"),
        }
    last = SCHEDULE_DIR / f"{workflow}-result.json"
    if last.exists():
        status["last_run"] = json.loads(last.read_text())
    if sys.platform == "darwin":
        plist = SCHEDULE_DIR / f"{workflow}.plist"
        if status["scheduled"] and plist.exists():
            with plist.open("rb") as stream:
                status["arguments"] = plistlib.load(stream)["ProgramArguments"]
    return status


def _unit_quote(value: str) -> str:
    escaped = value.replace("%", "%%").replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _start_linux_schedule(workflow: Workflow, arguments: list[str]) -> dict:
    status = schedule_status(workflow)
    if status.get("conflicting_service"):
        raise RuntimeError(
            "The systemd schedule belongs to another checkout; inspect it before changing it"
        )
    if status["scheduled"]:
        if status.get("arguments") != arguments:
            raise RuntimeError(
                "This skill is already scheduled with different options; stop it before changing scope or delivery"
            )
        return status

    service, timer = _systemd_names(workflow)
    SYSTEMD_UNIT_DIR.mkdir(parents=True, exist_ok=True)
    SCHEDULE_DIR.mkdir(parents=True, exist_ok=True)
    service_text = "\n".join(
        [
            "[Unit]",
            f"Description=Binquant {workflow} assessments",
            "After=network-online.target",
            "Wants=network-online.target",
            "",
            "[Service]",
            "Type=oneshot",
            f"WorkingDirectory={REPOSITORY_DIR}",
            f"Environment={_unit_quote(f'HOME={Path.home()}')}",
            f"Environment={_unit_quote(f'PATH={os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")}')}",
            "ExecStart=" + " ".join(_unit_quote(argument) for argument in arguments),
            f"SyslogIdentifier=binquant-{workflow}-assessments",
            "",
        ]
    )
    timer_text = "\n".join(
        [
            "[Unit]",
            f"Description=Run Binquant {workflow} assessments every 15 minutes",
            "",
            "[Timer]",
            "OnCalendar=*:0/15",
            "Persistent=true",
            "AccuracySec=1s",
            f"Unit={service}",
            "",
            "[Install]",
            "WantedBy=timers.target",
            "",
        ]
    )
    service_file = SYSTEMD_UNIT_DIR / service
    timer_file = SYSTEMD_UNIT_DIR / timer
    service_file.write_text(service_text)
    timer_file.write_text(timer_text)
    (SCHEDULE_DIR / f"{workflow}-arguments.json").write_text(json.dumps(arguments))
    for command in (
        ("daemon-reload",),
        ("enable", "--now", timer),
        ("start", "--no-block", service),
    ):
        result = _systemd_run(*command)
        if result.returncode:
            raise RuntimeError(
                f"Could not configure the systemd schedule (exit {result.returncode})"
            )
    return schedule_status(workflow)


def _stop_linux_schedule(workflow: Workflow) -> dict:
    status = schedule_status(workflow)
    if status.get("conflicting_service"):
        raise RuntimeError(
            "The systemd schedule belongs to another checkout; refusing to stop it"
        )
    if status["scheduled"]:
        service, timer = _systemd_names(workflow)
        result = _systemd_run("disable", "--now", timer)
        if result.returncode:
            raise RuntimeError(
                f"Could not stop the systemd schedule (exit {result.returncode})"
            )
        _systemd_run("stop", service)
        (SYSTEMD_UNIT_DIR / service).unlink(missing_ok=True)
        (SYSTEMD_UNIT_DIR / timer).unlink(missing_ok=True)
        (SCHEDULE_DIR / f"{workflow}-arguments.json").unlink(missing_ok=True)
        result = _systemd_run("daemon-reload")
        if result.returncode:
            raise RuntimeError(
                f"Could not reload systemd after stopping schedule (exit {result.returncode})"
            )
    return schedule_status(workflow)


def start_schedule(
    workflow: Workflow,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
    notify: bool = False,
) -> dict:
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
    if sys.platform == "linux":
        return _start_linux_schedule(workflow, arguments)
    if sys.platform != "darwin":
        raise RuntimeError("Background schedules require systemd or macOS launchd")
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
    if sys.platform == "linux":
        return _stop_linux_schedule(workflow)
    if sys.platform != "darwin":
        raise RuntimeError("Background schedules require systemd or macOS launchd")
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
