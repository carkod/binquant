"""Independent local schedules for recurring entry and exit assessments."""

import argparse
import asyncio
import json
import logging
import os
import plistlib
import re
import signal
import subprocess
import sys
import threading
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from shutil import which
from time import time
from typing import Any, Literal, NoReturn
from uuid import UUID

from agent.shared.config import (
    LOG_DIR,
    RUNTIME_DIR,
    REPOSITORY_DIR,
    Config,
    configure_logging,
)
from agent.shared.decision_runner import Workflow, assess_once
from agent.api.factory import exchange_api
from agent.api.hyperliquid.api import HyperliquidProductionApi
from agent.api.request_stats import REQUEST_STATS

logger = logging.getLogger(__name__)

# "samples" records Hyperliquid prices and open interest for the entry workflow.
Schedule = Workflow | Literal["samples"]
INTERVAL_SECONDS = 15 * 60
SAMPLES_INTERVAL_SECONDS = 5 * 60
# A run must finish well inside one interval. The in-process limit stops the
# assessment; the watchdog ends the process if even that cannot run; systemd's
# own timeout is the last resort for a process that ignores both.
MAX_ASSESSMENT_SECONDS = 10 * 60
WATCHDOG_GRACE_SECONDS = 60
SYSTEMD_TIMEOUT_SECONDS = MAX_ASSESSMENT_SECONDS + 2 * WATCHDOG_GRACE_SECONDS
WATCHDOG_EXIT_CODE = 70
SCHEDULE_DIR = RUNTIME_DIR / "schedules"
SYSTEMD_UNIT_DIR = Path.home() / ".config/systemd/user"


def interval_seconds(workflow: Schedule) -> int:
    return SAMPLES_INTERVAL_SECONDS if workflow == "samples" else INTERVAL_SECONDS


def _launchd_label(workflow: Schedule) -> str:
    # Both checkouts can share a host, so each environment needs its own names.
    prefix = "in.binquant.staging" if Config.is_staging() else "in.binquant"
    return f"{prefix}.{workflow}-assessments"


def _systemd_stem(workflow: Schedule) -> str:
    prefix = "binquant-staging" if Config.is_staging() else "binquant"
    return f"{prefix}-{workflow}-assessments"


def _systemd_names(workflow: Schedule) -> tuple[str, str]:
    stem = _systemd_stem(workflow)
    return f"{stem}.service", f"{stem}.timer"


def _systemd_run(*arguments: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        ["systemctl", "--user", *arguments],
        capture_output=True,
        text=True,
        timeout=10,
    )


def _linux_schedule_status(workflow: Schedule) -> dict:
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
        "interval_seconds": interval_seconds(workflow),
        # systemd sends console output to the journal, so name the log file.
        "log": str(LOG_DIR / f"{workflow}.log"),
        "conflicting_service": installed and not matches_checkout,
    }
    arguments_file = SCHEDULE_DIR / f"{workflow}-arguments.json"
    if status["scheduled"] and arguments_file.exists():
        status["arguments"] = json.loads(arguments_file.read_text())
    return status


def schedule_status(workflow: Schedule) -> dict:
    if sys.platform == "linux":
        status = _linux_schedule_status(workflow)
    elif sys.platform == "darwin":
        label = _launchd_label(workflow)
        status = {
            "workflow": workflow,
            "scheduled": False,
            "assessing": False,
            "interval_seconds": interval_seconds(workflow),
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
            "interval_seconds": interval_seconds(workflow),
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


def _start_linux_schedule(workflow: Schedule, arguments: list[str]) -> dict:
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
            # oneshot services have no start timeout by default: a hung run
            # would block every later timer activation.
            f"TimeoutStartSec={SYSTEMD_TIMEOUT_SECONDS}",
            f"WorkingDirectory={REPOSITORY_DIR}",
            f"Environment={_unit_quote(f'HOME={Path.home()}')}",
            f"Environment={_unit_quote(f'PATH={os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin")}')}",
            "ExecStart=" + " ".join(_unit_quote(argument) for argument in arguments),
            f"SyslogIdentifier={_systemd_stem(workflow)}",
            "",
        ]
    )
    timer_text = "\n".join(
        [
            "[Unit]",
            f"Description=Run Binquant {workflow} assessments every {interval_seconds(workflow) // 60} minutes",
            "",
            "[Timer]",
            f"OnCalendar=*:0/{interval_seconds(workflow) // 60}",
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


def _stop_linux_schedule(workflow: Schedule) -> dict:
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
    workflow: Schedule,
    *,
    symbol: str | None = None,
    bot_id: UUID | None = None,
) -> dict:
    if which("claude") is None:
        raise RuntimeError("Install the Claude Code CLI first")
    if Config().has_environment_overrides:
        raise RuntimeError(
            "Background schedules read binquant env files; save shell overrides in .env or .env.local first"
        )
    arguments = [sys.executable, "-m", "agent.shared.schedule", workflow]
    if symbol:
        arguments.extend(("--symbol", symbol))
    if bot_id:
        arguments.extend(("--bot-id", str(bot_id)))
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
    label = _launchd_label(workflow)
    log = str(SCHEDULE_DIR / f"{workflow}.log")
    payload: dict[str, Any] = {
        "Label": label,
        "ProgramArguments": arguments,
        "WorkingDirectory": str(REPOSITORY_DIR),
        "EnvironmentVariables": {"PATH": os.environ.get("PATH", "/usr/bin:/bin")},
        "StandardOutPath": log,
        "StandardErrorPath": log,
        "RunAtLoad": True,
        "KeepAlive": False,
    }
    if workflow == "samples":
        # Open interest is compared between 5m boundaries, so run on them.
        payload["StartCalendarInterval"] = [
            {"Minute": minute}
            for minute in range(0, 60, SAMPLES_INTERVAL_SECONDS // 60)
        ]
    else:
        payload["StartInterval"] = INTERVAL_SECONDS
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


def stop_schedule(workflow: Schedule) -> dict:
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
                f"gui/{os.getuid()}/{_launchd_label(workflow)}",
            ],
            capture_output=True,
            timeout=10,
        )
        if result.returncode:
            raise RuntimeError(
                f"Could not stop the schedule (exit {result.returncode})"
            )
    return schedule_status(workflow)


def exit_now(code: int = 0) -> NoReturn:
    """End the process at once, without waiting for worker threads.

    A request thread that never returns would otherwise keep the interpreter
    alive at shutdown, and the scheduler would see the run as still going.
    Logs are flushed first, because `os._exit` skips every normal shutdown step.
    """
    logging.shutdown()
    sys.stdout.flush()
    sys.stderr.flush()
    os._exit(code)


def _watchdog_expired() -> NoReturn:
    logger.error("assessment watchdog expired; ending the process")
    print(json.dumps({"error": "AssessmentWatchdog"}), flush=True)
    exit_now(WATCHDOG_EXIT_CODE)


def start_watchdog(seconds: float) -> threading.Timer:
    """End the process after `seconds` even if the event loop cannot respond."""
    timer = threading.Timer(seconds, _watchdog_expired)
    timer.daemon = True
    timer.start()
    return timer


def take_samples() -> list[dict]:
    """Record one sample when binbot trades on Hyperliquid."""
    api = exchange_api(Config())
    if not isinstance(api, HyperliquidProductionApi):
        return [{"status": "skipped", "reason": "Binbot is not on Hyperliquid"}]
    return [{"status": "sampled", "samples": len(api.binbot.rankings.sample())}]


async def run_tick(args: argparse.Namespace) -> dict:
    task = asyncio.current_task()
    assert task is not None
    asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, task.cancel)
    started = time()
    REQUEST_STATS.reset()
    logger.info("%s assessment started", args.workflow)
    limit = asyncio.timeout(MAX_ASSESSMENT_SECONDS)
    result: dict[str, Any]
    try:
        async with limit:
            if args.workflow == "samples":
                results = await asyncio.to_thread(take_samples)
            else:
                results = await assess_once(
                    args.workflow,
                    symbol=args.symbol,
                    bot_id=args.bot_id,
                    notify=args.notify,
                )
        result = {"started_at": started, "finished_at": time(), "results": results}
    except TimeoutError:
        # An inner read can time out on its own; only the run limit is ours.
        result = {
            "started_at": started,
            "finished_at": time(),
            "error": "AssessmentTimeout" if limit.expired() else "TimeoutError",
        }
    except Exception as error:
        result = {
            "started_at": started,
            "finished_at": time(),
            "error": type(error).__name__,
        }
    result["request_stats"] = REQUEST_STATS.snapshot()
    if "error" in result:
        logger.error(
            "%s assessment failed after %.1fs (%s); requests %s",
            args.workflow,
            result["finished_at"] - started,
            result["error"],
            result["request_stats"],
        )
    else:
        logger.info(
            "%s assessment finished in %.1fs; requests %s",
            args.workflow,
            result["finished_at"] - started,
            result["request_stats"],
        )
    output = SCHEDULE_DIR / f"{args.workflow}-result.json"
    temporary = output.with_suffix(".tmp")
    temporary.write_text(json.dumps(result, allow_nan=False, indent=2))
    temporary.replace(output)
    print(json.dumps(result), flush=True)
    return result


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("workflow", choices=("entry", "exit", "samples"))
    parser.add_argument("--symbol", type=str.upper)
    parser.add_argument("--bot-id", type=UUID)
    parser.add_argument("--notify", action="store_true")
    args = parser.parse_args()
    SCHEDULE_DIR.mkdir(parents=True, exist_ok=True)
    configure_logging(args.workflow)
    with (SCHEDULE_DIR / f"{args.workflow}.lock").open("w") as lock:
        try:
            flock(lock, LOCK_EX | LOCK_NB)
        except BlockingIOError:
            print("Assessment already running; skipped", flush=True)
            return 0
        watchdog = start_watchdog(MAX_ASSESSMENT_SECONDS + WATCHDOG_GRACE_SECONDS)
        try:
            result = asyncio.run(run_tick(args))
        except asyncio.CancelledError:
            logger.warning("%s assessment stopped by a signal", args.workflow)
            print("Assessment stopped", flush=True)
            return 0
        finally:
            watchdog.cancel()
        return 1 if result.get("error") == "AssessmentTimeout" else 0


if __name__ == "__main__":
    exit_now(main())
