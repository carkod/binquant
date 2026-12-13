import argparse
import asyncio
import json
import logging
import socket
import subprocess
import sys
import threading
from logging.handlers import TimedRotatingFileHandler
from time import monotonic
from unittest.mock import AsyncMock

import aiohttp
import pytest
import requests

from agent.shared import config as config_module
from agent.api import bounded_binbot_api as production
from agent.api import constants as api_constants
from agent.api import request_stats
from agent.api import utils as api_utils
from agent.shared import schedule
from agent.shared.config import REPOSITORY_DIR
from agent.api.bounded_binbot_api import BoundedBinbotApi
from agent.api.production import ProductionApi
from agent.tests.test_agent import config as config


@pytest.fixture
def client(monkeypatch):
    monkeypatch.setattr(BoundedBinbotApi, "_login_service_account", lambda self: None)
    return BoundedBinbotApi("http://127.0.0.1:1", "service@example.test", "password")


def silent_server():
    """Accept connections and never answer, like a stalled upstream."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen()
    held = []

    def accept():
        while True:
            try:
                held.append(server.accept()[0])
            except OSError:
                return

    threading.Thread(target=accept, daemon=True).start()
    return server, held


def test_a_request_to_a_server_that_never_answers_gives_up(client, monkeypatch):
    monkeypatch.setattr(production, "REQUEST_TIMEOUT_SECONDS", (0.2, 0.3))
    server, held = silent_server()
    try:
        started = monotonic()
        with pytest.raises(requests.exceptions.Timeout):
            client.request(
                url=f"http://127.0.0.1:{server.getsockname()[1]}/bot",
                authenticate=False,
            )
        assert monotonic() - started < 5
    finally:
        server.close()
        for connection in held:
            connection.close()


def test_a_caller_supplied_timeout_is_kept(client, monkeypatch):
    seen = {}

    def request(_self, *_args, **kwargs):
        seen.update(kwargs)
        return {}

    monkeypatch.setattr("pybinbot.BinbotApi.request", request)

    client.request(url="http://x", timeout=(5, 90))
    assert seen["timeout"] == (5, 90)
    seen.clear()
    client.request(url="http://x")
    assert seen["timeout"] == production.REQUEST_TIMEOUT_SECONDS


@pytest.mark.asyncio
async def test_async_fetches_are_bounded_too(client, monkeypatch):
    seen = {}

    async def fetch(_self, *_args, **kwargs):
        seen.update(kwargs)
        return {}

    monkeypatch.setattr("pybinbot.BinbotApi.fetch", fetch)

    await client.fetch(url="http://x")

    assert seen["timeout"] == api_constants.FETCH_TIMEOUT
    assert seen["timeout"].total == 30


def test_the_production_client_is_the_bounded_one(monkeypatch, config):
    monkeypatch.setattr(BoundedBinbotApi, "_login_service_account", lambda self: None)

    api = ProductionApi(config)

    assert isinstance(api.client, BoundedBinbotApi)


def args():
    return argparse.Namespace(workflow="entry", symbol=None, bot_id=None, notify=False)


@pytest.fixture
def runs(tmp_path, monkeypatch):
    monkeypatch.setattr(schedule, "SCHEDULE_DIR", tmp_path)
    return tmp_path


@pytest.mark.asyncio
async def test_a_stuck_assessment_stops_at_the_run_limit(runs, monkeypatch):
    async def stuck(*_args, **_kwargs):
        await asyncio.sleep(30)

    monkeypatch.setattr(schedule, "assess_once", stuck)
    monkeypatch.setattr(schedule, "MAX_ASSESSMENT_SECONDS", 0.1)

    started = monotonic()
    result = await schedule.run_tick(args())

    assert monotonic() - started < 5
    assert result["error"] == "AssessmentTimeout"
    saved = json.loads((runs / "entry-result.json").read_text())
    assert saved["error"] == "AssessmentTimeout"


@pytest.mark.asyncio
@pytest.mark.usefixtures("runs")
async def test_an_inner_read_timeout_is_not_reported_as_the_run_limit(monkeypatch):
    monkeypatch.setattr(
        schedule, "assess_once", AsyncMock(side_effect=TimeoutError("one read"))
    )

    result = await schedule.run_tick(args())

    assert result["error"] == "TimeoutError"


@pytest.mark.parametrize(
    "outcome,code",
    [
        ({"results": []}, 0),
        ({"error": "RuntimeError"}, 0),
        ({"error": "AssessmentTimeout"}, 1),
    ],
)
@pytest.mark.usefixtures("runs")
def test_the_exit_code_reports_a_timed_out_run(monkeypatch, outcome, code):
    monkeypatch.setattr(sys, "argv", ["schedule", "entry"])
    monkeypatch.setattr(schedule, "run_tick", AsyncMock(return_value=outcome))

    assert schedule.main() == code


def run_python(code, timeout=60):
    started = monotonic()
    result = subprocess.run(
        [sys.executable, "-c", code],
        cwd=REPOSITORY_DIR,
        capture_output=True,
        text=True,
        timeout=timeout,
    )
    return result, monotonic() - started


HUNG_THREAD = (
    "import threading, time; threading.Thread(target=time.sleep, args=(120,)).start()\n"
)


def test_a_hung_worker_thread_cannot_keep_the_process_alive():
    """The incident: a non-daemon thread stuck in a request held the process."""
    code = HUNG_THREAD + "from agent.shared.schedule import exit_now; exit_now(3)"

    result, elapsed = run_python(code)

    assert result.returncode == 3
    assert elapsed < 30  # without exit_now this waits for the 120 s thread


def test_without_a_hard_exit_the_same_thread_would_hold_the_process():
    """Shows the failure the hard exit prevents."""
    with pytest.raises(subprocess.TimeoutExpired):
        run_python(HUNG_THREAD + "pass", timeout=3)


def test_the_watchdog_ends_a_process_whose_event_loop_is_blocked():
    code = (
        HUNG_THREAD
        + "import time\n"
        + "from agent.shared.schedule import start_watchdog\n"
        + "start_watchdog(0.5)\n"
        + "time.sleep(120)\n"
    )

    result, elapsed = run_python(code)

    assert result.returncode == schedule.WATCHDOG_EXIT_CODE
    assert "AssessmentWatchdog" in result.stdout
    assert elapsed < 30


@pytest.mark.usefixtures("runs")
def test_a_finished_run_cancels_its_watchdog(monkeypatch):
    timers = []
    real = schedule.start_watchdog

    def spy(_seconds):
        timer = real(3600)
        timers.append(timer)
        return timer

    monkeypatch.setattr(sys, "argv", ["schedule", "entry"])
    monkeypatch.setattr(schedule, "run_tick", AsyncMock(return_value={"results": []}))
    monkeypatch.setattr(schedule, "start_watchdog", spy)

    schedule.main()

    # cancel() marks the timer finished before its thread has stopped.
    assert timers and timers[0].finished.is_set()


def test_the_systemd_unit_has_a_start_timeout():
    assert schedule.SYSTEMD_TIMEOUT_SECONDS > (
        schedule.MAX_ASSESSMENT_SECONDS + schedule.WATCHDOG_GRACE_SECONDS
    )
    assert schedule.MAX_ASSESSMENT_SECONDS < schedule.INTERVAL_SECONDS


def flaky_server(fail_first):
    """Drop the first `fail_first` connections, then answer normally."""
    server = socket.socket()
    server.bind(("127.0.0.1", 0))
    server.listen()
    accepted = []
    body = b'{"error": 0, "message": "ok", "data": []}'
    reply = (
        b"HTTP/1.1 200 OK\r\nContent-Type: application/json\r\n"
        + f"Content-Length: {len(body)}\r\nConnection: close\r\n\r\n".encode()
        + body
    )

    def serve():
        while True:
            try:
                connection, _ = server.accept()
            except OSError:
                return
            accepted.append(connection)
            if len(accepted) <= fail_first:
                connection.close()
                continue
            connection.recv(65536)
            connection.sendall(reply)
            connection.close()

    threading.Thread(target=serve, daemon=True).start()
    return server, accepted


@pytest.fixture
def no_backoff(monkeypatch):
    monkeypatch.setattr(production, "READ_RETRY_BACKOFF_SECONDS", 0)


@pytest.mark.usefixtures("no_backoff")
@pytest.mark.parametrize("dropped", [0, 1, 2])
def test_a_read_survives_dropped_connections(client, dropped):
    server, accepted = flaky_server(dropped)
    try:
        url = f"http://127.0.0.1:{server.getsockname()[1]}/bots"
        assert client.request(url=url, authenticate=False)["message"] == "ok"
        assert len(accepted) == dropped + 1
    finally:
        server.close()


@pytest.mark.usefixtures("no_backoff")
def test_a_read_gives_up_after_its_retries(client):
    server, accepted = flaky_server(99)
    try:
        url = f"http://127.0.0.1:{server.getsockname()[1]}/bots"
        with pytest.raises(requests.exceptions.ConnectionError):
            client.request(url=url, authenticate=False)
        assert len(accepted) == 1 + api_constants.READ_RETRIES
    finally:
        server.close()


@pytest.mark.usefixtures("no_backoff")
@pytest.mark.parametrize("method", ["POST", "PUT", "DELETE"])
def test_a_write_is_never_retried(client, method):
    """An uncertain write must be inspected, not repeated."""
    server, accepted = flaky_server(99)
    try:
        url = f"http://127.0.0.1:{server.getsockname()[1]}/bot"
        with pytest.raises(requests.exceptions.ConnectionError):
            client.request(url=url, method=method, authenticate=False)
        assert len(accepted) == 1
    finally:
        server.close()


def test_a_read_timeout_is_not_retried(client, monkeypatch):
    """A slow reply would overrun the per-read budget if repeated."""
    monkeypatch.setattr(production, "REQUEST_TIMEOUT_SECONDS", (0.2, 0.3))
    server, held = silent_server()
    try:
        with pytest.raises(requests.exceptions.ReadTimeout):
            client.request(
                url=f"http://127.0.0.1:{server.getsockname()[1]}/bot",
                authenticate=False,
            )
        assert len(held) == 1
    finally:
        server.close()
        for connection in held:
            connection.close()


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
@pytest.mark.parametrize("dropped,calls", [(0, 1), (1, 2), (2, 3)])
async def test_an_async_read_survives_dropped_connections(
    client, monkeypatch, dropped, calls
):
    seen = []

    async def fetch(_self, *_args, **_kwargs):
        seen.append(1)
        if len(seen) <= dropped:
            raise aiohttp.ServerDisconnectedError()
        return {"data": []}

    monkeypatch.setattr("pybinbot.BinbotApi.fetch", fetch)

    assert await client.fetch(url="http://x") == {"data": []}
    assert len(seen) == calls


@pytest.mark.asyncio
@pytest.mark.usefixtures("no_backoff")
async def test_an_async_read_gives_up_and_async_writes_are_not_retried(
    client, monkeypatch
):
    seen = []

    async def fetch(_self, *_args, **_kwargs):
        seen.append(1)
        raise aiohttp.ServerDisconnectedError()

    monkeypatch.setattr("pybinbot.BinbotApi.fetch", fetch)

    with pytest.raises(aiohttp.ClientConnectionError):
        await client.fetch(url="http://x")
    assert len(seen) == 1 + api_constants.READ_RETRIES

    seen.clear()
    with pytest.raises(aiohttp.ClientConnectionError):
        await client.fetch(url="http://x", method="POST")
    assert len(seen) == 1


@pytest.mark.asyncio
async def test_an_async_timeout_is_not_retried(client, monkeypatch):
    seen = []

    async def fetch(_self, *_args, **_kwargs):
        seen.append(1)
        raise TimeoutError

    monkeypatch.setattr("pybinbot.BinbotApi.fetch", fetch)

    with pytest.raises(TimeoutError):
        await client.fetch(url="http://x")
    assert len(seen) == 1


# --- file logging -----------------------------------------------------------


def test_the_workflow_log_rotates_weekly_and_keeps_eight_weeks(log_dir):
    config_module.configure_logging("entry")

    handlers = [
        h
        for h in logging.getLogger().handlers
        if isinstance(h, TimedRotatingFileHandler)
    ]
    assert len(handlers) == 1
    handler = handlers[0]
    assert handler.baseFilename == str(log_dir / "entry.log")
    # Weekly, on Monday at midnight UTC, with eight old files kept.
    assert handler.when == "W0" and handler.utc and handler.backupCount == 8


@pytest.mark.usefixtures("log_dir")
def test_configuring_twice_does_not_duplicate_the_handler():
    config_module.configure_logging("entry")
    config_module.configure_logging("entry")

    files = [
        h
        for h in logging.getLogger().handlers
        if isinstance(h, TimedRotatingFileHandler)
    ]
    assert len(files) == 1


def test_each_workflow_writes_its_own_file(log_dir):
    config_module.configure_logging("entry")
    config_module.configure_logging("exit")
    logging.getLogger("agent.test").warning("hello from the agents")

    for handler in logging.getLogger().handlers:
        handler.flush()
    assert {path.name for path in log_dir.iterdir()} == {"entry.log", "exit.log"}


def test_a_rollover_moves_the_old_week_aside(log_dir):
    config_module.configure_logging("entry")
    handler = next(
        h
        for h in logging.getLogger().handlers
        if isinstance(h, TimedRotatingFileHandler)
    )
    logging.getLogger("agent.test").warning("last week")
    handler.flush()
    handler.rolloverAt = 0  # the weekly boundary has passed

    logging.getLogger("agent.test").warning("this week")
    handler.flush()

    names = sorted(path.name for path in log_dir.iterdir())
    assert "entry.log" in names and len(names) == 2
    assert "this week" in (log_dir / "entry.log").read_text()
    archived = next(p for p in log_dir.iterdir() if p.name != "entry.log")
    assert "last week" in archived.read_text()


@pytest.mark.usefixtures("no_backoff")
def test_failed_retried_and_slow_reads_are_logged_by_path_only(
    client, caplog, monkeypatch
):
    caplog.set_level(logging.INFO, logger="agent.api.bounded_binbot_api")
    request_stats.REQUEST_STATS.reset()
    server, accepted = flaky_server(1)
    try:
        port = server.getsockname()[1]
        url = f"http://127.0.0.1:{port}/bots?token=SECRET&symbol=SOLUSDTM"
        monkeypatch.setattr(api_utils, "SLOW_READ_SECONDS", 0)
        client.request(url=url, authenticate=False)
    finally:
        server.close()

    text = caplog.text
    assert "read retry: GET /bots attempt 1/3 failed" in text
    assert "(ConnectionError)" in text
    assert "slow read: GET /bots took" in text
    # The query string, host and any token never reach the log.
    assert "SECRET" not in text and "symbol=" not in text and "127.0.0.1" not in text
    assert request_stats.REQUEST_STATS.snapshot() == {
        "retries": 1,
        "failures": 0,
        "slow": 1,
    }


@pytest.mark.usefixtures("no_backoff")
def test_an_exhausted_read_is_logged_as_failed_with_its_attempts(client, caplog):
    caplog.set_level(logging.INFO, logger="agent.api.bounded_binbot_api")
    request_stats.REQUEST_STATS.reset()
    server, _ = flaky_server(99)
    try:
        url = f"http://127.0.0.1:{server.getsockname()[1]}/series"
        with pytest.raises(requests.exceptions.ConnectionError):
            client.request(url=url, authenticate=False)
    finally:
        server.close()

    assert "read failed: GET /series after" in caplog.text
    assert "on attempt 3/3 (ConnectionError)" in caplog.text
    assert request_stats.REQUEST_STATS.snapshot() == {
        "retries": 2,
        "failures": 1,
        "slow": 0,
    }


def test_a_read_timeout_is_logged(client, caplog, monkeypatch):
    caplog.set_level(logging.INFO, logger="agent.api.bounded_binbot_api")
    monkeypatch.setattr(production, "REQUEST_TIMEOUT_SECONDS", (0.2, 0.3))
    request_stats.REQUEST_STATS.reset()
    server, held = silent_server()
    try:
        with pytest.raises(requests.exceptions.ReadTimeout):
            client.request(
                url=f"http://127.0.0.1:{server.getsockname()[1]}/futures",
                authenticate=False,
            )
    finally:
        server.close()
        for connection in held:
            connection.close()

    assert "read failed: GET /futures after" in caplog.text
    assert "(ReadTimeout)" in caplog.text


@pytest.mark.asyncio
async def test_a_stalled_async_read_cancelled_by_its_caller_is_logged(
    client, caplog, monkeypatch
):
    caplog.set_level(logging.INFO, logger="agent.api.bounded_binbot_api")
    request_stats.REQUEST_STATS.reset()

    async def stalled(_self, *_args, **_kwargs):
        await asyncio.sleep(30)

    monkeypatch.setattr("pybinbot.BinbotApi.fetch", stalled)

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.1):
            await client.fetch(url="https://api.example/charts/cvd/symbol?x=1")

    assert "read cancelled: GET /charts/cvd/symbol after" in caplog.text
    assert "x=1" not in caplog.text and "api.example" not in caplog.text
    assert request_stats.REQUEST_STATS.snapshot()["failures"] == 1


@pytest.mark.asyncio
@pytest.mark.usefixtures("runs")
async def test_a_run_logs_its_start_and_finish_with_request_counts(caplog, monkeypatch):
    caplog.set_level(logging.INFO, logger="agent.shared.schedule")

    async def assessed(*_args, **_kwargs):
        request_stats.REQUEST_STATS.record("retries")
        return []

    monkeypatch.setattr(schedule, "assess_once", assessed)

    result = await schedule.run_tick(args())

    assert result["request_stats"] == {"retries": 1, "failures": 0, "slow": 0}
    assert "entry assessment started" in caplog.text
    assert "entry assessment finished in" in caplog.text
    assert "'retries': 1" in caplog.text


@pytest.mark.asyncio
@pytest.mark.usefixtures("runs")
async def test_a_timed_out_run_is_logged_as_an_error(caplog, monkeypatch):
    caplog.set_level(logging.INFO, logger="agent.shared.schedule")

    async def stuck(*_args, **_kwargs):
        await asyncio.sleep(30)

    monkeypatch.setattr(schedule, "assess_once", stuck)
    monkeypatch.setattr(schedule, "MAX_ASSESSMENT_SECONDS", 0.1)

    await schedule.run_tick(args())

    assert "entry assessment failed after" in caplog.text
    assert "AssessmentTimeout" in caplog.text


def run_logged(tmp_path, body):
    """Run `body` in a fresh process whose agent log lives in tmp_path."""
    code = (
        "import logging, sys, time, threading\n"
        "from pathlib import Path\n"
        # Importing pybinbot resets root logging, so import before configuring.
        "import agent.shared.schedule\n"
        "import agent.shared.config as c\n"
        "c.LOG_DIR = Path(sys.argv[1])\n"
        "c.configure_logging('entry')\n"
        "threading.Thread(target=time.sleep, args=(120,)).start()\n" + body
    )
    return subprocess.run(
        [sys.executable, "-c", code, str(tmp_path)],
        cwd=REPOSITORY_DIR,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_a_hard_exit_still_flushes_the_log(tmp_path):
    result = run_logged(
        tmp_path,
        "logging.getLogger('agent.t').warning('written just before exit')\n"
        "from agent.shared.schedule import exit_now\nexit_now(0)\n",
    )

    assert result.returncode == 0
    assert "written just before exit" in (tmp_path / "entry.log").read_text()


def test_the_watchdog_logs_before_it_ends_the_process(tmp_path):
    result = run_logged(
        tmp_path,
        "from agent.shared.schedule import start_watchdog\n"
        "start_watchdog(0.3)\ntime.sleep(120)\n",
    )

    assert result.returncode == schedule.WATCHDOG_EXIT_CODE
    assert "assessment watchdog expired" in (tmp_path / "entry.log").read_text()
