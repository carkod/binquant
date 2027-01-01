import argparse
import asyncio
import json
import plistlib
import sys
from fcntl import LOCK_EX, LOCK_NB, flock
from pathlib import Path
from time import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, Mock
from uuid import uuid4

import pytest
from pybinbot import BotBase, ExchangeId

from agent.entry.decisions import EntryDecision, StopAnchor
from agent.entry import main as entry_cli
from agent.entry import worker as entry_worker
from agent.entry.sizing import EntryRiskEstimate
from agent.exit import main as exit_cli
from agent.exit.proposals import ExitDecision
from agent.exit.worker import prepare_assessments
from agent.shared import decision_runner, schedule
from agent.shared.store import WorkflowStore
from agent.tests.test_agent import bot as bot, config as config, store as store
from agent.tests.test_entry import decision as entry_decision, model_assessment


@pytest.fixture
def scheduled(tmp_path, monkeypatch):
    monkeypatch.setattr(schedule, "SCHEDULE_DIR", tmp_path)
    monkeypatch.setattr(
        schedule, "sys", SimpleNamespace(platform="darwin", executable=sys.executable)
    )
    monkeypatch.setattr(schedule, "which", lambda _: "/usr/local/bin/claude")
    monkeypatch.setattr(
        schedule,
        "Config",
        Mock(
            return_value=SimpleNamespace(has_environment_overrides=False),
            is_staging=Mock(return_value=False),
        ),
    )
    return tmp_path


@pytest.fixture
def plan_login(monkeypatch):
    monkeypatch.setattr(decision_runner, "require_plan_login", Mock())


@pytest.mark.parametrize("workflow", ["entry", "exit"])
def test_watch_runs_immediately_every_15_minutes_and_retains_scope(
    scheduled, monkeypatch, workflow
):
    scope = {"symbol": "SOLUSDTM"} if workflow == "entry" else {"bot_id": uuid4()}
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        Mock(side_effect=[{"scheduled": False}, {"scheduled": True}]),
    )
    launch = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(schedule.subprocess, "run", launch)
    monkeypatch.setenv("SERVICE_PASSWORD", "secret")
    assert schedule.start_schedule(workflow, **scope)["scheduled"]
    with (scheduled / f"{workflow}.plist").open("rb") as stream:
        job = plistlib.load(stream)
    assert job["RunAtLoad"] is True
    assert job["StartInterval"] == 900
    assert job["ProgramArguments"][:4] == [
        sys.executable,
        "-m",
        "agent.shared.schedule",
        workflow,
    ]
    option = "--symbol" if workflow == "entry" else "--bot-id"
    assert job["ProgramArguments"][4:] == [
        option,
        str(next(iter(scope.values()))),
    ]
    assert set(job["EnvironmentVariables"]) == {"PATH"}
    launch.assert_called_once()


def test_samples_run_on_five_minute_boundaries(scheduled, monkeypatch):
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        Mock(side_effect=[{"scheduled": False}, {"scheduled": True}]),
    )
    monkeypatch.setattr(
        schedule.subprocess, "run", Mock(return_value=SimpleNamespace(returncode=0))
    )
    schedule.start_schedule("samples")
    with (scheduled / "samples.plist").open("rb") as stream:
        job = plistlib.load(stream)
    assert "StartInterval" not in job
    assert job["StartCalendarInterval"] == [
        {"Minute": minute} for minute in range(0, 60, 5)
    ]


@pytest.mark.parametrize("exchange", ["hyperliquid", "kucoin"])
def test_watch_samples_only_on_hyperliquid(monkeypatch, exchange):
    start = Mock(return_value={"scheduled": True})
    monkeypatch.setattr(entry_cli, "start_schedule", start)
    monkeypatch.setattr(
        entry_cli, "schedule_status", Mock(return_value={"scheduled": False})
    )
    monkeypatch.setattr(entry_cli, "Config", Mock())
    monkeypatch.setattr(
        entry_cli,
        "exchange_api",
        Mock(return_value=SimpleNamespace(exchange_id=ExchangeId(exchange))),
    )
    monkeypatch.setattr(sys, "argv", ["entry", "watch"])

    entry_cli.main()

    started = [call.args[0] for call in start.call_args_list]
    assert started == (["samples", "entry"] if exchange == "hyperliquid" else ["entry"])


@pytest.mark.parametrize("already_sampling", [False, True])
def test_watch_removes_the_sampler_it_added_when_entry_cannot_start(
    monkeypatch, already_sampling
):
    """Another checkout owns the entry job: do not split the jobs with it."""

    def start(workflow, **_):
        if workflow == "entry":
            raise RuntimeError("The schedule belongs to another checkout")
        return {"scheduled": True}

    stop = Mock()
    monkeypatch.setattr(entry_cli, "start_schedule", start)
    monkeypatch.setattr(entry_cli, "stop_schedule", stop)
    monkeypatch.setattr(
        entry_cli, "schedule_status", Mock(return_value={"scheduled": already_sampling})
    )
    monkeypatch.setattr(entry_cli, "Config", Mock())
    monkeypatch.setattr(
        entry_cli,
        "exchange_api",
        Mock(return_value=SimpleNamespace(exchange_id=ExchangeId.HYPERLIQUID)),
    )

    with pytest.raises(RuntimeError, match="another checkout"):
        entry_cli.watch_entries(None)

    assert [call.args[0] for call in stop.call_args_list] == (
        [] if already_sampling else ["samples"]
    )


def test_a_foreign_sampler_does_not_keep_entry_assessments_running(monkeypatch):
    stopped = []

    def stop(workflow):
        if workflow == "samples":
            raise RuntimeError("The schedule belongs to another checkout")
        stopped.append(workflow)
        return {"workflow": workflow, "scheduled": False}

    monkeypatch.setattr(entry_cli, "stop_schedule", stop)

    result = entry_cli.stop_entries()

    assert stopped == ["entry"]
    assert not result["scheduled"]
    assert "another checkout" in result["samples_error"]


def test_a_foreign_entry_job_still_lets_our_sampler_stop(monkeypatch):
    stopped = []

    def stop(workflow):
        if workflow == "entry":
            raise RuntimeError("The schedule belongs to another checkout")
        stopped.append(workflow)
        return {"workflow": workflow, "scheduled": False}

    monkeypatch.setattr(entry_cli, "stop_schedule", stop)

    with pytest.raises(RuntimeError, match="another checkout"):
        entry_cli.stop_entries()

    assert stopped == ["samples"]


@pytest.mark.asyncio
async def test_a_samples_tick_only_samples(scheduled, monkeypatch):
    assess = AsyncMock()
    monkeypatch.setattr(schedule, "assess_once", assess)
    monkeypatch.setattr(
        schedule, "take_samples", Mock(return_value=[{"status": "sampled"}])
    )
    await schedule.run_tick(
        argparse.Namespace(workflow="samples", symbol=None, bot_id=None, notify=False)
    )
    result = json.loads((scheduled / "samples-result.json").read_text())
    assert result["results"] == [{"status": "sampled"}]
    assess.assert_not_awaited()


@pytest.mark.usefixtures("scheduled")
def test_repeated_watch_does_not_start_another_job_and_changed_scope_requires_stop(
    monkeypatch,
):
    arguments = [
        sys.executable,
        "-m",
        "agent.shared.schedule",
        "entry",
        "--symbol",
        "SOLUSDTM",
    ]
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        lambda _: {"scheduled": True, "arguments": arguments},
    )
    launch = Mock()
    monkeypatch.setattr(schedule.subprocess, "run", launch)
    assert schedule.start_schedule("entry", symbol="SOLUSDTM")["scheduled"]
    with pytest.raises(RuntimeError, match="different options"):
        schedule.start_schedule("entry", symbol="XBTUSDTM")
    launch.assert_not_called()


@pytest.mark.parametrize("workflow", ["entry", "exit"])
@pytest.mark.usefixtures("scheduled")
def test_stop_only_removes_the_requested_skill_schedule(monkeypatch, workflow):
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        Mock(side_effect=[{"scheduled": True}, {"scheduled": False}]),
    )
    launch = Mock(return_value=SimpleNamespace(returncode=0))
    monkeypatch.setattr(schedule.subprocess, "run", launch)
    assert not schedule.stop_schedule(workflow)["scheduled"]
    assert launch.call_args.args[0] == [
        "launchctl",
        "bootout",
        f"gui/{schedule.os.getuid()}/in.binquant.{workflow}-assessments",
    ]


@pytest.mark.usefixtures("scheduled")
def test_foreign_checkout_schedule_is_not_stopped(monkeypatch):
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        lambda _: {"scheduled": False, "conflicting_service": True},
    )
    with pytest.raises(RuntimeError, match="another checkout"):
        schedule.stop_schedule("exit")


def test_linux_watch_installs_persistent_systemd_user_timer(tmp_path, monkeypatch):
    unit_dir = tmp_path / "systemd-user"
    runtime_dir = tmp_path / "runtime"
    monkeypatch.setattr(schedule, "SYSTEMD_UNIT_DIR", unit_dir)
    monkeypatch.setattr(schedule, "SCHEDULE_DIR", runtime_dir)
    monkeypatch.setattr(
        schedule,
        "sys",
        SimpleNamespace(platform="linux", executable=sys.executable),
    )
    monkeypatch.setattr(schedule, "which", lambda _: "/usr/local/bin/claude")
    monkeypatch.setattr(
        schedule,
        "Config",
        Mock(
            return_value=SimpleNamespace(has_environment_overrides=False),
            is_staging=Mock(return_value=False),
        ),
    )
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        Mock(
            side_effect=[
                {"scheduled": False, "conflicting_service": False},
                {
                    "scheduled": True,
                    "arguments": [
                        sys.executable,
                        "-m",
                        "agent.shared.schedule",
                        "entry",
                    ],
                },
            ]
        ),
    )
    systemctl = Mock(return_value=SimpleNamespace(returncode=0, stdout=""))
    monkeypatch.setattr(schedule, "_systemd_run", systemctl)

    result = schedule.start_schedule("entry")

    assert result["scheduled"] is True
    service = (unit_dir / "binquant-entry-assessments.service").read_text()
    timer = (unit_dir / "binquant-entry-assessments.timer").read_text()
    assert f"WorkingDirectory={schedule.REPOSITORY_DIR}" in service
    assert '"agent.shared.schedule" "entry"' in service
    assert "OnCalendar=*:0/15" in timer
    assert "Persistent=true" in timer
    assert [call.args for call in systemctl.call_args_list] == [
        ("daemon-reload",),
        ("enable", "--now", "binquant-entry-assessments.timer"),
        ("start", "--no-block", "binquant-entry-assessments.service"),
    ]


@pytest.mark.parametrize("workflow", ["entry", "exit"])
@pytest.mark.parametrize("suffix", ["", "-other", "/nested"])
def test_linux_schedule_requires_exact_checkout_before_stopping(
    tmp_path, monkeypatch, workflow, suffix
):
    checkout = tmp_path / "binquant"
    monkeypatch.setattr(schedule, "REPOSITORY_DIR", checkout)
    monkeypatch.setattr(schedule, "SYSTEMD_UNIT_DIR", tmp_path)
    monkeypatch.setattr(schedule, "SCHEDULE_DIR", tmp_path / "runtime")
    monkeypatch.setattr(schedule, "sys", SimpleNamespace(platform="linux"))
    service, timer = schedule._systemd_names(workflow)
    service_text = (
        f"[Service]\nWorkingDirectory={checkout}{suffix}\n"
        f'ExecStart="python" "-m" "agent.shared.schedule" "{workflow}"\n'
    )
    timer_text = f"[Timer]\nUnit={service}\n"
    (tmp_path / service).write_text(service_text)
    (tmp_path / timer).write_text(timer_text)
    systemctl = Mock(
        return_value=SimpleNamespace(
            returncode=0, stdout="LoadState=loaded\nActiveState=active\n"
        )
    )
    monkeypatch.setattr(schedule, "_systemd_run", systemctl)

    status = schedule.schedule_status(workflow)
    assert status["scheduled"] is (suffix == "")
    assert status["conflicting_service"] is bool(suffix)
    if suffix:
        with pytest.raises(RuntimeError, match="another checkout"):
            schedule.stop_schedule(workflow)
        assert all(call.args[0] == "show" for call in systemctl.call_args_list)
        assert (tmp_path / service).read_text() == service_text
        assert (tmp_path / timer).read_text() == timer_text


def test_linux_stop_removes_only_its_systemd_timer(tmp_path, monkeypatch):
    unit_dir = tmp_path / "systemd-user"
    runtime_dir = tmp_path / "runtime"
    unit_dir.mkdir()
    runtime_dir.mkdir()
    for filename in (
        "binquant-entry-assessments.service",
        "binquant-entry-assessments.timer",
    ):
        (unit_dir / filename).write_text("unit")
    (runtime_dir / "entry-arguments.json").write_text("[]")
    monkeypatch.setattr(schedule, "SYSTEMD_UNIT_DIR", unit_dir)
    monkeypatch.setattr(schedule, "SCHEDULE_DIR", runtime_dir)
    monkeypatch.setattr(
        schedule,
        "sys",
        SimpleNamespace(platform="linux", executable=sys.executable),
    )
    monkeypatch.setattr(
        schedule,
        "schedule_status",
        Mock(
            side_effect=[
                {"scheduled": True, "conflicting_service": False},
                {"scheduled": False, "conflicting_service": False},
            ]
        ),
    )
    systemctl = Mock(return_value=SimpleNamespace(returncode=0, stdout=""))
    monkeypatch.setattr(schedule, "_systemd_run", systemctl)

    result = schedule.stop_schedule("entry")

    assert result["scheduled"] is False
    assert not (unit_dir / "binquant-entry-assessments.service").exists()
    assert not (unit_dir / "binquant-entry-assessments.timer").exists()
    assert not (runtime_dir / "entry-arguments.json").exists()
    assert systemctl.call_args_list[0].args == (
        "disable",
        "--now",
        "binquant-entry-assessments.timer",
    )


@pytest.mark.usefixtures("scheduled")
def test_status_distinguishes_an_idle_schedule_from_an_active_assessment(monkeypatch):
    response = SimpleNamespace(
        returncode=0,
        stdout=f"state = waiting\n working directory = {schedule.REPOSITORY_DIR}\n agent.shared.schedule\n",
    )
    monkeypatch.setattr(schedule.subprocess, "run", Mock(return_value=response))
    status = schedule.schedule_status("entry")
    assert status["scheduled"] is True
    assert status["assessing"] is False


def test_overlapping_assessment_is_skipped(scheduled, monkeypatch):
    run = AsyncMock()
    monkeypatch.setattr(schedule, "run_tick", run)
    monkeypatch.setattr(sys, "argv", ["schedule", "entry"])
    with (scheduled / "entry.lock").open("w") as lock:
        flock(lock, LOCK_EX | LOCK_NB)
        schedule.main()
    run.assert_not_called()


@pytest.mark.asyncio
async def test_tick_records_failure_without_disabling_future_intervals(
    scheduled, monkeypatch
):
    monkeypatch.setattr(
        schedule, "assess_once", AsyncMock(side_effect=RuntimeError("private details"))
    )
    args = argparse.Namespace(workflow="exit", symbol=None, bot_id=None, notify=False)
    await schedule.run_tick(args)
    result = json.loads((scheduled / "exit-result.json").read_text())
    assert result["error"] == "RuntimeError"
    assert result["finished_at"] >= result["started_at"]


def prepared_file(tmp_path, *, expired=False):
    path = tmp_path / "evidence.json"
    path.write_text(
        json.dumps(
            {
                "evidence": {"captured_at": time() - (400 if expired else 0)},
                "parameters": {
                    "stop_loss": 3,
                    "trailing_profit": 4,
                    "trailing_deviation": 2,
                },
            }
        )
    )
    return path


def hold(workflow):
    rationale = {
        "methods": ["Structure"],
        "timeframes": ["15m"],
        "reason": "No supported change",
    }
    if workflow == "entry":
        return EntryDecision(
            action="HOLD",
            entry_mode=None,
            score=80,
            entry_price=None,
            entry_expires_at=None,
            invalidation_price=None,
            stop_anchor=None,
            trailing_profit=None,
            trailing_deviation=None,
            model_assessment=model_assessment(supporting=3),
            **rationale,
        )
    return ExitDecision(
        action="HOLD",
        parameters={"stop_loss": 3, "trailing_profit": 4, "trailing_deviation": 2},
        **rationale,
    )


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
@pytest.mark.parametrize("workflow", ["entry", "exit"])
async def test_claude_returns_validated_json_without_service_secrets_or_tools(
    tmp_path, monkeypatch, workflow
):
    path = prepared_file(tmp_path)
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    monkeypatch.setenv("SERVICE_PASSWORD", "private-password")
    monkeypatch.setenv("USER", "trader")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "metered-key")
    captured: dict[str, Any] = {}

    async def launch(*args, **kwargs):
        captured.update(arguments=args, options=kwargs)
        output = json.dumps(
            {
                "is_error": False,
                "structured_output": hold(workflow).model_dump(mode="json"),
            }
        ).encode()
        captured["communicate"] = AsyncMock(return_value=(output, None))
        return SimpleNamespace(returncode=0, communicate=captured["communicate"])

    monkeypatch.setattr(decision_runner.asyncio, "create_subprocess_exec", launch)
    result = await decision_runner.decide_from_evidence(workflow, path)
    assert result == hold(workflow)
    assert "SERVICE_PASSWORD" not in captured["options"]["env"]
    # Without the user name, macOS cannot find the saved login.
    assert captured["options"]["env"]["USER"] == "trader"
    # An API key would bill each decision instead of using the Claude plan.
    assert "ANTHROPIC_API_KEY" not in captured["options"]["env"]
    args = captured["arguments"]
    assert args[args.index("--tools") + 1] == ""
    # The fixed policy stays apart from the evidence, so that its cache is reused.
    policy = args[args.index("--system-prompt") + 1]
    assert policy.startswith(
        (decision_runner.AGENT_DIR / workflow / "prompt.md").read_text()
    )
    sent = json.loads(captured["communicate"].await_args.args[0])
    assert sent["parameters"]["stop_loss"] == 3
    assert "captured_at" not in policy
    assert "--safe-mode" in args
    assert "--strict-mcp-config" in args
    schema = json.loads(args[args.index("--json-schema") + 1])
    assert schema["additionalProperties"] is False
    assert args[args.index("--model") + 1] == "claude-opus-5-6"
    assert args[args.index("--effort") + 1] == "medium"


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "response",
    [
        {"is_error": False, "result": "No structured decision"},
        {
            "is_error": True,
            "structured_output": hold("exit").model_dump(mode="json"),
        },
    ],
)
async def test_failed_claude_response_is_not_used_as_a_decision(
    tmp_path, monkeypatch, response
):
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    process = SimpleNamespace(
        returncode=0,
        communicate=AsyncMock(return_value=(json.dumps(response).encode(), None)),
    )
    monkeypatch.setattr(
        decision_runner.asyncio,
        "create_subprocess_exec",
        AsyncMock(return_value=process),
    )
    with pytest.raises(RuntimeError, match="Claude decision failed"):
        await decision_runner.decide_from_evidence("exit", prepared_file(tmp_path))


@pytest.mark.asyncio
@pytest.mark.parametrize("supplied_decision", [False, True])
async def test_single_entry_records_only_known_model_provenance(
    tmp_path, monkeypatch, config, supplied_decision
):
    path = prepared_file(tmp_path)
    symbol = "SOLUSDTM"
    decision = hold("entry")
    decision_file = None
    if supplied_decision:
        decision_file = tmp_path / "supplied-decision.json"
        decision_file.write_text(decision.model_dump_json())
    run_model = AsyncMock(return_value=decision)
    submit = AsyncMock(return_value={"action": "HOLD"})
    api = Mock()
    api.telegram_delivery_enabled.return_value = False
    store = Mock()
    monkeypatch.setattr(entry_cli, "evidence_path", lambda _: path)
    monkeypatch.setattr(entry_cli, "decide_from_evidence", run_model)
    monkeypatch.setattr(entry_cli, "submit_entry", submit)
    monkeypatch.setattr(entry_cli, "Config", Mock(return_value=config))
    monkeypatch.setattr(entry_cli, "exchange_api", Mock(return_value=api))
    monkeypatch.setattr(entry_cli, "WorkflowStore", Mock(return_value=store))

    await entry_cli.run(
        argparse.Namespace(command="decide", symbol=symbol, decision_file=decision_file)
    )

    if supplied_decision:
        run_model.assert_not_awaited()
    else:
        run_model.assert_awaited_once_with("entry", path)
    submit.assert_awaited_once_with(
        config,
        api,
        store,
        None,
        symbol,
        decision,
        provenance=None if supplied_decision else decision_runner.decision_provenance(),
    )


@pytest.mark.asyncio
async def test_single_exit_uses_the_shared_model_runner(tmp_path, monkeypatch, config):
    path = prepared_file(tmp_path)
    bot_id = uuid4()
    decision = hold("exit")
    run_model = AsyncMock(return_value=decision)
    submit = AsyncMock(return_value={"action": "HOLD"})
    api = Mock()
    api.telegram_delivery_enabled.return_value = False
    store = Mock()
    monkeypatch.setattr(exit_cli, "evidence_path", lambda _: path)
    monkeypatch.setattr(exit_cli, "decide_from_evidence", run_model)
    monkeypatch.setattr(exit_cli, "submit_decision", submit)
    monkeypatch.setattr(exit_cli, "exchange_api", Mock(return_value=api))
    monkeypatch.setattr(exit_cli, "WorkflowStore", Mock(return_value=store))

    await exit_cli.run_decide(
        config, argparse.Namespace(bot_id=bot_id, decision_file=None, paper=False)
    )

    run_model.assert_awaited_once_with("exit", path)
    submit.assert_awaited_once_with(config, api, store, None, bot_id, decision)


@pytest.mark.asyncio
async def test_expired_evidence_never_launches_a_model(tmp_path, monkeypatch):
    launch = AsyncMock()
    monkeypatch.setattr(decision_runner.asyncio, "create_subprocess_exec", launch)
    with pytest.raises(ValueError, match="expired"):
        await decision_runner.decide_from_evidence(
            "exit", prepared_file(tmp_path, expired=True)
        )
    launch.assert_not_called()


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "returncode,status",
    [
        (0, {"loggedIn": True, "authMethod": "console"}),
        (0, {"loggedIn": True, "authMethod": "api_key"}),
        (1, {"loggedIn": False, "authMethod": "none"}),
    ],
)
async def test_decision_without_a_plan_login_sends_no_model_request(
    tmp_path, monkeypatch, returncode, status
):
    check = Mock(
        return_value=SimpleNamespace(returncode=returncode, stdout=json.dumps(status))
    )
    launch = AsyncMock()
    on_launch = Mock()
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "metered-key")
    monkeypatch.setattr(decision_runner.subprocess, "run", check)
    monkeypatch.setattr(decision_runner.asyncio, "create_subprocess_exec", launch)

    with pytest.raises(decision_runner.ClaudePlanLoginRequired):
        await decision_runner.decide_from_evidence(
            "exit", prepared_file(tmp_path), on_launch=on_launch
        )

    assert "ANTHROPIC_API_KEY" not in check.call_args.kwargs["env"]
    launch.assert_not_called()
    on_launch.assert_not_called()


def test_plan_login_is_accepted(monkeypatch):
    status = SimpleNamespace(returncode=0, stdout='{"authMethod": "claude.ai"}')
    monkeypatch.setattr(decision_runner.subprocess, "run", Mock(return_value=status))
    decision_runner.require_plan_login("/bin/claude", {}, "/")


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
async def test_an_entry_without_the_model_assessment_is_not_used(tmp_path, monkeypatch):
    output = {**hold("entry").model_dump(mode="json"), "model_assessment": None}
    response = json.dumps({"is_error": False, "structured_output": output}).encode()
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    monkeypatch.setattr(
        decision_runner.asyncio,
        "create_subprocess_exec",
        AsyncMock(
            return_value=SimpleNamespace(
                returncode=0, communicate=AsyncMock(return_value=(response, None))
            )
        ),
    )

    with pytest.raises(ValueError, match="assess every entry"):
        await decision_runner.decide_from_evidence("entry", prepared_file(tmp_path))


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
async def test_failed_model_call_logs_its_cause_without_the_result_text(
    tmp_path, monkeypatch, caplog
):
    response = {
        "is_error": True,
        "api_error": "rate_limit",
        "api_error_status": 429,
        "result": "private evidence",
    }
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    monkeypatch.setattr(
        decision_runner.asyncio,
        "create_subprocess_exec",
        AsyncMock(
            return_value=SimpleNamespace(
                returncode=1,
                communicate=AsyncMock(
                    return_value=(json.dumps(response).encode(), None)
                ),
            )
        ),
    )

    with pytest.raises(RuntimeError, match="Claude decision failed"):
        await decision_runner.decide_from_evidence("exit", prepared_file(tmp_path))

    assert "rate_limit, HTTP 429" in caplog.text
    assert "private evidence" not in caplog.text


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
async def test_model_timeout_terminates_the_process(tmp_path, monkeypatch):
    process = SimpleNamespace(
        returncode=None, communicate=AsyncMock(), kill=Mock(), wait=AsyncMock()
    )
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    monkeypatch.setattr(
        decision_runner.asyncio,
        "create_subprocess_exec",
        AsyncMock(return_value=process),
    )

    async def timeout(coroutine, **_):
        coroutine.close()
        raise TimeoutError

    monkeypatch.setattr(decision_runner.asyncio, "wait_for", timeout)
    with pytest.raises(TimeoutError):
        await decision_runner.decide_from_evidence("exit", prepared_file(tmp_path))
    process.kill.assert_called_once()
    process.wait.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("workflow", ["entry", "exit"])
async def test_background_cycle_respects_explicit_account_delivery_disable(
    tmp_path, monkeypatch, config, workflow
):
    path = prepared_file(tmp_path)
    identifier = uuid4()
    row = {
        "symbol": "SOLUSDTM",
        "bot_id": str(identifier),
        "status": "ready",
        "evidence_file": str(path),
    }
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    api = Mock()
    api.active_futures_bots.return_value = []
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(
        decision_runner,
        "WorkflowStore",
        Mock(
            return_value=Mock(
                take_profit_targets=Mock(return_value=[]),
                last_model_review=Mock(return_value=None),
                watched_bot_statuses=Mock(return_value=[]),
                pending_bot_status_events=Mock(return_value=[]),
            )
        ),
    )
    prepare = AsyncMock(return_value=[row])
    submit = AsyncMock(return_value={"status": "recorded", "action": "HOLD"})
    monkeypatch.setattr(
        decision_runner,
        "prepare_entries" if workflow == "entry" else "prepare_assessments",
        prepare,
    )
    monkeypatch.setattr(
        decision_runner,
        "submit_entry" if workflow == "entry" else "submit_decision",
        submit,
    )
    monkeypatch.setattr(
        decision_runner, "decide_from_evidence", AsyncMock(return_value=hold(workflow))
    )
    result = await decision_runner.assess_once(workflow, symbol="SOLUSDTM")
    assert result[0]["action"] == "HOLD"
    assert submit.await_args is not None
    assert submit.await_args.args[3] is None
    assert not path.exists()


@pytest.mark.asyncio
@pytest.mark.parametrize("workflow", ["entry", "exit"])
async def test_queued_target_is_refreshed_before_the_next_model_decision(
    tmp_path, monkeypatch, config, workflow
):
    path = prepared_file(tmp_path)
    prepared = json.loads(path.read_text())
    prepared["evidence"]["captured_at"] -= 100
    path.write_text(json.dumps(prepared))
    identifier = uuid4()
    row = {
        "symbol": "SOLUSDTM",
        "bot_id": str(identifier),
        "status": "ready",
        "evidence_file": str(path),
    }
    calls = []

    async def prepare(*_args, **kwargs):
        calls.append(kwargs)
        if len(calls) == 2:
            prepared_file(tmp_path)
        return [row]

    async def decide(*_args, **_kwargs):
        assert time() - json.loads(path.read_text())["evidence"]["captured_at"] < 5
        return hold(workflow)

    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    api = Mock()
    api.active_futures_bots.return_value = []
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(
        decision_runner,
        "WorkflowStore",
        Mock(
            return_value=Mock(
                take_profit_targets=Mock(return_value=[]),
                last_model_review=Mock(return_value=None),
                watched_bot_statuses=Mock(return_value=[]),
                pending_bot_status_events=Mock(return_value=[]),
            )
        ),
    )
    monkeypatch.setattr(
        decision_runner,
        "prepare_entries" if workflow == "entry" else "prepare_assessments",
        prepare,
    )
    monkeypatch.setattr(
        decision_runner,
        "submit_entry" if workflow == "entry" else "submit_decision",
        AsyncMock(return_value={"action": "HOLD"}),
    )
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    await decision_runner.assess_once(workflow)
    assert calls[1] == (
        {"symbol": "SOLUSDTM"} if workflow == "entry" else {"bot_id": identifier}
    )


@pytest.mark.asyncio
async def test_every_entry_is_decided_before_the_best_model_scores_are_sent(
    tmp_path, monkeypatch, config
):
    clock = [time()]
    monkeypatch.setattr(decision_runner, "time", lambda: clock[0])
    monkeypatch.setattr(entry_worker, "time", lambda: clock[0])
    monkeypatch.setattr(entry_worker, "RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    store = WorkflowStore(tmp_path / "entry.sqlite3")
    api = Mock()
    api.active_futures_bots.return_value = []
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.active_futures_bots.return_value = []
    api.telegram_delivery_enabled.return_value = True
    api.open_entry.return_value = SimpleNamespace(
        id="bot", entry_expires_at=(clock[0] + 900) * 1000
    )
    api.available_funds.return_value = 100
    api.entry_parameters.side_effect = (
        lambda symbol, position, entry, invalidation, **protection: BotBase(
            pair=symbol,
            position=position,
            entry_mode=protection.get("entry_mode", "conditional_limit"),
            entry_price=entry if protection.get("entry_mode") != "immediate" else None,
            market_type="FUTURES",
            fiat="USDT",
            quote_asset="USDT",
            fiat_order_size=10,
            futures_leverage=2,
            stop_loss=abs(entry - invalidation) / entry * 100,
            trailing=True,
            trailing_profit=protection["trailing_profit"],
            trailing_deviation=protection["trailing_deviation"],
        )
    )
    monkeypatch.setattr(
        entry_worker,
        "estimate_entry_risk",
        Mock(return_value=EntryRiskEstimate(1.0, 0.01)),
    )
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(decision_runner, "WorkflowStore", lambda _: store)
    telegram = AsyncMock()
    telegram.__aenter__.return_value = telegram
    telegram.send_message.return_value = SimpleNamespace(message_id=42)
    monkeypatch.setattr(decision_runner, "Bot", lambda _: telegram)
    choices = [
        # Symbol, rule score, supporting reasons and action.
        ("LOWUSDTM", 99, 4, "ENTER"),
        ("EXPIREDUSDTM", 80, 10, "ENTER"),
        ("TIEAUSDTM", 50, 8, "ENTER"),
        ("HELDUSDTM", 100, 10, "HOLD"),
        ("HIGHUSDTM", 20, 9, "ENTER"),
        ("TIEBUSDTM", 60, 8, "ENTER"),
    ]
    rows = []
    decisions = {}
    anchor_at = int(clock[0] * 1000) - 300_001
    for symbol, score, supporting, action in choices:
        path = entry_worker.evidence_path(symbol)
        path.write_text(
            json.dumps(
                {
                    "evidence": {
                        "symbol": symbol,
                        "captured_at": clock[0],
                        "price_crossings": {"blocked": False},
                        "entry_pullback": {"hold": False},
                        "candles": {
                            "15": {"last_closed_at": clock[0]},
                            "5": {
                                "recent_candles": [[anchor_at, 100, 102, 96, 101, 100]]
                            },
                        },
                        "eligible_until": clock[0]
                        # Decided at +2s, submitted after +12s: expires in between.
                        + (3 if symbol == "EXPIREDUSDTM" else 90),
                        "candidate": {
                            "symbol": symbol,
                            "position": "long",
                            "strategy": "moonshot",
                            "side": "Rising",
                            "rank": 1,
                            "snapshot_recorded_at": clock[0],
                        },
                        "entry_breadth": {"observed_at": clock[0]},
                        "blockers": [],
                        "score": score,
                    }
                }
            )
        )
        rows.append({"symbol": symbol, "status": "ready", "evidence_file": str(path)})
        decisions[symbol] = EntryDecision(
            action=action,
            entry_mode="conditional_limit" if action == "ENTER" else None,
            score=score,
            entry_price=100 if action == "ENTER" else None,
            entry_expires_at=None,
            invalidation_price=95 if action == "ENTER" else None,
            stop_anchor=StopAnchor(interval_minutes=5, open_time_ms=anchor_at)
            if action == "ENTER"
            else None,
            trailing_profit=3.6 if action == "ENTER" else None,
            trailing_deviation=1.2 if action == "ENTER" else None,
            methods=["Structure"],
            timeframes=["15m"],
            reason="Assessed setup",
            model_assessment=model_assessment(supporting=supporting),
        )
    monkeypatch.setattr(
        decision_runner, "prepare_entries", AsyncMock(return_value=rows)
    )

    decided = []
    sent_before_decision = []

    async def decide(_workflow, path, *, on_launch):
        on_launch()
        evidence = json.loads(path.read_text())["evidence"]
        assert clock[0] < evidence["eligible_until"]
        decided.append(evidence["symbol"])
        sent_before_decision.append(telegram.send_message.await_count)
        clock[0] += 2
        return decisions[evidence["symbol"]]

    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    results = await decision_runner.assess_once("entry", notify=False)
    # Nothing opens until every candidate has a score to compare.
    assert len(decided) == len(choices)
    assert sent_before_decision == [0] * len(choices)
    messages = [call.kwargs["text"] for call in telegram.send_message.await_args_list]
    assert all(
        message.startswith("<b>✅ BOT OPENED · conditional limit submitted</b>")
        for message in messages
    )
    assert [message.split("</a>")[0].rsplit(">", 1)[-1] for message in messages] == [
        "HIGHUSDTM",
        # The rule score breaks a tie.
        "TIEBUSDTM",
        "TIEAUSDTM",
        "LOWUSDTM",
    ]
    assert all(" · LONG</b>" in message for message in messages)
    assert all("Open bot dashboard" in message for message in messages)
    assert [
        int(message.split("<b>Score</b>: ")[1].split("/")[0]) for message in messages
    ] == [9, 8, 8, 4]
    expired = next(row for row in results if row["symbol"] == "EXPIREDUSDTM")
    assert expired["status"] == "error"
    assert store.previous_decision("EXPIREDUSDTM") is None
    held = store.previous_decision("HELDUSDTM")
    assert held is not None
    assert held["action"] == "HOLD"
    assert all(not Path(row["evidence_file"]).exists() for row in rows)


@pytest.mark.asyncio
async def test_entry_decisions_run_together_up_to_the_limit(
    tmp_path, config, store, monkeypatch
):
    """One slow decision must not let the evidence of the others expire."""
    limit = decision_runner.MAX_PARALLEL_DECISIONS
    rows = []
    for index in range(limit + 2):
        path = tmp_path / f"S{index}USDTM.json"
        path.write_text(json.dumps({"evidence": {"captured_at": time()}}))
        rows.append(
            {"symbol": path.stem, "status": "ready", "evidence_file": str(path)}
        )
    running = [0]
    most = [0]

    async def decide(_workflow, _path, *, on_launch):
        on_launch()
        running[0] += 1
        most[0] = max(most[0], running[0])
        await asyncio.sleep(0.02)
        running[0] -= 1
        return hold("entry")

    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    monkeypatch.setattr(
        decision_runner, "submit_entry", AsyncMock(return_value={"status": "recorded"})
    )

    results = await decision_runner.assess_entries(config, Mock(), store, rows, None)

    assert most[0] == limit
    assert len(results) == len(rows)
    assert all(
        row["model_launched"]
        and row["decision_provenance"]
        == decision_runner.decision_provenance().model_dump()
        for row in results
    )


@pytest.mark.usefixtures("plan_login")
@pytest.mark.asyncio
@pytest.mark.parametrize(
    "seconds_left,launched,reason",
    [(4, False, "ValueError"), (60, True, "RuntimeError")],
)
async def test_scheduled_entry_records_launch_state_on_failure(
    config, tmp_path, monkeypatch, seconds_left, launched, reason
):
    now = time()
    monkeypatch.setattr(decision_runner, "time", lambda: now)
    path = tmp_path / "evidence.json"
    path.write_text(
        json.dumps(
            {
                "evidence": {
                    "symbol": "SOLUSDTM",
                    "score": 80,
                    "captured_at": now,
                    "eligible_until": now + seconds_left,
                }
            }
        )
    )
    rows = [{"symbol": "SOLUSDTM", "status": "ready", "evidence_file": str(path)}]
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.telegram_delivery_enabled.return_value = False
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(decision_runner, "WorkflowStore", Mock())
    monkeypatch.setattr(
        decision_runner, "prepare_entries", AsyncMock(return_value=rows)
    )
    monkeypatch.setattr(decision_runner, "which", lambda _: "/bin/claude")
    launch = AsyncMock(
        return_value=SimpleNamespace(
            returncode=1, communicate=AsyncMock(return_value=(b"", None))
        )
    )
    monkeypatch.setattr(decision_runner.asyncio, "create_subprocess_exec", launch)
    submit = AsyncMock()
    monkeypatch.setattr(decision_runner, "submit_entry", submit)

    [result] = await decision_runner.assess_once("entry")

    assert result["status"] == "error"
    assert result["reason"] == reason
    assert result["model_launched"] is launched
    assert (
        result["decision_provenance"]
        == decision_runner.decision_provenance().model_dump()
    )
    assert launch.await_count == int(launched)
    submit.assert_not_awaited()


@pytest.mark.asyncio
async def test_exit_scope_is_pinned_to_the_requested_uuid(bot, store, monkeypatch):
    other = bot.model_copy(update={"id": uuid4()})
    api = Mock()
    api.active_futures_bots.return_value = []
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    api.active_futures_bots.return_value = [bot, other]
    monkeypatch.setattr("agent.exit.worker.RUNTIME_DIR", store.path.parent)
    api.market_snapshot.side_effect = RuntimeError("held for scope test")
    result = await prepare_assessments(api, store, bot_id=bot.id)
    assert [row["bot_id"] for row in result] == [str(bot.id)]
    assert store.previous_decision(other.id) is None


def entry_rows(tmp_path, **candidates):
    """Ready rows from symbol -> (seconds until expiry, paper only, paper)."""
    rows = []
    for symbol, (seconds, live_hold, paper) in candidates.items():
        path = tmp_path / f"{symbol}.json"
        now = time()
        path.write_text(
            json.dumps(
                {"evidence": {"captured_at": now, "eligible_until": now + seconds}}
            )
        )
        rows.append(
            {
                "symbol": symbol,
                "status": "ready",
                "evidence_file": str(path),
                "live_hold": "Only paper" if live_hold else None,
                "paper": paper,
            }
        )
    return rows


@pytest.mark.asyncio
async def test_a_slow_review_does_not_expire_an_entry_that_is_ready(
    config, tmp_path, monkeypatch, store
):
    margin = decision_runner.SUBMISSION_MARGIN_SECONDS
    rows = entry_rows(
        tmp_path,
        SOON=(margin + 0.05, False, False),
        LATER=(250, False, False),
        SLOW=(250, False, False),
    )
    api = Mock()
    api.entry_required_margin.return_value = 10
    api.available_funds.return_value = 100
    finish_slow = asyncio.Event()
    supporting = {"SOON": 5, "LATER": 7, "SLOW": 9}

    async def decide(_workflow, path, **_kwargs):
        if path.stem == "SLOW":
            await finish_slow.wait()
        return entry_decision().model_copy(
            update={
                "model_assessment": model_assessment(supporting=supporting[path.stem])
            }
        )

    submitted = []

    async def submit(_config, _api, _store, _sender, symbol, _decision, **_kwargs):
        submitted.append((symbol, finish_slow.is_set()))
        finish_slow.set()
        return {"status": "recorded"}

    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    monkeypatch.setattr(decision_runner, "submit_entry", submit)

    await asyncio.wait_for(
        decision_runner.assess_entries(config, api, store, rows, lambda: AsyncMock()),
        timeout=5,
    )

    # Only the entry that would expire goes early; the others are compared.
    assert submitted == [("SOON", False), ("SLOW", True), ("LATER", True)]


@pytest.mark.asyncio
async def test_an_entry_that_loses_its_live_slot_is_compared_again_for_paper(
    config, tmp_path, monkeypatch, store
):
    rows = entry_rows(
        tmp_path,
        LIVE=(250, False, False),
        WEAK=(250, False, True),
        PAPER=(250, True, True),
    )
    api = Mock()
    api.entry_required_margin.return_value = 10
    # LIVE uses the only slot, so WEAK can go only to paper.
    api.available_funds.side_effect = [10, 0]
    supporting = {"LIVE": 8, "WEAK": 4, "PAPER": 9}

    async def decide(_workflow, path, **_kwargs):
        return entry_decision().model_copy(
            update={
                "model_assessment": model_assessment(supporting=supporting[path.stem])
            }
        )

    submit = AsyncMock(return_value={"status": "recorded"})
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    monkeypatch.setattr(decision_runner, "submit_entry", submit)

    await decision_runner.assess_entries(
        config, api, store, rows, lambda: AsyncMock(), paper=Mock()
    )

    assert [call.args[4] for call in submit.await_args_list] == [
        "LIVE",
        "PAPER",
        "WEAK",
    ]


@pytest.mark.asyncio
async def test_remaining_margin_goes_to_the_best_entry_and_holds_the_next(
    config, tmp_path, monkeypatch, store
):
    rows = []
    for symbol in ["SECONDUSDTM", "BESTUSDTM"]:
        path = tmp_path / f"{symbol}.json"
        path.write_text(json.dumps({"evidence": {"captured_at": time()}}))
        rows.append({"symbol": symbol, "status": "ready", "evidence_file": str(path)})
    api = Mock()
    api.entry_required_margin.return_value = 10
    # The first entry uses the margin that the second one needs.
    api.available_funds.side_effect = [10, 0]

    async def decide(_workflow, path, **_kwargs):
        supporting = 9 if path.stem == "BESTUSDTM" else 6
        return entry_decision().model_copy(
            update={"model_assessment": model_assessment(supporting=supporting)}
        )

    submit = AsyncMock(return_value={"status": "recorded"})
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    monkeypatch.setattr(decision_runner, "submit_entry", submit)

    results = await decision_runner.assess_entries(
        config, api, store, rows, lambda: AsyncMock()
    )

    assert [call.args[4] for call in submit.await_args_list] == ["BESTUSDTM"]
    assert results[-1]["symbol"] == "SECONDUSDTM"
    assert results[-1]["status"] == "held"
    assert results[-1]["required_funds"] == 10
    assert all(not Path(row["evidence_file"]).exists() for row in rows)


@pytest.mark.asyncio
@pytest.mark.parametrize("filtered_out", [False, True])
async def test_exit_without_active_bots_skips_model_and_market_reads_but_polls_status(
    config, bot, store, tmp_path, monkeypatch, filtered_out
):
    api = Mock()
    api.telegram_delivery_enabled.return_value = False
    api.active_futures_bots.return_value = [bot] if filtered_out else []
    monkeypatch.setattr(decision_runner, "Config", lambda: config)
    monkeypatch.setattr(decision_runner, "exchange_api", lambda _: api)
    monkeypatch.setattr(decision_runner, "ProductionApi", lambda _: api)
    monkeypatch.setattr(decision_runner, "WorkflowStore", lambda _: store)
    monkeypatch.setattr("agent.exit.worker.RUNTIME_DIR", tmp_path)
    monkeypatch.setattr(store, "pending_bot_status_events", Mock(return_value=[{}]))
    poll = AsyncMock()
    decide = AsyncMock()
    monkeypatch.setattr(decision_runner, "poll_bot_status_watches", poll)
    monkeypatch.setattr(decision_runner, "decide_from_evidence", decide)
    results = await decision_runner.assess_once(
        "exit", bot_id=uuid4() if filtered_out else None
    )

    assert results == []
    decide.assert_not_awaited()
    api.market_snapshot.assert_not_called()
    api.market_candle_fallbacks.assert_not_called()
    api.available_funds.assert_not_called()
    poll.assert_awaited_once_with(None, store, api, config)
