---
name: watchers
description: Start, stop, restart or check the background entry and exit assessment schedules. Use when the user asks to run, stop or check the watchers, schedules, services or trading agent as a whole.
---

Run these commands one at a time from the repository root.

| Request | Commands |
| --- | --- |
| Check (default) | `uv run python -m agent.entry.main status`, `uv run python -m agent.exit.main watch-status` |
| Start | `uv run python -m agent.entry.main watch`, `uv run python -m agent.exit.main watch` |
| Stop | `uv run python -m agent.entry.main stop`, `uv run python -m agent.exit.main unwatch` |
| Restart | Do both checks below first. Only if they pass, stop and then start the selected schedules |

If the user names only entry or only exit, run only that workflow's commands.
If the user restricts a start to one symbol or bot, pass `--symbol SYMBOL` to the
requested `watch` commands, or `--bot-id UUID` to exit `watch`. Entry has no bot filter:
with only a bot UUID, start only exit. Never start a wider scope than the user asked for.
Start, stop or restart only when the user asks for it. `watch` assesses at once and
can open or change bots, live and paper, after the production checks.

Checks before any start or restart:

1. Run `claude auth status`. Scheduled decisions must use a Claude plan. If
   `authMethod` is not `claude.ai`, change nothing and tell the user to run
   `claude auth login --claudeai`. Leave a running exit schedule on: its bot-status
   checks and 36-hour take-profit fallback do not need Claude.
2. For a restart, read `arguments` in the status. Keep an existing `--symbol` or
   `--bot-id` filter in the new `watch` command.

Afterwards, run the check. Report for each workflow: scheduled or not, the time of the
last run, decisions, holds and errors. `ClaudePlanLoginRequired` means
that the Claude login ended or is not a plan. A `RuntimeError` usually means that the
plan limit was reached. The samples schedule starts and stops with
entry. The operating details are in [the entry workflow](../../../agent/entry/SKILL.md)
and [the exit workflow](../../../agent/exit/SKILL.md).
