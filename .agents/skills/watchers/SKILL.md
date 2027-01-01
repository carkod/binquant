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
| Restart | Stop, then start |

If the user names only entry or only exit, run only that workflow's commands.
Start, stop or restart only when the user asks for it. `watch` assesses at once and
can open or change bots, live and paper, after the production checks.

Before a restart, read `arguments` in the status. Keep an existing `--symbol` or
`--bot-id` filter in the new `watch` command.

Before a start, run `claude auth status`. Scheduled decisions must use a Claude plan:
if `authMethod` is not `claude.ai`, do not start. Tell the user to run
`claude auth login --claudeai`.

Afterwards, run the check. Report for each workflow: scheduled or not, the time of the
last run, decisions, holds and errors. A `RuntimeError` usually means that the Claude
login ended or the plan limit was reached. The samples schedule starts and stops with
entry. The operating details are in [the entry workflow](../../../agent/entry/SKILL.md)
and [the exit workflow](../../../agent/exit/SKILL.md).
