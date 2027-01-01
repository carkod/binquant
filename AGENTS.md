# Binquant Repository Instructions

## Python packages

- Before adding utilities, models, exchange helpers, or API calls, inspect pybinbot's existing `shared/`, `models/`, and API clients, including `BinbotApi`. Reuse the existing implementation and typed methods before writing equivalent local code or raw HTTP requests. Check the installed published release as well as the pybinbot source; if the required functionality is only in unpublished source, publish that release first and then upgrade this project's dependency and lockfile. Consume pybinbot through published PyPI releases, never a local path, editable checkout, or Git override.
- Use implicit namespace packages, consistent with existing application folders.
- Do not add `__init__.py` merely to mark a directory as a package or hold a docstring. Add it only when required for package initialization, intentional exports, tooling, or import resolution.

## Local entry and exit agent skills

- `agent/` is local-only and excluded from the service image. Never import it from service entrypoints, producers or consumers, or add it to Docker/Compose.
- Trigger the skills separately: `/entry-strategies` (new entry recommendations) reads `agent/entry/SKILL.md`; `/exit-params` (existing bot exit parameters, fixed take-profit settings and local panic operations) reads `agent/exit/SKILL.md`. Follow the relevant skill for each request; neither invocation runs the other.
- Run from the repository root: `uv run python -m agent.entry.main <command>` or `uv run python -m agent.exit.main <command>`. Eligible entries and exits are applied automatically after production checks; Telegram carries result notices only. Opening a bot has no expiry window. Telegram carries outbound notifications only; `/panic` and `/take-profit` run local exit CLI commands.
- Preserve the Telegram entry notice layout for every outcome. Place the score directly below the linked symbol and direction, above funds and trade details. Use visible bullets for funds, prices, size, leverage, estimated loss when available, and protection settings. Keep the detailed scoring and gate bullets expandable. Use the shared renderer in `agent/entry/proposals.py` for all entry notices.
- Preserve the Telegram exit parameter update layout in `agent/exit/notifications.py`. Show the outcome above the linked symbol and direction, list changes and errors as visible bullets, and keep the assessment expandable. Scores belong to entry notices.
- Normal skill invocations start independent local 15-minute background assessment schedules, running immediately. Preserve symbol/bot filters and notification preferences. Entry `watch`/`stop`/`status` and exit `watch`/`unwatch`/`watch-status` manage these schedules. Exit `stop` stops its schedule; `status` reports operations. Bot-status checks and the 36-hour age fallback use that same exit schedule. `take_profit` is only a bot setting that the agent saves: binbot places the exchange limit order, and neither the agent nor binbot has missed-candle or market-close behavior for it. Use `/panic` when slippage or an adverse move is the concern. Explicit single-run requests use `prepare`/`decide`. Shared scheduler and structured Claude decision runner stay in `agent/shared/`; neither enters the service image.
- Shared configuration, the single production client and context builder, Telegram notification transport, and the single `WorkflowStore` stay in `agent/shared/`. Keep selection rules in `entry/rules.py`; entry/exit prompts, schemas and workflow-specific code stay in their own folders. Agent tests live in `agent/tests/`; run `uv run pytest agent/tests` for focused validation.
- Keep the entry factors retired after the P&L review out of scoring and eligibility. These are Directional rank climb, Estimated swing stop distance, and Room before momentum stretches. Rank changes can still select candidates. Existing pullback, stretch, stop validation, and planned-loss protections still apply.
- Binbot owns order execution; the agent only sets bot parameters and activates. Binbot places and keeps the native exchange stop loss and take profit, its streaming service arms and ratchets the trailing stop and does the stop-limit market fallback, and only binbot streaming's `FuturesPosition.order_updates` records native fills and completes a bot. Do not add price monitoring, exit execution, fill tracking or local exit state to binquant or `agent/`. Change exits with BinbotApi edit then activate (`open_deal` in binbot); close with BinbotApi deactivation (panic close), for `/panic` and for a model `CLOSE` decision. Completed bots are never reactivated. The source of truth is "Bot Lifecycle and Exits" in `~/binbot/AGENTS.md`.
- `agent/README.md` is the human usage guide and architecture diagram; agent operating instructions live in each `SKILL.md`. These instructions apply to every invoking agent; thin `/panic`, `/take-profit` and `/watchers` routers under `.agents/skills` link to the exit operating instructions without copying them.

## Docker Compose

- Change Compose files only when absolutely necessary; every Compose change requires a corresponding update to the separately maintained production `compose.yml`.
- Whenever you change a Compose file, explicitly prompt the user to update the production `compose.yml` with the matching changes. Do not assume local Compose changes are applied to production automatically.

## Strategy discovery boundary

- Keep `strategies/` exclusively for concrete trading strategy implementations that should be discoverable by the frontend algorithm-ranking component.
- Do not place generic helpers, shared calculations, data models, constants, mixins, or other support modules in `strategies/`; put reusable strategy support code in `shared/` instead.
- A module belongs in `strategies/` only when it represents an algorithm that can emit or evaluate a named trading signal.
- Before adding a file to `strategies/`, consider whether frontend discovery should expose it as an algorithm. If not, place it elsewhere.
- Keep notification-only alerts, pattern notifiers, and Telegram delivery in `notifiers/`. Reusable pattern calculations that do not send notifications belong in `shared/`.

## Legacy market context

- Treat `LiveMarketContext` as legacy compatibility infrastructure. Do not introduce new strategy, routing, notification, or signal-persistence dependencies on it.
- New strategy context must come from `ContextEvaluator` and its shared accessors.
- For regime information, use `macroregime_directional`, `macroregime_oscillation_intensity`, `microregime_directional`, and `microregime_oscillation_intensity` through `ContextEvaluator`.
- Existing `LiveMarketContext` consumers may remain until they are migrated, but do not expand the model or use its legacy `market_regime`, transition, or micro-regime fields in new work.

## Validation

- Update focused regression tests whenever trading calculations, signal routing, or Telegram output changes.
- After code changes, format and lint with `uv run ruff format .` and `uv run ruff check . --fix`; run `uv run mypy .` for type checking. `make format` runs these repository checks.
- Run the tests after code changes with `uv run pytest` or `make test`, and fix failures before handing off. Run the full suite with `make test` when completing a change.
