# Trading agent skills

```mermaid
flowchart TD
    Entry["entry/main.py — recommendations"] --> Config["shared/config.py"]
    Exit["exit/main.py — exits and listener"] --> Config
    Config --> Environment[".env files and process environment"]
    Entry --> Shared["shared/production.py and shared/context.py"]
    Exit --> Shared
    Shared --> API["Binbot production API"]
    Entry --> Store["shared/store.py — WorkflowStore"]
    Store --> EntryDB["entry.sqlite3 — ranking observations and decisions"]
    Entry -->|recommendations| Delivery["shared/telegram_notifications.py"]
    Delivery --> Telegram["Telegram"]
    Exit --> Store
    Store --> ExitDB["state.sqlite3 — exit proposals and decisions"]
    Exit -->|proposals| Delivery
    Telegram -->|approvals| Approvals["exit/approvals.py"]
    Approvals --> Exit
    Telegram -->|panic-close command| Commands["exit/commands.py"]
    Commands -->|deactivate bot| Shared
    Exit -->|approved Update deal| Shared
```

Read [entry/SKILL.md](entry/SKILL.md) for `/entry-strategies` and
[exit/SKILL.md](exit/SKILL.md) for `/exit-params`. Each skill is independently
triggered; running one never runs the other. Repository-wide routing remains
in the top-level `AGENTS.md`. Both skills use production API evidence and the
same `.env` configuration. Shared agent helpers stay in `agent/shared/`, without
coupling the local tool to binquant's service configuration.

Ask your coding agent to run either skill:

| Command | What it does |
| --- | --- |
| `/entry-strategies` | Finds potential long or short entries from fresh market evidence and provides dashboard links for manual bot creation. |
| `/exit-params` | Assesses active futures bots and sends proposed exit-parameter changes to Telegram for your approval. |

You can narrow an assessment to a symbol or bot, for example:

```text
/entry-strategies SOLUSDTM
/exit-params FOLKSUSDTM
/exit-params <bot UUID>
```

Ask the agent to start, stop, or check the exit Telegram listener. While it is
running, approve or deny parameter proposals in Telegram, or send
`/panic-close FOLKSUSDTM` (`/panic_close FOLKSUSDTM` also works) to immediately
deactivate the newest active terminal bot for that symbol. Only the configured
approver can authorize these actions.

Assessments run when requested. Keep the local computer awake and online for
the Telegram listener. No prompt editing, database queries, or terminal commands
are needed to use the skills.

Entry assessments inspect both Rising longs and Falling shorts. Market breadth
sets priority and risk context; 24h leaderboard membership supports leadership
instead of excluding a symbol. The local tool confirms volatility-scaled 15m
swings and a stable three-hour trend. These recommendation rules are separate
from the deployed Moonshot/Skyfall service rules. Historical Rising/Falling
membership is available only for locally observed snapshots; candles cannot
establish an exact historical rank or list-entry time.
