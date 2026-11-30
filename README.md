# Binquant (beta)

The [Binbot](https://github.com/carkod/binbot) quantitative analyses tool.

Performs technical and statistical analysis and feeds it to the signal and telegram systems to eventually create autotrades for Binbot.

`notifiers/` handles Telegram delivery through pybinbot.
Notifications respect `telegram_signals` and suppress duplicates.
`moonshot` watches emerging risers with higher lows; `skyfall` watches emerging fallers with lower highs.
Both require top-five fastest-mover entry, an aligned three-hour move over 3%, and exclusion from the corresponding gainers/losers list. Autotrade stays disabled; alerts include dashboard and KuCoin links.

Potential replacement of binbot-research, now running as a single-process websocket ingest and strategy pipeline connected by an in-memory `asyncio.Queue`.

<img width="2067" height="1885" alt="Binbot architecture-2025-10-26-144727" src="https://github.com/user-attachments/assets/cd3b76a4-0653-421c-b8e0-24685b7d6dd8" />

Strategy descriptions and trading rules live in [strategies/](strategies/readme.md).

## Development

1. Use the [docker-compose.yml](https://github.com/carkod/binbot/blob/master/docker-compose.yml) from [Binbot project](https://github.com/carkod/binbot).
2. Use the settings provided in the .vscode folder and run the debugger for Binbot: Api
3. Run Binquant as a single process through `main.py`, which starts websocket ingestion and consumes klines from the shared in-memory queue in the same event loop.

### Parallel calculations

The worker keeps two persistent calculation threads for candle indicators and
stateless strategy calculations. Each incoming message's 5-minute and 15-minute
candle frames are built and enriched independently. Calculations use one
evaluation time and private input snapshots, including separate DataFrames for
each job.

At most two snapshots are submitted at once; additional submissions wait before
copying inputs. Cancellation retains capacity until the running calculation
finishes. The pool is shut down when the application exits.

Messages are still processed one at a time. Strategy cooldowns and trading decisions remain on the main asyncio loop, preserving
their ordering. The websocket input queue is separate and retains its existing
behaviour.

### Python runtime

Entry protection reads smaller candles at most once per symbol, timeframe and
candle boundary. `KlinesProvider` owns this cache and shares it with each new
`ContextEvaluator`; failed reads are cached until the next boundary as well.

Binquant requires free-threaded Python 3.15. The `.python-version` file selects
`3.15t` for local development, CI and the Docker dependency build. Use a recent uv
release to install the runtime and dependencies:

```sh
uv sync --locked --all-extras --dev
uv run --locked python main.py
```

Startup checks that the GIL is disabled before connecting to the services, then
logs the worker count and GIL state. A native dependency can re-enable it later;
do not force incompatible extensions to run with `PYTHON_GIL=0`. CI runs the tests
with free-threaded Python and checks that the suite leaves the GIL disabled.

The default Docker build also uses free-threaded Python:

```sh
docker build -t binquant:local .
```

Measure queue lag and peak memory before deploying this variant. The calculation
benchmark does not represent the throughput of the entire trading pipeline.
