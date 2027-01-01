"""Constants for bounded production API operations."""

from aiohttp import ClientTimeout

ENTRY_BOT_NAME = "agent"
ENTRY_RISK_USDT = 1.50
MAX_ENTRY_STOP_RISK_USDT = 3.00
ENTRY_ORDER_BOOK_MAX_AGE_SECONDS = 3 * 60
ENTRY_TAPE_MAX_AGE_SECONDS = 10 * 60
ENTRY_30M_MIN_CANDLE_COVERAGE = 0.85
# Preparation checks how fresh each source is. From then on, the model and the
# worker share this one window to decide and submit.
DECISION_WINDOW_SECONDS = 5 * 60
MANAGED_MANUAL_BOT_NAMES = frozenset({"terminal", ENTRY_BOT_NAME})
# Bot percentages are settings, not exchange values. Two decimals keep entry-created
# bots on the same grid the exit workflow accepts and repeats.
PERCENT_DECIMALS = 2

# Longer than any HTTP timeout: an unconfirmed write that still shows no effect
# after this long did not apply.
UNCONFIRMED_WRITE_GRACE_SECONDS = 10 * 60

REQUEST_TIMEOUT_SECONDS = (5, 30)  # connect, read
FETCH_TIMEOUT = ClientTimeout(total=30, connect=5)
WEEKLY_REPORT_REQUEST_TIMEOUT = (3, 5)  # connect, read
WEEKLY_REPORT_DEADLINE_SECONDS = 10
READ_RETRIES = 2
READ_RETRY_BACKOFF_SECONDS = 0.5
SLOW_READ_SECONDS = 5.0

KUCOIN_FUTURES_URL = "https://api-futures.kucoin.com"
# Completed candle windows in each market snapshot: minutes -> bars.
MARKET_CANDLE_WINDOWS = {3: 120, 5: 120, 15: 672, 60: 168, 1440: 100}
# KuCoin's finest open-interest history is 5 minutes; three points give two
# consecutive changes, and one spare covers a point that is not yet published.
OPEN_INTEREST_HISTORY_POINTS = 4
