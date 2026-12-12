"""Thread-safe request statistics for one agent run."""

import threading


class RequestStats:
    """Counts notable reads in one run, safe to update from worker threads."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._counts = {"retries": 0, "failures": 0, "slow": 0}

    def record(self, kind: str) -> None:
        with self._lock:
            self._counts[kind] += 1

    def reset(self) -> None:
        with self._lock:
            self._counts = dict.fromkeys(self._counts, 0)

    def snapshot(self) -> dict[str, int]:
        with self._lock:
            return dict(self._counts)


REQUEST_STATS = RequestStats()
