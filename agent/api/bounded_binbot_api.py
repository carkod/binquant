"""Binbot API client with bounded requests and read-only retries."""

from asyncio import CancelledError, sleep
import logging
from time import monotonic, sleep as pause
from typing import Any

from aiohttp import ClientConnectionError
from pybinbot import BinbotApi
from requests.exceptions import ConnectionError as RequestsConnectionError
from requests.exceptions import Timeout as RequestsTimeout

from agent.api.constants import (
    FETCH_TIMEOUT,
    READ_RETRY_BACKOFF_SECONDS,
    REQUEST_TIMEOUT_SECONDS,
)
from agent.api.request_stats import REQUEST_STATS
from agent.api.utils import _attempts, _describe, _note_failure, _note_success

logger = logging.getLogger(__name__)


class BoundedBinbotApi(BinbotApi):
    """BinbotApi whose requests always carry a timeout, and reads a few retries.

    pybinbot's `request` and `fetch` pass no timeout unless a method sets one, so
    the rest wait on a stalled connection indefinitely. An explicit timeout from a
    caller (some reads allow 90 s) is kept. Failed, retried and slow reads are
    logged by endpoint path only, so a stall can be traced later.
    """

    def request(self, *args: Any, **kwargs: Any) -> dict[Any, Any]:
        kwargs.setdefault("timeout", REQUEST_TIMEOUT_SECONDS)
        method, path = _describe(args, kwargs)
        attempts = _attempts(method)
        for attempt in range(attempts):
            started = monotonic()
            try:
                result = super().request(*args, **kwargs)
            except RequestsConnectionError as error:
                _note_failure(
                    method, path, started, attempt, attempts, type(error).__name__
                )
                if attempt == attempts - 1:
                    raise
                pause(READ_RETRY_BACKOFF_SECONDS * 2**attempt)
            except RequestsTimeout as error:
                _note_failure(
                    method, path, started, attempts - 1, attempts, type(error).__name__
                )
                raise
            else:
                _note_success(method, path, started)
                return result
        raise AssertionError("unreachable")

    async def fetch(self, *args: Any, **kwargs: Any) -> dict[Any, Any]:
        kwargs.setdefault("timeout", FETCH_TIMEOUT)
        method, path = _describe(args, kwargs)
        attempts = _attempts(method)
        for attempt in range(attempts):
            started = monotonic()
            try:
                result = await super().fetch(*args, **kwargs)
            except ClientConnectionError as error:
                _note_failure(
                    method, path, started, attempt, attempts, type(error).__name__
                )
                if attempt == attempts - 1:
                    raise
                await sleep(READ_RETRY_BACKOFF_SECONDS * 2**attempt)
            except TimeoutError as error:
                _note_failure(
                    method, path, started, attempts - 1, attempts, type(error).__name__
                )
                raise
            except CancelledError:
                # A caller's timeout stopped this read mid-flight: the stall.
                REQUEST_STATS.record("failures")
                logger.warning(
                    "read cancelled: %s %s after %.1fs",
                    method,
                    path,
                    monotonic() - started,
                )
                raise
            else:
                _note_success(method, path, started)
                return result
        raise AssertionError("unreachable")
