"""Errors raised by the local Binbot API integration."""


class ProductionApiError(RuntimeError):
    pass


class UnconfirmedWriteError(ProductionApiError):
    """A write may have reached production, with an unknown or partial result."""


class EntryRiskHold(ValueError):
    """The setup cannot open within its risk or entry price limits."""


class CloseRejected(ValueError):
    """A close that was stopped before anything was sent."""
