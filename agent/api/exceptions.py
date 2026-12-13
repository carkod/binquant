"""Errors raised by the local Binbot API integration."""


class ProductionApiError(RuntimeError):
    pass


class UnconfirmedWriteError(ProductionApiError):
    """A write may have reached production, with an unknown or partial result."""
