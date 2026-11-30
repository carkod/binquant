from pybinbot import Position

from shared.fastest_mover_strategy import FastestMoverStrategy


class Skyfall(FastestMoverStrategy):
    """Observe emerging fallers with a lower high before they enter the top-losers list."""

    ALGO = "skyfall"
    POSITION = Position.short
    SIDE = "Falling"
