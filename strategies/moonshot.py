from pybinbot import Position

from shared.fastest_mover_strategy import FastestMoverStrategy


class Moonshot(FastestMoverStrategy):
    """Observe emerging risers with a higher low before they enter the top-gainers list."""

    ALGO = "moonshot"
    POSITION = Position.long
    SIDE = "Rising"
