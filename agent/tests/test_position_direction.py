import pytest
from pybinbot import BotModel, EntryMode, MarketType, Position

from agent.shared.utils import position_direction, stop_loss_base_price


@pytest.mark.parametrize(
    ("position", "expected"),
    [(Position.long, 1), (Position.short, -1), ("long", 1), ("short", -1)],
)
def test_position_direction(position, expected):
    assert position_direction(position) == expected


@pytest.mark.parametrize(
    ("entry_mode", "entry_price", "fill", "expected"),
    [
        (EntryMode.immediate, 100, 101.5, 100),  # planned: from the entry
        (EntryMode.immediate, 100, 0, 100),  # before the fill
        (EntryMode.immediate, 100, 97.5, 97.5),  # fill beyond the 98 stop
        (EntryMode.immediate, None, 101.5, 101.5),  # unplanned
        (EntryMode.conditional_limit, 100, 101.5, 101.5),
    ],
)
def test_budgeted_stop_loss_is_measured_from_the_planned_entry(
    entry_mode, entry_price, fill, expected
):
    bot = BotModel(
        pair="XBTUSDTM",
        market_type=MarketType.FUTURES,
        position=Position.long,
        entry_mode=entry_mode,
        entry_price=entry_price,
        stop_loss=2,
        deal={"opening_price": fill},
    )
    assert stop_loss_base_price(bot) == expected
