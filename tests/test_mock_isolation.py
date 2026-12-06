from typing import cast
from unittest.mock import Mock

import pytest

import consumers.klines_provider as provider
import producers.klines_connector as connector


@pytest.mark.asyncio
@pytest.mark.parametrize("response", [{"cycle": 1}, {"cycle": 2}])
async def test_cloned_api_mocks_keep_signatures_and_isolate_state(
    binbot_api_template, response
):
    api = cast(Mock, provider.BinbotApi)
    other_api = cast(Mock, connector.BinbotApi)
    api.assert_not_called()
    api.return_value.get_fastest_movers.assert_not_awaited()
    assert api.return_value.get_fastest_movers.side_effect is None

    client = api("https://example.test", "test", "test")
    client.get_fastest_movers.return_value = response
    assert await client.get_fastest_movers(limit=10) == response
    with pytest.raises(TypeError):
        await client.get_fastest_movers(unknown_argument=True)
    with pytest.raises(AttributeError):
        client.nonexistent_api_method()
    # Leave state behind; the next parametrized test must start pristine.
    client.get_fastest_movers.side_effect = ValueError("Previous test")
    other_api.assert_not_called()
    other_api.return_value.get_fastest_movers.assert_not_awaited()
    assert other_api.return_value.get_fastest_movers.side_effect is None
    binbot_api_template.assert_not_called()
    binbot_api_template.return_value.get_fastest_movers.assert_not_awaited()
