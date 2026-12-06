import logging

import pytest

from agent.shared import config as config_module


@pytest.fixture(autouse=True)
def log_dir(tmp_path, monkeypatch):
    """Keep agent logs out of the real runtime folder and detach their handlers.

    Entry points such as `schedule.main()` set up a rotating file handler on the
    root logger; without this it would write into `agent/runtime/logs` and stay
    attached to every later test.
    """
    monkeypatch.setattr(config_module, "LOG_DIR", tmp_path / "logs")
    root = logging.getLogger()
    before = list(root.handlers)
    yield tmp_path / "logs"
    for handler in list(root.handlers):
        if handler not in before:
            root.removeHandler(handler)
            handler.close()
