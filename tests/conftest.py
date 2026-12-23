import pytest


@pytest.fixture(autouse=True)
def _own_state(tmp_path_factory, monkeypatch):
    """No test reads or writes the state of a daemon installed on this machine."""
    monkeypatch.setenv("PANVOICE_STATE_DIR", str(tmp_path_factory.mktemp("state")))
