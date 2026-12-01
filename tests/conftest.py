import os

import pytest


@pytest.fixture(autouse=True)
def clear_file_compare_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    for name in tuple(os.environ):
        if name.startswith("FILE_COMPARE_"):
            monkeypatch.delenv(name, raising=False)
