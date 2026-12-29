import pytest
from fake_foundry import Foundry, running


@pytest.fixture
def fake():
    return Foundry()


@pytest.fixture
def client(tmp_path, fake):
    with running(tmp_path, fake) as c:
        yield c
