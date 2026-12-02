import pytest

@pytest.fixture
def uc_names():
    return {
        "catalog": "test_catalog",
        "bronze": "bronze",
        "silver": "silver",
        "gold": "gold",
    }