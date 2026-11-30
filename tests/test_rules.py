from ravenry.rules import is_valid_order

def test_valid_order():
    assert is_valid_order(49.99, "shipped") is True

def test_invalid_order():
    assert is_valid_order(-5.0, "PAID") is False
    assert is_valid_order(10.0, "UNKNOWN") is False