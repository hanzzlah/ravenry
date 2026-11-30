VALID_STATUSES = {"CREATED", "PAID", "PACKED", "SHIPPED", "DELIVERED", "CANCELLED"}

def is_valid_order(amount: float, status: str) -> bool:
    return amount > 0 and status.upper() in VALID_STATUSES