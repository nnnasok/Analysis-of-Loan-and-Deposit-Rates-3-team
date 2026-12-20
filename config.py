"""Banki.ru endpoints and bounded collection settings."""
import os

BASE = "https://www.banki.ru"
CITIES = BASE + "/products/api/cities/top/"
CREDITS = BASE + "/bff/catalog/api/v1/widget/group"
DETAILS = BASE + "/bff/catalog/api/v2/products"
DEPOSITS = BASE + "/products/deposits/api/group/{city}/"
CREDIT_FILTERS = {
    "pageType": "MAINPRODUCT_SEARCH", "productTypes[]": "credit",
    "requestedTermUnit": 6, "creditTypes[]": "money", "sort": "popular",
    "order": "asc", "limit": 25, "reason": "show_more",
}
DEPOSIT_FILTERS = {
    "amount": 0, "currency": "RUB", "period": 0, "top_hundred_place": 0,
    "partial_withdrawal": 0, "replenishment": 0, "payment_period_per_month": 0,
    "capitalization": 0, "early_termination_method": 0, "is_no_additional_expenses": 0,
    "is_only_bankiru_offer": 0, "type": "All", "pageMarketPlace": 1, "is_main_page": 1,
    "segmentation_page": "deposits_main", "sort": "popular", "order": "desc",
    "per_page": 10, "page_type": "MAINPRODUCT_SEARCH", "aff_sub2": "/products/deposits/",
}


def limit(name, default, maximum):
    value = int(os.getenv(name, default))
    if not 1 <= value <= maximum:
        raise ValueError(f"{name} must be between 1 and {maximum}")
    return value


CREDIT_CITIES = limit("CREDIT_CITIES", 100, 100)
DEPOSIT_CITIES = limit("DEPOSIT_CITIES", 100, 100)
CONCURRENCY = limit("HTTP_CONCURRENCY", 6, 10)
TIMEOUT = limit("HTTP_TIMEOUT", 30, 90)
ATTEMPTS = limit("HTTP_ATTEMPTS", 3, 5)
MAX_PAGES = 50
DETAIL_BATCH = 50
MIN_RETENTION = 0.70
