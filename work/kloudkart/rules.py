"""Cleaning decisions approved in the decision register, each defined once with its DR number.

Only approved decisions belong here. What the data is lives in findings.py;
what the pipeline does about it lives here. The diagnosis and the pipeline
both import these values, so the two can never disagree.
"""
from kloudkart import findings

# DR-23: the two years Nana asked about. Start inclusive, end exclusive, UTC
# (Accra time: Ghana has no daylight saving).
WINDOW_START = "2024-10-01 00:00:00"
WINDOW_END = "2026-10-01 00:00:00"

# DR-21: one vocabulary. Old storefront event names mapped to the new
# storefront's; names not listed are the same in both. Money in cedis.
EVENT_TYPE_NAMES = {"page_view": "view", "cart_add": "add_to_cart"}
EVENT_TYPES = ("view", "search", "add_to_cart", "wishlist", "purchase")
PESEWAS_PER_CEDI = 100

# DR-22: the new storefront records a shopper who is not logged in as
# customer 0 (the old one as null); both become null.
NEW_STOREFRONT_GUEST_ID = 0

# DR-20: an order whose purchase event is between these many minutes before
# its order_ts (both ends included) was stamped late; subtract this many hours.
APP_SHIFT_GAP_MINUTES = (58, 62)
APP_SHIFT_HOURS = 1

# DR-24: a line exported this many days or more after its order has settled.
SETTLED_AFTER_DAYS = 7

# DR-25: the account flagged is_bulk_account in every order line.
BULK_ACCOUNT = findings.BULK_CUSTOMER

# DR-28: the only reasons a raw row may leave the pipeline, with their decision.
REJECT_REASONS = {
    "outside_window": "DR-23: its own time is outside the two years",
    "duplicate_event": "DR-19: a later copy of an event_id already kept",
    "superseded_by_newer_export": "DR-18: an older copy of an order line that was exported again later",
    "duplicate_correction": "DR-26: a repeat of a correction row already applied",
    "correction_order_not_found": "DR-26: names an order line that is in no export",
}

# DR-35: promotion performance.
# A promotion whose category is this covers the whole store (lead 17).
STORE_WIDE = "ALL"
# Comparison windows: the promotion's window moved back this many weeks.
COMPARISON_WEEKS = (1, 2, 3, 4)
# The shop was closed for the platform switch (lead 19, E-029): a comparison
# window touching this period is left out. Start inclusive, end exclusive, UTC.
SHOP_CLOSED = ("2025-07-12 00:00:00", "2025-07-14 00:00:00")
# DR-24: the statuses that make up primary revenue (delivered + pending), and
# the ones shown apart, never counted as performance.
PRIMARY_STATUSES = ("delivered", "pending")
CANCELLED_STATUSES = ("cancelled", "returned")
# The events each promotion counts, as output column: event type.
PROMOTION_EVENTS = {"views": "view", "cart_adds": "add_to_cart", "purchases": "purchase"}

# DR-30: a month reprocess reads new-storefront folders up to this many days
# after the month's last day: events arrive at most 7 days late and never
# before they happen (lead 11, E-028).
MONTH_LATE_DAYS = 7
