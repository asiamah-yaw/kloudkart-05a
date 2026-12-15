"""Facts the diagnosis proved about the raw exports, each with its evidence.

Only facts measured on the full history belong here, each with the evidence
register ID of the run that proved it. A fact says what the data is; it does
not say what to do about it. What the cleaning pipeline does is decided
separately, recorded in the decision register, and only then written into
kloudkart/rules.py.

Add a fact here only when code needs it, so nothing here is unused.
"""

# The two order exports that hold the same 220,811 order lines (E-028, lead 1).
# The second is the newer copy: exported 2026-01-05 02:15 against 2025-12-02
# 02:15, and its only changes are pending lines that later settled (E-029, lead 21).
RESENT_EXPORTS = ("2025-12-02", "2026-01-05")

# The one customer holding every order line with quantity 51+: 35,637 lines,
# 35.41 % of net order value (E-031, lead 24). A real bulk buyer or a test
# account: not verifiable from the data.
BULK_CUSTOMER = 100001

# The sales channels found in both order versions (E-030).
CHANNELS = ("app", "web", "whatsapp")
