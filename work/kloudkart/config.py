"""Names and paths used across the Kloud Kart 05A pipeline, each defined once.

Secrets and the cohort are not here: they come from .env through the
environment (see README, "Setup on a new machine").
"""
from pathlib import Path

# Where the generator's exports live inside the spark container (the kk-data
# Docker volume). Nothing under DATA_ROOT is ever modified: it is evidence.
DATA_ROOT = Path("/home/jovyan/data")

# The two copies of the exports. "dev" (scale 0.02) is for building and
# testing code; "history" (scale 1.0) is the copy every reported number uses.
DATASETS = {
    "dev": DATA_ROOT / "dev",
    "history": DATA_ROOT / "history",
}

# The generator's --scale for each copy (E-021, E-022). Copies made for the
# measurements sit beside them as scale_<number>, e.g. scale_0.03 (E-043).
GENERATOR_SCALES = {"dev": 0.02, "history": 1.0}

# What the generator writes inside each copy, relative to its folder.
CLICKSTREAM_DIR = "clickstream"
ORDERS_DIR = "orders"
PRODUCTS_FILE = "reference/products.parquet"
PROMOTIONS_FILE = "reference/promotions.csv"
CORRECTIONS_FILE = "corrections/finance_corrections.csv"


def dataset_root(name: str) -> Path:
    """Return the folder of the named copy, or stop with a message saying what to do."""
    if name not in DATASETS:
        raise ValueError(f"Unknown dataset '{name}'. Choose one of: {', '.join(DATASETS)}.")
    root = DATASETS[name]
    if not root.is_dir():
        raise FileNotFoundError(f"{root} does not exist. Generate it first (see LAB_README.md, section 3).")
    return root


def scale_of(name: str) -> float:
    """The generator scale of a data folder: dev, history, or scale_<number>."""
    if name in GENERATOR_SCALES:
        return GENERATOR_SCALES[name]
    if name.startswith("scale_"):
        try:
            return float(name.split("_", 1)[1])
        except ValueError:
            pass
    raise ValueError(f"Cannot tell the scale of '{name}': use dev, history or scale_<number>, e.g. scale_0.1.")


# Spark session time zone. Ghana keeps UTC+0 all year with no daylight
# saving, so local Accra time and UTC are the same clock. Fixing it here means
# timestamps convert and display the same on every machine.
SESSION_TIME_ZONE = "UTC"
# Where checks and jobs save their output (inside the mounted work/ folder,
# so the files land in the repo as evidence). See kloudkart/reports.py.
REPORTS_DIR = Path("/home/jovyan/work/reports")
