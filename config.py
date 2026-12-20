import os
from configparser import ConfigParser
from datetime import datetime
from pathlib import Path

PRODUCTS = ("pseudocappi2km", "maxz", "merge1h")


def load_config():
    config = ConfigParser(interpolation=None)
    path = Path(os.environ.get("CHMI_CONFIG", "config.ini"))
    if "CHMI_CONFIG" in os.environ or path.exists():
        with path.open(encoding="utf-8") as file:
            config.read_file(file)
    return config


def check_mount(config):
    mount = config.get("storage", "required_mount", fallback="")
    if mount and not Path(mount).is_mount():
        raise RuntimeError(f"Required radar storage is not mounted: {mount}")


def product_dirs(config, kind):
    root = Path(config.get("storage", f"{kind}_root", fallback=".")).resolve()
    suffix = "_png" if kind == "png" else ""
    return {name: root / (name + suffix) for name in PRODUCTS}


def day_folder(timestamp: datetime) -> Path:
    return Path(timestamp.strftime("%Y-%m")) / timestamp.strftime("%d")


CHMI_COLORS = [
    "#380070",
    "#3000a8",
    "#0000fc",
    "#006cc0",
    "#00a000",
    "#00bc00",
    "#34d800",
    "#9cdc00",
    "#e0dc00",
    "#fcb000",
    "#fc8400",
    "#fc5800",
    "#fc0000",
    "#a00000",
    "#fcfcfc",
]

DBZ_LEVELS = tuple(range(4, 61, 4))
CAPPI_RAW_MIN = 78

PRECIP_LEVELS = [
    0.1,
    0.3,
    0.6,
    1.0,
    2.0,
    4.0,
    6.0,
    10.0,
    15.0,
    20.0,
    30.0,
    40.0,
    60.0,
    80.0,
    100.0,
]


def legend_bins(product):
    """Return the lower bound and original PNG color of each displayed bin."""
    if product == "merge1h":
        # BoundaryNorm with 15 boundaries and 15 colors skips the penultimate
        # color. The last interval and the clipped overflow share white.
        return list(zip(PRECIP_LEVELS[:-2], CHMI_COLORS)) + [(PRECIP_LEVELS[-2], CHMI_COLORS[-1])]
    levels = list(DBZ_LEVELS)
    if product == "pseudocappi2km":
        # CHMI DBZH has gain 0.5 and offset -32. The 4 dBZ bin starts at 7 here.
        levels[0] = CAPPI_RAW_MIN * 0.5 - 32
    return list(zip(levels, CHMI_COLORS))
