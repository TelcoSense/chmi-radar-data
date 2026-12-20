import os
import re
from configparser import ConfigParser
from datetime import datetime
from pathlib import Path

RADAR_PRODUCTS = ("pseudocappi2km", "maxz", "merge1h")
PRODUCTS = (*RADAR_PRODUCTS, "temperature")
TEMPERATURE_FILE = re.compile(r"(temperature_[0-9]{14})(?:_-?[0-9]+(?:\.[0-9]+)?)?\.png")

# CHMI aktualni-teplota, layer_rastr, bounding box "main" in lon/lat.
TEMPERATURE_GRID = {
    "width": 999, "height": 571,
    "xmin": 12.0463620492449, "ymin": 48.4957531823392,
    "xmax": 18.9790171144352, "ymax": 51.0564028266163,
}

# CHMI lg_img scale, cold to warm. The outer bins span -50..-40 and 46..60 °C.
TEMPERATURE_EDGES = (-50, *range(-40, 47, 2), 60)
TEMPERATURE_COLORS = (
    "#FFFFFF", "#F4F7F7", "#DAE5E5", "#C1D3D3", "#A7C1C1", "#8EAEAE",
    "#A69AAE", "#8E8094", "#76657A", "#5D4A5F", "#453045", "#320057",
    "#3F0B81", "#4C16AB", "#5A22D5", "#672DFF", "#0051FF", "#007CFF",
    "#00A7FF", "#00D1FF", "#00FCFF", "#66BF20", "#86CD20", "#A5DA20",
    "#C4E820", "#E4F520", "#FFFF80", "#FFE660", "#FFCD40", "#FFB320",
    "#FF9A00", "#FF6E00", "#EE5200", "#DD3700", "#CD1C00", "#BC0000",
    "#950021", "#AF004A", "#CA0074", "#E4009D", "#FF00C7", "#FF6AE2",
    "#FF8BE2", "#FFABE2", "#FFCCE2",
)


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
    products = PRODUCTS if kind == "png" else RADAR_PRODUCTS
    return {name: root / (name + suffix) for name in products}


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
    if product == "temperature":
        return list(zip(TEMPERATURE_EDGES[:-1], TEMPERATURE_COLORS, strict=True))
    if product == "merge1h":
        # BoundaryNorm with 15 boundaries and 15 colors skips the penultimate
        # color. The last interval and the clipped overflow share white.
        return list(zip(PRECIP_LEVELS[:-2], CHMI_COLORS)) + [(PRECIP_LEVELS[-2], CHMI_COLORS[-1])]
    levels = list(DBZ_LEVELS)
    if product == "pseudocappi2km":
        # CHMI DBZH has gain 0.5 and offset -32. The 4 dBZ bin starts at 7 here.
        levels[0] = CAPPI_RAW_MIN * 0.5 - 32
    return list(zip(levels, CHMI_COLORS))
