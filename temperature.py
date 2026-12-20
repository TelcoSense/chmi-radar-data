"""Archive CHMI's interpolated 2 m air temperature overlays."""

import base64
import io
import json
import logging
import re
import time
from datetime import datetime, timezone

import requests
from PIL import Image

from config import TEMPERATURE_GRID, check_mount, day_folder

MAP_URL = "https://data-provider.chmi.cz/api/map/init/aktualni-pocasi.aktualni-teplota"
IMAGE_BASE = "https://data-provider.chmi.cz/api/data/klima/operativni-img/aktualni-teplota/"
PNG_PREFIX = "data:image/png;base64,"
POLL_SECONDS = 60
BACKFILL_SECONDS = 300
BATCH_SIZE = 12


def read_json(session, url, *, allow_pending=False):
    with session.get(url, stream=True, timeout=15, allow_redirects=False) as response:
        if allow_pending and response.status_code in (204, 404):
            return None
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError(f"Unexpected HTTP status {response.status_code}")
        data = bytearray()
        for chunk in response.iter_content(65536):
            data.extend(chunk)
            if len(data) > 4 * 1024 * 1024:
                raise ValueError("Temperature response exceeds 4 MiB")
        return json.loads(data)


def observation_times(manifest):
    layer = next(layer for layer in manifest["layers"] if layer["id"] == "layer_rastr")
    box = next(box for box in manifest["boundingBoxes"] if box["id"] == layer["boundingBox"])
    if any(abs(box[k] - TEMPERATURE_GRID[k]) > 1e-6 for k in ("xmin", "ymin", "xmax", "ymax")):
        raise ValueError("CHMI temperature bounds changed")
    # dataRef is UTC. The timeline's display labels are in Czech local time.
    times = set()
    for part in layer["dataParts"]:
        ref = part.get("dataRef")
        if isinstance(ref, str) and re.fullmatch(r"[0-9]{12}", ref):
            try:
                times.add(datetime.strptime(ref, "%Y%m%d%H%M").replace(tzinfo=timezone.utc))
            except ValueError:
                continue
    if not times:
        raise ValueError("No temperature timestamps in CHMI map")
    return sorted(times, reverse=True)


def decode_png(payload):
    value = payload.get("img") if isinstance(payload, dict) else None
    if not isinstance(value, str) or not value.startswith(PNG_PREFIX):
        raise ValueError("Missing temperature PNG")
    data = base64.b64decode(value[len(PNG_PREFIX):], validate=True)
    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        if image.size != (TEMPERATURE_GRID["width"], TEMPERATURE_GRID["height"]) or image.is_animated:
            raise ValueError("Unexpected temperature grid")
        image.verify()
    with Image.open(io.BytesIO(data), formats=["PNG"]) as image:
        if not image.convert("RGBA").getbbox():
            raise ValueError("Empty temperature map")
    return data


def fetch_temperature(session, settings, root, *, backfill=True):
    check_mount(settings)
    timestamps = observation_times(read_json(session, MAP_URL))
    if not backfill:
        # A new timestamp may be listed while the preceding PNG is still pending.
        timestamps = timestamps[:2]
    attempts = 0
    for timestamp in timestamps:
        day = root / day_folder(timestamp)
        destination = day / f"temperature_{timestamp:%Y%m%d%H%M%S}.png"
        if destination.is_file():
            continue
        if attempts >= BATCH_SIZE:
            break
        attempts += 1
        # The newest listed time can precede publication of its raster.
        try:
            url = IMAGE_BASE + timestamp.strftime("%Y%m%d%H%M")
            payload = read_json(session, url, allow_pending=True)
            if payload is None:
                logging.info("Temperature image pending for %s", timestamp)
                continue
            data = decode_png(payload)
        except requests.RequestException:
            raise
        except (ValueError, OSError, SyntaxError) as error:
            logging.warning("Invalid temperature image for %s: %s", timestamp, error)
            continue

        check_mount(settings)
        day.parent.mkdir(exist_ok=True)
        day.mkdir(exist_ok=True)
        temporary = destination.with_suffix(".png.part")
        try:
            temporary.write_bytes(data)
            temporary.replace(destination)
            logging.info("Downloaded %s", destination)
        finally:
            temporary.unlink(missing_ok=True)


def poll_temperature(settings, root):
    # Independent session and schedule so a website outage cannot stall radar.
    with requests.Session() as session:
        next_backfill = 0
        while True:
            try:
                now = time.monotonic()
                backfill = now >= next_backfill
                if backfill:
                    next_backfill = now + BACKFILL_SECONDS
                fetch_temperature(session, settings, root, backfill=backfill)
            except Exception:
                logging.exception("CHMI temperature poll failed")
            time.sleep(POLL_SECONDS)
