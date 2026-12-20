import argparse
import logging
import os
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path
from threading import Thread

import requests
from requests.adapters import HTTPAdapter, Retry

from config import CAPPI_RAW_MIN, RADAR_PRODUCTS, check_mount, day_folder, load_config, product_dirs
from conversions import hdf_to_png, merge1h_to_png
from temperature import poll_temperature

FEED_URL = "https://opendata.chmi.cz/meteorology/weather/radar/composite/{}/hdf5/"

DEFAULT_CHECK_INTERVAL = 30  # seconds
DEFAULT_LOG_FILE = Path("radar_data_realtime.log")
DISCORD_WEBHOOK_URL = ""

session = requests.Session()
retries = Retry(total=5, backoff_factor=1, status_forcelist=[500, 502, 503, 504])
adapter = HTTPAdapter(max_retries=retries)
session.mount("http://", adapter)
session.mount("https://", adapter)


def notify_discord(message: str):
    if not DISCORD_WEBHOOK_URL:
        return
    try:
        response = session.post(
            DISCORD_WEBHOOK_URL, json={"content": message}, timeout=10
        )
        response.raise_for_status()
    except requests.RequestException as e:
        # Exception messages may contain the private webhook URL.
        logging.error("Failed to send Discord notification (%s)", type(e).__name__)


def convert_to_png(product: str, hdf_path: Path, output_folder: Path):
    # Keep incomplete images out of the index, even on a mounted filesystem.
    temporary = output_folder / f".{hdf_path.stem}.partial.png"
    try:
        if product == "merge1h":
            score = merge1h_to_png(str(hdf_path), str(temporary))
        else:
            threshold = None if product == "maxz" else CAPPI_RAW_MIN
            score = hdf_to_png(hdf_path, temporary, raw_visible_min=threshold)
        final = output_folder / f"{hdf_path.stem}_{score:.3f}.png"
        temporary.replace(final)
        logging.info("Converted %s to %s", hdf_path.name, final)
    finally:
        temporary.unlink(missing_ok=True)


def setup_logging(level, log_file):
    formatter = logging.Formatter(
        "[%(asctime)s] [%(levelname)s] %(message)s", "%Y-%m-%d %H:%M:%S"
    )

    if log_file == Path("-"):
        handler = logging.StreamHandler()
    else:
        handler = RotatingFileHandler(
            log_file, maxBytes=5 * 1024 * 1024, backupCount=3  # 5 MB
        )
    handler.setFormatter(formatter)

    root_logger = logging.getLogger()
    root_logger.setLevel(level)
    root_logger.addHandler(handler)


def parse_filename_utc(filename):
    try:
        datetime_str = filename.rsplit("_", 1)[-1].removesuffix(".hdf")
        if not filename.endswith(".hdf") or len(datetime_str) != 14:
            raise ValueError("Expected a 14-digit timestamp and .hdf extension")
        return datetime.strptime(datetime_str, "%Y%m%d%H%M%S").replace(
            tzinfo=timezone.utc
        )
    except ValueError as e:
        logging.warning(f"Failed to parse datetime from {filename}: {e}")
        return None


def get_file_links(folder_url):
    try:
        response = session.get(folder_url, timeout=10)
        response.raise_for_status()
        return [
            folder_url + line.split('"')[1]
            for line in response.text.splitlines()
            if ".hdf" in line and 'href="' in line
        ]
    except Exception as e:
        error_msg = f"Failed to fetch from {folder_url}: {e}"
        logging.error(error_msg)
        notify_discord(error_msg)
        return []


def download_file(file_url, destination: Path):
    temporary = destination.with_suffix(".hdf.part")
    try:
        with session.get(file_url, stream=True, timeout=30) as response:
            response.raise_for_status()
            with temporary.open("wb") as file:
                for chunk in response.iter_content(chunk_size=8192):
                    file.write(chunk)
        temporary.replace(destination)
        logging.info("Downloaded %s", destination)
    finally:
        temporary.unlink(missing_ok=True)


def image_stems(directory):
    """Match both scored and legacy unscored images, once per folder per poll."""
    stems = set()
    for path in directory.iterdir():
        if path.name.startswith(".") or path.suffix.lower() != ".png":
            continue
        base, _, suffix = path.stem.rpartition("_")
        stems.add(path.stem if len(suffix) == 14 and suffix.isdigit() else base)
    return stems


def fetch_product(product, raw_root, png_root):
    by_day = {}
    for url in get_file_links(FEED_URL.format(product)):
        timestamp = parse_filename_utc(Path(url).name)
        if timestamp:
            by_day.setdefault(day_folder(timestamp), []).append(url)

    legacy = image_stems(png_root)
    for day, urls in by_day.items():
        raw_day, png_day = raw_root / day, png_root / day
        for directory in (raw_day, png_day):
            directory.parent.mkdir(exist_ok=True)
            directory.mkdir(exist_ok=True)
        existing = image_stems(png_day)
        for url in urls:
            name = Path(url).name
            stem = Path(name).stem
            if stem in existing or stem in legacy:
                continue
            try:
                raw = raw_day / name
                if not raw.is_file():
                    if (raw_root / name).is_file():
                        raw = raw_root / name
                    else:
                        download_file(url, raw)
                convert_to_png(product, raw, png_day)
                existing.add(stem)
            except Exception as e:
                message = f"Failed to process {name}: {e}"
                logging.error(message)
                notify_discord(message)


def sleep_until_next_interval(interval_seconds):
    now = time.time()
    next_time = ((now // interval_seconds) + 1) * interval_seconds
    sleep_duration = next_time - now
    mins, secs = divmod(int(sleep_duration), 60)
    logging.info(f"Sleeping {mins:02d}:{secs:02d} until next check...")
    time.sleep(sleep_duration)


def main(check_every, settings):
    check_mount(settings)
    raw_dirs = product_dirs(settings, "hdf")
    png_dirs = product_dirs(settings, "png")
    for folder in (*raw_dirs.values(), *png_dirs.values()):
        # Never create a missing storage root on the VM's local disk.
        folder.mkdir(exist_ok=True)

    logging.info("Started CHMI radar data fetcher (interval: %d s)", check_every)
    Thread(target=poll_temperature, args=(settings, png_dirs["temperature"]),
           name="temperature", daemon=True).start()
    while True:
        for product in RADAR_PRODUCTS:
            check_mount(settings)
            fetch_product(product, raw_dirs[product], png_dirs[product])
        sleep_until_next_interval(check_every)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="CHMI radar data fetching.")
    parser.add_argument(
        "--check-every",
        type=int,
        default=DEFAULT_CHECK_INTERVAL,
        help="Polling interval in seconds (default: 30)",
    )
    parser.add_argument(
        "--log-level",
        default="INFO",
        choices=["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"],
        help="Logging level (default: INFO)",
    )
    parser.add_argument(
        "--log-file",
        type=Path,
        default=DEFAULT_LOG_FILE,
        help="Log path or - for stderr (default: radar_data_realtime.log)",
    )

    args = parser.parse_args()
    settings = load_config()
    DISCORD_WEBHOOK_URL = os.environ.get("DISCORD_WEBHOOK_URL", "")
    setup_logging(args.log_level.upper(), args.log_file)

    try:
        main(args.check_every, settings)
    except Exception as e:
        error_msg = f"Unhandled exception in main(): {e}"
        logging.critical(error_msg, exc_info=True)
        notify_discord(f":rotating_light: FATAL ERROR: {error_msg}")
        raise
