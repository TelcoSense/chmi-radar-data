"""Per-process filename indexes with request-triggered background refreshes."""

import logging
import math
import os
import re
import time
from bisect import bisect_left, bisect_right
from datetime import datetime, timezone
from itertools import groupby
from pathlib import Path
from threading import Condition, Thread
from typing import NamedTuple, Optional

from config import day_folder

logger = logging.getLogger(__name__)
# Coarse filesystem clocks can give consecutive directory changes the same mtime.
DIRECTORY_SETTLE_NS = 2_000_000_000
EXTERNAL_FILE = re.compile(r"([0-9]{4}-[0-9]{2}-[0-9]{2}_[0-9]{4})_(-?[0-9]+(?:\.[0-9]+)?)\.png")


def extract_timestamp_and_score(filename: str):
    parts = filename[:-4].split("_")
    score = None
    if len(parts) >= 2 and len(parts[-2]) == 14 and parts[-2].isdigit():
        timestamp = parts[-2]
        try:
            score = float(parts[-1])
            if not math.isfinite(score):
                score = None
        except ValueError:
            pass
    elif len(parts[-1]) == 14 and parts[-1].isdigit():
        timestamp = parts[-1]
    else:
        raise ValueError(f"Cannot parse timestamp from filename: {filename}")
    ts = datetime.strptime(timestamp, "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
    return ts, score


class FileRecord(NamedTuple):
    timestamp: datetime
    filename: str
    score: Optional[float]
    day: Optional[Path]


class IndexUnavailable(Exception):
    """No successful directory scan is available yet."""


class TooManyImages(Exception):
    """The requested range exceeds the response limit."""


class FileIndex:
    def __init__(self, directory, refresh_seconds=30, *, external=False, interval=5):
        if not math.isfinite(refresh_seconds) or refresh_seconds <= 0:
            raise ValueError("refresh_seconds must be finite and positive")
        self.directory = Path(directory)
        self.external = external
        self.interval = interval
        self._coverage = {}
        self.refresh_seconds = refresh_seconds
        self._condition = Condition()
        self._records = None
        self._timestamps = ()
        self._by_name = {}
        self._days = {}
        self._refreshing = False
        self._next_refresh = 0.0

    def _snapshot(self, *, wait_for_refresh=False):
        with self._condition:
            # Explicit latest requests should see the result of a due scan.
            while self._refreshing and (self._records is None or wait_for_refresh):
                self._condition.wait()
            records = self._records
            timestamps = self._timestamps
            refresh = not self._refreshing and time.monotonic() >= self._next_refresh
            if refresh:
                self._refreshing = True
            elif records is None:
                raise IndexUnavailable("Image directory is temporarily unavailable")

        if refresh:
            if records is None or wait_for_refresh:
                self._refresh()
                with self._condition:
                    records = self._records
                    timestamps = self._timestamps
                if records is None:
                    raise IndexUnavailable("Image directory is temporarily unavailable")
            else:
                try:
                    Thread(
                        target=self._refresh,
                        name=f"image-index-{self.directory.name}",
                        daemon=True,
                    ).start()
                except Exception:
                    # A failed thread start must not leave refreshes disabled.
                    self._finish_refresh()
                    logger.exception("Cannot start image index refresh for %s", self.directory)

        return records, timestamps

    def latest(self):
        records, _ = self._snapshot(wait_for_refresh=True)
        return records[-1] if records else None

    def availability(self):
        self._snapshot(wait_for_refresh=True)
        with self._condition:
            return self._coverage

    def parse_name(self, name):
        if not self.external:
            return extract_timestamp_and_score(name)
        match = EXTERNAL_FILE.fullmatch(name)
        if not match:
            raise ValueError("Invalid output filename")
        timestamp = datetime.strptime(match[1], "%Y-%m-%d_%H%M").replace(tzinfo=timezone.utc)
        score = float(match[2])
        if not math.isfinite(score):
            raise ValueError("Invalid score")
        return timestamp, score

    def between(self, start, end, *, limit=None):
        """Return an inclusive range from a complete, immutable snapshot."""
        records, timestamps = self._snapshot()
        first = bisect_left(timestamps, start)
        last = bisect_right(timestamps, end)
        if limit is not None and last - first > limit:
            raise TooManyImages
        return records[first:last]

    def _scan_images(self, entries, day=None):
        for entry in entries:
            name = entry.name
            if name.startswith(".") or not name.lower().endswith(".png"):
                continue
            if not entry.is_file(follow_symlinks=False):
                continue
            cached = self._by_name.get(name)
            if name in self._by_name and (cached is None or cached.day == day):
                record = cached
            else:
                try:
                    timestamp, score = self.parse_name(name)
                    record = FileRecord(timestamp, name, score, day)
                except ValueError:
                    record = None
            if day is None or (record and day_folder(record.timestamp) == day):
                yield name, record

    def _scan_month(self, month, days, by_name):
        with os.scandir(month.path) as entries:
            for entry in entries:
                if not re.fullmatch(r"[0-9]{2}", entry.name) or not entry.is_dir(follow_symlinks=False):
                    continue
                day = Path(month.name) / entry.name
                # Avoid reading unchanged historical directories over the network.
                stat = entry.stat()
                signature = (stat.st_dev, stat.st_ino, stat.st_mtime_ns)
                cached = self._days.get(day)
                if cached is None or cached[0] != signature or not cached[1]:
                    # Publish the listing now, but only reuse it if the directory
                    # had settled before the scan. A same-tick write or deletion
                    # after this scan would otherwise remain invisible indefinitely.
                    stable = time.time_ns() - stat.st_mtime_ns >= DIRECTORY_SETTLE_NS
                    with os.scandir(entry.path) as files:
                        cached = (signature if stable else None, dict(self._scan_images(files, day)))
                days[day] = cached
                by_name.update(cached[1])

    def _refresh(self):
        try:
            if self.directory.is_symlink():
                raise OSError("Image directory cannot be a symbolic link")
            days = {}
            with os.scandir(self.directory) as entries:
                root = list(entries)
            # Keep existing flat archives readable during the transition.
            by_name = {} if self.external else dict(self._scan_images(root))
            for entry in root:
                if re.fullmatch(r"[0-9]{4}-[0-9]{2}", entry.name) and entry.is_dir(follow_symlinks=False):
                    self._scan_month(entry, days, by_name)
            records = tuple(sorted(record for record in by_name.values() if record is not None))
            timestamps = tuple(record.timestamp for record in records)
            # Multiple runs can produce different scores for one time slot.
            # Keep each file browsable, but count the interval only once.
            coverage = {
                day.isoformat(): len({(ts.hour * 60 + ts.minute) // self.interval for ts in group})
                for day, group in groupby(timestamps, datetime.date) if day.year >= 2025
            }
            # Publish only after the entire scan and sort have succeeded.
            with self._condition:
                self._days = days
                self._by_name = by_name
                self._records = records
                self._timestamps = timestamps
                self._coverage = coverage
        except Exception:
            logger.exception("Cannot refresh image index for %s; keeping previous snapshot", self.directory)
        finally:
            self._finish_refresh()

    def _finish_refresh(self):
        with self._condition:
            # Throttle retries too, including when the first scan fails.
            self._next_refresh = time.monotonic() + self.refresh_seconds
            self._refreshing = False
            self._condition.notify_all()
