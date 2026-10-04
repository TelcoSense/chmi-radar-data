"""Per-process filename indexes with request-triggered background refreshes."""

import logging
import math
import os
import time
from bisect import bisect_left, bisect_right
from datetime import datetime, timezone
from pathlib import Path
from threading import Condition, Thread
from typing import NamedTuple, Optional

logger = logging.getLogger(__name__)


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
    rain_score: Optional[float]


class IndexUnavailable(Exception):
    """No successful directory scan is available yet."""


class FileIndex:
    def __init__(self, directory, refresh_seconds=30):
        if not math.isfinite(refresh_seconds) or refresh_seconds <= 0:
            raise ValueError("refresh_seconds must be finite and positive")
        self.directory = Path(directory)
        self.refresh_seconds = refresh_seconds
        self._condition = Condition()
        self._records = None
        self._timestamps = ()
        self._by_name = {}
        self._refreshing = False
        self._next_refresh = 0.0

    def between(self, start, end):
        """Return an inclusive range from a complete, immutable snapshot."""
        with self._condition:
            # Only cold requests wait. Warm requests can use the old snapshot.
            while self._records is None and self._refreshing:
                self._condition.wait()
            records = self._records
            timestamps = self._timestamps
            refresh = not self._refreshing and time.monotonic() >= self._next_refresh
            if refresh:
                self._refreshing = True
            elif records is None:
                raise IndexUnavailable("Image directory is temporarily unavailable")

        if refresh:
            if records is None:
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

        first = bisect_left(timestamps, start)
        last = bisect_right(timestamps, end)
        return records[first:last]

    def _refresh(self):
        try:
            previous = self._by_name
            by_name = {}
            with os.scandir(self.directory) as files:
                for entry in files:
                    name = entry.name
                    if not name.lower().endswith(".png") or not entry.is_file():
                        continue
                    if name in previous:
                        by_name[name] = previous[name]
                        continue
                    try:
                        timestamp, score = extract_timestamp_and_score(name)
                    except ValueError:
                        by_name[name] = None
                    else:
                        by_name[name] = FileRecord(timestamp, name, score)
            records = tuple(sorted(record for record in by_name.values() if record is not None))
            timestamps = tuple(record.timestamp for record in records)
            # Publish only after the entire scan and sort have succeeded.
            with self._condition:
                self._by_name = by_name
                self._records = records
                self._timestamps = timestamps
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
