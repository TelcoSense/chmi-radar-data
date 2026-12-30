"""Standalone index checks: python -m unittest discover -s tests -v.

Load the index directly so these tests need neither Flask nor a running server.
"""

import importlib.util
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from datetime import datetime, timezone
from pathlib import Path
from threading import Event
from types import SimpleNamespace
from unittest.mock import patch

spec = importlib.util.spec_from_file_location(
    "file_index", Path(__file__).resolve().parents[1] / "backend" / "file_index.py"
)
file_index = importlib.util.module_from_spec(spec)
spec.loader.exec_module(file_index)

START = datetime(2026, 1, 1, tzinfo=timezone.utc)
END = datetime(2026, 1, 2, tzinfo=timezone.utc)
OLD = "radar_20260101000000.png"
NEW = "radar_20260102000000_1.250.png"


class FileIndexTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.index = file_index.FileIndex(self.directory)

    def touch(self, name):
        (self.directory / name).touch()

    def expire(self):
        with self.index._condition:
            self.index._next_refresh = 0

    def wait_for_refresh(self):
        with self.index._condition:
            self.assertTrue(self.index._condition.wait_for(
                lambda: not self.index._refreshing, timeout=5
            ))

    def test_sorted_inclusive_ranges_and_both_filename_formats(self):
        for name in (NEW, OLD, "radar_20251231235959_2.png", "radar_20260102000001.png"):
            self.touch(name)
        records = self.index.between(START, END)
        self.assertEqual([r.filename for r in records], [OLD, NEW])
        self.assertIsNone(records[0].score)
        self.assertEqual(records[1].score, 1.25)
        self.assertEqual(self.index.between(END, END), records[1:])
        self.assertEqual(self.index.between(END, START), ())

    def test_invalid_names_and_directories_are_skipped(self):
        for name in (OLD, "invalid.png", "radar_20260230000000.png", "notes.txt"):
            self.touch(name)
        (self.directory / NEW).mkdir()
        self.assertEqual([r.filename for r in self.index.between(START, END)], [OLD])

    def test_invalid_and_nonfinite_scores_are_omitted(self):
        for score in ("invalid", "nan", "inf", "-inf"):
            with self.subTest(score=score):
                ts, parsed = file_index.extract_timestamp_and_score(f"radar_20260101000000_{score}.png")
                self.assertEqual(ts, START)
                self.assertIsNone(parsed)

    def test_warm_requests_do_not_scan_or_parse(self):
        self.touch(OLD)
        expected = self.index.between(START, END)
        with patch.object(file_index.os, "scandir", side_effect=AssertionError("Unexpected scan")), \
             patch.object(file_index, "extract_timestamp_and_score", side_effect=AssertionError("Unexpected parse")):
            for _ in range(10):
                self.assertEqual(self.index.between(START, END), expected)

    def test_refresh_detects_additions_deletions_and_reuses_parsed_names(self):
        self.touch(OLD)
        self.touch("invalid.png")
        self.index.between(START, END)
        self.touch(NEW)
        self.expire()
        with patch.object(file_index, "extract_timestamp_and_score", wraps=file_index.extract_timestamp_and_score) as parser:
            self.index.between(START, END)
            self.wait_for_refresh()
            parser.assert_called_once_with(NEW)
        self.assertEqual(len(self.index.between(START, END)), 2)
        (self.directory / OLD).unlink()
        self.expire()
        self.index.between(START, END)
        self.wait_for_refresh()
        self.assertEqual([r.filename for r in self.index.between(START, END)], [NEW])
        (self.directory / NEW).unlink()
        self.expire()
        self.index.between(START, END)
        self.wait_for_refresh()
        self.assertEqual(self.index.between(START, END), ())

    def test_concurrent_cold_requests_share_one_scan(self):
        self.touch(OLD)
        entered, release = Event(), Event()
        scan = file_index.os.scandir

        def slow_scan(directory):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("Test did not release scan")
            return scan(directory)

        with patch.object(file_index.os, "scandir", side_effect=slow_scan) as scanner, ThreadPoolExecutor(max_workers=8) as pool:
            futures = [pool.submit(self.index.between, START, END) for _ in range(8)]
            try:
                self.assertTrue(entered.wait(5))
            finally:
                release.set()
            for future in futures:
                self.assertEqual([r.filename for r in future.result(timeout=5)], [OLD])
            scanner.assert_called_once()

    def test_warm_requests_keep_snapshot_during_single_background_refresh(self):
        self.touch(OLD)
        expected = self.index.between(START, END)
        self.touch(NEW)
        self.expire()
        entered, release = Event(), Event()
        scan = file_index.os.scandir

        def slow_scan(directory):
            entered.set()
            if not release.wait(5):
                raise TimeoutError("Test did not release scan")
            return scan(directory)

        with patch.object(file_index.os, "scandir", side_effect=slow_scan) as scanner:
            try:
                self.assertEqual(self.index.between(START, END), expected)
                self.assertTrue(entered.wait(5))
                with ThreadPoolExecutor(max_workers=8) as pool:
                    futures = [pool.submit(self.index.between, START, END) for _ in range(16)]
                    for future in futures:
                        self.assertEqual(future.result(timeout=2), expected)
                scanner.assert_called_once()
            finally:
                release.set()
                self.wait_for_refresh()
        self.assertEqual(len(self.index.between(START, END)), 2)

    def test_scan_failure_preserves_snapshot_and_throttles_retries(self):
        self.touch(OLD)
        expected = self.index.between(START, END)
        self.expire()
        with patch.object(file_index.os, "scandir", side_effect=PermissionError("Offline")) as scanner, \
             self.assertLogs(file_index.logger, level="ERROR"):
            self.assertEqual(self.index.between(START, END), expected)
            self.wait_for_refresh()
            self.assertEqual(self.index.between(START, END), expected)
            scanner.assert_called_once()

    def test_partial_scan_is_never_published(self):
        self.touch(OLD)
        self.touch(NEW)
        expected = self.index.between(START, END)
        self.expire()

        def broken_scan():
            # Emulate a directory iterator failing after one entry.
            yield SimpleNamespace(name=OLD, is_file=lambda **kwargs: True)
            raise OSError("Directory disconnected during scan")

        with patch.object(file_index.os, "scandir", return_value=closing(broken_scan())), \
             self.assertLogs(file_index.logger, level="ERROR"):
            self.assertEqual(self.index.between(START, END), expected)
            self.wait_for_refresh()
        self.assertEqual(self.index.between(START, END), expected)

    def test_empty_folder_is_cached(self):
        self.assertEqual(self.index.between(START, END), ())
        with patch.object(file_index.os, "scandir", side_effect=AssertionError("Unexpected scan")):
            self.assertEqual(self.index.between(START, END), ())

    def test_dated_refresh_and_flat_archive(self):
        day = self.directory / "2026-01" / "01"
        day.mkdir(parents=True)
        self.touch(OLD)
        (day / OLD).touch()
        (day / ".radar_20260101000000.png").touch()
        (day / NEW).touch()  # Wrong day, cannot be served by its timestamp.
        file_index.os.utime(day, (1, 1))  # Settled historical directory.
        self.assertEqual([r.filename for r in self.index.between(START, END)], [OLD])
        self.expire()
        with patch.object(file_index.os, "scandir", wraps=file_index.os.scandir) as scan:
            self.index.between(START, END)
            self.wait_for_refresh()
            self.assertEqual(scan.call_count, 2)  # Only the root and month.
        today = day.parent / "02"
        today.mkdir()
        (today / NEW).touch()
        self.expire()
        self.index.between(START, END)
        self.wait_for_refresh()
        self.assertEqual([r.filename for r in self.index.between(START, END)], [OLD, NEW])
        (today / NEW).unlink()
        file_index.os.utime(today, (1, 1))
        self.expire()
        self.index.between(START, END)
        self.wait_for_refresh()
        self.assertEqual([r.filename for r in self.index.between(START, END)], [OLD])

    def test_all_files_at_same_timestamp_are_included(self):
        for name in (OLD, "radar_20260101000000_0.5.png", "radar_20260101000000_1.5.png"):
            self.touch(name)
        self.assertEqual(len(self.index.between(START, START)), 3)

    def test_failed_initial_scan_can_recover(self):
        self.index = file_index.FileIndex(self.directory / "missing")
        with self.assertLogs(file_index.logger, level="ERROR"):
            with self.assertRaises(file_index.IndexUnavailable):
                self.index.between(START, END)
        with patch.object(file_index.os, "scandir") as scanner:
            with self.assertRaises(file_index.IndexUnavailable):
                self.index.between(START, END)
            scanner.assert_not_called()
        self.index.directory.mkdir()
        self.expire()
        self.assertEqual(self.index.between(START, END), ())

    def test_thread_start_failure_allows_later_refresh(self):
        self.touch(OLD)
        expected = self.index.between(START, END)
        self.expire()
        with patch.object(file_index.Thread, "start", side_effect=RuntimeError("Cannot start thread")), \
             self.assertLogs(file_index.logger, level="ERROR"):
            self.assertEqual(self.index.between(START, END), expected)
        self.assertFalse(self.index._refreshing)
        self.touch(NEW)
        self.expire()
        self.index.between(START, END)
        self.wait_for_refresh()
        self.assertEqual(len(self.index.between(START, END)), 2)

    def test_invalid_refresh_intervals_are_rejected(self):
        for interval in (0, -1, float("nan"), float("inf")):
            with self.subTest(interval=interval), self.assertRaises(ValueError):
                file_index.FileIndex(self.directory, interval)


if __name__ == "__main__":
    unittest.main()
