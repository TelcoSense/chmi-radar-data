"""Read-only TelcoSense archives and per-product daily coverage."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from config import EXTERNAL_ROOTS, load_config, product_dirs, viewer_dirs

HAS_FLASK = all(importlib.util.find_spec(name) for name in ("flask", "flask_cors"))
if HAS_FLASK:
    from backend import create_app


@unittest.skipUnless(HAS_FLASK, "Flask and flask-cors are needed for API checks")
class OutputTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ini = self.root / "config.ini"
        self.ini.write_text("[storage]\n" + "".join(
            f"{key}_root = {self.root / key}\n" for key in EXTERNAL_ROOTS
        ))
        env = patch.dict(os.environ, {"CHMI_CONFIG": str(self.ini)})
        env.start()
        self.addCleanup(env.stop)
        self.app = create_app({"TESTING": True})
        self.client = self.app.test_client()

    def put(self, product, filename, day="2026-12/29"):
        path = self.root / product / day / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(filename.encode())
        return path

    def test_external_archives_are_viewer_only(self):
        self.assertEqual(list(self.root.iterdir()), [self.ini])
        self.ini.write_text("[storage]\ntempref_root =\n")
        settings = load_config()
        self.assertEqual(viewer_dirs(settings)["raincz"], Path("/mnt/data/telcorain/outputs_web"))
        self.assertTrue(set(product_dirs(settings, "png")).isdisjoint(EXTERNAL_ROOTS))
        client = create_app().test_client()
        self.assertEqual(client.get("/api/tempref/availability").status_code, 404)
        self.assertNotIn(b'data-product="tempref"', client.get("/").data)
        with self.assertLogs("backend.file_index", level="ERROR"):
            self.assertEqual(self.client.get("/api/raincz/availability").status_code, 503)
        self.assertFalse((self.root / "raincz").exists())

    def test_list_latest_and_serve_outputs(self):
        for product, score, field, expected in (
            ("tempcz", "-3.1", "median_temperature_c", 24),
            ("tempref", "4.2", "median_temperature_c", 24),
            ("rainsum", "0.010", "rain_score", 144),
            ("raincz", "0.000", "rain_score", 144),
        ):
            with self.subTest(product=product):
                path = self.put(product, f"2026-12-29_1800_{score}.png")
                api = "/api/" + product
                result = self.client.get(api + "/list?day=latest&include_path=1").get_json()
                self.assertEqual(result, [{
                    "timestamp": "2026-12-29T18:00:00+00:00", "url": f"/{product}/{path.name}",
                    field: float(score), "path": str(path),
                }])
                for url in (api + "/latest", result[0]["url"], "/api" + result[0]["url"]):
                    with self.client.get(url) as response:
                        self.assertEqual(response.data, path.read_bytes())
                self.assertEqual(self.client.get(api + "/availability").get_json(),
                                 {"expected": expected, "days": {"2026-12-29": 1}})
                self.assertEqual(self.client.get(api + "/availability", environ_overrides={
                    "REMOTE_ADDR": "192.0.2.33"}).status_code, 403)

    def test_serves_only_matching_dated_outputs(self):
        invalid = ["2026-12-29_2500_3.1.png", "2026-12-29_1200_nan.png",
                   "2026-12-29_1200_1.2.partial.png", "2026-12-28_1200_3.1.png",
                   "radar_20261229120000_3.1.png"]
        files = [self.put("tempcz", name) for name in invalid]
        files.append(self.put("tempcz", "2026-12-29_0000_3.1.png", ""))
        link = files[0].parent / "2026-12-29_1300_1.0.png"
        link.symlink_to(self.ini)
        for file in [*files, link]:
            self.assertEqual(self.client.get(f"/tempcz/{file.name}").status_code, 404)
        self.assertEqual(self.client.get("/api/tempcz/list?day=latest").get_json(), [])

    def test_daily_counts_deduplicate_scores_and_refresh_after_deletion(self):
        self.put("rainsum", "2026-12-29_1820_0.000.png")
        self.put("rainsum", "2026-12-29_1820_0.001.png")
        other = self.put("rainsum", "2026-12-29_1830_0.000.png")
        # A fast unlink can occur in the same filesystem tick as the write.
        original = other.parent.stat()
        self.put("rainsum", "2024-12-31_2350_0.001.png", "2024-12/31")
        self.put("rainsum", "2025-01-01_0000_0.001.png", "2025-01/01")
        with patch("backend.file_index.time.time_ns", return_value=original.st_mtime_ns):
            self.assertEqual(len(self.client.get("/api/rainsum/list?day=latest").get_json()), 3)
        self.app.config["MAX_LIST_RESULTS"] = 1
        url = "/api/rainsum/availability"
        with patch("backend.file_index.os.scandir", side_effect=AssertionError("Rescan")):
            self.assertEqual(self.client.get(url).get_json()["days"],
                             {"2025-01-01": 1, "2026-12-29": 2})
        other.unlink()
        os.utime(other.parent, ns=(original.st_atime_ns, original.st_mtime_ns))
        self.app.extensions["image_indexes"]["rainsum"]._next_refresh = 0
        with patch("backend.file_index.time.time_ns", return_value=original.st_mtime_ns + 30_000_000_000):
            self.assertEqual(self.client.get(url).get_json()["days"]["2026-12-29"], 1)

    def test_radar_and_temperature_intervals(self):
        for product, expected in (("maxz", 288), ("pseudocappi2km", 288),
                                  ("merge1h", 144), ("temperature", 144)):
            directory = self.root / product
            directory.mkdir()
            (directory / "frame_20250101000000.png").touch()
            client = create_app({"IMG_DIRS": {product: directory}}).test_client()
            self.assertEqual(client.get(f"/api/{product}/availability").get_json(),
                             {"days": {"2025-01-01": 1}, "expected": expected})
