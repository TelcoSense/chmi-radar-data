"""Offline checks for the CHMI website raster feed and PNG archive."""

import base64
import importlib.util
import io
import json
import tempfile
import unittest
from configparser import ConfigParser
from pathlib import Path
from unittest.mock import patch

from config import TEMPERATURE_GRID, legend_bins, product_dirs

HAS_DEPS = all(importlib.util.find_spec(name) for name in ("flask", "flask_cors", "PIL", "requests"))
if HAS_DEPS:
    import requests
    from PIL import Image

    import temperature
    from backend import create_app


def image_payload(size=(999, 571), color="#66BF20"):
    stream = io.BytesIO()
    Image.new("RGBA", size, color).save(stream, format="PNG")
    return {"img": "data:image/png;base64," + base64.b64encode(stream.getvalue()).decode()}


def response(body, status=200):
    result = requests.Response()
    result.status_code = status
    result.raw = io.BytesIO(json.dumps(body).encode())
    return result


@unittest.skipUnless(HAS_DEPS, "Install requirements.txt for temperature checks")
class TemperatureTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.settings = ConfigParser()
        self.settings["storage"] = {"png_root": temp.name}
        self.root = product_dirs(self.settings, "png")["temperature"]
        self.root.mkdir()
        self.session = requests.Session()
        self.addCleanup(self.session.close)
        self.manifest = {
            "boundingBoxes": [{"id": "main", **TEMPERATURE_GRID}],
            "layers": [
                {"id": "layer_vector"},
                {"id": "layer_rastr", "boundingBox": "main",
                 "dataParts": [{"dataRef": ref} for ref in (
                     "202612312350", "202701010000", "202701010000", "../", "202613311210"
                 )]},
            ],
        }

    def test_pending_newest_retries_and_serves_original_png_across_months(self):
        self.assertNotIn("temperature", product_dirs(self.settings, "hdf"))
        png = image_payload()
        with patch.object(self.session, "get", side_effect=[
            response(self.manifest), response(None, 204), response(png),
            response(self.manifest), response(png), response(self.manifest)
        ]) as get:
            temperature.fetch_temperature(self.session, self.settings, self.root)
            self.assertTrue((self.root / "2026-12/31/temperature_20261231235000_1.0.png").exists())
            self.assertFalse((self.root / "2027-01").exists())
            for _ in range(2):
                temperature.fetch_temperature(self.session, self.settings, self.root)
            self.assertEqual([call.args[0] for call in get.call_args_list], [
                temperature.MAP_URL, temperature.IMAGE_BASE + "202701010000",
                temperature.IMAGE_BASE + "202612312350", temperature.MAP_URL,
                temperature.IMAGE_BASE + "202701010000", temperature.MAP_URL,
            ])

        with patch("config.load_config", return_value=self.settings):
            client = create_app().test_client()
        self.assertIn(b'data-product="temperature"', client.get("/").data)
        records = client.get("/api/temperature/list?day=latest").json
        self.assertEqual(records, [{
            "timestamp": "2027-01-01T00:00:00+00:00",
            "url": "/temperature/temperature_20270101000000_1.0.png",
            "median_temperature_c": 1.0,
        }])
        for url in (records[0]["url"], "/api/temperature/latest"):
            with client.get(url) as result:
                self.assertEqual(result.content_type, "image/png")
                self.assertEqual(result.data, base64.b64decode(png["img"].split(",")[1]))
            self.assertEqual(client.get(url, environ_overrides={"REMOTE_ADDR": "192.0.2.9"}).status_code, 403)

    def test_pixel_median_uses_counts_and_excludes_background_and_unknown_colors(self):
        image = Image.new("RGBA", (12, 1))
        image.putpixel((0, 0), (0, 252, 255, 0))
        image.putpixel((1, 0), (0, 252, 255, 128))
        image.putpixel((2, 0), (123, 123, 123, 255))
        self.assertIsNone(temperature.median_temperature(image))
        image.paste("#00FCFF", (3, 0, 4, 1))  # -2 to 0
        image.paste("#66BF20", (4, 0, 5, 1))  # 0 to 2
        self.assertEqual(temperature.median_temperature(image), 0)
        image.paste("#86CD20", (5, 0, 8, 1))  # 2 to 4
        self.assertEqual(temperature.median_temperature(image), 3)
        for color, expected in (("#FFFFFF", -45), ("#FFCCE2", 53)):
            self.assertEqual(temperature.median_temperature(Image.new("RGBA", (1, 1), color)), expected)

    def test_upgrade_preserves_png_old_urls_and_unrecognized_images(self):
        day = self.root / "2027-01/01"
        day.mkdir(parents=True)
        old = day / "temperature_20270101000000.png"
        original = base64.b64decode(image_payload(color="#00D1FF")["img"].split(",")[1])
        old.write_bytes(original)
        unknown = day / "temperature_20270101001000.png"
        unknown.write_bytes(base64.b64decode(image_payload(color="#123456")["img"].split(",")[1]))
        for _ in range(2):
            temperature.score_existing_images(self.settings, self.root)
        scored = day / "temperature_20270101000000_-3.0.png"
        self.assertEqual(scored.read_bytes(), original)
        self.assertEqual(set(day.iterdir()), {scored, unknown})
        with patch("config.load_config", return_value=self.settings):
            client = create_app().test_client()
        records = client.get("/api/temperature/list?day=latest").json
        self.assertEqual(records[0]["median_temperature_c"], -3)
        self.assertNotIn("rain_score", records[0])
        self.assertNotIn("median_temperature_c", records[1])
        for url in (f"/temperature/{old.name}", f"/api/temperature/{old.name}", records[0]["url"]):
            with client.get(url) as result:
                self.assertEqual(result.data, original)
        self.manifest["layers"][1]["dataParts"] = [{"dataRef": "202701010000"}]
        with patch.object(self.session, "get", side_effect=[response(self.manifest)]) as get:
            temperature.fetch_temperature(self.session, self.settings, self.root)
            self.assertEqual(get.call_count, 1)

    def test_upgrade_skips_collisions_symlinks_and_corrupt_files(self):
        day = self.root / "2027-01/01"
        day.mkdir(parents=True)
        old = day / "temperature_20270101000000.png"
        old.write_bytes(base64.b64decode(image_payload()["img"].split(",")[1]))
        scored = day / "temperature_20270101000000_1.0.png"
        scored.write_bytes(b"existing")
        link = day / "temperature_20270101001000.png"
        link.symlink_to(old)
        corrupt = day / "temperature_20270101002000.png"
        corrupt.write_bytes(b"invalid")
        with self.assertLogs(level="WARNING"):
            temperature.score_existing_images(self.settings, self.root)
        self.assertEqual(set(day.iterdir()), {old, scored, link, corrupt})
        self.assertEqual(scored.read_bytes(), b"existing")
        with patch("config.load_config", return_value=self.settings):
            client = create_app().test_client()
        self.assertEqual(client.get(f"/temperature/{link.name}").status_code, 404)

    def test_invalid_images_do_not_enter_archive(self):
        for invalid in (None, {}, {"img": "data:image/png;base64,!"}, image_payload((1, 1)),
                        image_payload(color=(0, 0, 0, 0))):
            with self.subTest(payload=str(invalid)[:25]), self.assertRaises((ValueError, OSError)):
                temperature.decode_png(invalid)
        with patch.object(self.session, "get", side_effect=[
            response(self.manifest), response({"img": "bad"}), response(None, 404),
        ]), self.assertLogs(level="WARNING"):
            temperature.fetch_temperature(self.session, self.settings, self.root)
        self.assertEqual(list(self.root.iterdir()), [])

    def test_quick_poll_retries_recent_images_without_repeating_backfill(self):
        self.manifest["layers"][1]["dataParts"].append({"dataRef": "202612312340"})
        with patch.object(self.session, "get", side_effect=[
            response(self.manifest), response(None, 204), response(image_payload()),
            response(self.manifest), response(image_payload()),
        ]) as get:
            for _ in range(2):
                temperature.fetch_temperature(self.session, self.settings, self.root, backfill=False)
        self.assertEqual([call.args[0] for call in get.call_args_list], [
            temperature.MAP_URL, temperature.IMAGE_BASE + "202701010000",
            temperature.IMAGE_BASE + "202612312350", temperature.MAP_URL,
            temperature.IMAGE_BASE + "202701010000",
        ])

    def test_temperature_schedule(self):
        with patch.object(temperature, "fetch_temperature") as fetch, \
                patch.object(temperature.time, "monotonic", side_effect=[0, 60, 120, 180, 240, 300]), \
                patch.object(temperature.time, "sleep", side_effect=[None] * 5 + [StopIteration]) as sleep:
            with self.assertRaises(StopIteration):
                temperature.poll_temperature(self.settings, self.root)
        self.assertEqual([call.args[0] for call in sleep.call_args_list], [60] * 6)
        self.assertEqual([call.kwargs["backfill"] for call in fetch.call_args_list],
                         [True, False, False, False, False, True])

    def test_checks_bounds_and_mount_before_downloading_images(self):
        self.manifest["boundingBoxes"][0]["xmin"] += 1
        with self.assertRaisesRegex(ValueError, "bounds"):
            temperature.observation_times(self.manifest)
        self.settings["storage"]["required_mount"] = str(self.root / "unmounted")
        with patch.object(self.session, "get") as get, self.assertRaises(RuntimeError):
            temperature.fetch_temperature(self.session, self.settings, self.root)
        get.assert_not_called()

    def test_bounded_backfill_and_interrupted_write(self):
        with patch.object(temperature, "BATCH_SIZE", 1), patch.object(self.session, "get", side_effect=[
            response(self.manifest), response(image_payload())
        ]) as get:
            temperature.fetch_temperature(self.session, self.settings, self.root)
            self.assertEqual(get.call_count, 2)
        with patch.object(self.session, "get", side_effect=[
            response(self.manifest), response(image_payload())
        ]), patch.object(Path, "replace", side_effect=OSError), self.assertRaises(OSError):
            temperature.fetch_temperature(self.session, self.settings, self.root)
        self.assertEqual(list((self.root / "2026-12/31").iterdir()), [])

    def test_temperature_legend(self):
        bins = dict(legend_bins("temperature"))
        self.assertEqual(len(bins), 45)
        self.assertEqual(bins[-50], "#FFFFFF")
        self.assertEqual(bins[-2], "#00FCFF")
        self.assertEqual(bins[0], "#66BF20")
        self.assertEqual(bins[46], "#FFCCE2")
