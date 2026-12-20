"""Offline checks for VM configuration and the download-to-API path."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from config import RADAR_PRODUCTS, legend_bins, load_config, product_dirs


HAS_DEPS = all(importlib.util.find_spec(name) for name in (
    "flask", "flask_cors", "waitress", "requests", "h5py", "matplotlib", "numpy", "PIL"
))


@unittest.skipUnless(HAS_DEPS, "Install requirements.txt for the pipeline checks")
class StorageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.ini = self.root / "config.ini"
        env = patch.dict(os.environ, {
            "CHMI_CONFIG": str(self.ini),
            "MPLCONFIGDIR": str(self.root / "mpl"),
            "MPLBACKEND": "Agg",
        })
        env.start()
        self.addCleanup(env.stop)
        self.ini.write_text(
            f"[storage]\nhdf_root = {self.root}/raw\npng_root = {self.root}/images\n"
        )
        self.settings = load_config()
        self.raw = product_dirs(self.settings, "hdf")
        self.png = product_dirs(self.settings, "png")
        for path in (*self.raw.values(), *self.png.values()):
            path.mkdir(parents=True)

    def test_listen_defaults_and_override(self):
        import serve
        from backend import create_app

        with patch.object(serve, "serve") as start:
            with patch.object(serve, "app", create_app()) as app:
                serve.main()
                start.assert_called_once()
                self.assertEqual(start.call_args.args, (app,))
                options = start.call_args.kwargs
                self.assertEqual(options["listen"], "127.0.0.1:5000")
                self.assertEqual(app.config["ALLOWED_CLIENTS"], "127.0.0.1")
                self.assertEqual(options["max_request_body_size"], 1024)
                self.assertEqual(options["max_request_header_size"], 16384)
                self.assertFalse(options["expose_tracebacks"])
            self.ini.write_text("[api]\nlisten = 127.0.0.1:5000 192.0.2.10:5000\n")
            with patch.object(serve, "app", create_app()) as app:
                serve.main()
                self.assertEqual(start.call_args.kwargs["listen"], "127.0.0.1:5000 192.0.2.10:5000")

    def test_missing_mount_stops_both_services_before_writes(self):
        from backend import create_app
        import radar_data_fetching as fetcher

        self.ini.write_text(f"[storage]\nrequired_mount = {self.root}/missing\n")
        with self.assertRaisesRegex(RuntimeError, "not mounted"):
            create_app()
        with patch.object(fetcher, "get_file_links") as get_links:
            with self.assertRaisesRegex(RuntimeError, "not mounted"):
                fetcher.main(30, load_config())
            get_links.assert_not_called()

    def test_download_convert_and_serve_across_months(self):
        import h5py
        from backend import create_app
        import radar_data_fetching as fetcher

        fixture = self.root / "fixture.hdf"
        with h5py.File(fixture, "w") as file:
            group = file.create_group("dataset1/data1")
            group.create_dataset("data", data=[[0, 100], [150, 255]], dtype="u1")
            group.create_group("what").attrs.update(
                gain=0.5, offset=-32.0, nodata=255, undetect=0
            )
        client = create_app().test_client()
        dates = {"20261231235500": "2026-12/31", "20270101000000": "2027-01/01"}
        links = [f"https://example.org/radar_{ts}.hdf" for ts in dates]
        for product in RADAR_PRODUCTS:
            with self.subTest(product=product), patch.object(fetcher, "get_file_links", return_value=links), \
                    patch.object(fetcher.session, "get") as get:
                get.return_value.__enter__.return_value.iter_content.return_value = [fixture.read_bytes()]
                for _ in range(2):
                    fetcher.fetch_product(product, self.raw[product], self.png[product])
                self.assertEqual(get.call_count, 2)
                listing = client.get(
                    f"/api/{product}/list?start=2026-12-31T23:55:00Z&end=2027-01-01T00:00:00Z"
                ).get_json()
                self.assertEqual(len(listing), 2)
                for item, (ts, day) in zip(listing, dates.items()):
                    raw = self.root / "raw" / product / day / f"radar_{ts}.hdf"
                    self.assertEqual(raw.read_bytes(), fixture.read_bytes())
                    name = Path(item["url"]).name
                    png = self.root / "images" / f"{product}_png" / day / name
                    self.assertTrue(png.read_bytes().startswith(b"\x89PNG"))
                    for url in (item["url"], "/api" + item["url"]):
                        with client.get(url) as response:
                            self.assertEqual(response.data, png.read_bytes())

    def test_interrupted_download_and_conversion_retry(self):
        import radar_data_fetching as fetcher

        def interrupted():
            yield b"partial"
            raise OSError("Disconnected")

        name = "radar_20260301000000.hdf"
        raw = self.raw["maxz"] / "2026-03/01" / name
        with patch.object(fetcher, "get_file_links", return_value=[name]), \
                patch.object(fetcher.session, "get") as get, \
                patch.object(fetcher, "convert_to_png", side_effect=[ValueError(), None]) as convert:
            response = get.return_value.__enter__.return_value
            response.iter_content.side_effect = [interrupted(), [b"complete"]]
            with self.assertLogs(level="ERROR"):
                fetcher.fetch_product("maxz", self.raw["maxz"], self.png["maxz"])
                self.assertEqual(list(raw.parent.iterdir()), [])
                fetcher.fetch_product("maxz", self.raw["maxz"], self.png["maxz"])
            self.assertEqual(raw.read_bytes(), b"complete")
            fetcher.fetch_product("maxz", self.raw["maxz"], self.png["maxz"])
            self.assertEqual(get.call_count, 2)
            self.assertEqual(convert.call_count, 2)

    def test_legend_matches_converted_pixels(self):
        import h5py
        import numpy as np
        from PIL import Image, ImageColor
        import radar_data_fetching as fetcher

        for product, minimum in (("maxz", 4), ("pseudocappi2km", 7), ("merge1h", 0.1)):
            with self.subTest(product=product):
                bins = legend_bins(product)
                self.assertEqual(bins[0][0], minimum)
                rainfall = product == "merge1h"
                gain, offset = (0.1, 0) if rainfall else (0.5, -32)
                # Sample the value just below the first bin, every lower edge,
                # and a value above the last bin, using CHMI's raw encodings.
                levels = [minimum - gain] + [level for level, _ in bins] + [110 if rainfall else 65]
                raw = [round((level - offset) / gain) for level in levels]
                path = self.raw[product] / "test_20261220183000.hdf"
                with h5py.File(path, "w") as file:
                    group = file.create_group("dataset1/data1")
                    group.create_dataset("data", data=np.tile(raw, (8, 1)), dtype="u2" if rainfall else "u1")
                    group.create_group("what").attrs.update(
                        gain=gain, offset=offset, nodata=32767 if rainfall else 255, undetect=0
                    )
                fetcher.convert_to_png(product, path, self.png[product])
                with Image.open(next(self.png[product].glob("*.png"))) as image:
                    self.assertEqual(image.getpixel((0, 0))[3], 0)
                    for x, (_, color) in enumerate(bins + [bins[-1]], start=1):
                        self.assertEqual(image.getpixel((x, 0)), ImageColor.getrgb(color) + (255,))
