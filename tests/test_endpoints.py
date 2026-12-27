"""API checks use Flask's test client; no listening server is started."""

import importlib.util
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

HAS_FLASK = all(importlib.util.find_spec(name) is not None for name in ("flask", "flask_cors"))
if HAS_FLASK:
    from backend import create_app


@unittest.skipUnless(HAS_FLASK, "Flask and flask-cors are needed for API checks")
class EndpointTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.directory = Path(self.temp.name)
        self.app = create_app({
            "TESTING": True,
            "IMG_DIRS": {"maxz": self.directory},
            "IMAGE_INDEX_REFRESH_SECONDS": 3600,
        })
        self.client = self.app.test_client()
        self.query = {"start": "2026-01-01T00:00:00Z", "end": "2026-01-02T00:00:00Z"}

    def test_response_format_order_and_inclusive_bounds(self):
        old = "radar_20260101000000.png"
        new = "radar_20260102000000_1.250.png"
        for name in (new, old, "invalid.png", "radar_20260102000001.png"):
            (self.directory / name).touch()
        response = self.client.get("/api/maxz/list", query_string=self.query)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), [
            {"timestamp": "2026-01-01T00:00:00+00:00", "url": f"/maxz/{old}"},
            {"timestamp": "2026-01-02T00:00:00+00:00", "url": f"/maxz/{new}", "rain_score": 1.25},
        ])
        with patch("backend.file_index.os.scandir", side_effect=AssertionError("Unexpected scan")):
            warm = self.client.get("/api/maxz/list", query_string=self.query)
        self.assertEqual(warm.get_json(), response.get_json())

    def test_timezone_offsets(self):
        (self.directory / "radar_20260101000000.png").touch()
        response = self.client.get("/api/maxz/list", query_string={
            "start": "2026-01-01T01:00:00+01:00",
            "end": "2026-01-01T01:00:00+01:00",
        })
        self.assertEqual(response.status_code, 200)
        self.assertEqual(len(response.get_json()), 1)

    def test_invalid_requests_and_unknown_datatype(self):
        self.assertEqual(self.client.get("/api/unknown/list", query_string=self.query).status_code, 404)
        for query in ({}, {"start": self.query["start"]}, {"start": "invalid", "end": self.query["end"]}):
            with self.subTest(query=query):
                self.assertEqual(self.client.get("/api/maxz/list", query_string=query).status_code, 400)

    def test_unavailable_directory_returns_503(self):
        with patch("backend.file_index.os.scandir", side_effect=PermissionError("Offline")), \
             self.assertLogs("backend.file_index", level="ERROR"):
            response = self.client.get("/api/maxz/list", query_string=self.query)
        self.assertEqual(response.status_code, 503)

    def test_empty_and_reversed_ranges(self):
        response = self.client.get("/api/maxz/list", query_string=self.query)
        self.assertEqual(response.status_code, 200)
        self.assertEqual(response.get_json(), [])
        response = self.client.get("/api/maxz/list", query_string={
            "start": self.query["end"], "end": self.query["start"],
        })
        self.assertEqual(response.get_json(), [])

    def test_file_serving(self):
        name = "radar_20260101000000.png"
        (self.directory / name).write_bytes(b"image fixture")
        with self.client.get(f"/api/maxz/{name}") as response:
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.data, b"image fixture")
            self.assertEqual(response.mimetype, "image/png")
        self.assertEqual(self.client.get("/api/maxz/missing.png").status_code, 404)
        self.assertEqual(self.client.get(f"/api/unknown/{name}").status_code, 404)

    def test_only_vm_peers_can_read_any_route(self):
        client = create_app({
            "TESTING": True,
            "IMG_DIRS": {"maxz": self.directory},
            "API_LISTEN": "127.0.0.1:5000 192.0.2.10:5000",
            "ALLOWED_CLIENTS": "127.0.0.1 192.0.2.10",
        }).test_client()
        name = "radar_20260101000000.png"
        (self.directory / name).write_bytes(b"fixture")
        for route in ["/api/maxz/list", f"/api/maxz/{name}", f"/maxz/{name}"]:
            for peer in ("127.0.0.1", "192.0.2.10", "192.0.2.11", "192.0.2.1"):
                with self.subTest(route=route, peer=peer), client.get(
                    route, query_string=self.query, environ_overrides={"REMOTE_ADDR": peer},
                    headers={"Host": "192.0.2.10:5000", "X-Forwarded-For": "127.0.0.1"},
                ) as response:
                    allowed = peer in ("127.0.0.1", "192.0.2.10")
                    self.assertEqual(response.status_code, 200 if allowed else 403)
                    self.assertEqual(response.headers["X-Content-Type-Options"], "nosniff")

    def test_host_and_response_limits(self):
        url = "/api/maxz/list"
        response = self.client.get(url, query_string=self.query, headers={"Host": "example.org"})
        self.assertEqual(response.status_code, 400)
        self.app.config["MAX_LIST_RESULTS"] = 1
        for hour in ("00", "01"):
            (self.directory / f"radar_20260101{hour}0000.png").touch()
        self.assertEqual(self.client.get(url, query_string=self.query).status_code, 400)
        self.assertEqual(self.client.get(url, query_string={
            "start": self.query["start"], "end": self.query["start"]
        }).status_code, 200)

    def test_browser_and_assets_use_the_same_access_check_as_images(self):
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertIn(b"/static/browser.js", response.data)
        self.assertIn(b'id="appVersion"', response.data)
        self.assertIn(b'Saved to', response.data)
        self.assertIn(b'data-reading="7 to &lt;8 dBZ"', response.data)
        self.assertIn(b'data-reading="0.1 to &lt;0.3 mm"', response.data)
        self.assertIn('data-reading="-2 to 0 °C"'.encode(), response.data)
        self.assertIn('data-reading="≥ 80 mm"'.encode(), response.data)
        self.assertIn("default-src 'self'", response.headers["Content-Security-Policy"])
        self.assertIn("img-src 'self' https://tile.openstreetmap.org;", response.headers["Content-Security-Policy"])
        self.assertIn(b"https://www.openstreetmap.org/copyright", response.data)
        for product in ("maxz", "pseudocappi2km", "merge1h"):
            self.assertIn(f'data-legend="{product}"'.encode(), response.data)
        routes = ["/static/browser.js", "/static/browser.css", "/static/theme.js", "/static/radar-map.js",
                  "/static/map-view.js",
                  "/static/ui/components.css", "/static/assets/telcosense-logo-v3.svg",
                  "/static/assets/InterVariable.woff2", "/static/assets/ChivoMono.ttf"]
        for path in routes:
            with self.client.get(path) as asset:
                self.assertEqual(asset.status_code, 200, path)
        for path in routes + ["/", "/api/maxz/latest", "/api/maxz/list?day=latest"]:
            denied = self.client.get(path, environ_overrides={"REMOTE_ADDR": "192.0.2.1"})
            self.assertEqual(denied.status_code, 403, path)

    def test_storage_path_matches_selected_image_and_follows_archive_moves(self):
        image = self.directory / "radar_20260101000000_0.123.png"
        image.touch()
        dated = self.directory / "2026-01/01" / image.name
        dated.parent.mkdir(parents=True)
        # Reproduce a VM where mkdir and the first write share a timestamp.
        os.utime(dated.parent, (10, 10))
        url = "/api/maxz/list?day=latest&include_path=1"
        self.assertEqual(self.client.get(url).get_json()[0]["path"], str(image))
        dated.touch()
        os.utime(dated.parent, (10, 10))
        self.app.extensions["image_indexes"]["maxz"]._next_refresh = 0
        records = self.client.get(url).get_json()
        self.assertEqual([record["path"] for record in records], [str(dated)])
        self.assertNotIn("path", self.client.get("/api/maxz/list?day=latest").get_json()[0])
        self.assertEqual(self.client.get(url, environ_overrides={"REMOTE_ADDR": "192.0.2.9"}).status_code, 403)
        dated.unlink()
        os.utime(dated.parent, (20, 20))
        self.app.extensions["image_indexes"]["maxz"]._next_refresh = 0
        self.assertEqual(self.client.get(url).get_json()[0]["path"], str(image))

    def test_latest_uses_newest_utc_day_and_refreshes_when_due(self):
        self.assertEqual(self.client.get("/api/maxz/latest").status_code, 404)
        self.assertEqual(self.client.get("/api/maxz/list?day=latest").get_json(), [])
        (self.directory / "radar_20251231235500.png").touch()
        day = self.directory / "2026-01" / "01"
        day.mkdir(parents=True)
        (day / "radar_20260101000000_0.000.png").touch()
        (day / "radar_20260101000500.png").write_bytes(b"latest")
        self.app.extensions["image_indexes"]["maxz"]._next_refresh = 0
        records = self.client.get("/api/maxz/list?day=latest").get_json()
        self.assertEqual([item["timestamp"] for item in records], [
            "2026-01-01T00:00:00+00:00", "2026-01-01T00:05:00+00:00"
        ])
        self.assertEqual(records[0]["rain_score"], 0)
        self.assertNotIn("rain_score", records[1])
        with self.client.get("/api/maxz/latest") as image:
            self.assertEqual(image.data, b"latest")
            self.assertTrue(image.cache_control.no_cache)
            self.assertEqual(image.mimetype, "image/png")
        self.assertEqual(self.client.get("/api/unknown/latest").status_code, 404)
        self.app.config["MAX_LIST_RESULTS"] = 1
        self.assertEqual(self.client.get("/api/maxz/list?day=latest").status_code, 400)

    def test_latest_handles_unavailable_storage(self):
        with patch("backend.file_index.os.scandir", side_effect=PermissionError("Offline")), \
                self.assertLogs("backend.file_index", level="ERROR"):
            self.assertEqual(self.client.get("/api/maxz/latest").status_code, 503)
            self.assertEqual(self.client.get("/api/maxz/list?day=latest").status_code, 503)

    def test_links_outside_image_directory_are_excluded(self):
        name = "radar_20260101000000.png"
        with tempfile.TemporaryDirectory() as outside:
            target = Path(outside) / "01" / name
            target.parent.mkdir()
            target.write_bytes(b"private")
            (self.directory / name).symlink_to(target)
            (self.directory / "2026-01").symlink_to(outside, target_is_directory=True)
            self.assertEqual(self.client.get(f"/api/maxz/{name}").status_code, 404)
            self.assertEqual(self.client.get(f"/maxz/{name}").status_code, 404)
            self.assertEqual(self.client.get("/api/maxz/list", query_string=self.query).get_json(), [])


if __name__ == "__main__":
    unittest.main()
