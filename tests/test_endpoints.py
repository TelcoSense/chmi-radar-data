"""API checks use Flask's test client; no listening server is started."""

import importlib.util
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


if __name__ == "__main__":
    unittest.main()
