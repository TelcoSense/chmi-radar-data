"""Optional Chromium test. Run python -m tests.browser_map with Playwright installed."""

import io
import math
import os
import tempfile
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from PIL import Image
from playwright.sync_api import expect, sync_playwright

from backend import create_app


def map_tile(route):
    # A red landmark at the center of the radar grid in Web Mercator.
    z, x, y = map(int, urlsplit(route.request.url).path.removesuffix(".png").strip("/").split("/"))
    scale = 256 * 2**z / (2 * math.pi * 6378137)
    east = 1254222.15 + 299 * 1555.7
    north = 6702777.85 - 189 * 1555.7
    cx = east * scale + (2**(z - 1) - x) * 256
    cy = -north * scale + (2**(z - 1) - y) * 256
    route.fulfill(content_type="image/svg+xml", body=(
        '<svg xmlns="http://www.w3.org/2000/svg" width="256" height="256">'
        f'<circle fill="red" cx="{cx}" cy="{cy}" r="6"/></svg>'
    ))


def check_alignment(page):
    expect(page.locator("#map-status")).to_be_empty()
    # Read a screenshot because the OSM canvas contains cross-origin tiles.
    page.locator("#basemap").evaluate("canvas => canvas.style.filter = 'none'")
    box = page.locator("#image").bounding_box()
    x, y = (round(box[k] + box[size] / 2) for k, size in (("x", "width"), ("y", "height")))
    pixel = Image.open(io.BytesIO(page.screenshot())).getpixel((x, y))
    assert pixel[:3] == (255, 0, 0), pixel


def check_browser(page, root):
    products = {"maxz": "4 to <8 dBZ", "pseudocappi2km": "7 to <8 dBZ",
                "merge1h": "0.1 to <0.3 mm", "temperature": "-2 to 0 °C"}
    dirs = {key: root / key for key in products}
    for key, folder in dirs.items():
        folder.mkdir()
        temperature = key == "temperature"
        size = (999, 571) if temperature else (598, 378)
        image = Image.new("RGBA", size)
        color = "#00FCFF" if temperature else "#380070"
        image.paste(color, (size[0] // 2 - 5, size[1] // 2 - 5, size[0] // 2 + 5, size[1] // 2 + 5))
        image.save(folder / "frame_20260101120000.png")
    Image.new("RGBA", (598, 378), "#fcfcfc").save(dirs["maxz"] / "frame_20260101115500.png")
    client = create_app({"TESTING": True, "IMG_DIRS": dirs}).test_client()

    def local(route):
        with client.get(route.request.url) as response:
            route.fulfill(status=response.status_code, headers=dict(response.headers), body=response.data)

    page.route("http://localhost:5000/**", local)
    page.route("https://tile.openstreetmap.org/**", map_tile)
    page.goto("http://localhost:5000/")
    surface = page.locator("#map-surface")
    value = page.locator("#pixel-value")
    expect(page.locator("#basemap")).to_be_visible()
    page.locator("#opacity").press("Home")
    check_alignment(page)
    page.click("#zoom-in")
    check_alignment(page)
    box = surface.bounding_box()
    x, y = box["x"] + box["width"] / 2, box["y"] + box["height"] / 2
    page.mouse.move(x, y)
    page.mouse.down()
    page.mouse.move(x + 75, y + 20, steps=5)
    page.mouse.up()
    check_alignment(page)
    page.keyboard.down("Shift")
    page.mouse.click(x + 75, y + 20)
    page.keyboard.up("Shift")
    expect(value).to_have_text(products["maxz"])
    page.mouse.wheel(0, -240)
    expect(page.locator("#zoom-out")).to_be_enabled()
    expect(page.locator("#image")).to_have_css("height", f"{round(box['height'] * 4)}px")
    check_alignment(page)
    page.click("#previous")
    expect(value).to_have_text("≥ 60 dBZ")
    page.click("#zoom-reset")
    expect(page.locator("#zoom-out")).to_be_disabled()
    page.click("#map-toggle")
    for product, label in products.items():
        page.click(f'[data-product="{product}"]')
        page.click("#latest")
        expect(page.locator("#image")).to_have_attribute("src", f"/{product}/frame_20260101120000.png")
        surface.click(modifiers=["Shift"])
        expect(value).to_have_text(label)
        surface.click(position={"x": 100, "y": 50}, modifiers=["Shift"])
        expect(value).to_have_text("No data" if product == "temperature" else "Below threshold or no data")
        page.keyboard.press("Escape")
        expect(page.locator("#reading")).to_be_hidden()
    page.set_viewport_size({"width": 390, "height": 650})
    surface.tap()
    expect(value).to_have_text(products["temperature"])
    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
    assert page.locator(".site-header").bounding_box()["y"] == 0
    assert abs(page.locator(".tabs").bounding_box()["y"] - 64) < 2


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as work, sync_playwright() as pw:
        root = Path(work)
        config = root / "config.ini"
        config.touch()
        with patch.dict(os.environ, {"CHMI_CONFIG": str(config)}):
            browser = pw.chromium.launch(executable_path=os.environ.get("CHROMIUM_PATH"))
            page = browser.new_page(viewport={"width": 1360, "height": 900}, has_touch=True)
            check_browser(page, root)
            browser.close()
            print("Map alignment, zoom, readings, touch and sticky navigation passed")
