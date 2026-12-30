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


def check_bounds(page, product):
    # Independent reference from the web app's Leaflet southwest and northeast corners.
    south, west, north, east = ((48.5525, 12.0905, 51.0557, 18.8591)
                                if product.startswith("temp") else (48.047, 11.267, 51.458, 19.624))
    surface = page.locator("#map-surface")
    surface.evaluate("""el => el.addEventListener("pointerup", e => {
        const box = el.getBoundingClientRect();
        window.sample = [(e.clientX - box.left) / box.width, (e.clientY - box.top) / box.height];
    }, { once: true })""")
    surface.click(modifiers=["Shift"], position={"x": 140, "y": 120})
    x, y = page.evaluate("window.sample")
    top, bottom = (math.asinh(math.tan(math.radians(lat))) for lat in (north, south))
    lat = math.degrees(math.atan(math.sinh(top + (bottom - top) * y)))
    lon = west + (east - west) * x
    fields = page.locator("#coordinates").inner_text().replace("°", "").split()
    assert abs(float(fields[0]) - lat) < 0.0003 and abs(float(fields[2]) - lon) < 0.0003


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
    outputs = {
        "tempcz": ((930, 462), "#00FCFF", "-1.0", "-2 to 0 °C"),
        "tempref": ((930, 462), "#66BF20", "1.5", "0 to 2 °C"),
        "rainsum": ((931, 589), "#1702d0", "0.001", "0.3 to <0.6 mm"),
        "raincz": ((598, 378), "#00a000", "0.012", "0.364633 to <0.64842 mm per hour"),
    }
    for product, (size, color, score, _) in outputs.items():
        dirs[product] = root / product
        folder = dirs[product] / "2025-01/02"
        folder.mkdir(parents=True)
        Image.new("RGBA", size, color).save(folder / f"2025-01-02_2300_{score}.png")
    for hour in range(23):
        path = dirs["tempcz"] / f"2025-01/02/2025-01-02_{hour:02}00_-1.0.png"
        path.hardlink_to(dirs["tempcz"] / "2025-01/02/2025-01-02_2300_-1.0.png")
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
    expect(page.locator("#score")).to_have_text("No data")
    expect(page.locator('.tabs option[value="rainsum"]')).to_have_text("TelcoRain 1h sum")
    surface.tap()
    expect(value).to_have_text(products["temperature"])
    page.evaluate("window.scrollTo(0, document.body.scrollHeight)")
    assert page.locator(".site-header").bounding_box()["y"] == 0
    assert abs(page.locator(".tabs").bounding_box()["y"] - 64) < 2
    page.select_option(".tabs select", "tempcz")
    expect(page.locator("#score")).to_have_text("-1.0 °C")
    expect(page.locator("#coverage-detail")).to_have_text("2 Jan 2025, 24 of 24 time slots")
    assert page.evaluate("document.documentElement.scrollWidth <= window.innerWidth")
    page.locator('#years [data-date="2025-01-02"]').tap()
    expect(page.locator("#month-title")).to_have_text("Jan 2025")
    page.locator('#month-days [data-date="2025-01-02"]').tap()
    expect(page.locator("#month-picker")).to_be_hidden()
    page.click("#latest")
    page.set_viewport_size({"width": 1360, "height": 900})
    page.click("#map-toggle")
    for product, (_, _, score, reading) in outputs.items():
        page.click(f'[data-product="{product}"]')
        if product == "rainsum":
            expect(page.locator("#heading")).to_have_text("TelcoRain 1h sum")
        expect(page.locator("#filename")).to_contain_text(f"{product}/2025-01/02/2025-01-02_2300_{score}.png")
        expect(page.locator("#basemap")).to_be_visible()
        check_bounds(page, product)
        expect(value).to_have_text(reading)
        page.keyboard.press("Escape")
    expect(page.locator("#coverage-detail")).to_contain_text("1 of 144")
    page.click('[data-product="tempcz"]')
    full = page.locator('#years [data-date="2025-01-02"].complete')
    full.hover()
    expect(page.locator("#coverage-detail")).to_contain_text("24 of 24")
    full.press("ArrowLeft")
    page.keyboard.press("Enter")
    expect(page.locator("#date")).to_have_value("2025-01-01")
    expect(page.locator("#message")).to_contain_text("No images")
    full.click()
    expect(page.locator("#date")).to_have_value("2025-01-02")
    expect(page.locator("#position")).to_have_text("24 of 24")
    page.click('[data-product="maxz"]')
    page.click("#latest")
    expect(page.locator("#date")).to_have_value("2026-01-01")
    expect(page.locator("#coverage-detail")).to_contain_text("2 of 288")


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
            print("Map bounds, zoom, readings, touch, availability and navigation passed")
