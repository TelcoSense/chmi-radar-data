import { bindView, placeLayer } from "./map-view.js";

// CHMI ODIM /where for MAXZ, PseudoCAPPI 2 km and MERGE1H. The negated
// Mercator false offsets give the upper-left pixel EDGE in EPSG:3857 metres.
// Rows run south from there. Use projected distances, not linear latitude.
const radar = {
  width: 598, height: 378, west: 1254222.15, north: 6702777.85,
  spanX: 598 * 1555.7, spanY: 378 * 1555.7
};
const world = 2 * Math.PI * 6378137;
const tileSize = 256;

function projectedGrid(bounds) {
  const x = lon => lon / 360 * world;
  const y = lat => Math.asinh(Math.tan(lat * Math.PI / 180)) * 6378137;
  const spanX = x(bounds.xmax) - x(bounds.xmin);
  const spanY = y(bounds.ymax) - y(bounds.ymin);
  return {
    width: bounds.width, height: bounds.height ?? bounds.width * spanY / spanX,
    west: x(bounds.xmin), north: y(bounds.ymax),
    spanX, spanY
  };
}

// Match boundsCZ and boundsTemp in telcosense-webapp-frontend's layer store.
// Like Leaflet imageOverlay, fit any native PNG size to the projected bounds.
const rain = projectedGrid({
  xmin: 11.267, ymin: 48.047, xmax: 19.624, ymax: 51.458, width: 598
});
const telcoTemp = projectedGrid({
  xmin: 12.0905, ymin: 48.5525, xmax: 18.8591, ymax: 51.0557, width: 930
});

// Hourly sums use RGB interpolation. Match only colors on a segment
// between two known palette stops, allowing for rounding to 8 bits.
function sumReading(legend, rgb) {
  const stops = Array.from(legend.querySelectorAll("[data-threshold]"), el => ({
    level: Number(el.dataset.threshold),
    color: el.querySelector("rect").getAttribute("fill").slice(1).match(/../g).map(hex => parseInt(hex, 16))
  }));
  for (let i = 1; i < stops.length; i++) {
    const a = stops[i - 1], b = stops[i];
    const delta = b.color.map((v, j) => v - a.color[j]);
    const dot = values => delta.reduce((n, d, j) => n + d * values[j], 0);
    const t = dot(rgb.map((v, j) => v - a.color[j])) / dot(delta);
    if (t >= 0 && t <= 1 && delta.every((d, j) => Math.abs(a.color[j] + d * t - rgb[j]) < 0.9)) {
      return t === 1 && i === stops.length - 1 ? "≥ 100 mm" : a.level + " to <" + b.level + " mm";
    }
  }
  return "No data";
}

export function tileWindow(zoom, grid = radar) {
  const scale = tileSize * 2 ** zoom / world;
  return {
    x: (world / 2 + grid.west) * scale,
    y: (world / 2 - grid.north) * scale,
    width: grid.spanX * scale,
    height: grid.spanY * scale
  };
}

const tiles = new Map();

function loadTile(zoom, x, y) {
  const url = `https://tile.openstreetmap.org/${zoom}/${x}/${y}.png`;
  let pending = tiles.get(url);
  if (!pending) {
    const tile = new Image();
    tile.src = url;
    pending = tile.decode().then(() => tile).catch(error => {
      tiles.delete(url);
      throw error;
    });
  }
  tiles.delete(url);
  tiles.set(url, pending);
  if (tiles.size > 80) tiles.delete(tiles.keys().next().value);
  return pending;
}

async function drawMap(grid, view) {
  const fitWidth = view.fullWidth / view.zoom;
  const zoom = (fitWidth < 530 ? 6 : 7) + Math.round(Math.log2(view.zoom));
  const extent = tileWindow(zoom, grid);
  const x0 = extent.x + view.x * extent.width;
  const y0 = extent.y + view.y * extent.height;
  const width = view.w * extent.width;
  const height = view.h * extent.height;
  const left = Math.floor(x0 / tileSize);
  const top = Math.floor(y0 / tileSize);
  const right = Math.ceil((x0 + width) / tileSize);
  const bottom = Math.ceil((y0 + height) / tileSize);

  // Join only visible tiles at integer coordinates before cropping.
  const mosaic = document.createElement("canvas");
  mosaic.width = (right - left) * tileSize;
  mosaic.height = (bottom - top) * tileSize;
  const context = mosaic.getContext("2d");
  const pending = [];
  for (let x = left; x < right; x++) {
    for (let y = top; y < bottom; y++) {
      pending.push(loadTile(zoom, x, y).then(tile => {
        context.drawImage(tile, (x - left) * tileSize, (y - top) * tileSize);
      }));
    }
  }
  await Promise.all(pending);
  return { mosaic, x: x0 - left * tileSize, y: y0 - top * tileSize, width, height };
}

export function coordinates(grid, point) {
  const east = grid.west + point.x * grid.spanX;
  const north = grid.north - point.y * grid.spanY;
  const lon = east / world * 360;
  const lat = Math.atan(Math.sinh(north / 6378137)) * 180 / Math.PI;
  return lat.toFixed(4) + "° N, " + lon.toFixed(4) + "° E";
}

function bindReadings(image) {
  const pin = document.getElementById("pin");
  const reading = document.getElementById("reading");
  const hint = document.getElementById("map-hint");
  const close = document.getElementById("clear-reading");
  const value = document.getElementById("pixel-value");
  const location = document.getElementById("coordinates");
  const pixel = document.createElement("canvas");
  pixel.width = pixel.height = 1;
  const context = pixel.getContext("2d", { willReadFrequently: true });
  let selected;

  function clear() {
    selected = null;
    pin.hidden = reading.hidden = close.hidden = true;
    hint.hidden = false;
  }
  close.onclick = clear;
  document.addEventListener("keydown", event => {
    if (event.key === "Escape") clear();
  });

  function position(view) {
    if (!selected) return;
    pin.style.left = (selected.x - view.x) * view.fullWidth + "px";
    pin.style.top = (selected.y - view.y) * view.fullHeight + "px";
  }

  function update(grid, product, view, point = selected) {
    if (!point || !view || !image.complete || !image.naturalWidth) return;
    if (point.x < 0 || point.x >= 1 || point.y < 0 || point.y >= 1) return;
    selected = point;
    // Sample one unscaled PNG pixel separately from the cross-origin tile canvas.
    const x = Math.floor(point.x * image.naturalWidth);
    const y = Math.floor(point.y * image.naturalHeight);
    context.clearRect(0, 0, 1, 1);
    context.drawImage(image, x, y, 1, 1, 0, 0, 1, 1);
    const [r, g, b, alpha] = context.getImageData(0, 0, 1, 1).data;
    const color = "#" + [r, g, b].map(n => n.toString(16).padStart(2, "0")).join("");
    const legend = document.querySelector(`[data-legend="${product}"]`);
    const bin = legend.querySelector(`rect[fill="${color}" i]`)?.closest("[data-reading]");
    value.textContent = alpha === 255 && bin ? bin.dataset.reading
      : alpha === 255 && product === "rainsum" ? sumReading(legend, [r, g, b])
      : alpha === 0 && !legend.querySelector("[data-level]") ? "Below threshold or no data" : "No data";
    location.textContent = coordinates(grid, point);
    position(view);
    pin.hidden = reading.hidden = close.hidden = false;
    hint.hidden = true;
  }
  return { update, position, clear };
}

export function bindMap(image) {
  const canvas = document.getElementById("basemap");
  const toggle = document.getElementById("map-toggle");
  const opacity = document.getElementById("opacity");
  const value = document.getElementById("opacity-value");
  const status = document.getElementById("map-status");
  const attribution = document.getElementById("attribution");
  const temperature = projectedGrid(JSON.parse(canvas.dataset.temperatureGrid));
  const grids = { maxz: radar, pseudocappi2km: radar, merge1h: radar, temperature,
    tempcz: telcoTemp, tempref: telcoTemp, raincz: rain, rainsum: rain };
  const readings = bindReadings(image);
  let grid = radar;
  let product = "maxz";
  let view, displayed, timer;
  let generation = 0;

  try {
    toggle.checked = localStorage.getItem("telcosense.radar.map") !== "off";
    opacity.value = localStorage.getItem("telcosense.radar.opacity") ?? opacity.value;
  } catch { /* Storage is optional. */ }

  function updateOpacity() {
    image.style.opacity = canvas.hidden ? "1" : String(opacity.valueAsNumber / 100);
    value.value = canvas.hidden ? "100%" : opacity.value + "%";
  }

  function showMap(visible, message = "") {
    canvas.hidden = attribution.hidden = opacity.disabled = !visible;
    status.textContent = message;
    updateOpacity();
  }

  function render(next) {
    view = next;
    readings.position(view);
    clearTimeout(timer);
    const request = ++generation;
    if (!toggle.checked) return showMap(false);
    if (!grid) return showMap(false, "Unsupported image grid");
    // Keep the last crop in geographic alignment while the next tiles load.
    if (displayed) placeLayer(canvas, view, displayed);
    showMap(!!displayed, "Loading map…");
    timer = setTimeout(async () => {
      try {
        const crop = await drawMap(grid, view);
        if (request !== generation) return;
        canvas.width = grid.width * 2;
        canvas.height = grid.height * 2;
        canvas.getContext("2d").drawImage(
          crop.mosaic, crop.x, crop.y, crop.width, crop.height, 0, 0, canvas.width, canvas.height
        );
        displayed = view;
        placeLayer(canvas, view, displayed);
        showMap(true);
      } catch {
        if (request === generation) showMap(false, "Map unavailable. Switch off and on to retry.");
      }
    }, 100);
  }

  const setGrid = bindView(image, render, point => {
    if (grid) readings.update(grid, product, view, point);
  });

  function reset() {
    clearTimeout(timer);
    generation++;
    view = displayed = null;
    setGrid(null);
    readings.clear();
    showMap(false);
  }

  image.addEventListener("load", () => {
    const width = image.naturalWidth;
    const height = image.naturalHeight;
    const expected = grids[product];
    const matches = expected === telcoTemp || expected === rain ||
      (width === expected.width && height === expected.height);
    const next = matches ? expected : null;
    if (!next || next !== grid) reset();
    grid = next;
    setGrid(grid ?? { width, height });
    if (grid) readings.update(grid, product, view);
  });
  image.addEventListener("error", reset);
  opacity.addEventListener("input", updateOpacity);
  toggle.addEventListener("change", () => {
    if (view) render(view);
  });
  for (const control of [toggle, opacity]) {
    control.addEventListener("change", () => {
      try {
        localStorage.setItem("telcosense.radar.map", toggle.checked ? "on" : "off");
        localStorage.setItem("telcosense.radar.opacity", opacity.value);
      } catch { /* Keep the controls usable when storage is disabled. */ }
    });
  }
  return next => {
    if (next === product) return;
    if (grids[next] !== grids[product]) reset();
    product = next;
  };
}
