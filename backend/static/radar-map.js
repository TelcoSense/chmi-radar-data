// CHMI ODIM /where for MAXZ, PseudoCAPPI 2 km and MERGE1H. The negated
// Mercator false offsets give the upper-left pixel EDGE in EPSG:3857 metres.
// Rows run south from there. Use projected distances, not linear latitude.
const radar = {
  width: 598, height: 378, west: 1254222.15, north: 6702777.85,
  spanX: 598 * 1555.7, spanY: 378 * 1555.7
};
const world = 2 * Math.PI * 6378137;
const tileSize = 256;

function temperatureGrid(bounds) {
  const x = lon => lon / 360 * world;
  const y = lat => Math.asinh(Math.tan(lat * Math.PI / 180)) * 6378137;
  return {
    width: bounds.width, height: bounds.height,
    west: x(bounds.xmin), north: y(bounds.ymax),
    spanX: x(bounds.xmax) - x(bounds.xmin),
    spanY: y(bounds.ymax) - y(bounds.ymin)
  };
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

async function drawMap(grid, zoom) {
  const crop = tileWindow(zoom, grid);
  const left = Math.floor(crop.x / tileSize);
  const top = Math.floor(crop.y / tileSize);
  const right = Math.ceil((crop.x + crop.width) / tileSize);
  const bottom = Math.ceil((crop.y + crop.height) / tileSize);

  // Join tiles at integer coordinates, then crop once to avoid seams or
  // rounding each edge separately. Only request tiles in the visible grid.
  const mosaic = document.createElement("canvas");
  mosaic.width = (right - left) * tileSize;
  mosaic.height = (bottom - top) * tileSize;
  const context = mosaic.getContext("2d");
  const tiles = [];
  for (let x = left; x < right; x++) {
    for (let y = top; y < bottom; y++) {
      const tile = new Image();
      tile.src = `https://tile.openstreetmap.org/${zoom}/${x}/${y}.png`;
      tiles.push(tile.decode().then(() => {
        context.drawImage(tile, (x - left) * tileSize, (y - top) * tileSize);
      }));
    }
  }
  await Promise.all(tiles);
  // Keep each grid's crop separate while switching products mid-load.
  const canvas = document.createElement("canvas");
  canvas.width = grid.width * 2;
  canvas.height = grid.height * 2;
  canvas.getContext("2d").drawImage(
    mosaic, crop.x - left * tileSize, crop.y - top * tileSize, crop.width, crop.height,
    0, 0, canvas.width, canvas.height
  );
  return canvas;
}

export function bindMap(image) {
  const canvas = document.getElementById("basemap");
  const toggle = document.getElementById("map-toggle");
  const opacity = document.getElementById("opacity");
  const value = document.getElementById("opacity-value");
  const status = document.getElementById("map-status");
  const attribution = document.getElementById("attribution");
  const temperature = temperatureGrid(JSON.parse(canvas.dataset.temperatureGrid));
  const maps = new Map();
  let grid = radar;
  let displayed;

  try {
    toggle.checked = localStorage.getItem("telcosense.radar.map") !== "off";
    opacity.value = localStorage.getItem("telcosense.radar.opacity") ?? opacity.value;
  } catch { /* Storage is optional. */ }

  function updateOpacity() {
    image.style.opacity = canvas.hidden ? "1" : String(opacity.valueAsNumber / 100);
    value.value = canvas.hidden ? "100%" : opacity.value + "%";
  }

  function updateMap() {
    const compatible = image.naturalWidth === grid.width && image.naturalHeight === grid.height;
    const enabled = toggle.checked && !image.hidden && compatible;
    let map = maps.get(grid);
    if (enabled && !map) {
      map = { state: "loading" };
      maps.set(grid, map);
      const size = Math.min(image.clientWidth, image.clientHeight * grid.width / grid.height);
      drawMap(grid, size < 530 ? 6 : 7).then(
        result => { map.canvas = result; map.state = "ready"; updateMap(); },
        () => { map.state = "failed"; updateMap(); }
      );
    }
    const state = map?.state;
    if (enabled && state === "ready" && displayed !== map) {
      canvas.width = map.canvas.width;
      canvas.height = map.canvas.height;
      canvas.getContext("2d").drawImage(map.canvas, 0, 0);
      displayed = map;
    }
    canvas.hidden = attribution.hidden = opacity.disabled = !enabled || state !== "ready";
    status.textContent = "";
    if (enabled && state === "loading") status.textContent = "Loading map…";
    if (enabled && state === "failed") status.textContent = "Map unavailable. Switch off and on to retry.";
    if (toggle.checked && !compatible && image.naturalWidth) status.textContent = "Unsupported image grid";
    updateOpacity();
  }

  image.addEventListener("load", updateMap);
  image.addEventListener("error", updateMap);
  opacity.addEventListener("input", updateOpacity);
  toggle.addEventListener("change", () => {
    if (maps.get(grid)?.state === "failed") maps.delete(grid);
    updateMap();
  });
  for (const control of [toggle, opacity]) {
    control.addEventListener("change", () => {
      try {
        localStorage.setItem("telcosense.radar.map", toggle.checked ? "on" : "off");
        localStorage.setItem("telcosense.radar.opacity", opacity.value);
      } catch { /* Keep the controls usable when storage is disabled. */ }
    });
  }
  return product => {
    const next = product === "temperature" ? temperature : radar;
    if (next === grid) return;
    grid = next;
    canvas.hidden = attribution.hidden = opacity.disabled = true;
    status.textContent = "";
    updateOpacity();
  };
}
