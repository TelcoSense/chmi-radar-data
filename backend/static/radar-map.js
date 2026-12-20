// CHMI ODIM /where for MAXZ, PseudoCAPPI 2 km and MERGE1H. The negated
// Mercator false offsets give the upper-left pixel EDGE in EPSG:3857 metres.
// Rows run south from there. Use projected distances, not linear latitude.
const width = 598;
const height = 378;
const west = 1254222.15;
const north = 6702777.85;
const spacing = 1555.7;
const world = 2 * Math.PI * 6378137;
const tileSize = 256;

export function tileWindow(zoom) {
  const scale = tileSize * 2 ** zoom / world;
  return {
    x: (world / 2 + west) * scale,
    y: (world / 2 - north) * scale,
    width: width * spacing * scale,
    height: height * spacing * scale
  };
}

async function drawMap(canvas, zoom) {
  const crop = tileWindow(zoom);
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
  // Preserve the exact radar aspect ratio at double resolution for labels.
  canvas.width = width * 2;
  canvas.height = height * 2;
  canvas.getContext("2d").drawImage(
    mosaic, crop.x - left * tileSize, crop.y - top * tileSize, crop.width, crop.height,
    0, 0, canvas.width, canvas.height
  );
}

export function bindMap(image) {
  const canvas = document.getElementById("basemap");
  const toggle = document.getElementById("map-toggle");
  const opacity = document.getElementById("opacity");
  const value = document.getElementById("opacity-value");
  const status = document.getElementById("map-status");
  const attribution = document.getElementById("attribution");
  let state = "idle";

  try {
    toggle.checked = localStorage.getItem("telcosense.radar.map") !== "off";
    opacity.value = localStorage.getItem("telcosense.radar.opacity") ?? opacity.value;
  } catch { /* Storage is optional. */ }

  function updateOpacity() {
    image.style.opacity = canvas.hidden ? "1" : String(opacity.valueAsNumber / 100);
    value.value = canvas.hidden ? "100%" : opacity.value + "%";
  }

  function updateMap() {
    const compatible = image.naturalWidth === width && image.naturalHeight === height;
    const enabled = toggle.checked && !image.hidden && compatible;
    if (enabled && state === "idle") {
      state = "loading";
      const size = Math.min(image.clientWidth, image.clientHeight * width / height);
      drawMap(canvas, size < 530 ? 6 : 7).then(
        () => { state = "ready"; updateMap(); },
        () => { state = "failed"; updateMap(); }
      );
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
    if (state === "failed") state = "idle";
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
}
