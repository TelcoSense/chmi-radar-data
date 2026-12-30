import { bindMap } from "./radar-map.js";
import { bindAvailability } from "./availability.js";

const $ = id => document.getElementById(id);
const appVersion = $("appVersion");
const build = appVersion.dataset.build;
appVersion.textContent += /^[0-9a-f]+$/.test(build) ? "+" + build : "-dev";
const products = document.querySelectorAll("[data-product]");
const day = $("date");
const availability = bindAvailability(day, date => load({ date }));
const slider = $("timeline");
const list = $("frames");
const image = $("image");
const setMapProduct = bindMap(image);
let product = "maxz";
let frames = [];
let selected = -1;
let playback;
let request;
let latest = true;
let refreshTimer;

const timeOf = frame => frame.timestamp.slice(11, 16);
const temperatureBins = Array.from(document.querySelectorAll('[data-legend="temperature"] [data-level]')).reverse();
function scoreOf(frame) {
  if (product === "tempcz" || product === "tempref") {
    return frame.median_temperature_c.toFixed(1) + " °C";
  }
  if (product === "temperature") {
    return frame.median_temperature_c == null ? "No data" : "≈ " + frame.median_temperature_c + " °C";
  }
  return frame.rain_score?.toFixed(3) ?? "No data";
}
const today = () => new Date().toISOString().slice(0, 10);

function pause() {
  clearInterval(playback);
  playback = null;
  $("play").querySelector("span").textContent = "Play";
  $("play-icon").setAttribute("d", "M6 4v16l13-8z");
}

function selectFrame(index) {
  const frame = frames[index];
  if (!frame) return;
  list.children[frames.length - 1 - selected]?.removeAttribute("aria-current");
  selected = index;
  const row = list.children[frames.length - 1 - index];
  row.setAttribute("aria-current", "true");
  // Scroll inside the archive only. Keep the image in view on phones.
  const top = row.getBoundingClientRect().top - list.getBoundingClientRect().top;
  if (top < 0) list.scrollTop += top;
  if (top + row.offsetHeight > list.clientHeight) {
    list.scrollTop += top + row.offsetHeight - list.clientHeight;
  }

  const time = timeOf(frame) + " UTC";
  $("timestamp").dateTime = frame.timestamp;
  $("timestamp").textContent = time;
  $("score").textContent = scoreOf(frame);
  $("position").value = (index + 1) + " of " + frames.length;
  slider.value = index;
  slider.setAttribute("aria-valuetext", time);
  $("previous").disabled = index === 0;
  $("next").disabled = index === frames.length - 1;
  $("open").href = $("download").href = frame.url;
  $("filename").textContent = frame.path ?? "";
  $("storage").hidden = !frame.path;
  $("image-error").hidden = true;
  image.alt = document.querySelector('[data-product][aria-pressed="true"]').textContent
    + " image for " + day.value + " at " + time;
  image.hidden = false;
  image.src = frame.url;
}

function renderFrames() {
  const rows = document.createDocumentFragment();
  for (let i = frames.length - 1; i >= 0; i--) {
    const frame = frames[i];
    const row = $("frame").content.firstElementChild.cloneNode(true);
    row.dataset.index = i;
    row.firstElementChild.textContent = timeOf(frame);
    row.lastElementChild.textContent = scoreOf(frame);
    const bar = row.querySelector("progress");
    if (frame.median_temperature_c != null) {
      const bin = temperatureBins.find(el => Number(el.dataset.level) <= frame.median_temperature_c);
      if (bin) bar.replaceWith(bin.querySelector("svg").cloneNode(true));
      else bar.hidden = true;
    } else if (frame.rain_score == null) bar.hidden = true;
    else bar.value = frame.rain_score;
    rows.append(row);
  }
  list.replaceChildren(rows);
  slider.max = frames.length - 1;
  slider.disabled = $("play").disabled = frames.length < 2;
}

function showMessage(message, retry = false) {
  $("browser").hidden = true;
  $("feedback").hidden = false;
  $("message").textContent = message;
  $("retry").hidden = !retry;
  $("filename").textContent = "";
  $("storage").hidden = true;
}

function setDate(value) {
  day.max = today();
  day.value = value;
  $("yesterday").disabled = !value;
  $("tomorrow").disabled = !value || value >= day.max;
  availability.select();
}

function prepareView(date) {
  const temperature = product === "temperature";
  const telcoTemp = product === "tempcz" || product === "tempref";
  const tab = document.querySelector('[data-product][aria-pressed="true"]');
  const source = tab.dataset.source;
  setMapProduct(product);
  $("heading").textContent = source ? tab.textContent : temperature ? "Air temperature" : "Radar images";
  $("temperature-source").hidden = !temperature;
  $("external-source").hidden = !source;
  $("external-source").textContent = source ?? "";
  for (const label of document.querySelectorAll("[data-score-label]")) {
    label.textContent = temperature || telcoTemp ? "Median" : "Rain score";
    label.title = telcoTemp ? "Median source temperature used by TelcoTemp"
      : temperature ? "Estimated from the midpoint of each map pixel’s temperature band"
      : source ? "TelcoRain score from the PNG filename"
      : "Fraction of visible pixels in the radar image";
  }
  for (const element of document.querySelectorAll("[data-radar]")) {
    element.hidden = temperature || !!source;
  }
  for (const scale of document.querySelectorAll("[data-legend]")) {
    scale.hidden = scale.dataset.legend !== product;
  }
  $("legend-title").textContent = temperature ? "Air temperature at 2 m (°C)"
    : telcoTemp ? source + " (°C)"
    : product === "raincz" ? "Rain intensity (mm per hour)"
    : product === "rainsum" ? "One-hour rainfall (mm)"
    : product === "merge1h" ? "1-hour precipitation (mm)" : "Reflectivity (dBZ)";
  frames = [];
  selected = -1;
  setDate(date || today());
  showMessage("Loading images…");
}

async function load({ date = "", targetTime = "", background = false } = {}) {
  clearTimeout(refreshTimer);
  request?.abort();
  request = new AbortController();
  const { signal } = request;
  availability.refresh(product, signal);
  if (!background) {
    pause();
    latest = !date;
    prepareView(date);
  }
  const query = date
    ? new URLSearchParams({ start: date + "T00:00:00Z", end: date + "T23:59:59Z" })
    : "day=latest";
  try {
    const response = await fetch("/api/" + product + "/list?" + query + "&include_path=1",
      { signal, cache: "no-store" });
    if (response.status === 503 && !frames.length && !signal.aborted) {
      showMessage("Image folder unavailable. Check the mount and read permissions.", true);
      return;
    }
    if (!response.ok) throw new Error();
    const records = await response.json();
    if (signal.aborted || (background && !latest)) return;
    if (!records.length) {
      if (frames.length) return;
      showMessage(date ? "No images for this date. Choose another day or select Latest."
        : "No images available for this product yet.", true);
      return;
    }
    if (background && records.length === frames.length &&
        records.every((record, i) => record.url === frames[i].url && record.path === frames[i].path)) return;
    frames = records;
    setDate(frames[0].timestamp.slice(0, 10));
    renderFrames();
    $("feedback").hidden = true;
    $("browser").hidden = false;
    const match = targetTime ? frames.findIndex(frame => timeOf(frame) >= targetTime) : -1;
    selectFrame(match >= 0 ? match : frames.length - 1);
  } catch {
    if (!signal.aborted && !frames.length) showMessage("Could not load images.", true);
  } finally {
    if (!signal.aborted && latest) refreshTimer = setTimeout(refreshLatest, 30000);
  }
}

function refreshLatest() {
  if (latest && !document.hidden) load({ background: true });
}

function browse(index) {
  if (!frames[index]) return;
  pause();
  latest = false;
  selectFrame(index);
}

image.addEventListener("error", () => {
  pause();
  image.hidden = true;
  $("image-error").hidden = false;
});
$("reload").onclick = () => selectFrame(selected);
$("retry").onclick = () => load({ date: latest ? "" : day.value });
$("latest").onclick = () => load();
day.onchange = () => {
  if (day.value && day.validity.valid) load({ date: day.value });
};
day.onblur = () => {
  if (!day.validity.valid) setDate(frames[0]?.timestamp.slice(0, 10) ?? today());
};
function changeDay(delta) {
  const date = day.valueAsDate;
  if (!date) return;
  date.setUTCDate(date.getUTCDate() + delta);
  load({ date: date.toISOString().slice(0, 10) });
}
$("yesterday").onclick = () => changeDay(-1);
$("tomorrow").onclick = () => changeDay(1);

const productMenu = document.createElement("select");
productMenu.className = "input";
productMenu.setAttribute("aria-label", "Weather product");
document.querySelector(".tabs").append(productMenu);
productMenu.onchange = () => products[productMenu.selectedIndex].click();
for (const tab of products) {
  productMenu.add(new Option(tab.textContent, tab.dataset.product));
  tab.onclick = () => {
    if (tab.dataset.product === product) return;
    product = tab.dataset.product;
    productMenu.value = product;
    for (const other of products) other.setAttribute("aria-pressed", other === tab);
    const time = frames[selected] ? timeOf(frames[selected]) : "";
    if (latest) load();
    else load({ date: day.value, targetTime: time });
  };
}
list.onclick = event => {
  const row = event.target.closest("button");
  if (row) browse(Number(row.dataset.index));
};
$("previous").onclick = () => browse(selected - 1);
$("next").onclick = () => browse(selected + 1);
slider.oninput = () => browse(slider.valueAsNumber);
$("play").onclick = () => {
  if (playback) return pause();
  latest = false;
  $("play").querySelector("span").textContent = "Pause";
  $("play-icon").setAttribute("d", "M5 4h5v16H5zM14 4h5v16h-5z");
  const advance = () => selectFrame((selected + 1) % frames.length);
  advance();
  playback = setInterval(advance, 900);
};
document.addEventListener("visibilitychange", () => {
  if (document.hidden) pause();
  else refreshLatest();
});
load();
