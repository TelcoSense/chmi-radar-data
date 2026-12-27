// The view is a rectangle in fractions of the original PNG. The image,
// map tiles and point readings all use the same top-left origin.
const clamp = (n, low, high) => Math.max(low, Math.min(n, high));
const maxZoom = 16;

export function fitView(grid, width, height, zoom, center) {
  const scale = Math.min(width / grid.width, height / grid.height) * zoom;
  const fullWidth = grid.width * scale;
  const fullHeight = grid.height * scale;
  const w = Math.min(1, width / fullWidth);
  const h = Math.min(1, height / fullHeight);
  return {
    x: clamp(center.x - w / 2, 0, 1 - w),
    y: clamp(center.y - h / 2, 0, 1 - h),
    w, h, fullWidth, fullHeight, zoom
  };
}

export function placeLayer(layer, view, area = { x: 0, y: 0, w: 1, h: 1 }) {
  layer.style.left = (area.x - view.x) * view.fullWidth + "px";
  layer.style.top = (area.y - view.y) * view.fullHeight + "px";
  layer.style.width = area.w * view.fullWidth + "px";
  layer.style.height = area.h * view.fullHeight + "px";
}

export function bindView(image, onView, inspect) {
  const surface = image.parentElement;
  const preview = surface.parentElement;
  const zoomIn = document.getElementById("zoom-in");
  const zoomOut = document.getElementById("zoom-out");
  const reset = document.getElementById("zoom-reset");
  let grid, view, drag;

  function layout(zoom = 1, center = { x: 0.5, y: 0.5 }) {
    if (!grid || !preview.clientWidth || !preview.clientHeight) return;
    const next = fitView(grid, preview.clientWidth, preview.clientHeight, zoom, center);
    if (view && Object.keys(next).every(key => next[key] === view[key])) return;
    view = next;
    surface.style.width = view.w * view.fullWidth + "px";
    surface.style.height = view.h * view.fullHeight + "px";
    surface.classList.toggle("zoomed", zoom > 1);
    zoomIn.disabled = zoom >= maxZoom;
    zoomOut.disabled = reset.disabled = zoom <= 1;
    placeLayer(image, view);
    onView(view);
  }

  function center() {
    return { x: view.x + view.w / 2, y: view.y + view.h / 2 };
  }

  function point(event) {
    const rect = surface.getBoundingClientRect();
    return {
      x: view.x + (event.clientX - rect.left) / view.fullWidth,
      y: view.y + (event.clientY - rect.top) / view.fullHeight
    };
  }

  function zoomBy(factor, anchor = center()) {
    const next = clamp(view.zoom * factor, 1, maxZoom);
    if (next === view.zoom) return false;
    const ratio = view.zoom / next;
    const mid = center();
    layout(next, {
      x: anchor.x + (mid.x - anchor.x) * ratio,
      y: anchor.y + (mid.y - anchor.y) * ratio
    });
    return true;
  }

  zoomIn.onclick = () => zoomBy(2);
  zoomOut.onclick = () => zoomBy(0.5);
  reset.onclick = () => layout();
  surface.addEventListener("wheel", event => {
    if (!view || event.ctrlKey || !event.deltaY) return;
    const delta = event.deltaY * (event.deltaMode ? 30 : 1);
    if (zoomBy(2 ** clamp(-delta / 240, -1, 1), point(event))) event.preventDefault();
  }, { passive: false });

  surface.addEventListener("pointerdown", event => {
    if (!view || !event.isPrimary || event.button !== 0) return;
    drag = { id: event.pointerId, x: event.clientX, y: event.clientY, center: center(), moved: false };
    surface.setPointerCapture(event.pointerId);
  });
  surface.addEventListener("pointermove", event => {
    if (event.pointerId !== drag?.id) return;
    const dx = event.clientX - drag.x;
    const dy = event.clientY - drag.y;
    if (!drag.moved && Math.hypot(dx, dy) < 4) return;
    drag.moved = true;
    if (view.zoom > 1) layout(view.zoom, {
      x: drag.center.x - dx / view.fullWidth,
      y: drag.center.y - dy / view.fullHeight
    });
  });
  surface.addEventListener("pointerup", event => {
    if (event.pointerId !== drag?.id) return;
    if (!drag.moved && (event.shiftKey || event.pointerType === "touch")) inspect(point(event));
    drag = null;
  });
  surface.addEventListener("lostpointercapture", () => { drag = null; });
  new ResizeObserver(() => {
    if (view) layout(view.zoom, center());
  }).observe(preview);

  return next => {
    if (grid === next && view) return;
    grid = next;
    view = drag = null;
    zoomIn.disabled = zoomOut.disabled = reset.disabled = true;
    layout();
  };
}
