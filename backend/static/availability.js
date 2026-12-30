const months = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];
const format = new Intl.DateTimeFormat("en-GB", { day: "numeric", month: "short", year: "numeric", timeZone: "UTC" });
const iso = date => date.toISOString().slice(0, 10);

function row(label) {
  const element = document.createElement("div");
  element.className = "year";
  const heading = document.createElement("span");
  heading.textContent = label;
  element.append(heading);
  return element;
}

export function bindAvailability(input, choose) {
  const years = document.getElementById("years");
  const detail = document.getElementById("coverage-detail");
  const picker = document.getElementById("month-picker");
  const calendar = document.getElementById("month-days");
  const cells = new Map();
  let active, product, lastDay, previous;
  let expected, days;

  function describe(date) {
    const count = days[date] ?? 0;
    return format.format(new Date(date)) + " — " + count + " of " + expected + " time slots";
  }

  function build(today) {
    cells.clear();
    const header = row("");
    for (const month of months) {
      const label = document.createElement("span");
      label.textContent = month;
      header.append(label);
    }
    const rows = [header];
    for (let year = 2025; year <= Number(today.slice(0, 4)); year++) {
      const bar = row(year);
      for (let month = 0; month < 12; month++) {
        const segment = document.createElement("div");
        const date = new Date(Date.UTC(year, month, 1));
        while (date.getUTCMonth() === month) {
          const key = iso(date);
          const cell = document.createElement(key <= today ? "button" : "span");
          if (key <= today) {
            cell.dataset.date = key;
            cell.tabIndex = -1;
            cells.set(key, cell);
          }
          segment.append(cell);
          date.setUTCDate(date.getUTCDate() + 1);
        }
        bar.append(segment);
      }
      rows.push(bar);
    }
    years.replaceChildren(...rows);
    lastDay = today;
    active = null;
  }

  function select() {
    if (!days) return;
    const current = cells.get(input.value);
    detail.textContent = current ? describe(input.value) : "Select a day";
    if (active === current && active) return;
    active?.removeAttribute("aria-current");
    active = current;
    active?.setAttribute("aria-current", "date");
    const focus = active ?? cells.get(lastDay);
    if (!focus) return;
    years.querySelector('[tabindex="0"]')?.setAttribute("tabindex", "-1");
    focus.tabIndex = 0;
    const scroll = years.parentElement;
    const x = focus.getBoundingClientRect().left - scroll.getBoundingClientRect().left;
    if (x < 55 || x >= scroll.clientWidth - 10) scroll.scrollLeft += x - scroll.clientWidth / 2;
  }

  async function refresh(next, signal) {
    if (next !== product) {
      product = next;
      active?.removeAttribute("aria-current");
      active = null;
      days = previous = null;
      years.hidden = true;
      detail.textContent = "Loading…";
    }
    try {
      const response = await fetch("/api/" + next + "/availability", { signal, cache: "no-store" });
      if (!response.ok) throw new Error();
      const data = await response.json();
      if (signal.aborted) return;
      const today = iso(new Date());
      const snapshot = JSON.stringify(data);
      if (snapshot === previous && lastDay === today) return;
      if (lastDay !== today) build(today);
      ({ expected, days } = data);
      for (const [date, cell] of cells) {
        const count = days[date] ?? 0;
        cell.className = count === expected ? "complete" : count ? "partial" : "";
        cell.setAttribute("aria-label", describe(date));
      }
      previous = snapshot;
      years.hidden = false;
      select();
    } catch {
      if (signal.aborted) return;
      days = previous = null;
      years.hidden = true;
      detail.textContent = "Could not load coverage";
    }
  }

  function preview(event) {
    const date = event.target.dataset.date;
    if (date && days) detail.textContent = describe(date);
  }
  years.onpointerover = years.onfocusin = preview;
  years.onpointerleave = years.onfocusout = () => {
    if (days && active) detail.textContent = describe(active.dataset.date);
  };
  years.onclick = event => {
    const date = event.target.dataset.date;
    if (!date) return;
    if (event.pointerType === "touch" || (!event.pointerType && event.detail && matchMedia("(pointer: coarse)").matches)) {
      showMonth(date);
    } else choose(date);
  };

  // The compact year bars need larger targets for touch selection.
  function showMonth(date) {
    const first = new Date(date.slice(0, 7) + "-01");
    const month = first.getUTCMonth();
    document.getElementById("month-title").textContent = months[month] + " " + first.getUTCFullYear();
    calendar.replaceChildren();
    for (const weekday of ["Mo", "Tu", "We", "Th", "Fr", "Sa", "Su"]) {
      const label = document.createElement("span");
      label.textContent = weekday;
      calendar.append(label);
    }
    for (let i = 0; i < (first.getUTCDay() + 6) % 7; i++) calendar.append(document.createElement("span"));
    while (first.getUTCMonth() === month) {
      const key = iso(first);
      const cell = cells.get(key);
      if (!cell) break;
      const button = cell.cloneNode();
      button.tabIndex = 0;
      button.textContent = first.getUTCDate();
      if (key === date) button.autofocus = true;
      calendar.append(button);
      first.setUTCDate(first.getUTCDate() + 1);
    }
    picker.showModal();
  }
  picker.onclose = () => calendar.replaceChildren();
  calendar.onclick = event => {
    const date = event.target.dataset.date;
    if (date) {
      picker.close();
      choose(date);
    }
  };
  years.onkeydown = event => {
    const delta = { ArrowRight: 1, ArrowLeft: -1, ArrowUp: -7, ArrowDown: 7 }[event.key];
    if (!delta) return;
    event.preventDefault();
    const date = new Date(event.target.dataset.date);
    date.setUTCDate(date.getUTCDate() + delta);
    const next = cells.get(iso(date));
    if (next) {
      event.target.tabIndex = -1;
      next.tabIndex = 0;
      next.focus();
    }
  };
  return { refresh, select };
}
