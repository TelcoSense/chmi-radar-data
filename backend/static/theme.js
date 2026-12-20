(() => {
  const key = "telcosense.radar.theme";
  const system = window.matchMedia("(prefers-color-scheme: dark)");
  let choice = "dark";
  try {
    const saved = localStorage.getItem(key);
    if (saved === "system" || saved === "light" || saved === "dark") choice = saved;
  } catch {
    // The control still works for this page when browser storage is disabled.
  }

  function apply() {
    const systemTheme = system.matches ? "dark" : "light";
    document.documentElement.dataset.theme = choice === "system" ? systemTheme : choice;
  }

  apply();
  system.addEventListener("change", apply);
  document.addEventListener("DOMContentLoaded", () => {
    const select = document.getElementById("theme");
    select.value = choice;
    select.addEventListener("change", () => {
      choice = select.value;
      apply();
      try {
        localStorage.setItem(key, choice);
      } catch {
        // Keep the in-memory choice until navigation.
      }
    });
  });
})();
