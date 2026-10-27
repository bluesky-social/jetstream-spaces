(() => {
  const input = document.querySelector("[data-maxlength]");
  if (!input) return;
  const max = Number(input.dataset.maxlength);
  const counter = document.querySelector(`[data-counter-for="${input.id}"]`);
  if (!Number.isFinite(max) || !counter) return;

  const update = () => {
    const count = Array.from(input.value).length;
    const left = max - count;
    if (left < 0) {
      counter.textContent = `${Math.abs(left)} ${Math.abs(left) === 1 ? "character" : "characters"} over`;
      counter.classList.add("over-limit");
      input.setAttribute("aria-invalid", "true");
    } else {
      counter.textContent = `${left} ${left === 1 ? "character" : "characters"} left`;
      counter.classList.remove("over-limit");
      input.removeAttribute("aria-invalid");
    }
  };

  input.addEventListener("input", update);
  update();
})();
