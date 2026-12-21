// Keep all three explanations readable when JavaScript isn't available.
const trail = document.querySelector('.eg-trail');
const invite = trail.querySelector('.eg-invite');
const responses = trail.querySelectorAll('[data-answer]');
const spots = trail.querySelectorAll('[data-spot]');
for (const p of responses) p.hidden = true;
trail.classList.add('is-ready');
for (const spot of spots) {
  spot.addEventListener('click', () => {
    const selected = spot.getAttribute('aria-pressed') === 'true' ? null : spot.dataset.spot;
    for (const b of spots) b.setAttribute('aria-pressed', String(selected === b.dataset.spot));
    invite.hidden = Boolean(selected);
    for (const p of responses) p.hidden = p.dataset.answer !== selected;
  });
}

// Use integer thousandths so an exact boundary never passes a strict test.
const estimate = document.getElementById('eg-estimate');
const needle = document.querySelector('.eg-needle');
const shown = document.getElementById('eg-value');
const verdict = document.getElementById('eg-eval');
function showEstimate() {
  const n = Math.round(estimate.valueAsNumber * 1000);
  shown.value = (n / 1000).toFixed(3);
  needle.style.left = ((n - 1400) / 1050 * 100) + '%';
  verdict.textContent = Math.abs(n - 1664) < 150 ? 'Fits the lower prediction only.'
    : Math.abs(n - 2185) < 150 ? 'Fits the higher prediction only.'
    : 'Outside both bands. Neither model would accept this answer.';
}
estimate.addEventListener('input', showEstimate);
showEstimate();
estimate.closest('.eg-slider').hidden = false;
needle.style.display = 'block';

const sections = [...document.querySelectorAll('.eg-story > section')];
const links = [...document.querySelectorAll('.eg-nav a')];
function locate() {
  const end = window.scrollY + innerHeight >= document.documentElement.scrollHeight - 2;
  const here = end ? sections.at(-1) : sections.filter(s => s.getBoundingClientRect().top <= innerHeight * .35).at(-1);
  links.forEach(a => {
    if (here && a.hash === '#' + here.id) a.setAttribute('aria-current', 'location');
    else a.removeAttribute('aria-current');
  });
}
let queued = false;
function scheduleLocation() {
  if (queued) return;
  queued = true;
  requestAnimationFrame(() => {
    queued = false;
    locate();
  });
}
window.addEventListener('scroll', scheduleLocation, {passive: true});
window.addEventListener('resize', scheduleLocation);
locate();
function expandTarget() {
  if (location.hash === '#archives') document.getElementById('archives').open = true;
}
window.addEventListener('hashchange', expandTarget);
expandTarget();
