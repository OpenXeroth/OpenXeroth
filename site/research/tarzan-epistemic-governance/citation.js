const button = document.getElementById('tarzan-copy');
const citation = document.getElementById('tarzan-bibtex');
const status = document.getElementById('tarzan-citation-status');
button.hidden = false;
button.addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(citation.textContent);
    status.textContent = ' Citation copied.';
  } catch {
    const range = document.createRange();
    range.selectNodeContents(citation);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
    status.textContent = ' Citation selected. Press Ctrl+C or Command+C to copy.';
  }
});
