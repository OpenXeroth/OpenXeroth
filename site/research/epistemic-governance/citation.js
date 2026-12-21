const button = document.getElementById('governance-copy');
const citation = document.getElementById('governance-bibtex');
const status = document.getElementById('governance-citation-status');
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
