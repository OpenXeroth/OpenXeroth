const button = document.getElementById('copy');
const citation = document.getElementById('bib');
const status = document.getElementById('copied');

button.addEventListener('click', async () => {
  try {
    await navigator.clipboard.writeText(citation.textContent);
    status.textContent = 'Copied';
  } catch {
    const range = document.createRange();
    range.selectNodeContents(citation);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
    status.textContent = 'Citation selected. Press Ctrl+C or Command+C to copy.';
  }
});
