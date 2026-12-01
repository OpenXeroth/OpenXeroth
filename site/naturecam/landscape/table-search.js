for (const field of document.querySelectorAll('[data-search-table]')) {
  const table = document.getElementById(field.dataset.searchTable);
  field.addEventListener('input', () => {
    const query = field.value.trim().toLocaleLowerCase();
    let visible = 0;
    for (const row of table.tBodies[0].rows) {
      row.hidden = !row.textContent.toLocaleLowerCase().includes(query);
      if (!row.hidden) visible++;
    }
    const count = document.getElementById(field.dataset.searchTable + '-count');
    if (count) count.textContent = visible.toLocaleString('en-GB') + ' rows shown';
  });
}
