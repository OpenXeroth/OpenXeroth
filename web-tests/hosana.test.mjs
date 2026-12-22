import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {recording, plan, viewAt} from '../site/assets/hosana.js';

test('the shot comparison keeps the endpoints and timing while coordinating all axes', () => {
  for (const rows of [recording, plan]) {
    assert.deepEqual(rows[0], [0, 0, 0, 1]);
    assert.deepEqual(rows.at(-1), [8, 20, 4, 4]);
    assert.deepEqual(viewAt(rows, 0), [0, 0, 640, 360]);
    assert.deepEqual(viewAt(rows, 8), [480, 183, 160, 90]);
    for (let i = 1; i < rows.length; i++) assert.ok(rows[i][0] > rows[i - 1][0]);
  }
  for (const axis of [1, 2, 3]) {
    const [before, middle, after] = [4, 4.5, 5].map(t => plan.find(row => row[0] === t)[axis]);
    assert.ok(before < middle && middle < after);
  }
  assert.notDeepEqual(viewAt(recording, 4.5), viewAt(plan, 4.5));
});

test('NatureCam links to the example and loads the controls only on the Hosana page', () => {
  const read = file => readFileSync(new URL('../site/' + file, import.meta.url), 'utf8');
  for (const file of ['naturecam/index.html', 'naturecam/zoomie-dashboard/index.html']) {
    assert.match(read(file), /href="\/naturecam\/hosana\/"/);
    assert.doesNotMatch(read(file), /hosana\.js/);
  }
  const page = read('naturecam/hosana/index.html');
  assert.match(page, /<script type="module" src="\/assets\/hosana.js">/);
  assert.match(read('sitemap.xml'), /https:\/\/open.xeroth.ai\/naturecam\/hosana\//);
});

test('practice is local, offers a reset and shows how to regain live control',()=>{
  const page=readFileSync(new URL('../site/naturecam/hosana/index.html',import.meta.url),'utf8');
  const code=readFileSync(new URL('../site/assets/hosana.js',import.meta.url),'utf8');
  for(const label of ["Click to point","Draw to frame","Double-click to follow","Reset view","press Escape"])assert.ok(page.includes(label));
  assert.doesNotMatch(page+code,/trial|supervised|try hosana|data-action=.?.?follow|follow the head/i);
  assert.doesNotMatch(code,/fetch\(|WebSocket|\/api\//);
});

test('Hosana connects the Djuma story to current controls and keeps old links working',()=>{
  const read = file => readFileSync(new URL('../site/' + file, import.meta.url),'utf8');
  const page = read('naturecam/hosana/index.html');
  for(const text of ['Karula','Xongile','Little Chief','8Li8_wpTt0A','africageographic.com/?p=149869','Give Hosana control','watching Gowrie Dam, just as DjumaCam does','directly on the live picture'])
    assert.ok(page.includes(text),text);
  assert.doesNotMatch(page,/what comes next|our plan is|spatial module|re-identification|scriptwriter|narrator|species game|hosana\/species/i);
  assert.ok(page.includes('rel="canonical" href="https://open.xeroth.ai/naturecam/hosana/"'));
  assert.doesNotMatch(page+read('sitemap.xml'),/xelthara/i);
  for(const suffix of ['', '/', '/index.html'])
    assert.ok(read('_redirects').split('\n').includes('/naturecam/xelthara'+suffix+' /naturecam/hosana/ 301'));
});
