// node tests/page_test.js <dir with payload_<id>.json files>
const fs = require('fs'), path = require('path');
const { boot, sleep, html, assert } = require('./page_harness');
const dir = process.argv[2];
const payload = id => JSON.parse(fs.readFileSync(path.join(dir, 'payload_' + id + '.json'), 'utf8'));
const IDS = ['1770678690', '1770672364', '1729879198'];
const DIRECTORY = id => ({ submissionId: id, estuaryName: 'Bolsa Chica', siteId: 'S1', station: 2, sensorType: 'troll', years: [2024], parameters: [{ key: 'depth', label: 'Depth', finalized: true }, { key: 'ph', label: 'pH', finalized: false }], parameterCount: 2, finalizedCount: 1, status: 'in_progress', statusLabel: 'In progress', lastEdited: '2026-12-01T10:00:00+00:00' });
const emptyReview = { exists: false, status: 'draft', notes: '', removeFails: false, removedPeriods: [], keptPeriods: [], reviewedParameters: [], thresholds: null };
const FIRST_KEYS = Object.keys(payload('1770678690').series);
// the default review of the fake server has every parameter of the first submission reviewed
const reviewedReview = { ...emptyReview, reviewedParameters: FIRST_KEYS };

function makeRoutes(state) {
  return (method, url, body) => {
    if (method === 'GET' && url.startsWith('/logger-review/api/submissions?')) {
      return { status: 200, json: { total: (state.items || IDS).length, items: (state.items || IDS.map(id => ({ submissionId: id, siteId: 'S1', estuaryName: 'Bolsa Chica', sensorType: 'troll', years: [2024] }))).map(it => ({ ...it, status: state.statuses?.[it.submissionId] || 'not_reviewed', statusLabel: state.labels?.[it.submissionId] || 'Not reviewed' })) } };
    }
    if (method === 'GET' && url === '/logger-review/api/my-submissions') return { status: 200, json: { total: (state.items || IDS).length, items: (state.items || IDS.map(id => DIRECTORY(id))).map(it => ({ ...DIRECTORY(it.submissionId), ...it })) } };
    const rel = url.match(/^\/logger-review\/api\/submissions\/(\d+)\/related-removals$/);
    if (method === 'GET' && rel) {
      if (state.relatedError) return { status: state.relatedError, json: { error: { message: 'Related removals failed.' } } };
      return { status: 200, json: { items: (state.related || {})[rel[1]] || [] } };
    }
    const m = url.match(/^\/logger-review\/api\/submissions\/(\d+)(\/review|\/decision)?$/);
    if (method === 'GET' && m) {
      if (state.getError) return { status: state.getError, json: { error: { code: 'x', message: 'Submission is too large.' } } };
      return { status: 200, json: { submission: payload(m[1]), review: state.review || reviewedReview } };
    }
    if (method === 'PUT') {
      if (state.putError) return { status: 500, json: { error: { message: 'Database error.' } } };
      state.review = { ...body, exists: true, status: 'draft', updatedDate: 'now', decidedAt: null };
      return { status: 200, json: { review: state.review } };
    }
    if (method === 'POST' && url.endsWith('/unit-change')) {
      if (state.unitError) return state.unitError;
      return { status: 200, json: { sent: true, rows: 7 } };
    }
    if (method === 'POST') {
      if (state.postError) return state.postError;
      state.review = { ...state.review, status: body.decision, decidedAt: new Date('2026-11-11T20:00:00Z').toISOString() };
      return { status: 200, json: { review: state.review, finalRows: 1 } };
    }
    return { status: 404, json: { error: { message: 'no route' } } };
  };
}
const lineText = app => { const b = app.ids['review-message']; return b.textContent + b.children.map(c => c.textContent || c.text || '').join(''); };
const puts = app => app.calls.filter(c => c.method === 'PUT');
const posts = app => app.calls.filter(c => c.method === 'POST');
// the first submission opens by itself, so only another id needs a choice
const choose = async (app, id) => { await app.get("openSubmission('" + id + "')"); };
const bootOpen = async (routes, id = '1770678690') => { const app = boot(routes, { search: '?submission=' + id }); await sleep(50); return app; };
let passed = 0;
const ok = (name) => { passed++; console.log('ok', name); };

(async () => {
  // review data never goes to browser storage; the only use is the tour-seen flag in these two functions
  const storageLines = html.split('\n').filter(l => /localStorage/.test(l));
  assert.deepEqual(storageLines.map(l => l.trim().split('(')[0]), ['function markTourSeen', 'function tourSeen'], 'localStorage only for the tour flag');
  assert(!/locally/i.test(html), 'no "locally" in page');
  assert(!/(–|—)/.test(html.replace(/<style>[\s\S]*?<\/style>/, '')), 'no dashes as punctuation');
  assert(html.includes('/plotly.min.js') && !html.includes('cdn.jsdelivr') && !html.includes('zoom-reset'));
  ok('page has no localStorage, locally, CDN plotly');

  // A slow directory request shows the wait, never the review view, and the table appears when it arrives.
  let finishList;
  const pendingList = new Promise(resolve => { finishList=resolve; });
  const pendingRoutes=makeRoutes({});
  const loadingApp=boot((method,url,body)=>url==='/logger-review/api/my-submissions'?pendingList:pendingRoutes(method,url,body));
  assert.equal(loadingApp.ids.directory.hidden,false);
  assert.equal(loadingApp.ids.workspace.hidden,true);
  assert.equal(loadingApp.ids['dir-empty'].hidden,false);
  assert.equal(loadingApp.ids['dir-empty'].textContent,'Loading submissions');
  assert.equal(loadingApp.ids['dir-body'].children.length,0);
  finishList(pendingRoutes('GET','/logger-review/api/my-submissions'));
  await sleep(50);
  assert.equal(loadingApp.ids['dir-body'].children.length,3);
  assert.equal(loadingApp.ids['dir-empty'].hidden,true);
  assert.equal(loadingApp.calls.filter(c=>/submissions\/\d+$/.test(c.url)).length,0,'the directory opens no submission by itself');
  const failedList=boot(()=>({status:503,json:{error:{message:'Submissions could not be loaded.'}}}));
  await sleep(20);
  assert.equal(failedList.ids['app-message'].textContent,'Submissions could not be loaded.');
  assert.equal(failedList.ids['dir-body'].children.length,0);
  assert.equal(failedList.calls.length,1);
  const emptyList=boot(()=>({status:200,json:{items:[],total:0}}));
  await sleep(20);
  assert.equal(emptyList.ids['dir-empty'].textContent,'No submissions available.');
  assert.equal(emptyList.ids['dir-empty'].hidden,false);
  ok('directory loading, success, empty and error states');

  // The plot loader disables every control except Sign out and Instructions, then restores each one exactly.
  {
    const STATIC = ['parameter','parameter-toggle','unit-yes','unit-no','unit-select','remove-fails','remove-open','remove-start','remove-end','remove-add','remove-cancel','keep-open','keep-start','keep-end','keep-add','keep-cancel','notes','finalize-parameter','finalize'];
    const st = { statuses: {}, labels: {} };
    const hold = {};
    const routes = makeRoutes(st);
    const gated = (method, url, body) => /submissions\/\d+$/.test(url) && hold.gate ? hold.gate.then(() => routes(method, url, body)) : routes(method, url, body);
    const a = await bootOpen(gated);
    const dyn = () => { const out = []; for (const id of ['test-toggles','threshold-panel','parameter-options','period-list','keep-list','related-list']) a.get("collectControls($('" + id + "'),[])").forEach(c => out.push(c)); return out; };
    assert(dyn().length > 6, 'dynamic controls exist (tests, thresholds, plot parameters)');
    assert.equal(a.ids['plot-loading'].hidden, true);
    // a control that was already disabled stays disabled afterwards, and the others are enabled again
    a.ids['remove-open'].disabled = false; a.ids['keep-add'].disabled = true; a.ids.notes.disabled = false;
    const reviewParam = a.get('reviewedKey()');
    const dynBefore = dyn().map(c => [c, c.disabled]);
    dynBefore[0][0].disabled = true; dynBefore[0][1] = true;
    const staticBefore = STATIC.map(id => [id, a.ids[id].disabled]);
    // switching submission shows the loader with the new id and disables everything
    let release; hold.gate = new Promise(r => { release = r; });
    const pending = a.get("openSubmission('1770672364')");
    await sleep(10);
    assert.equal(a.ids['plot-loading'].hidden, false);
    assert.equal(a.ids['plot-loading-text'].textContent, 'Loading submission 1770672364');
    assert.equal(a.ids['plot-card'].attrs['aria-busy'], 'true');
    for (const id of STATIC) assert.equal(a.ids[id].disabled, true, id + ' disabled while loading');
    for (const [c] of dynBefore) assert.equal(c.disabled, true, 'dynamic control disabled while loading');
    assert.equal(a.ids['sign-out'].disabled, false);
    assert.equal(a.ids['instructions-toggle'].disabled, false);
    assert.equal(a.ids['app-message'].textContent, '');
    // double-click reset is ignored while loading
    a.get('handlePlotDoubleClick()');
    release(); await pending; await sleep(10);
    assert.equal(a.ids['plot-loading'].hidden, true);
    assert.equal(a.ids['plot-card'].attrs['aria-busy'], 'false');
    assert.equal(a.get('loadedSubmission'), '1770672364');
    hold.gate = null;
    // controls whose state the page recomputes (dropdowns, finalize) are right for the new submission
    assert.equal(a.ids.finalize.disabled, a.get("unreviewed('1770672364').length>0||isMultiSensor('1770672364')"));
    assert.equal(a.ids.notes.disabled, false);

    // restore is exact for a control that was not rebuilt: load again with the same submission data cached, disable one, run a gated reload through setLoading
    a.ids['remove-open'].disabled = true; a.ids.parameter.disabled = false; a.ids.finalize.disabled = true;
    const snap = STATIC.map(id => [id, a.ids[id].disabled]), snapDyn = dyn().map(c => [c, c.disabled]);
    a.get("setLoading(true,'Loading submission 1')");
    for (const id of STATIC) assert.equal(a.ids[id].disabled, true);
    assert.equal(a.ids['plot-loading-text'].textContent, 'Loading submission 1');
    a.get('setLoading(false)');
    for (const [id, was] of snap) assert.equal(a.ids[id].disabled, was, id + ' restored');
    for (const [c, was] of snapDyn) assert.equal(c.disabled, was, 'dynamic control restored');
    assert.equal(a.ids['plot-loading'].hidden, true);
    assert(staticBefore.length && reviewParam);
    ok('loader shows, disables every control, ignores plot input and restores exact states');

    // opening by URL: everything disabled while the submission loads
    let finish; const pend = new Promise(r => { finish = r; });
    const initial = boot((m, u, b) => /submissions\/\d+$/.test(u) ? pend : routes(m, u, b), { search: '?submission=1770678690' });
    await sleep(10);
    for (const id of STATIC) assert.equal(initial.ids[id].disabled, true, id + ' disabled during load');
    assert.equal(initial.ids['sign-out'].disabled, false);
    finish(routes('GET', '/logger-review/api/submissions/1770678690'));
    await sleep(50);
    assert.equal(initial.ids['plot-loading'].hidden, true);
    assert.equal(initial.ids.notes.disabled, false);

    // an error clears the loader, restores controls and shows the error message
    st.getError = 500;
    const failing = await bootOpen(routes, '1770678690').catch(e => e);
    assert.equal(failing.ids['plot-loading'].hidden, true);
    assert.equal(failing.ids['app-message'].textContent, 'Submission is too large.');
    st.getError = 0;
    ok('initial load disables controls, error clears the loader and shows the message');

    // overlapping loads: the loader stays up until the latest one finishes
    const gates = {};
    const overlap = boot((m, u, b) => { const x = u.match(/submissions\/(\d+)$/); if (x && m === 'GET') return new Promise(r => { gates[x[1]] = () => r(routes(m, u, b)); }); return routes(m, u, b); }, { search: '?submission=1770678690' });
    await sleep(20);
    assert.equal(overlap.ids['plot-loading-text'].textContent, 'Loading submission 1770678690');
    const second = overlap.get("openSubmission('1770672364')");
    await sleep(5);
    assert.equal(overlap.ids['plot-loading-text'].textContent, 'Loading submission 1770672364');
    gates['1770678690'](); await sleep(20);
    assert.equal(overlap.ids['plot-loading'].hidden, false, 'older load finishing does not clear the loader');
    assert.equal(overlap.ids.finalize.disabled, true);
    assert.equal(overlap.get('loadedSubmission'), null);
    gates['1770672364'](); await second; await sleep(20);
    assert.equal(overlap.ids['plot-loading'].hidden, true);
    assert.equal(overlap.get('loadedSubmission'), '1770672364');
    ok('overlapping loads keep the loader until the latest finishes');
  }

  // load the directory and open the first submission by clicking its row
  let state = { statuses: { '1770672364': 'finalized' }, labels: { '1770672364': 'Finalized' } };
  let app = await bootOpen(makeRoutes(state));
  assert.equal(app.get("$('submission').value"), '1770678690');
  assert(app.get('Object.keys(D.submissions)').includes('1770678690'));
  assert.equal(lineText(app), 'All parameters finalized. Finalize whole submission.');
  assert.equal(app.ids.finalize.disabled, false);
  ok('submission opened from the URL, payload loaded from API');

  // Directory: columns, default sort, status tiles, sorting, row click, back
  {
    const MIX = [
      { submissionId: '1770678690', estuaryName: 'Pajaro River', years: [2025, 2026], station: 2, sensorType: 'troll', status: 'finalized', statusLabel: 'Finalized', finalizedCount: 2, parameterCount: 2 },
      { submissionId: '1770672364', estuaryName: 'Pajaro River', years: [2024], station: 1, sensorType: 'ctd', status: 'not_started', statusLabel: 'Not started', finalizedCount: 0, parameterCount: 2, lastEdited: null },
      { submissionId: '1729879198', estuaryName: 'Carmel River', years: [2024], station: 3, sensorType: 'troll', status: 'rejected', statusLabel: 'Rejected', finalizedCount: 0, parameterCount: 2 },
      { submissionId: '1729879100', estuaryName: 'Carmel River', years: [2024], station: 3, sensorType: 'troll', status: 'in_progress', statusLabel: 'In progress' }];
    const d = boot(makeRoutes({ items: MIX })); await sleep(50);
    const ids = () => d.ids['dir-body'].children.map(r => r.dataset.id);
    const heads = () => d.ids['dir-head-row'].children.map(th => th.children[0].textContent);
    assert.deepEqual(heads(), ['Estuary', 'Year', 'Submission ID', 'Station', 'Sensor', 'Parameters', 'Progress', 'Status', 'Last edited', 'Action']);
    assert(!/status-filter|clear filters|id="dir-filter/i.test(html), 'no filter card');
    // default sort: estuary, then year, then submission id
    assert.deepEqual(ids(), ['1729879100', '1729879198', '1770672364', '1770678690']);
    const cells = r => r.children.map(td => td.textContent);
    const first = d.ids['dir-body'].children[3];
    assert.deepEqual([cells(first)[0], cells(first)[1], cells(first)[2], cells(first)[3], cells(first)[4]], ['Pajaro River', '2025, 2026', '1770678690', '2', 'troll']);
    assert.equal(first.children[7].children[0].textContent, 'Finalized'); assert.equal(first.children[6].children[0].children[1].textContent, '2 of 2 finalized');
    // chips: green with a dot when finalized, grey otherwise
    const chips = d.ids['dir-body'].children[0].children[5].children[0].children;
    assert.deepEqual(chips.map(c => [c.textContent, c.className]), [['Depth', 'chip done'], ['pH', 'chip']]);
    // tiles show counts, All is highlighted by default, and a click filters the table
    const tile = k => d.ids['dir-tiles'].children.find(t => t.dataset.status === k);
    assert.deepEqual(d.ids['dir-tiles'].children.map(t => [t.dataset.status, t.children[0].textContent, t.attrs['aria-pressed']]),
      [['all', '4', 'true'], ['not_started', '1', 'false'], ['in_progress', '1', 'false'], ['finalized', '1', 'false'], ['rejected', '1', 'false']]);
    tile('rejected').onclick();
    assert.deepEqual(ids(), ['1729879198']); assert.equal(tile('rejected').attrs['aria-pressed'], 'true'); assert.equal(tile('all').attrs['aria-pressed'], 'false');
    tile('not_started').onclick(); assert.deepEqual(ids(), ['1770672364']);
    tile('all').onclick(); assert.equal(ids().length, 4);
    // sortable headers: click sorts ascending, again descending
    const head = k => d.ids['dir-head-row'].children.find(th => th.children[0].dataset.column === k);
    head('id').children[0].onclick(); assert.deepEqual(ids(), ['1729879100', '1729879198', '1770672364', '1770678690']);
    head('id').children[0].onclick(); assert.deepEqual(ids(), ['1770678690', '1770672364', '1729879198', '1729879100']);
    assert.equal(head('id').attrs['aria-sort'], 'descending');
    head('status').children[0].onclick(); assert.deepEqual(ids().slice(0, 1), ['1770672364']);
    // the row itself is not clickable; only its Start review button opens the review
    const tr0 = d.ids['dir-body'].children.find(r => r.dataset.id === '1770672364');
    assert(!tr0.onclick && !tr0.onkeydown && tr0.tabIndex === undefined, 'row has no click or key handler');
    assert(!/\.dir-table tbody tr[^{]*\{[^}]*cursor:pointer/.test(html) && !/\.dir-table tbody tr:hover/.test(html), 'no row hover or pointer styling');
    assert.equal(d.ids.workspace.hidden, true);
    const btn = tr0.children[9].children[0];
    assert.equal(btn.textContent, 'Start review'); assert.equal(btn.className, 'start-review');
    // clicking Start review opens that submission in the review view and puts it in the URL
    btn.onclick(); await sleep(50);
    assert.equal(d.ids.directory.hidden, true); assert.equal(d.ids.workspace.hidden, false);
    assert.equal(d.get('loadedSubmission'), '1770672364'); assert.deepEqual(d.pushes, ['/logger-review?submission=1770672364']);
    assert(d.calls.some(c => c.url.endsWith('/submissions/1770672364')));
    // there are no Estuary, Year or Submission ID dropdowns any more, and Parameter stays
    for (const id of ['site', 'year', 'site-year-row', 'submission-field']) assert(!(id in d.ids), id + ' removed');
    assert.equal(d.ids.submission.tagName, 'INPUT'); assert('parameter' in d.ids);
    // Back to submissions returns to the directory and reloads it
    const loads = d.calls.filter(c => c.url.endsWith('/my-submissions')).length;
    await d.ids['back-to-directory'].onclick(); await sleep(30);
    assert.equal(d.ids.directory.hidden, false); assert.equal(d.ids.workspace.hidden, true); assert.equal(d.get('loadedSubmission'), null);
    assert.equal(d.calls.filter(c => c.url.endsWith('/my-submissions')).length, loads + 1);
    assert.deepEqual(d.pushes, ['/logger-review?submission=1770672364', '/logger-review']);
    // a refresh on ?submission=<id> opens the review view directly
    const r = boot(makeRoutes({}), { search: '?submission=1770678690' }); await sleep(50);
    assert.equal(r.ids.workspace.hidden, false); assert.equal(r.ids.directory.hidden, true); assert.equal(r.get('loadedSubmission'), '1770678690');
    ok('directory: columns, default sort, tiles filter, sorting, Start review opens review, back returns');
  }

  // Parameter select and Finalize/Undo this parameter: the submission button waits for every parameter, state is saved with the draft
  state = { review: emptyReview }; app = await bootOpen(makeRoutes(state));
  const fpBtn = () => app.ids['finalize-parameter'];
  const hintOf = n => 'Finalize each parameter first: ' + n.join(', ') + '.';
  const wrap = () => app.ids['finalize-wrap'];
  const pick = key => { app.ids.parameter.value = key; app.ids.parameter.onchange(); };
  const optTexts = () => app.ids.parameter.options.map(o => o.text);
  const optStates = () => app.ids.parameter.options.map(o => { assert(/\bis-(done|pending)\b/.test(o.className)); return o.className.includes('is-done'); });
  const panel = () => app.ids.parameter.children[1];
  const trig = () => app.ids.parameter.children[0];
  const names = app.get("Object.values(D.submissions['1770678690'].series).map(s=>s.title)");
  assert.equal(app.ids.parameter.tagName, 'DIV'); assert.equal(typeof app.ids.parameter.add, 'function');
  assert.deepEqual(app.ids.parameter.options.map(o => o.value), FIRST_KEYS);
  assert.deepEqual(optTexts(), names);
  assert.deepEqual(optStates(), names.map(() => false)); assert(app.ids.parameter.options.every(o => o.className === 'is-pending' && o.ariaLabel.endsWith(', not finalized')));
  assert(trig().className.includes('is-pending') && !trig().className.includes('is-done'));
  assert.equal(trig().attrs['aria-label'], names[0] + ', not finalized');
  assert.equal(app.ids.parameter.value, FIRST_KEYS[0]);
  assert(!html.includes('id="reviewed"') && !/>Reviewed</.test(html), 'no Reviewed checkbox');
  assert(/<button id="finalize-parameter" type="button" hidden>Finalize parameter<\/button>/.test(html));
  assert(/<button id="finalize" type="button">Finalize whole submission<\/button>/.test(html));
  assert(!/id="finalize-qa"|id="reject"|another QA<\/button>/.test(html), 'no needs another QA button');
  assert(app.ids['finalize-qa'] === undefined && app.ids.reject === undefined);
  assert(/<button id="reject-open" type="button">Reject whole submission<\/button>/.test(html));
  // chips are gone; the parameter button lives in the Review panel directly before Finalize whole submission
  assert(!html.includes('parameter-chips') && !/class="chips?"/.test(html) && app.ids['parameter-chips'] === undefined, 'no parameter chips');
  const reviewHtml = html.slice(html.indexOf('<aside id="review"'));
  assert(!html.slice(0, html.indexOf('<aside id="review"')).includes('id="finalize-parameter"'), 'not in the left panel');
  assert(/id="finalize-parameter"[^>]*>Finalize parameter<\/button>\s*<span id="finalize-wrap"[^>]*><button id="finalize"/.test(reviewHtml), 'the parameter button sits right before Finalize whole submission');
  assert.equal(fpBtn().hidden, false); assert.equal(fpBtn().textContent, 'Finalize ' + names[0]);
  // the disabled submission button carries the hover and accessible text; no visible message line for it
  assert.equal(lineText(app), 'Next parameter to review: ' + names[1], 'fresh submission shows the progress line on open');
  assert.equal(app.ids['review-message'].hidden, false);
  assert.equal(wrap().title, hintOf(names));
  assert.equal(wrap().attrs['aria-describedby'], 'finalize-hint'); assert.equal(wrap().attrs.tabindex, '0');
  assert.equal(app.ids['finalize-hint'].textContent, hintOf(names));
  assert(/class="finalize-wrap"/.test(html) && /\.finalize-wrap\[data-hint\]:focus-visible::after/.test(html), 'keyboard focus shows the text');
  assert.equal(app.ids.finalize.disabled, true);
  for (const [i, key] of FIRST_KEYS.entries()) {
    pick(key);
    assert.equal(app.ids.parameter.value, key);
    assert.equal(fpBtn().textContent, 'Finalize ' + names[i], 'the button follows the selected parameter');
    fpBtn().onclick(); await sleep(20);
    assert.equal(app.ids.parameter.value, key, 'selection survives the label update');
    assert.equal(fpBtn().textContent, 'Reopen ' + names[i]);
    assert.deepEqual(optTexts(), names);
    assert.deepEqual(optStates(), names.map((n, j) => j <= i));
    assert.equal(trig().className.includes('is-done'), true, 'trigger is green for the finalized selection');
    const left = names.slice(i + 1);
    assert.equal(app.ids.finalize.disabled, left.length > 0);
    assert(!app.ids['review-message'].textContent.includes('Finalize each parameter first'), 'the hint is never in the message line');
    assert.equal(wrap().title, left.length ? hintOf(left) : '');
    assert.equal(app.ids['finalize-hint'].textContent, left.length ? hintOf(left) : '');
    assert.equal(wrap().attrs['aria-describedby'], left.length ? 'finalize-hint' : undefined);
    assert.equal(wrap().attrs.tabindex, left.length ? '0' : undefined);
  }
  assert.deepEqual(puts(app).at(-1).body.reviewedParameters, FIRST_KEYS);
  assert.equal(puts(app).length, names.length);
  pick(FIRST_KEYS[2]); assert.equal(app.get('reviewedKey()'), FIRST_KEYS[2]);
  // Undo removes the key and saves, sends no unit-change request, and never touches the submission decision
  const putsBefore = puts(app).length, callsBefore = app.calls.length;
  pick(FIRST_KEYS[0]); assert.equal(fpBtn().textContent, 'Reopen ' + names[0]); assert.equal(fpBtn().attrs['aria-label'], undefined);
  assert.equal(panel().children[0].attrs['aria-label'], names[0] + ', finalized');
  fpBtn().onclick(); await sleep(20);
  assert(!app.calls.slice(callsBefore).some(c => /unit-change/.test(c.url)), 'Undo sends no unit-change request');
  assert.equal(puts(app).length, putsBefore + 1); assert(!('status' in puts(app).at(-1).body) || puts(app).at(-1).body.status === 'draft');
  assert(panel().children[0].className.includes('is-pending') && trig().className.includes('is-pending'), 'back to yellow');
  assert.equal(fpBtn().attrs['aria-label'], undefined);
  assert.deepEqual(puts(app).at(-1).body.reviewedParameters, FIRST_KEYS.slice(1));
  assert.equal(fpBtn().textContent, 'Finalize ' + names[0]);
  assert.equal(optTexts()[0], names[0]);
  assert(!optTexts().some(t => t.includes('\u2713')), 'no check mark suffix');
  assert.equal(app.ids.finalize.disabled, true);
  assert.equal(wrap().title, hintOf([names[0]]));
  assert.equal(lineText(app), 'Next parameter to review: ' + names[0]); assert(!lineText(app).includes('Draft saved'));
  // reopening the submission restores the saved state
  state = { review: { ...emptyReview, exists: true, reviewedParameters: FIRST_KEYS.slice(0, 1) } }; app = await bootOpen(makeRoutes(state));
  assert.deepEqual(optTexts(), names);
  assert.deepEqual(optStates(), names.map((n, j) => j === 0));
  assert(trig().className.includes('is-done'));
  assert.equal(fpBtn().textContent, 'Reopen ' + names[0]);
  assert.equal(wrap().title, hintOf(names.slice(1)));
  pick(FIRST_KEYS[1]); assert.equal(fpBtn().textContent, 'Finalize ' + names[1]);
  assert(trig().className.includes('is-pending'), 'trigger follows the selected parameter');
  assert.equal(app.ids.finalize.disabled, true);
  ok('Finalize/Reopen buttons named after the parameter (in the Review panel), select and hover text gate Finalize whole submission, save with the draft and restore');

  // server refusal is shown as the message
  state = { review: reviewedReview, postError: { status: 409, json: { error: { code: 'parameters_not_reviewed', message: 'Review every parameter before finalizing: Salinity.' } } } };
  app = await bootOpen(makeRoutes(state));
  app.ids.finalize.onclick(); await sleep(30);
  assert.equal(app.ids['review-message'].textContent, 'Review every parameter before finalizing: Salinity.');
  ok('parameters_not_reviewed from the server is shown');

  state = { statuses: { '1770672364': 'finalized' }, labels: { '1770672364': 'Finalized' } };
  app = await bootOpen(makeRoutes(state));
  // notes debounce, then thresholds in the body
  app.ids.notes.value = 'a'; app.ids.notes.oninput(); app.ids.notes.value = 'ab'; app.ids.notes.oninput();
  assert.equal(puts(app).length, 0);
  await sleep(750);
  assert.equal(puts(app).length, 1);
  const body = puts(app)[0].body;
  assert.equal(body.notes, 'ab');
  assert.deepEqual(body.reviewedParameters, FIRST_KEYS);
  const keys = app.get("Object.keys(D.submissions['1770678690'].series)");
  assert.deepEqual(Object.keys(body.thresholds).sort(), [...keys].sort());
  assert.equal(lineText(app), 'All parameters finalized. Finalize whole submission.');
  assert.equal(app.ids.submission.value, '1770678690');
  ok('notes save is debounced, body carries thresholds, status message');

  // immediate save on remove fails
  app.ids['remove-fails'].checked = true; app.ids['remove-fails'].onchange(); await sleep(20);
  assert.equal(puts(app).length, 2); assert.equal(puts(app)[1].body.removeFails, true);
  // period via the typed inputs and the Remove selected period button
  const stamps0 = app.get('allStamps()'), p0 = stamps0[0].slice(0, 16) + ':00', p1 = stamps0[stamps0.length - 1].slice(0, 16) + ':00';
  app.ids['remove-open'].onclick();
  assert.equal(app.ids['remove-start'].value, p0.slice(0, 16)); assert.equal(app.ids['remove-end'].value, app.get('periodRange().max'));
  app.ids['remove-add'].onclick(); await sleep(20);
  assert.equal(app.ids['remove-start'].value, ''); assert.equal(app.ids['remove-end'].value, ''); assert.equal(app.ids['remove-form'].hidden, true);
  assert.equal(puts(app).length, 3);
  assert.deepEqual(JSON.parse(JSON.stringify(puts(app)[2].body.removedPeriods)), [{ start: p0, end: p1 }]);
  // removals that cover every parameter reopen every finalized parameter
  assert.deepEqual(puts(app)[1].body.reviewedParameters, []); assert.deepEqual(puts(app)[2].body.reviewedParameters, []);
  ok('immediate saves for remove fails and periods');
  app.get(`readReview(loadedSubmission).reviewedParameters = ${JSON.stringify(FIRST_KEYS)}; buildParameterSelect(); renderReviewed(); setReviewBusy(false);`);

  // threshold edit and reset
  const firstKey = keys[0];
  app.get(`thresholds['1770678690|${firstKey}'].range.fail_max = 123; saveThresholds(false);`);
  await sleep(750);
  assert.equal(puts(app).length, 4); assert.equal(puts(app)[3].body.thresholds[firstKey].range.fail_max, 123);
  // changing a finalized parameter's thresholds reopens that parameter only, so it must be finalized again
  const edited = app.get('reviewedKey()');
  assert(!puts(app)[3].body.reviewedParameters.includes(edited), 'the edited parameter was reopened');
  assert.equal(puts(app)[3].body.reviewedParameters.length, keys.length - 1);
  assert.equal(app.ids.finalize.disabled, true);
  assert(app.ids['finalize-parameter'].textContent.startsWith('Finalize '));
  app.ids['finalize-parameter'].onclick(); await sleep(20);
  assert.equal(puts(app).length, 5); assert.equal(puts(app)[4].body.reviewedParameters.length, keys.length);
  assert.equal(app.ids.finalize.disabled, false);
  ok('threshold edits are saved and reopen the edited finalized parameter');

  // decision flow, no second PUT because nothing pending
  app.ids.finalize.onclick(); await sleep(30);
  assert.equal(posts(app).length, 1); assert.deepEqual(posts(app)[0].body, { decision: 'finalized' });
  assert(/^Submission finalized\. .* PT$/.test(app.ids['review-message'].textContent), app.ids['review-message'].textContent);
  assert.equal(app.ids.submission.value, '1770678690');
  ok('finalize posts the decision and shows the status');

  // edit after finalize returns to draft
  app.ids.notes.value = 'abc'; app.ids.notes.oninput(); await sleep(750);
  assert.equal(lineText(app), 'All parameters finalized. Finalize whole submission.');
  assert.equal(app.ids.submission.value, '1770678690');
  ok('editing returns to draft');

  // first decision with no saved review sends a draft first
  state = {}; app = await bootOpen(makeRoutes(state));
  app.ids.finalize.onclick(); await sleep(60);
  assert.equal(puts(app).length, 1); assert.equal(posts(app).length, 1);
  assert.deepEqual(posts(app)[0].body, { decision: 'finalized' });
  assert(/^Submission finalized\. /.test(app.ids['review-message'].textContent));
  ok('first decision saves the draft then decides');

  // 409 message shown
  state = { review: { ...reviewedReview, exists: true, status: 'needs_another_qa', decidedAt: '2026-11-11T20:00:00Z' },
            postError: { status: 409, json: { error: { code: 'same_reviewer', message: 'A different reviewer must finalize a submission that needs another QA.' } } } };
  app = await bootOpen(makeRoutes(state));
  assert(/^Submission finalized\. Needs another QA\./.test(app.ids['review-message'].textContent));
  app.ids.finalize.onclick(); await sleep(30);
  assert.equal(puts(app).length, 0);
  assert.equal(app.ids['review-message'].textContent, 'A different reviewer must finalize a submission that needs another QA.');
  assert(app.ids['review-message'].classes.has('error'));
  ok('second reviewer conflict shown, no extra save');

  // reopen one parameter after the whole submission was finalized: it works from any selected parameter
  state = { review: { ...reviewedReview, exists: true, status: 'finalized', decidedAt: '2026-11-11T20:00:00Z' } };
  app = await bootOpen(makeRoutes(state));
  const rn = app.get("Object.values(D.submissions['1770678690'].series).map(s=>s.title)");
  assert(/^Submission finalized\. /.test(app.ids['review-message'].textContent));
  assert.equal(app.ids.finalize.disabled, false);
  assert.equal(app.ids['finalize-parameter'].hidden, false); assert.equal(app.ids['finalize-parameter'].textContent, 'Reopen ' + rn[0]);
  app.ids.parameter.value = FIRST_KEYS[1]; app.ids.parameter.onchange();
  assert.equal(app.ids['finalize-parameter'].textContent, 'Reopen ' + rn[1], 'the button follows the selected parameter');
  app.ids['finalize-parameter'].onclick(); await sleep(20);
  assert.equal(puts(app).length, 1);
  assert.deepEqual(puts(app)[0].body.reviewedParameters, FIRST_KEYS.filter(k => k !== FIRST_KEYS[1]));
  assert.equal(app.ids['finalize-parameter'].textContent, 'Finalize ' + rn[1]);
  assert.equal(lineText(app), 'Next parameter to review: ' + rn[1], 'the finalized status is gone and the reopened parameter is next');
  assert.equal(app.ids.finalize.disabled, true);
  assert(!posts(app).length, 'reopening a parameter never posts a decision');
  app.ids['finalize-parameter'].onclick(); await sleep(20);
  assert.deepEqual([...puts(app)[1].body.reviewedParameters].sort(), [...FIRST_KEYS].sort());
  assert.equal(app.ids.finalize.disabled, false);
  ok('a finalized parameter can be reopened and finalized again, also after the whole submission was finalized');

  // save failure
  state = { putError: true }; app = await bootOpen(makeRoutes(state));
  app.ids['remove-fails'].checked = true; app.ids['remove-fails'].onchange(); await sleep(30);
  assert.equal(app.ids['review-message'].textContent, 'Not saved. Database error.');
  assert(app.ids['review-message'].classes.has('error'));
  ok('failed save shows an error');

  // progress line: the next unfinalized parameter after the selected one, wrapping, clickable
  {
    const st = { review: { ...emptyReview, exists: true, reviewedParameters: [FIRST_KEYS[0]] } };
    const a = await bootOpen(makeRoutes(st));
    const nm = a.get("Object.values(D.submissions['1770678690'].series).map(s=>s.title)");
    assert(nm.length >= 3);
    const box = () => a.ids['review-message'], line = () => lineText(a);
    const pk = key => { a.ids.parameter.value = key; a.ids.parameter.onchange(); };
    const save = async text => { a.ids.notes.value = text; a.ids.notes.oninput(); await sleep(750); };
    assert.equal(line(), 'Next parameter to review: ' + nm[1], 'on open');
    await save('x');
    assert.equal(puts(a).length, 1);
    assert.equal(line(), 'Next parameter to review: ' + nm[1]);
    assert(!line().includes('Draft saved'));
    // after the selected one, wrapping around
    pk(FIRST_KEYS[nm.length - 1]);
    assert.equal(line(), 'Next parameter to review: ' + nm[1], 'wraps past the finalized first parameter');
    pk(FIRST_KEYS[1]);
    assert.equal(line(), 'Next parameter to review: ' + nm[2], 'next after the selected one');
    // the name is a link-styled button that selects it
    const link = box().children[0];
    assert.equal(link.tagName, 'BUTTON'); assert(link.className.includes('text-button'));
    link.onclick();
    assert.equal(a.ids.parameter.value, FIRST_KEYS[2]); assert.equal(a.get('reviewedKey()'), FIRST_KEYS[2]);
    assert.equal(a.ids.parameter.children[0].textContent, nm[2]);
    assert.equal(line(), 'Next parameter to review: ' + nm[1], 'line follows the new selection');
    // Finalize updates it at once, errors override it, the next good save restores it
    a.ids['finalize-parameter'].onclick(); await sleep(20);
    assert.equal(line(), 'Next parameter to review: ' + nm[1]);
    st.putError = true; await save('y');
    assert.equal(line(), 'Not saved. Database error.'); assert(box().classes.has('error'));
    assert.equal(box().children.length, 0);
    st.putError = false; await save('z');
    assert.equal(line(), 'Next parameter to review: ' + nm[1]); assert(!box().classes.has('error'));
    // every parameter finalized
    for (const key of FIRST_KEYS) { pk(key); if (!a.ids['finalize-parameter'].textContent.startsWith('Reopen')) { a.ids['finalize-parameter'].onclick(); await sleep(20); } }
    assert.equal(line(), 'All parameters finalized. Finalize whole submission.'); assert.equal(box().children.length, 0);
    // Undo names the parameter again, even when it is the only one left
    pk(FIRST_KEYS[1]); a.ids['finalize-parameter'].onclick(); await sleep(20);
    assert.equal(line(), 'Next parameter to review: ' + nm[1]);
    // submission change and reopen
    a.ids['finalize-parameter'].onclick(); await sleep(20);
    assert.equal(line(), 'All parameters finalized. Finalize whole submission.');
    assert(!/(–|—)/.test(line()));
    // finalized submission keeps its message
    a.ids.finalize.onclick(); await sleep(30);
    assert(/^Submission finalized\. .* PT$/.test(line()), line());
    pk(FIRST_KEYS[0]);
    assert(/^Submission finalized\. .* PT$/.test(line()), 'still finalized after a parameter change');
  }
  ok('progress line names the next parameter, link selects it, errors override, all-finalized and finalized texts');

  // too large
  state = { getError: 413 }; app = await bootOpen(makeRoutes(state));
  assert.equal(app.ids['app-message'].textContent, 'Submission is too large.');
  assert.equal(app.ids.finalize.disabled, true);
  ok('413 shows the message and disables review buttons');

  // saved thresholds restored
  const p = payload('1770678690'); const k = Object.keys(p.series)[0];
  const saved = JSON.parse(JSON.stringify(p.series[k].defaults)); saved.range.fail_max = 77;
  state = { review: { ...emptyReview, exists: true, notes: 'hello', removeFails: true, thresholds: { [k]: saved } } };
  app = await bootOpen(makeRoutes(state));
  assert.equal(app.get(`thresholdsFor('${k}').range.fail_max`), 77);
  assert.equal(app.ids.notes.value, 'hello'); assert.equal(app.ids['remove-fails'].checked, true);
  ok('saved thresholds, notes and switches are restored');
  // hover: timestamp plus one line per plotted parameter, nothing else
  state = { review: { ...emptyReview, exists: true, removedPeriods: [{ start: p.series[k].timestamps[1], end: p.series[k].timestamps[1] }] } };
  app = await bootOpen(makeRoutes(state));
  const spec = JSON.parse(JSON.stringify(app.get('(() => { const sp = plotSpec(plottedEntries()); return {traces: sp.traces.map(t => ({text: t.text, hovertemplate: t.hovertemplate, uid: t.uid, hovermode: null, x: t.x})), layout: {hovermode: sp.layout.hovermode}}; })()')));
  assert.equal(spec.layout.hovermode, 'closest');
  const entries = app.get('plottedEntries().map(([id,s])=>[s.label,s.unit,s.timestamps[0],s.zones[0],s.x[0]])');
  const first = spec.traces[0];
  assert.equal(first.hovertemplate, '%{text}<extra></extra>');
  const lines = first.text[0].split('<br>');
  assert(/^[A-Z][a-z]{2} \d{1,2}, \d{4} \d{2}:\d{2}( \d{2})? (PDT|PST|UTC)$/.test(lines[0]), lines[0]);
  assert(lines.length >= 2 && lines.slice(1).every(l => /^.+: -?[\d.e+-]+ .+$/.test(l)), first.text[0]);
  assert(!/Range|Spike|Object ID|Overall|Pass/.test(first.text.join(' ')));
  for (const t of spec.traces) assert.equal(t.hovertemplate, '%{text}<extra></extra>');
  // the removed reading (second timestamp of the first series) is left out of its own line
  const removedLine = first.text[1].split('<br>').slice(1).filter(l => l.startsWith(entries[0][0] + ':'));
  assert.equal(removedLine.length, 0);
  ok('hover shows only the timestamp and plotted values, removed readings omitted');
  // the Parameter select is the single parameter under review; the plot picker only adds overlays
  state = {}; app = await bootOpen(makeRoutes(state));
  assert(!/test-options|test-label|round-check|radiogroup|testChoice/.test(html));
  const pkeys = FIRST_KEYS, k0 = pkeys[0], k1 = pkeys[1], k2 = pkeys[2];
  assert(pkeys.length >= 3);
  // the toggles default to unchecked, so this helper turns every test on to see which series would get markers
  const traces = () => JSON.parse(JSON.stringify(app.get('shownTests={range:true,spike:true,roc:true,flatline:true};plotSpec(plottedEntries()).traces.map(t=>({uid:t.uid,visible:t.visible,showlegend:t.showlegend}))')));
  const serKey = param => app.get(`Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='${param}')[0]`);
  const plotted = () => app.get('plottedEntries().map(([id])=>id)');
  const plotChecks = () => app.ids['parameter-options'].children.map(l => l.children[0]);
  const plotNames = () => app.ids['parameter-options'].children.map(l => l.children[1].textContent);
  const toggle = key => { const c = plotChecks().find(x => x.value === key); c.checked = !c.checked; c.onchange(); };
  // defaults: first series under review and the only one plotted, thresholds shown for it
  assert.equal(app.ids.parameter.value, k0);
  assert.deepEqual(plotted(), [k0]);
  assert.equal(app.ids['parameter-picker'].hidden, false);
  assert(/<label id="parameter-label" for="parameter-toggle">Plot parameters<\/label>/.test(html));
  assert(html.indexOf('id="parameter-picker"') > html.indexOf('id="plot-title"') && html.indexOf('id="parameter-picker"') < html.indexOf('id="plot"'), 'plot picker sits in the plot header');
  assert.deepEqual(plotNames(), names);
  assert.deepEqual(plotChecks().map(c => c.checked), pkeys.map(k => k === k0));
  assert.deepEqual(plotChecks().map(c => c.disabled), pkeys.map(k => k === k0));
  assert.equal(app.ids['parameter-toggle'].textContent, names[0]);
  assert.equal(app.ids['threshold-wrap'].hidden, false);
  assert.equal(app.ids['threshold-panel'].children.length, 1);
  const markers = () => traces().filter(t => !t.uid.endsWith('|readings'));
  const vis = () => [...new Set(markers().filter(t => t.visible).map(t => t.uid.split('|').slice(0,-2).join('|')))];
  const legend = () => [...new Set(markers().filter(t => t.showlegend).map(t => t.uid.split('|').slice(0,-2).join('|')))];
  assert.deepEqual(vis(), [k0]);
  assert.equal(app.get('Object.keys(reviewChoice).length'), 0);
  // an overlay is plotted with its own line but has no test markers
  toggle(k1);
  assert.deepEqual(plotted(), [k0, k1]);
  assert.deepEqual(traces().filter(t => t.uid.endsWith('|readings')).map(t => t.uid), [k0 + '|readings', k1 + '|readings']);
  assert.deepEqual(vis(), [k0]); assert.deepEqual(legend(), [k0]);
  assert.equal(app.ids['parameter-toggle'].textContent, names[0] + ', ' + names[1]);
  const table = () => app.ids['threshold-panel'].children[0];
  assert.equal(app.ids['threshold-panel'].children.length, 1);
  // compact threshold table: heading row is only the title, short row labels
  assert.equal(table().children[0].children[0].textContent, 'Thresholds');
  assert.equal(table().children[0].children.length, 1, 'no unit select in the Thresholds heading');
  assert.deepEqual(table().children[1].children[1].children.map(r => r.children[0].textContent), ['Range min', 'Range max', 'Spike', 'ROC (SD)', 'Min jump', 'Flatline (n)']);
  assert.equal(table().children[2].children[0].textContent, 'Reset thresholds');
  assert(!/Threshold table|Rate of change \(SD\)|Flatline \(repeats\)/.test(html.replace(/<style>[\s\S]*?<\/style>/, '')));
  assert(!/id="(site|year)"|site-year-row|submission-field/.test(html) && /<input id="submission" type="hidden">/.test(html) && /<button id="back-to-directory"/.test(html), 'no Estuary, Year or Submission ID dropdowns, Back to submissions button');
  assert(/@media \(max-width:600px\) \{ \.row2 \{ grid-template-columns:minmax\(0,1fr\)/.test(html), 'rows collapse at phone width');
  assert(/\.row2 \{ display:grid; grid-template-columns:minmax\(0,1fr\) minmax\(0,1fr\);[^}]*min-width:0/.test(html) && /\.threshold-table \{ width:100%;[^}]*table-layout:fixed/.test(html) && /select,input,textarea \{ width:100%; max-width:100%; min-width:0/.test(html), 'left panel grid, table and fields cannot overflow the panel');
  // changing the parameter under review keeps the overlay, moves markers, table and the locked checkbox
  const def = (k, f) => app.get(`seriesById('${k}').defaults.range.${f}`);
  app.get(`thresholdsFor('${k0}').range.fail_max = 111; thresholdsFor('${k1}').range.fail_max = 222;`);
  toggle(k2);
  pick(k1);
  assert.deepEqual(plotted(), [k1, k2]);   // the old parameter under review leaves the plot, chosen overlays stay
  assert.deepEqual(vis(), [k1]); assert.deepEqual(legend(), [k1]);
  assert.deepEqual(plotChecks().map(c => c.disabled), pkeys.map(k => k === k1));
  assert.deepEqual(plotChecks().map(c => c.checked), pkeys.map(k => k === k1 || k === k2));
  pick(k0);
  assert.deepEqual(plotted(), [k0, k1, k2]); assert.deepEqual(vis(), [k0]);
  toggle(k2);
  // edit survives switching, reset only the parameter under review
  assert.equal(app.get(`thresholdsFor('${k0}').range.fail_max`), 111);
  const resetBtn = table().children[2].children[0];
  resetBtn.onclick(); await sleep(750);
  assert.equal(app.get(`thresholdsFor('${k0}').range.fail_max`), def(k0, 'fail_max'));
  assert.equal(app.get(`thresholdsFor('${k1}').range.fail_max`), 222);
  assert.equal(puts(app).pop().body.thresholds[k1].range.fail_max, 222);
  // unit question in the Review panel: the choice is only recorded; thresholds, flags, axis and messages do not change
  {
    const kp = serKey('pressure');
    pick(kp);
    const ps = JSON.parse(JSON.stringify(app.get(`seriesById('${kp}')`)));
    assert(!('defaults_by_unit' in ps));
    const select = () => app.ids['unit-select'];
    const answer = yes => { app.ids['unit-yes'].checked = yes; app.ids['unit-no'].checked = !yes; (yes ? app.ids['unit-yes'] : app.ids['unit-no']).onchange(); };
    const reviewHtml = html.slice(html.indexOf('<aside id="review"'));
    assert(/Do you want to update the unit\?/.test(reviewHtml) && !html.slice(0, html.indexOf('<aside id="review"')).includes('id="unit-select"'), 'the question is in the Review panel');
    assert(/type="radio" name="update-unit" value="no" checked>/.test(reviewHtml) && /type="radio" name="update-unit" value="yes">/.test(reviewHtml), 'Yes / No radios, No by default');
    assert(!/defaultsFor|defaults_by_unit|No conversion/.test(html), 'the page has no unit conversion');
    assert.equal(app.ids['unit-question'].hidden, false);
    assert.equal(app.ids['unit-no'].checked, true); assert.equal(app.ids['unit-yes'].checked, false);
    assert.equal(app.ids['unit-field'].hidden, true, 'select hidden while the answer is No');
    answer(true);
    assert.equal(app.ids['unit-field'].hidden, false);
    assert.equal(app.ids['unit-yes'].checked, true);
    assert.equal(app.get(`unitFor('${kp}')`), 'cmH2O', 'answering Yes alone changes nothing');
    assert.deepEqual(select().options.map(o => o.value), ps.unit_choices);
    assert.equal(select().options[0].text, 'cmH2O (recorded)'); assert.equal(select().value, 'cmH2O');
    const fails = () => app.get(`(() => { const s = seriesById('${kp}'); const f = QC.run({...s, x: Float64Array.from(s.x, v => v === null ? NaN : v)}, thresholdsFor('${kp}')); return Array.from(QC.worst(f)).filter(v => v === 4).length; })()`);
    const axisTitles = () => Object.entries(JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).layout')))).filter(([n, v]) => /^yaxis/.test(n)).map(([, v]) => v.title.text);
    const hover = () => JSON.stringify(app.get('plotSpec(plottedEntries()).traces.map(t => [t.text, t.hovertemplate])'));
    const firstValue = () => table().children[1].children[1].children[0].children[1].children[0].value;
    app.ids['app-message'].textContent = '';
    assert.equal(fails(), 44);
    app.get(`thresholdsFor('${kp}').range.fail_max = 1500`);   // a reviewer edit
    const edited = JSON.parse(JSON.stringify(app.get(`thresholdsFor('${kp}')`)));
    const failsBefore = fails(), hoverBefore = hover(), valueBefore = firstValue();
    select().value = 'kPa'; select().onchange(); await sleep(30);
    assert.deepEqual(app.get(`thresholdsFor('${kp}')`), edited, 'the edit survives the unit choice');
    assert.equal(app.get(`thresholdsFor('${kp}').range.fail_min`), ps.defaults.range.fail_min, 'no converted numbers');
    assert.equal(fails(), failsBefore);
    assert(axisTitles().includes('raw_pressure (cmH2O)'), 'axis keeps the recorded unit');
    assert.equal(hover(), hoverBefore);
    assert.equal(firstValue(), valueBefore);
    assert.equal(app.ids['app-message'].textContent, '');
    const last = () => puts(app).at(-1).body.thresholds;
    assert.equal(last()[kp].unit, 'kPa'); assert.deepEqual(last()[kp].range, edited.range);
    assert(!('unit' in last()[Object.keys(last()).find(k => k !== kp)]));
    assert.equal(app.get(`unitFor('${kp}')`), 'kPa'); assert.equal(select().value, 'kPa');
    // a unit with no known conversion changes nothing either
    select().value = 'bar'; select().onchange(); await sleep(30);
    assert.equal(app.ids['app-message'].textContent, '');
    assert.deepEqual(app.get(`thresholdsFor('${kp}')`), edited); assert.equal(fails(), failsBefore);
    assert.equal(last()[kp].unit, 'bar');
    // Reset thresholds restores the recorded-unit defaults and keeps the choice
    table().children[2].children[0].onclick(); await sleep(30);
    assert.deepEqual(app.get(`thresholdsFor('${kp}')`), ps.defaults);
    assert.equal(last()[kp].unit, 'bar');
    // No clears the choice, nothing else changes
    app.ids['app-message'].textContent = '';
    answer(false); await sleep(30);
    assert.equal(app.ids['unit-field'].hidden, true); assert.equal(app.ids['unit-no'].checked, true);
    assert.equal(app.get(`unitFor('${kp}')`), 'cmH2O');
    assert.deepEqual(app.get(`thresholdsFor('${kp}')`), ps.defaults); assert.equal(fails(), 44);
    assert(!('unit' in last()[kp]));
    assert(axisTitles().includes('raw_pressure (cmH2O)'));
    assert.equal(app.ids['app-message'].textContent, '');
    // Yes again keeps the recorded unit until one is chosen; the answer is remembered per parameter
    answer(true); assert.equal(select().value, 'cmH2O');
    pick(serKey('h2otemp')); assert.equal(app.ids['unit-no'].checked, true); assert.equal(app.ids['unit-field'].hidden, true);
    pick(kp); assert.equal(app.ids['unit-yes'].checked, true); assert.equal(app.ids['unit-field'].hidden, false);
    answer(false);
    // reopening restores the saved unit with the default thresholds, and a saved edit on top
    state = { review: { ...emptyReview, exists: true, thresholds: { [kp]: { unit: 'mbar' } } } };
    app = await bootOpen(makeRoutes(state));
    assert.equal(app.get(`unitFor('${kp}')`), 'mbar');
    assert.deepEqual(app.get(`thresholdsFor('${kp}')`), ps.defaults);
    state = { review: { ...emptyReview, exists: true, thresholds: { [kp]: { unit: 'mbar', range: { fail_max: 1500 } } } } };
    app = await bootOpen(makeRoutes(state));
    assert.equal(app.get(`thresholdsFor('${kp}').range.fail_max`), 1500);
    assert.equal(app.get(`thresholdsFor('${kp}').range.fail_min`), ps.defaults.range.fail_min);
    pick(kp);
    assert.equal(app.ids['unit-yes'].checked, true, 'a saved non-recorded unit opens with Yes');
    assert.equal(app.ids['unit-no'].checked, false);
    assert.equal(app.ids['unit-field'].hidden, false);
    assert.equal(select().value, 'mbar');
    assert(axisTitles().includes('raw_pressure (cmH2O)'));
    // a recorded unit that is not in the options is still offered
    const odd = JSON.parse(JSON.stringify(payload('1770678690')));
    Object.values(odd.series).forEach(s => { s.unit_choices = ['dbar']; });
    const oddApp = await bootOpen((m, u, b) => (m === 'GET' && /submissions\/\d+$/.test(u)) ? { status: 200, json: { submission: odd, review: reviewedReview } } : makeRoutes({})(m, u, b));
    oddApp.ids.parameter.value = oddApp.get("Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='pressure')[0]"); oddApp.ids.parameter.onchange();
    assert.deepEqual(oddApp.ids['unit-select'].options.map(o => o.value), ['dbar', 'cmH2O']);
    assert.equal(oddApp.ids['unit-no'].checked, true);
  }
  ok('unit question: only records the choice; thresholds, flags, axis and messages stay; No clears it; a saved unit opens with Yes');
  // Finalize this parameter with a changed unit asks the server to email the unit change SQL, once
  {
    const unitPosts = a => a.calls.filter(c => c.url.endsWith('/unit-change'));
    const setup = async (review = emptyReview) => {
      const a = await bootOpen(makeRoutes({ review }));
      const kp = a.get("Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='pressure')[0]");
      a.ids.parameter.value = kp; a.ids.parameter.onchange();
      return { a, kp };
    };
    const chooseUnit = (a, unit) => { a.ids['unit-yes'].checked = true; a.ids['unit-yes'].onchange(); a.ids['unit-select'].value = unit; a.ids['unit-select'].onchange(); };
    let { a, kp } = await setup();
    chooseUnit(a, 'kPa');
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(unitPosts(a).length, 1);
    assert.deepEqual(unitPosts(a)[0].body, { seriesKey: kp, unit: 'kPa' });
    assert.equal(a.ids['app-message'].textContent, 'Unit change request sent for Pressure.');
    assert.equal(a.ids['app-message'].classes.has('error'), false);
    assert(a.calls.findIndex(c => c.method === 'PUT') < a.calls.findIndex(c => c.url.endsWith('/unit-change')), 'the draft is saved first');
    // reopen does not call the endpoint, finalizing again after it was sent does not either
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(unitPosts(a).length, 1);
    assert.equal(puts(a).at(-1).body.thresholds[kp].unit_request_sent, 'kPa', 'the sent mark stays in later saves');
    // a changed unit already marked as sent in the saved draft is not requested again
    ({ a, kp } = await setup({ ...emptyReview, exists: true, thresholds: { [kp]: { unit: 'kPa', unit_request_sent: 'kPa' } } }));
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(unitPosts(a).length, 0);
    // an unchanged unit does not call it
    ({ a, kp } = await setup());
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(unitPosts(a).length, 0);
    assert.equal(a.ids['app-message'].textContent, '');
    // reopening a finalized parameter that has a changed unit does not call it
    ({ a, kp } = await setup({ ...emptyReview, exists: true, reviewedParameters: FIRST_KEYS, thresholds: { [kp]: { unit: 'kPa' } } }));
    a.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(unitPosts(a).length, 0);
    // a failed request shows the server message as an error
    const failing = boot(makeRoutes({ review: emptyReview, unitError: { status: 502, json: { error: { message: 'The unit change request could not be emailed. Try again.' } } } }), { search: '?submission=1770678690' }); await sleep(50);
    const fk = failing.get("Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='pressure')[0]");
    failing.ids.parameter.value = fk; failing.ids.parameter.onchange();
    chooseUnit(failing, 'kPa'); failing.ids['finalize-parameter'].onclick(); await sleep(100);
    assert.equal(failing.ids['app-message'].textContent, 'The unit change request could not be emailed. Try again.');
    assert.equal(failing.ids['app-message'].classes.has('error'), true);
  }
  ok('Finalize this parameter with a changed unit requests the unit change email once; unchanged, reopen and already sent do not');
  // test toggles under the Parameter select: display only
  {
    state = {}; app = await bootOpen(makeRoutes(state));
    const box = () => app.ids['test-toggles'];
    const checks = () => box().children.map(l => l.children[0]);
    const mk = () => JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).traces.filter(t=>!t.uid.endsWith("|readings")).map(t=>({uid:t.uid,visible:t.visible,showlegend:t.showlegend,x:t.x}))')));
    const testsOn = (field) => [...new Set(mk().filter(t => t[field]).map(t => t.uid.split('|').at(-2)))];
    const ALL = ['range', 'spike', 'roc', 'flatline'];
    assert(html.indexOf('id="test-toggles"') > html.indexOf('id="parameter"') && html.indexOf('id="test-toggles"') < html.indexOf('id="threshold-wrap"'), 'toggles sit under the Parameter select');
    assert.equal(box().hidden, false);
    assert.deepEqual(box().children.map(l => l.children[2].textContent), ['Range', 'Spike', 'Rate of change', 'Flatline']);
    assert.deepEqual(box().children.map(l => l.children[1].style.background), ['#7b3fbf', '#e08a00', '#c4161c', '#1b8a5a']);
    assert.deepEqual(checks().map(c => c.checked), [false, false, false, false], 'all unchecked by default');
    assert.deepEqual(testsOn('visible'), []); assert.deepEqual(testsOn('showlegend'), []);
    assert(/\.test-toggle \{[^}]*white-space:nowrap/.test(html), 'Rate of change stays on one line');
    checks().forEach(c => { c.checked = true; c.onchange(); });
    assert.deepEqual(testsOn('visible'), ALL); assert.deepEqual(testsOn('showlegend'), ALL);
    const before = JSON.stringify(mk().filter(t => t.uid.split('|').at(-2) === 'spike'));
    const saves = puts(app).length;
    checks()[1].checked = false; checks()[1].onchange();
    assert.deepEqual(testsOn('visible'), ['range', 'roc', 'flatline']); assert.deepEqual(testsOn('showlegend'), ['range', 'roc', 'flatline']);
    assert.equal(puts(app).length, saves, 'toggling saves nothing');
    checks()[1].checked = true; checks()[1].onchange();
    assert.deepEqual(testsOn('visible'), ALL);
    assert.equal(JSON.stringify(mk().filter(t => t.uid.split('|').at(-2) === 'spike')), before, 'checking again restores the same markers');
    checks()[1].checked = false; checks()[1].onchange();
    // thresholds, flags and the removal rule are untouched
    app.get("thresholdsFor(reviewedKey()).range.fail_max = 123");
    assert.equal(app.get("collectThresholds($('submission').value)[reviewedKey()].range.fail_max"), 123);
    app.ids['remove-fails'].checked = true; app.ids['remove-fails'].onchange(); await sleep(750);
    assert(!/showTests|shownTests|testChoice/.test(JSON.stringify(puts(app).map(c => c.body))), 'display state is not in the save body');
    checks()[1].checked = true; checks()[1].onchange();
    // reset when the Parameter select changes
    checks()[0].checked = false; checks()[0].onchange(); checks()[3].checked = false; checks()[3].onchange();
    assert.deepEqual(testsOn('visible'), ['spike', 'roc']);
    pick(k1);
    assert.deepEqual(checks().map(c => c.checked), [false, false, false, false]);
    assert.deepEqual(testsOn('visible'), []);
    // overlays have no markers whatever the toggles say
    checks()[2].checked = true; checks()[2].onchange();
    assert(mk().every(t => t.uid.startsWith(k1 + '|') || !t.visible));
    assert(!/finalized|\u2713/.test(box().children.map(l => l.children[2].textContent).join('')), 'finalized state stays in the Parameter select');
  }
  ok('test toggles show or hide the parameter under review markers and legend, reset on parameter change, display only');
  // the reviewed parameter cannot be dropped from the plot, overlays can
  state = {}; app = await bootOpen(makeRoutes(state));
  pick(k1);
  assert.equal(plotChecks().find(c => c.value === k1).disabled, true);
  toggle(k0);
  assert.deepEqual(plotted(), [k0, k1]);
  toggle(k0);
  assert.deepEqual(plotted(), [k1]);
  assert.equal(app.ids['parameter-toggle'].textContent, names[1]);
  toggle(k0);
  // the locked reviewed parameter is not stored as an overlay
  assert.equal(app.get(`overlayKeys().includes('${k1}')`), false);
  // plot parameters are per submission: another submission opens with its first series only
  await choose(app, IDS[1]); await sleep(20);
  assert.equal(app.ids.parameter.value, Object.keys(payload(IDS[1]).series)[0]);
  assert.equal(plotted().length, 1);
  await choose(app, IDS[0]); await sleep(20);
  assert.equal(app.ids.parameter.value, k1); assert.deepEqual(plotted(), [k0, k1]);
  // remember per submission, nothing sent to the backend
  assert(!app.calls.some(c => /reviewChoice|selections|testChoice/.test(JSON.stringify(c.body || {}))));
  ok('Parameter select drives tests, thresholds and unit; plot picker adds overlays');
  // Review Panel top: switch, two period buttons, lists
  assert(!/id="remove-period"[^>]*type="checkbox"|id="keep-open"[^>]*type="checkbox"/.test(html));
  assert(/<input id="remove-fails" class="switch" type="checkbox" role="switch">/.test(html));
  assert(/\.switch\s*\{[^}]*appearance:none/.test(html) && /\.switch:checked/.test(html) && /\.switch:focus-visible/.test(html));
  assert(/<label id="remove-fails-row" class="switch-row" for="remove-fails"><span>Remove failing points<\/span>/.test(html));
  assert(/class="group-label">Periods</.test(html));
  assert(!/Remove all points that fail|Remove points within the period|Mark points within the period/.test(html));
  state = {}; app = await bootOpen(makeRoutes(state));
  const dragmode = () => app.get('plotSpec(plottedEntries()).layout.dragmode');
  const btn = id => app.ids[id];
  // switch behaves like the old option and saves
  btn('remove-fails').checked = true; btn('remove-fails').onchange(); await sleep(20);
  assert.equal(puts(app).pop().body.removeFails, true);
  assert.equal(dragmode(), 'zoom');
  // the removal period has typed inputs, no pick button or popup
  assert(!html.includes('id="remove-period"') && !html.includes('Drag across the plot to choose the period to remove'));
  assert(/<input id="remove-start" type="datetime-local" step="60">/.test(html) && /<input id="remove-end" type="datetime-local" step="60">/.test(html));
  assert(/Start cutting <input/.test(html) && /End cutting <input/.test(html) && />Remove selected period<\/button>/.test(html));
  assert(!/Start Cutting:|End Cutting:/.test(html));
  assert(/<button id="remove-open" type="button">Remove a period<\/button>/.test(html) && />Cancel<\/button>/.test(html));
  // hidden by default; the button reveals the inputs prefilled with the series start and end, min and max set
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('remove-open').hidden, false);
  const rng = app.get('periodRange()'), stampsR0 = app.get('allStamps()');
  assert.equal(rng.min, stampsR0[0].slice(0, 16)); assert(/^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}$/.test(rng.max)); assert(rng.max >= stampsR0[stampsR0.length - 1].slice(0, 16));
  assert.equal(app.get("minuteStamp('2024-04-01T10:00:30',true)"), '2024-04-01T10:01'); assert.equal(app.get("minuteStamp('2024-04-01T10:00:00',true)"), '2024-04-01T10:00'); assert.equal(app.get("minuteStamp('2024-04-01T23:59:30',true)"), '2024-04-02T00:00');
  btn('remove-open').onclick();
  assert.equal(btn('remove-form').hidden, false); assert.equal(btn('remove-open').hidden, true);
  assert.equal(btn('remove-start').value, rng.min); assert.equal(btn('remove-end').value, rng.max);
  for (const id of ['remove-start', 'remove-end']) { assert.equal(btn(id).min, rng.min); assert.equal(btn(id).max, rng.max); }
  // live cut preview: dashed lines plus band at the field times, no legend entry
  const prev = () => JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).layout.shapes'))).filter(s => s.line.dash === 'dash' || s.fillcolor === 'rgba(217,48,37,.10)');
  const cutLines = () => prev().filter(s => s.type === 'line').map(s => s.x0), bands = () => prev().filter(s => s.type === 'rect');
  assert.deepEqual(cutLines(), [rng.min + ':00', rng.max + ':00']); assert.equal(bands().length, 1);
  assert(prev().every(s => s.yref === 'paper' && s.y0 === 0 && s.y1 === 1 && s.xref === 'x'));
  assert.equal(app.get('plotSpec(plottedEntries()).layout.showlegend'), undefined);
  const rev0 = app.get('plotSpec(plottedEntries()).layout.xaxis.uirevision');
  const mid = stampsR0[Math.floor(stampsR0.length / 2)].slice(0, 16);
  btn('remove-start').value = mid; btn('remove-start').oninput(); await sleep(20);
  assert.deepEqual(cutLines(), [mid + ':00', rng.max + ':00']); assert.equal(bands()[0].x0, mid + ':00');
  assert.equal(app.get('plotSpec(plottedEntries()).layout.xaxis.uirevision'), rev0);
  btn('remove-end').value = ''; btn('remove-end').onchange(); assert.deepEqual(cutLines(), [mid + ':00']); assert.equal(bands().length, 0);
  btn('remove-end').value = rng.min; btn('remove-end').oninput(); assert.equal(prev().length, 0, 'start after end draws nothing');
  btn('remove-end').value = '2999-01-01T00:00'; btn('remove-end').oninput(); assert.deepEqual(cutLines(), [mid + ':00'], 'out of range end is dropped');
  btn('remove-start').value = 'garbage'; btn('remove-start').oninput(); btn('remove-end').value = 'x'; btn('remove-end').oninput(); assert.equal(prev().length, 0);
  btn('remove-start').value = rng.min; btn('remove-end').value = rng.max; btn('remove-end').oninput();
  assert.equal(prev().length, 3);
  // Cancel hides, clears and adds nothing
  const nCancel = puts(app).length;
  btn('remove-cancel').onclick(); await sleep(20);
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('remove-open').hidden, false);
  assert.equal(btn('remove-start').value, ''); assert.equal(btn('remove-end').value, ''); assert.equal(puts(app).length, nCancel); assert.equal(app.ids['removed-block'].hidden, true);
  assert.equal(prev().length, 0, 'cancel removes the preview');
  btn('remove-open').onclick(); assert.equal(prev().length, 3);
  // invalid input shows a message and adds nothing
  const nPut = puts(app).length, stampsR = app.get('allStamps()'), lastR = stampsR[stampsR.length - 1];
  const tryAdd = (x, y) => { btn('remove-start').value = x; btn('remove-end').value = y; btn('remove-add').onclick(); };
  tryAdd('', '2024-04-01T01:00'); assert.equal(app.ids['remove-message'].textContent, 'Enter both a start and an end time.'); assert.equal(app.ids['remove-message'].hidden, false);
  tryAdd('2024-04-01T02:00', '2024-04-01T01:00'); assert.equal(app.ids['remove-message'].textContent, 'The start cannot be after the end.');
  tryAdd('not a time', '2024-04-01T01:00'); assert.equal(app.ids['remove-message'].textContent, 'Enter the start and end as valid date and time values.');
  const rangeMsg = 'Times must be within ' + app.get(`stampText('${rng.min}')`) + ' and ' + app.get(`stampText('${rng.max}')`) + '.';
  tryAdd('1990-01-01T00:00', '1990-01-02T00:00'); assert.equal(app.ids['remove-message'].textContent, rangeMsg);
  tryAdd('2999-01-01T00:00', '2999-01-02T00:00'); assert.equal(app.ids['remove-message'].textContent, rangeMsg);
  tryAdd('1990-01-01T00:00', lastR.slice(0, 16)); assert.equal(app.ids['remove-message'].textContent, rangeMsg);
  tryAdd(rng.min, '2999-01-01T00:00'); assert.equal(app.ids['remove-message'].textContent, rangeMsg);
  assert.equal(btn('remove-form').hidden, false);
  await sleep(20);
  assert.equal(puts(app).length, nPut); assert.equal(app.ids['removed-block'].hidden, true);
  assert.equal(app.ids['remove-message'].classes.has('error'), true);
  // a valid period overlapping the range adds, saves, lists, clears the inputs and the message
  tryAdd(rng.min, lastR.slice(0, 16)); await sleep(20);
  assert.equal(app.ids['remove-message'].hidden, true); assert.equal(btn('remove-start').value, ''); assert.equal(btn('remove-end').value, '');
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('remove-open').hidden, false); assert.equal(prev().length, 0, 'adding removes the preview');
  assert.deepEqual(JSON.parse(JSON.stringify(puts(app).pop().body.removedPeriods)), [{ start: rng.min + ':00', end: lastR.slice(0, 16) + ':00' }]);
  assert.equal(app.ids['removed-block'].hidden, false); assert.equal(app.ids['period-list'].children.length, 1);
  // the list entry restores
  app.get("collectControls($('period-list'),[]).find(c=>c.tagName==='BUTTON')").onclick(); await sleep(20);
  assert.equal(app.ids['removed-block'].hidden, true); assert.deepEqual(JSON.parse(JSON.stringify(puts(app).pop().body.removedPeriods)), []);
  assert.equal(dragmode(), 'zoom');
  // no Select period button: opening the form turns drag-select on, it stays on while the form is open, and off after confirm or cancel
  assert(!html.includes('remove-pick') && !html.includes('keep-pick') && !html.includes('Select period on plot') && !html.includes('Stop selecting on plot'));
  assert.equal(dragmode(), 'zoom');
  btn('remove-open').onclick(); assert.equal(dragmode(), 'select');
  const pst = JSON.parse(JSON.stringify(app.get('allStamps()')));
  app.get("handlePlotSelected({range:{x:['" + pst[2].replace('T', ' ') + ".5','" + pst[5].replace('T', ' ') + "']}})");
  assert.equal(btn('remove-start').value, pst[2].slice(0, 16)); assert.equal(btn('remove-end').value, pst[5].slice(0, 16));
  assert.equal(dragmode(), 'select', 'still selecting after a drag'); assert.equal(btn('remove-form').hidden, false);
  // a new drag replaces the selection
  app.get("handlePlotSelected({range:{x:['" + pst[0].replace('T', ' ') + "','" + pst[1].replace('T', ' ') + "']}})");
  assert.equal(btn('remove-start').value, pst[0].slice(0, 16)); assert.equal(btn('remove-end').value, pst[1].slice(0, 16));
  // Cancel turns selecting off
  btn('remove-cancel').onclick(); assert.equal(dragmode(), 'zoom');
  // a drag while no form is open changes nothing
  app.get("handlePlotSelected({range:{x:['" + pst[3].replace('T', ' ') + "','" + pst[4].replace('T', ' ') + "']}})");
  assert.equal(btn('remove-start').value, '');
  // opening another form or the point mode keeps a single mode: select moves to the new form, point mode turns it off
  btn('remove-open').onclick(); btn('keep-open').onclick();
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('keep-form').hidden, false); assert.equal(dragmode(), 'select');
  assert.equal(app.get('activePick()'), 'keep');
  btn('point-open').onclick(); assert.equal(btn('keep-form').hidden, true); assert.equal(dragmode(), 'zoom'); assert.equal(app.get('activePick()'), null);
  btn('remove-open').onclick(); assert.equal(btn('point-form').hidden, true); assert.equal(dragmode(), 'select');
  btn('remove-cancel').onclick(); assert.equal(dragmode(), 'zoom');
  // confirming turns selecting off too
  btn('remove-open').onclick(); assert.equal(dragmode(), 'select'); btn('remove-add').onclick(); await sleep(20);
  assert.equal(btn('remove-form').hidden, true); assert.equal(dragmode(), 'zoom');
  app.get("collectControls($('period-list'),[]).find(c=>c.tagName==='BUTTON')").onclick(); await sleep(20);
  btn('keep-open').onclick(); assert.equal(dragmode(), 'select'); btn('keep-add').onclick(); await sleep(20);
  assert.equal(btn('keep-form').hidden, true); assert.equal(dragmode(), 'zoom');
  app.ids['keep-list'].children[0].children[1].onclick(); await sleep(20);
  // Mark a period as good: same form pattern in green
  assert(!html.includes('id="plot-popup"') && !html.includes('id="period-confirm"') && !html.includes('id="period-undo"') && !html.includes('Remove points'));
  assert(/<button id="keep-open" type="button">Mark a period as good<\/button>/.test(html) && /Start good <input id="keep-start" type="datetime-local" step="60">/.test(html) && /End good <input id="keep-end" type="datetime-local" step="60">/.test(html) && />Mark selected period as good<\/button>/.test(html));
  assert.equal(btn('keep-form').hidden, true); assert.equal(btn('keep-open').hidden, false);
  assert.equal(app.ids['kept-block'].hidden, true);
  btn('keep-open').onclick();
  assert.equal(btn('keep-form').hidden, false); assert.equal(btn('keep-open').hidden, true);
  assert.equal(btn('keep-start').value, rng.min); assert.equal(btn('keep-end').value, rng.max);
  for (const id of ['keep-start', 'keep-end']) { assert.equal(btn(id).min, rng.min); assert.equal(btn(id).max, rng.max); }
  const gprev = () => JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).layout.shapes'))).filter(s => s.line.dash === 'dash' || s.fillcolor === 'rgba(24,128,56,.10)');
  const gLines = () => gprev().filter(s => s.type === 'line'), gBands = () => gprev().filter(s => s.type === 'rect');
  assert.deepEqual(gLines().map(s => s.x0), [rng.min + ':00', rng.max + ':00']); assert.equal(gBands().length, 1);
  assert(gLines().every(s => s.line.color === '#188038' && s.line.dash === 'dash') && gBands()[0].fillcolor === 'rgba(24,128,56,.10)');
  btn('keep-start').value = mid; btn('keep-start').oninput(); await sleep(20);
  assert.deepEqual(gLines().map(s => s.x0), [mid + ':00', rng.max + ':00']); assert.equal(gBands()[0].x0, mid + ':00');
  btn('keep-end').value = ''; btn('keep-end').onchange(); assert.equal(gLines().length, 1); assert.equal(gBands().length, 0);
  btn('keep-end').value = rng.min; btn('keep-end').oninput(); assert.equal(gprev().length, 0, 'start after end draws nothing');
  btn('keep-end').value = '2999-01-01T00:00'; btn('keep-end').oninput(); assert.equal(gLines().length, 1, 'out of range end is dropped');
  btn('keep-start').value = rng.min; btn('keep-end').value = rng.max; btn('keep-end').oninput(); assert.equal(gprev().length, 3);
  // only one form at a time: opening the other closes this one and its preview
  btn('remove-open').onclick();
  assert.equal(btn('keep-form').hidden, true); assert.equal(btn('keep-open').hidden, false); assert.equal(btn('keep-start').value, '');
  assert.equal(btn('remove-form').hidden, false); assert.equal(gprev().filter(s => s.line.color === '#188038' || s.fillcolor === 'rgba(24,128,56,.10)').length, 0);
  assert.equal(prev().length, 3);
  btn('keep-open').onclick();
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('remove-open').hidden, false); assert.equal(btn('remove-start').value, '');
  assert.equal(btn('keep-form').hidden, false); assert.equal(prev().filter(s => s.line.color === '#d93025' || s.fillcolor === 'rgba(217,48,37,.10)').length, 0);
  // Cancel hides, clears and adds nothing
  const nKCancel = puts(app).length;
  btn('keep-cancel').onclick(); await sleep(20);
  assert.equal(btn('keep-form').hidden, true); assert.equal(btn('keep-open').hidden, false);
  assert.equal(btn('keep-start').value, ''); assert.equal(btn('keep-end').value, ''); assert.equal(puts(app).length, nKCancel); assert.equal(app.ids['kept-block'].hidden, true);
  assert.equal(gprev().length, 0, 'cancel removes the preview');
  btn('keep-open').onclick();
  // validation messages
  const tryKeep = (x, y) => { btn('keep-start').value = x; btn('keep-end').value = y; btn('keep-add').onclick(); };
  const kmsg = () => app.ids['keep-message'];
  tryKeep('', '2024-04-01T01:00'); assert.equal(kmsg().textContent, 'Enter both a start and an end time.'); assert.equal(kmsg().hidden, false); assert.equal(kmsg().classes.has('error'), true);
  tryKeep('2024-04-01T02:00', '2024-04-01T01:00'); assert.equal(kmsg().textContent, 'The start cannot be after the end.');
  tryKeep('not a time', '2024-04-01T01:00'); assert.equal(kmsg().textContent, 'Enter the start and end as valid date and time values.');
  tryKeep('1990-01-01T00:00', '1990-01-02T00:00'); assert.equal(kmsg().textContent, rangeMsg);
  tryKeep('2999-01-01T00:00', '2999-01-02T00:00'); assert.equal(kmsg().textContent, rangeMsg);
  tryKeep(rng.min, '2999-01-01T00:00'); assert.equal(kmsg().textContent, rangeMsg);
  assert.equal(btn('keep-form').hidden, false);
  await sleep(20);
  assert.equal(puts(app).length, nKCancel); assert.equal(app.ids['kept-block'].hidden, true);
  // a valid period adds to keptPeriods, saves, lists, hides the form
  tryKeep('2025-06-28T10:00', '2025-06-28T12:15'); await sleep(20);
  assert.deepEqual(JSON.parse(JSON.stringify(puts(app).pop().body.keptPeriods)), [{ start: '2025-06-28T10:00:00', end: '2025-06-28T12:15:00' }]);
  assert.deepEqual(JSON.parse(JSON.stringify(app.get('readReview(loadedSubmission).keptPeriods'))), [{ start: '2025-06-28T10:00:00', end: '2025-06-28T12:15:00' }]);
  assert.equal(btn('keep-form').hidden, true); assert.equal(btn('keep-open').hidden, false); assert.equal(kmsg().hidden, true);
  assert.equal(btn('keep-start').value, ''); assert.equal(gprev().length, 0, 'adding removes the preview');
  assert.equal(app.ids['kept-block'].hidden, false); assert.equal(app.ids['removed-block'].hidden, true);
  assert.equal(app.ids['keep-list'].children.length, 1);
  assert.equal(app.ids['keep-list'].children[0].children[0].textContent, 'Jun 28, 2025 10:00 to Jun 28, 2025 12:15');
  assert.equal(dragmode(), 'zoom');
  // drag-select exists only while a period form is open (see the checks above)
  assert((html.match(/layout\.dragmode='select'/g) || []).length === 1 && /if \(activePick\(\)\) \{layout\.dragmode='select'/.test(html));
  // restore
  app.ids['keep-list'].children[0].children[1].onclick(); await sleep(20);
  assert.equal(app.ids['kept-block'].hidden, true); assert.deepEqual(JSON.parse(JSON.stringify(puts(app).pop().body.keptPeriods)), []);
  assert(!/Start:|End:/.test(html.replace(/<style>[\s\S]*?<\/style>/, '')));
  // changing submission cancels picking and clears typed removal inputs
  btn('keep-open').onclick(); btn('keep-start').value = '2024-04-01T00:00'; btn('remove-open').onclick(); btn('remove-start').value = '2024-04-01T00:00'; btn('keep-open').onclick();
  app.ids.submission.value = '1770672364'; await app.get('selectSubmission()');
  const rng2 = app.get('periodRange()');
  assert.equal(btn('remove-form').hidden, true); assert.equal(btn('remove-open').hidden, false);
  assert.equal(JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).layout.shapes'))).filter(s => s.line && s.line.dash).length, 0, 'switching submission removes the preview');
  assert.equal(btn('remove-start').min, rng2.min); assert.equal(btn('remove-end').max, rng2.max); assert.equal(btn('remove-message').hidden, true);
  assert.equal(btn('keep-form').hidden, true); assert.equal(btn('keep-open').hidden, false); assert.equal(btn('keep-start').value, ''); assert.equal(btn('keep-message').hidden, true);
  assert.equal(btn('keep-start').min, rng2.min); assert.equal(btn('keep-end').max, rng2.max); assert.equal(dragmode(), 'zoom'); assert.equal(btn('remove-start').value, '');
  ok('review panel top: switch, period buttons, picking, lists');
  // legend size
  const lg = app.get('plotSpec(plottedEntries()).layout');
  const L = JSON.parse(JSON.stringify(lg));
  assert.equal(L.legend.font.size, 14); assert.equal(L.legend.itemwidth, 40);
  assert.equal(L.legend.orientation, 'h'); assert.equal(L.legend.x, 0.5); assert.equal(L.legend.xanchor, 'center');
  assert(L.margin.b >= 130 && L.legend.y <= -0.22);
  ok('legend size');
  // axis slots, double click, instruction line (no Reset zoom button)
  // the plot picker adds overlays, so three series are plotted here
  app.ids.submission.value = '1770678690'; await app.get('selectSubmission()');
  toggle(pkeys[1]); toggle(pkeys[2]);
  const L3 = JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries()).layout')));
  assert.equal(app.get('plottedEntries().length'), 3);
  assert.equal(L.margin.l, 92);
  assert.equal(L3.margin.l, 92 * 2);
  const two = JSON.parse(JSON.stringify(app.get('plotSpec(plottedEntries().slice(0,3)).layout')));
  assert.equal(two.margin.l, 184); assert.equal(two.margin.r, 92);
  assert.equal(two.yaxis2.shift, 0); assert.equal(two.yaxis3.shift, -92);
  assert.equal(two.yaxis2.automargin, false); assert.equal(two.yaxis2.autoshift, undefined);
  assert.equal(app.get('PLOT_CONFIG.doubleClick'), false);
  assert(html.includes('Click and drag to zoom. Double-click to reset zoom.') && !html.includes('Reset zoom"'));
  assert.equal(app.ids['plot-instruction'].hidden, false);
  ok('axis slots, double click reset, instruction line');

  // multi sensor guard
  const multi = payload('1770678690'); multi.meta.more = 1;
  const mstate = { review: undefined };
  const mroutes = (method, url, body) => (method === 'GET' && /submissions\/\d+$/.test(url))
    ? { status: 200, json: { submission: multi, review: emptyReview } } : makeRoutes(mstate)(method, url, body);
  app = await bootOpen(mroutes);
  assert.equal(app.ids.finalize.disabled, true);
  assert(lineText(app).includes('This submission has more than one sensor and cannot be finalized here yet.'));
  assert.equal(app.ids['finalize-wrap'].title, 'Finalize each parameter first: ' + app.get("Object.values(D.submissions['1770678690'].series).map(s=>s.title)").join(', ') + '.');
  app.ids.notes.value = 'draft'; app.ids.notes.oninput(); await sleep(750);
  assert.equal(app.calls.filter(c => c.method === 'PUT').length, 1);   // drafts still save
  ok('multi sensor submission: decision buttons disabled, drafts save');

  // sign out, signed in email, 401 message
  app = boot(makeRoutes({})); await sleep(50);
  assert(html.includes('id="sign-out"') && html.includes('id="reviewer-email"'));
  assert.equal(app.ids['reviewer-email'].textContent, '');
  app = boot((m, u) => ({ status: 401, json: { error: { message: 'Sign in to use the logger review.' } } })); await sleep(50);
  assert(app.ids['app-message'].textContent.includes('sign-in ended'));
  ok('sign out control and expired sign-in message');

  // The page is the Expert Review view only: no tab bar and no Unit Review panel.
  const bare = html.replace(/<style>[\s\S]*?<\/style>/, '');
  assert(!/role="tab"|id="tab-|class="tabs"|Unit Review|Expert Review|unit-workspace|unit-review/i.test(bare), 'no tabs and no unit review view');
  app = boot(makeRoutes({})); await sleep(50);
  assert.equal(app.ids.directory.hidden, false); assert.equal(app.ids.workspace.hidden, true); assert.equal(app.ids['tab-expert'], undefined); assert.equal(app.ids['tab-units'], undefined);
  assert(!app.calls.some(c => c.url.includes('unit-review')), 'the page never calls the unit review API');
  ok('page opens on the directory, no tabs');

  // Custom single-select dropdown used by the Parameter control.
  {
    const DD = ['parameter'];
    const d = await bootOpen(makeRoutes({}));
    const key = (el, k) => { const ev = { key: k, defaultPrevented: false, stopped: false, preventDefault() { this.defaultPrevented = true; }, stopPropagation() { this.stopped = true; } }; el.children[0].onkeydown(ev); return ev; };
    for (const id of DD) {
      const host = d.ids[id], [trigger, panel] = host.children;
      assert.equal(trigger.tagName, 'BUTTON'); assert.equal(trigger.attrs['aria-haspopup'], 'listbox'); assert.equal(trigger.attrs['aria-expanded'], 'false');
      assert.equal(panel.attrs.role, 'listbox'); assert.equal(panel.hidden, true); assert.equal(trigger.textContent, host.options[host.selectedIndex].text);
      assert(panel.parent === host && trigger.parent === host, 'panel is a child of the same wrapper as the trigger');
      assert.equal(panel.children.length, host.options.length); assert(panel.children.every(o => o.attrs.role === 'option'));
    }
    assert(/\.dd \{ position:relative/.test(html) && /\.dd-panel \{ position:absolute; z-index:35; left:0; min-width:100%; top:calc\(100% \+ 2px\); max-height:240px; overflow-y:auto/.test(html), 'panel sits under the trigger inside a positioned wrapper');
    assert(!/<select id="parameter"/.test(html), 'left panel has no native selects');
    // click opens under the trigger, shows the selected option, click on an option selects it and fires the change handler
    const yr = d.ids.parameter, [yt, yp] = yr.children; let changes = 0; const orig = yr.onchange; yr.onchange = () => { changes++; return orig(); };
    yt.onclick(); assert.equal(yp.hidden, false); assert.equal(yt.attrs['aria-expanded'], 'true'); assert.equal(yp.classes.has('up'), false);
    assert.equal(yp.children[yr.selectedIndex].attrs['aria-selected'], 'true'); assert.equal(yp.children.filter(o => o.attrs['aria-selected'] === 'true').length, 1);
    const other = yr.options.findIndex(o => o.value !== yr.value && o.value); const val = yr.options[other].value;
    await yp.children[other].onclick(); await sleep(30);
    assert.equal(changes, 1); assert.equal(yr.value, val); assert.equal(yp.hidden, true); assert.equal(yt.attrs['aria-expanded'], 'false'); assert.equal(yt.textContent, yr.options[other].text); assert(yt.focused);
    await yp.children[other].onclick(); assert.equal(changes, 1, 'choosing the current value does not fire change');
    // keyboard
    const sub = d.ids.parameter, [st, sp] = sub.children, startIdx = sub.selectedIndex; assert(sub.options.length >= 3);
    assert.equal(key(sub, 'ArrowDown').defaultPrevented, true); assert.equal(sp.hidden, false);
    key(sub, 'ArrowDown'); assert.equal(sp.children[startIdx + 1].classes.has('active'), true); assert.equal(st.attrs['aria-activedescendant'], sp.children[startIdx + 1].id);
    key(sub, 'ArrowUp'); key(sub, 'ArrowUp'); assert.equal(sp.children[Math.max(0, startIdx - 1)].classes.has('active'), true);
    key(sub, 'End'); assert.equal(sp.children[sub.options.length - 1].classes.has('active'), true); key(sub, 'ArrowDown'); assert.equal(sp.children[sub.options.length - 1].classes.has('active'), true);
    key(sub, 'Home'); assert.equal(sp.children[0].classes.has('active'), true);
    const wantId = sub.options[1].value; key(sub, 'ArrowDown'); key(sub, 'Enter'); await sleep(30);
    assert.equal(sub.value, wantId); assert.equal(sp.hidden, true); assert(st.focused);
    // Enter, Space and ArrowDown open when closed
    for (const k of ['Enter', ' ', 'ArrowDown']) { key(sub, k); assert.equal(sp.hidden, false, k + ' opens'); key(sub, 'Tab'); assert.equal(sp.hidden, true, 'Tab closes'); }
    // Escape closes, returns focus to the trigger and does not bubble to the page handler
    key(sub, 'Enter'); st.focused = false; const esc = key(sub, 'Escape'); assert.equal(sp.hidden, true); assert(st.focused); assert.equal(esc.stopped, true); assert.equal(sub.value, wantId, 'Escape does not change the selection');
    // outside click and focus close, inside click does not; opening one closes another
    st.onclick(); d.fire('click', d.ids.notes); assert.equal(sp.hidden, true);
    st.onclick(); d.fire('focusin', d.ids.notes); assert.equal(sp.hidden, true);
    st.onclick(); d.fire('click', sp.children[0]); assert.equal(sp.hidden, false); d.fire('click', st); assert.equal(sp.hidden, false);
    // flips above only when there is no room below
    const pr = d.ids.parameter; if (!pr.children[1].hidden) pr.children[0].onclick(); pr.children[0].rect = { top: 700, bottom: 732, left: 0, right: 100 }; pr.children[0].onclick(); assert.equal(pr.children[1].classes.has('up'), true);
    pr.children[0].onclick(); pr.children[0].rect = { top: 100, bottom: 132, left: 0, right: 100 }; pr.children[0].onclick(); assert.equal(pr.children[1].classes.has('up'), false); pr.children[0].onclick();
    // disabled cannot open; setting disabled while open closes it
    const par = d.ids.parameter, [pt, pp] = par.children;
    par.disabled = true; assert.equal(pt.disabled, true); pt.onclick(); assert.equal(pp.hidden, true); key(par, 'Enter'); assert.equal(pp.hidden, true);
    par.disabled = false; pt.onclick(); assert.equal(pp.hidden, false); par.disabled = true; assert.equal(pp.hidden, true);
    par.disabled = false;
    // empty list cannot open, repopulating keeps the label, the Parameter done marks show in option text
    const empty = d.ids.parameter; empty.clear(); assert.equal(empty.value, ''); empty.children[0].onclick(); assert.equal(empty.children[1].hidden, true);
    ok('custom dropdown: opens under its trigger, click and keyboard select, Escape, outside click, flip, disabled');
  }
  // Removed from other submissions: region, Remove here too, inline confirm, clipped save, preview, loading.
  {
    const P = payload('1770678690'), stamps = [...new Set(Object.values(P.series).flatMap(x => x.timestamps))].sort();
    const first = stamps[0], last = stamps[stamps.length - 1];
    const mid = stamps[Math.floor(stamps.length / 2)], mid2 = stamps[Math.floor(stamps.length / 2) + 4];
    const item = (o = {}) => ({ submissionId: 1770999999, sensorType: 'troll', station: '5', start: mid, end: mid2, status: 'draft', reviewer: 'janw@sccwrp.org', ...o });
    const rows = a => a.ids['related-list'].children;
    const btn = (li, text) => li.children.flatMap(function walk(c) { return [c, ...c.children.flatMap(walk)]; }).find(c => c.tagName === 'BUTTON' && c.textContent === text);
    const all = n => [n, ...n.children.flatMap(all)];
    const texts = li => all(li).map(c => c.textContent).join('|');
    const mk = (state, id = '1770678690') => bootOpen(makeRoutes(state), id);
    // hidden when none
    let a = await mk({});
    assert.equal(a.ids['related-block'].hidden, true); assert.equal(rows(a).length, 0);
    // a server error shows in the message line and no region; a 404 is silent
    a = await mk({ relatedError: 500 });
    assert.equal(a.ids['related-block'].hidden, true); assert.equal(a.ids['app-message'].textContent, 'Related removals failed.');
    a = await mk({ relatedError: 404 });
    assert.equal(a.ids['related-block'].hidden, true); assert.equal(a.ids['app-message'].textContent, '');
    // hidden when every period is covered by an identical or containing removal here
    const covered = { ...reviewedReview, removedPeriods: [{ start: mid, end: mid2 }] };
    a = await mk({ review: covered, related: { '1770678690': [item(), item({ start: mid, end: mid2 })] } });
    assert.equal(a.ids['related-block'].hidden, true);
    a = await mk({ review: { ...reviewedReview, removedPeriods: [{ start: first, end: last }] }, related: { '1770678690': [item()] } });
    assert.equal(a.ids['related-block'].hidden, true);
    // rows render with id, sensor, station, period and the pill button; the title is the region heading
    const st = { related: { '1770678690': [item(), item({ submissionId: 1770888888, sensorType: 'ctd', station: '2', start: first, end: mid })] } };
    a = await mk(st);
    assert.equal(a.ids['related-block'].hidden, false);
    assert(html.includes('id="related-heading" class="group-label">Removed from other submissions</span>'));
    assert.equal(rows(a).length, 2);
    assert(/Submission 1770999999, troll, station 5/.test(texts(rows(a)[0])), texts(rows(a)[0]));
    assert(texts(rows(a)[0]).includes(a.get('stampText')(mid) + ' to ' + a.get('stampText')(mid2)));
    assert(btn(rows(a)[0], 'Remove here too') && btn(rows(a)[1], 'Remove here too'));
    assert.equal(a.get('periodPreview()').length, 0, 'no preview before asking');
    // Remove here too opens the inline confirmation, with the preview; no confirm() is used
    btn(rows(a)[0], 'Remove here too').onclick();
    assert(texts(rows(a)[0]).includes('Remove ' + a.get('stampText')(mid) + ' to ' + a.get('stampText')(mid2) + ' here?'));
    assert(btn(rows(a)[0], 'Confirm') && btn(rows(a)[0], 'Cancel') && !btn(rows(a)[0], 'Remove here too'));
    assert(btn(rows(a)[1], 'Remove here too'), 'other rows unchanged');
    const prev = a.get('periodPreview()');
    assert.equal(prev.filter(x => x.type === 'line').length, 2); assert(prev.filter(x => x.type === 'line').every(x => x.line.color === '#d93025' && x.line.dash === 'dash'));
    assert.deepEqual(prev.filter(x => x.type === 'rect').map(x => [x.x0, x.x1]), [[mid, mid2]]);
    assert.equal(puts(a).length, 0);
    // Cancel closes it without saving and removes the preview
    btn(rows(a)[0], 'Cancel').onclick();
    assert(btn(rows(a)[0], 'Remove here too')); assert.equal(a.get('periodPreview()').length, 0); assert.equal(puts(a).length, 0);
    // Confirm saves the period and hides the row
    btn(rows(a)[0], 'Remove here too').onclick(); btn(rows(a)[0], 'Confirm').onclick(); await sleep(30);
    assert.equal(puts(a).length, 1); assert.deepEqual(puts(a)[0].body.removedPeriods, [{ start: mid, end: mid2 }]);
    assert.equal(rows(a).length, 1); assert.equal(a.get('periodPreview()').length, 0);
    assert(a.get('readReview($("submission").value)').removedPeriods.length === 1);
    // a period reaching beyond the readings is clipped to the first and last reading
    const wide = { related: { '1770678690': [item({ start: '2000-01-01T00:00:00', end: '2099-01-01T00:00:00' })] } };
    a = await mk(wide);
    btn(rows(a)[0], 'Remove here too').onclick();
    assert(texts(rows(a)[0]).includes('Remove ' + a.get('stampText')(first) + ' to ' + a.get('stampText')(last) + ' here?'));
    btn(rows(a)[0], 'Confirm').onclick(); await sleep(30);
    assert.deepEqual(puts(a)[0].body.removedPeriods, [{ start: first, end: last }]);
    assert.equal(a.ids['related-block'].hidden, true);
    // Restore brings the row back
    a.get("collectControls($('period-list'),[]).find(c=>c.tagName==='BUTTON')").onclick(); await sleep(30);
    assert.equal(a.ids['related-block'].hidden, false);
    // controls are disabled while loading, then restored
    let release; const hold = {}; const inner = makeRoutes(st);
    a = await bootOpen((m, u, b) => /submissions\/\d+$/.test(u) && hold.gate ? hold.gate.then(() => inner(m, u, b)) : inner(m, u, b));
    btn(rows(a)[0], 'Remove here too').onclick();
    hold.gate = new Promise(r => { release = r; });
    const pend = a.get("openSubmission('1770672364')"); await sleep(10);
    assert.equal(a.ids['plot-loading'].hidden, false);
    assert(a.get("collectControls($('related-list'),[])").every(c => c.disabled), 'related buttons disabled while loading');
    release(); await pend; await sleep(10);
    assert.equal(a.ids['plot-loading'].hidden, true);
    ok('removed from other submissions: region, confirm, cancel, clipped save, preview, loading');
  }
  {
    // guided tour: starts once after the first load, skips hidden targets, replays from Take the tour
    assert(html.includes('/driver.js.iife.js') && html.includes('/driver.css') && !html.includes('cdn.jsdelivr'));
    assert(!html.includes("'{{current}}"), 'progress text must not be a Jinja expression');
    const made = []; const fake = cfg => { const t = { cfg, driven: 0, drive() { t.driven++; }, refresh() {}, destroy() { cfg.onDestroyed && cfg.onDestroyed(); } }; made.push(t); return t; };
    const noDashes = steps => assert(steps.every(st => !/(–|—)/.test(st.popover.title + st.popover.description)), 'no dashes in tour text');
    const targetsOf = (app, steps) => { const ids = Object.entries(app.ids); return steps.slice(1).map(st => (ids.find(([, e]) => e === st.element) || [])[0]); };
    // directory tour: starts once after the directory loads, replays from Take the tour
    const store = {};
    const t1 = boot(makeRoutes({}), { tourStorage: store, tourDriver: fake }); await sleep(60);
    assert.equal(made.length, 1, 'directory tour starts automatically'); assert.equal(made[0].driven, 1);
    let steps = made[0].cfg.steps;
    assert.equal(steps[0].element, undefined, 'welcome step has no target');
    for (const st of steps.slice(1)) { assert(st.element && !st.element.hidden, 'every step targets a shown element'); assert(st.popover.title && st.popover.description); }
    noDashes(steps);
    assert.deepEqual(targetsOf(t1, steps), ['dir-tiles', 'dir-table', 'directory-tour']);
    assert.equal(store['empa.logger-review.directory-tour.v1'], undefined, 'not marked seen until closed');
    made[0].destroy();
    assert.equal(store['empa.logger-review.directory-tour.v1'], '1', 'closing marks the tour seen');
    t1.ids['directory-tour'].onclick(); assert.equal(made.length, 2, 'Take the tour replays it');
    t1.ids['directory-tour'].onclick(); assert.equal(made.length, 2, 'no second tour while one is open');
    made[1].destroy();
    boot(makeRoutes({}), { tourStorage: store, tourDriver: fake }); await sleep(60);
    assert.equal(made.length, 2, 'seen directory tour does not auto start');
    // review tour: starts once when a submission is opened, has no steps for the removed dropdowns
    const store2 = {};
    const t2 = boot(makeRoutes({}), { tourStorage: store2, tourDriver: fake, search: '?submission=1770678690' }); await sleep(60);
    assert.equal(made.length, 3, 'review tour starts automatically'); steps = made[2].cfg.steps;
    for (const st of steps.slice(1)) { assert(st.element && !st.element.hidden, 'every step targets a shown element'); assert(st.popover.title && st.popover.description); }
    noDashes(steps);
    const targets = targetsOf(t2, steps);
    for (const id of ['back-to-directory', 'parameter-field', 'plot-card', 'fails-block', 'period-block', 'notes-field', 'review-actions', 'tour-start']) assert(targets.includes(id), 'tour covers ' + id);
    assert(!targets.includes('site-year-row') && !targets.includes('submission-field'), 'no steps for the removed dropdowns');
    assert(!targets.includes('related-block'), 'hidden related block is skipped');
    made[2].destroy();
    assert.equal(store2['empa.logger-review.tour.v1'], '1', 'closing marks the tour seen');
    t2.ids['tour-start'].onclick(); assert.equal(made.length, 4, 'Take the tour replays it'); made[3].destroy();
    // storage blocked: the tour still runs and nothing breaks
    const blocked = boot(makeRoutes({}), { tourDriver: fake, search: '?submission=1770678690' }); await sleep(60);
    assert.equal(made.length, 5); made[4].destroy();
    assert.equal(blocked.get('loadedSubmission'), '1770678690');
    ok('guided tour: directory and review tours, once each, shown targets only, replay, storage only for the seen flags');
  }
  console.log('page tests passed', passed);
  process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
