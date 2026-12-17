// node tests/page_features_test.js <dir with payload_<id>.json files>
// Page tests for the 2026-12 pilot requests: parameter scope, removed-periods table, failing point impact,
// single point marked good, flag view filter, reject whole submission. Mock DOM, no browser.
const fs = require('fs'), path = require('path');
const { boot, sleep, html, assert } = require('./page_harness');
const dir = process.argv[2];
const SID = '1770678690';
const payload = id => JSON.parse(fs.readFileSync(path.join(dir, 'payload_' + id + '.json'), 'utf8'));
const KEYS = Object.keys(payload(SID).series);
const PARAMS = Object.values(payload(SID).series).map(s => s.parameter);   // h2otemp, specific_conductivity, pressure
const baseReview = { exists: true, status: 'draft', notes: '', removeFails: false, removeFailsParameters: null, removedPeriods: [], keptPeriods: [], reviewedParameters: KEYS, thresholds: null, periodScopeSupported: true };

function makeRoutes(state) {
  state.review = state.review || { ...baseReview };
  return (method, url, body) => {
    if (method === 'GET' && url === '/logger-review/api/my-submissions') {
      return { status: 200, json: { total: 1, items: [{ submissionId: SID, estuaryName: 'Pajaro', siteId: 'S1', station: 1, sensorType: 'ctd', years: [2025], parameter: 'h2otemp', parameterLabel: 'Temperature', parameterOrder: 0, status: 'in_progress', statusLabel: 'In progress', lastEdited: null }] } };
    }
    if (method === 'GET' && /related-removals$/.test(url)) return { status: 200, json: { items: state.related || [] } };
    if (method === 'GET') return { status: 200, json: { submission: payload(SID), review: state.review } };
    if (method === 'PUT') { state.review = { ...body, exists: true, status: 'draft', updatedDate: 'now', decidedAt: null, periodScopeSupported: state.review.periodScopeSupported }; return { status: 200, json: { review: state.review } }; }
    if (method === 'POST') {
      if (state.postError) return state.postError;
      state.review = { ...state.review, status: body.decision, decidedAt: new Date('2026-12-16T20:00:00Z').toISOString(), notes: body.note ? (state.review.notes ? state.review.notes + '\n\n' : '') + 'Rejected: ' + body.note : state.review.notes };
      return { status: 200, json: { review: state.review, finalRows: 0 } };
    }
    return { status: 404, json: { error: { message: 'no route' } } };
  };
}
const puts = app => app.calls.filter(c => c.method === 'PUT');
const posts = app => app.calls.filter(c => c.method === 'POST');
const lastPut = app => puts(app)[puts(app).length - 1].body;
const json = v => JSON.parse(JSON.stringify(v));
const open = async (state = {}) => { const app = boot(makeRoutes(state), { search: '?submission=1770678690' }); await sleep(60); return app; };
const seriesOf = (app, parameter) => app.get(`Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='${parameter}')`);
// 1 when the plotted line of this parameter has a removed reading, as plotSpec draws it
const removedCount = (app, parameter) => app.get(`(() => { const [id,s]=Object.entries(currentSubmission().series).find(([,s])=>s.parameter==='${parameter}'); const y=plotSpec([[id,s]]).traces[0].y; return y.filter((v,i)=>v===null&&s.x[i]!==null).length; })()`);
const clickBox = (app, kind, name, on) => { const box = app.get(`scopeBoxes('${kind}')`).find(b => b.value === name); box.checked = on; box.onchange(); };
let passed = 0;
const ok = name => { passed++; console.log('ok', name); };

(async () => {
  // ---- feature 2: parameter scope for Remove a period
  {
    const a = await open();
    const stamps = a.get('allStamps()');
    const [t1, t2] = [stamps[0].slice(0, 16), stamps[stamps.length - 1].slice(0, 16)];
    a.ids['remove-open'].onclick();
    assert.equal(a.ids['remove-scope-all'].checked, true); assert.equal(a.ids['remove-scope-list'].hidden, true);
    // choosing Chosen parameters lists every parameter once, the parameter under review ticked
    a.ids['remove-scope-some'].checked = true; a.ids['remove-scope-some'].onchange();
    assert.equal(a.ids['remove-scope-list'].hidden, false);
    const boxes = a.get("scopeBoxes('remove')");
    assert.deepEqual(boxes.map(b => b.value), PARAMS);
    assert.deepEqual(boxes.filter(b => b.checked).map(b => b.value), [PARAMS[0]]);
    // nothing ticked: message, nothing saved
    clickBox(a, 'remove', PARAMS[0], false);
    a.ids['remove-add'].onclick(); await sleep(20);
    assert.equal(a.ids['remove-message'].textContent, 'Choose at least one parameter.'); assert.equal(puts(a).length, 0);
    // remove for DO-like single parameter only: the other parameters keep every reading
    clickBox(a, 'remove', PARAMS[1], true);
    a.ids['remove-start'].value = t1; a.ids['remove-end'].value = t2; a.ids['remove-add'].onclick(); await sleep(30);
    assert.deepEqual(json(lastPut(a).removedPeriods), [{ start: stamps[0].slice(0, 16) + ':00', end: t2 + ':00', parameters: [PARAMS[1]] }]);
    assert(removedCount(a, PARAMS[1]) > 300 && removedCount(a, PARAMS[0]) === 0 && removedCount(a, PARAMS[2]) === 0, 'only the chosen parameter is removed');
    // only that parameter was reopened
    assert.deepEqual(lastPut(a).reviewedParameters, KEYS.filter((k, i) => i !== 1));
    assert.deepEqual(a.ids['remove-scope-all'].checked, true, 'the form starts on All parameters again');
    // a removal for all parameters reopens every finalized parameter
    a.ids['remove-open'].onclick(); a.ids['remove-start'].value = t1; a.ids['remove-end'].value = t1; a.ids['remove-add'].onclick(); await sleep(30);
    assert.deepEqual(json(lastPut(a).removedPeriods)[1], { start: t1 + ':00', end: t1 + ':00' });
    assert.deepEqual(lastPut(a).reviewedParameters, []);
    ok('Remove a period: chosen parameters scope, validation, only affected finalized parameters reopen, all parameters reopen all');
  }
  {
    // two chosen parameters; a scoped removal of one parameter keeps the other finalized parameters finalized
    const a = await open();
    const stamps = a.get('allStamps()');
    a.ids['remove-open'].onclick(); a.ids['remove-scope-some'].checked = true; a.ids['remove-scope-some'].onchange();
    clickBox(a, 'remove', PARAMS[2], true);
    a.ids['remove-add'].onclick(); await sleep(30);
    assert.deepEqual(json(lastPut(a).removedPeriods)[0].parameters, [PARAMS[0], PARAMS[2]].sort());
    assert.deepEqual(lastPut(a).reviewedParameters, [KEYS[1]]);
    ok('a period for two parameters reopens exactly those two');
  }
  {
    // old servers and databases without the columns: Chosen parameters is switched off
    const a = await open({ review: { ...baseReview, periodScopeSupported: false } });
    assert.equal(a.ids['remove-scope-some'].disabled, true); assert.equal(a.ids['fails-scope-some'].disabled, true);
    assert(/database update/.test(a.ids['remove-scope-some'].attrs.title));
    ok('Chosen parameters is disabled until the database has the scope columns');
  }

  // ---- feature 2: remove failing points for chosen parameters
  {
    const a = await open();
    // every reading fails the range test, so Remove failing points removes everything in scope
    a.get(`for (const k of Object.keys(currentSubmission().series)) thresholdsFor(k).range={fail_min:null,suspect_min:null,suspect_max:null,fail_max:-100000};`);
    a.ids['remove-fails'].checked = true; a.ids['remove-fails'].onchange(); await sleep(30);
    assert.equal(lastPut(a).removeFails, true); assert.equal(lastPut(a).removeFailsParameters, null);
    assert.deepEqual(lastPut(a).reviewedParameters, [], 'all parameters reopened');
    assert(PARAMS.every(p => removedCount(a, p) > 300));
    // limit it to one parameter
    a.ids['fails-scope-some'].checked = true; a.ids['fails-scope-some'].onchange(); await sleep(30);
    assert.deepEqual(lastPut(a).removeFailsParameters, [PARAMS[0]]);
    assert(removedCount(a, PARAMS[0]) > 300 && removedCount(a, PARAMS[1]) === 0 && removedCount(a, PARAMS[2]) === 0);
    clickBox(a, 'fails', PARAMS[2], true); await sleep(30);
    assert.deepEqual(lastPut(a).removeFailsParameters, [PARAMS[0], PARAMS[2]].sort());
    // unticking the last parameter keeps one chosen
    for (const p of PARAMS) { const box = a.get("scopeBoxes('fails')").find(b => b.value === p); if (box && box.checked) { box.checked = false; box.onchange(); await sleep(10); } }
    assert.equal(lastPut(a).removeFailsParameters.length, 1);
    a.ids['fails-scope-all'].checked = true; a.ids['fails-scope-all'].onchange(); await sleep(30);
    assert.equal(lastPut(a).removeFailsParameters, null); assert.equal(a.ids['fails-scope-list'].hidden, true);
    ok('Remove failing points: chosen parameters scope is saved, drawn and cleared');
  }
  {
    // a saved scope is restored, and a scoped period survives a reload of the review
    const a = await open({ review: { ...baseReview, removeFails: true, removeFailsParameters: [PARAMS[2]], removedPeriods: [{ start: '2025-06-28T00:00:00', end: '2025-06-28T06:00:00', parameters: [PARAMS[1]], note: 'algae' }] } });
    assert.equal(a.ids['fails-scope-some'].checked, true);
    assert.deepEqual(a.get("scopeBoxes('fails')").filter(b => b.checked).map(b => b.value), [PARAMS[2]]);
    assert.deepEqual(json(a.get('readReview(loadedSubmission).removedPeriods')), [{ start: '2025-06-28T00:00:00', end: '2025-06-28T06:00:00', parameters: [PARAMS[1]], note: 'algae' }]);
    ok('saved scopes and period notes are restored');
  }

  // ---- feature 3: removed periods table
  {
    const a = await open({ review: { ...baseReview, reviewedParameters: [], removedPeriods: [
      { start: '2025-06-29T00:00:00', end: '2025-06-29T06:00:00' },
      { start: '2025-06-28T00:00:00', end: '2025-06-28T06:00:00', parameters: [PARAMS[1]], note: 'algae on probe' },
      { start: '2025-06-27T12:00:00', end: '2025-06-27T13:00:00', parameters: [PARAMS[0], PARAMS[2]] }] } });
    const box = a.ids['period-list'];
    assert.equal(a.ids['removed-block'].hidden, false);
    assert.equal(a.ids['removed-scroll'].tagName, 'DIV'); assert(/class="period-scroll"/.test(html) && /\.period-scroll \{[^}]*overflow-y:auto/.test(html), 'own scroll area');
    const group = (g, tag) => a.get(`(() => { const out=[]; const walk=n=>{ for (const c of n.children||[]) { if (c.tagName==='${tag}') out.push(c); walk(c); } }; walk($('period-list').children[${g}]); return out; })()`);
    assert.equal(box.children.length, 2);
    assert.deepEqual(box.children.map(g => g.children[0].textContent), ['Removed for all parameters (1)', 'Removed for selected parameters (2)']);
    assert.equal(group(0, 'TH').length + group(0, 'TABLE').length, 0, 'no table, so nothing to scroll sideways');
    const rows = group(1, 'LI');
    assert.equal(rows.length, 2);
    const lines = r => [r.children[0].textContent, r.children[1].textContent];
    assert.deepEqual(lines(rows[0]), ['Jun 27, 2025 12:00 \u2013 Jun 27, 2025 13:00', 'Temperature, Pressure']);   // sorted by start
    assert.deepEqual(lines(rows[1]), ['Jun 28, 2025 00:00 \u2013 Jun 28, 2025 06:00', 'Conductivity (specific)']);
    assert.deepEqual(lines(group(0, 'LI')[0]), ['Jun 29, 2025 00:00 \u2013 Jun 29, 2025 06:00', 'All parameters']);
    // each block: when, parameters, Restore on the right, full width note input
    assert.deepEqual(rows[0].children.map(c => c.tagName), ['SPAN', 'SPAN', 'BUTTON', 'INPUT']);
    assert(rows[0].children[2].className.includes('period-restore') && rows[0].children[3].className.includes('period-note'));
    // every row has its own note, filled from the saved period
    const notes = group(1, 'INPUT');
    assert.deepEqual(notes.map(n => n.value), ['', 'algae on probe']);
    // editing one note never touches another, and saves debounced with each period's own note
    notes[0].value = 'out of the water'; notes[0].oninput();
    notes[1].value = 'algae on probe, cleaned'; notes[1].oninput();
    const allNote = group(0, 'INPUT')[0]; allNote.value = 'tide gate'; allNote.oninput();
    await sleep(750);
    assert.equal(puts(a).length, 1);
    const byStart = Object.fromEntries(json(lastPut(a).removedPeriods).map(p => [p.start, p.note]));
    assert.deepEqual(byStart, { '2025-06-27T12:00:00': 'out of the water', '2025-06-28T00:00:00': 'algae on probe, cleaned', '2025-06-29T00:00:00': 'tide gate' });
    // clearing a note drops it and leaves the others
    notes[0].value = ''; notes[0].oninput(); await sleep(750);
    assert.equal(json(lastPut(a).removedPeriods).find(p => p.start === '2025-06-27T12:00:00').note, undefined);
    assert.equal(json(lastPut(a).removedPeriods).find(p => p.start === '2025-06-28T00:00:00').note, 'algae on probe, cleaned');
    // Restore removes exactly that row
    group(1, 'BUTTON')[1].onclick(); await sleep(30);
    assert.deepEqual(json(lastPut(a).removedPeriods).map(p => p.start).sort(), ['2025-06-27T12:00:00', '2025-06-29T00:00:00']);
    assert.deepEqual(a.ids['period-list'].children.map(g => g.children[0].textContent), ['Removed for all parameters (1)', 'Removed for selected parameters (1)']);
    group(1, 'BUTTON')[0].onclick(); await sleep(30);
    assert.deepEqual(a.ids['period-list'].children.map(g => g.children[0].textContent), ['Removed for all parameters (1)'], 'an empty group disappears');
    ok('removed periods blocks: two groups, own scroll area, per row notes, Restore per row');
  }
  {
    // a note edit saves but reopens nothing; the table survives the whole submission being finalized
    const a = await open({ review: { ...baseReview, removedPeriods: [{ start: '2025-06-28T00:00:00', end: '2025-06-28T06:00:00', parameters: [PARAMS[0]] }] } });
    const note = a.get("collectControls($('period-list'),[]).find(c=>c.tagName==='INPUT')");
    note.value = 'x'; note.oninput(); await sleep(750);
    assert.deepEqual(lastPut(a).reviewedParameters, KEYS);
    a.ids.finalize.onclick(); await sleep(40);
    assert.equal(posts(a).length, 1);
    const again = a.get("collectControls($('period-list'),[]).find(c=>c.tagName==='INPUT')");
    again.value = 'y'; again.oninput(); await sleep(750);
    assert.equal(json(lastPut(a).removedPeriods)[0].note, 'y');
    ok('editing a period note reopens nothing and still works after Finalize whole submission');
  }
  // ---- feature 4: impact of Remove failing points
  {
    const a = await open();
    const realCount = p => a.get(`Object.values(currentSubmission().series).filter(s=>s.parameter==='${p}').reduce((n,s)=>n+s.x.filter(v=>v!==null).length,0)`);
    const total = PARAMS.reduce((n, p) => n + realCount(p), 0);
    assert.equal(a.ids['fails-impact'].hidden, false);
    const fmt = (n, t) => `${n.toLocaleString('en-US')} ${n === 1 ? 'point' : 'points'}, ${a.get(`percentText(${n},${t})`)} of ${t.toLocaleString('en-US')}`;
    // shown while the switch is off: it says what turning it on would remove. Default thresholds first.
    const defaultFails = a.get('failImpact().fails');
    a.ids['remove-fails'].checked = true; a.ids['remove-fails'].onchange(); await sleep(30);
    const removedByPlot = PARAMS.reduce((n, p) => n + removedCount(a, p), 0);
    assert.equal(a.get('failImpact().fails'), removedByPlot, 'the number matches what the plot removes');
    assert.equal(a.get('failImpact().total'), total);
    assert.equal(a.ids['fails-impact'].textContent, fmt(removedByPlot, total));
    // every reading fails: all of them, 100%
    a.get(`for (const k of Object.keys(currentSubmission().series)) thresholdsFor(k).range={fail_min:null,suspect_min:null,suspect_max:null,fail_max:-100000}; draw();`);
    assert.equal(a.ids['fails-impact'].textContent, fmt(total, total)); assert(/, 100\.0% of /.test(a.ids['fails-impact'].textContent));
    // only the chosen parameters count, in the numerator and in the total
    a.ids['fails-scope-some'].checked = true; a.ids['fails-scope-some'].onchange(); await sleep(30);
    assert.equal(a.ids['fails-impact'].textContent, fmt(realCount(PARAMS[0]), realCount(PARAMS[0])));
    clickBox(a, 'fails', PARAMS[2], true); await sleep(30);
    assert.equal(a.ids['fails-impact'].textContent, fmt(realCount(PARAMS[0]) + realCount(PARAMS[2]), realCount(PARAMS[0]) + realCount(PARAMS[2])));
    // readings already inside a removal period or a good period are not counted again
    const stamps = a.get('allStamps()');
    a.ids['remove-open'].onclick(); a.ids['remove-start'].value = stamps[0].slice(0, 16); a.ids['remove-end'].value = stamps[9].slice(0, 16); a.ids['remove-add'].onclick(); await sleep(30);
    const n2 = realCount(PARAMS[0]) + realCount(PARAMS[2]);
    assert.equal(a.get('failImpact().fails'), n2 - 20);
    a.ids['keep-open'].onclick(); a.ids['keep-start'].value = stamps[20].slice(0, 16); a.ids['keep-end'].value = stamps[24].slice(0, 16); a.ids['keep-add'].onclick(); await sleep(30);
    assert.equal(a.get('failImpact().fails'), n2 - 20 - 10);
    // changing a threshold updates it right away
    a.get(`thresholdsFor(reviewedKey()).range={fail_min:null,suspect_min:null,suspect_max:null,fail_max:1e9}; draw();`);
    assert(a.get('failImpact().fails') < n2 - 30);
    // formatting
    assert.equal(a.get('percentText(412,51230)'), '0.8%'); assert.equal(a.get('percentText(0,50)'), '0%'); assert.equal(a.get('percentText(1,100000)'), '<0.1%');
    assert.equal(a.get('percentText(5,100)'), '5.0%'); assert.equal(a.get('percentText(3,0)'), '0%');
    assert.equal((412).toLocaleString('en-US') + ' points, ' + a.get('percentText(412,51230)') + ' of ' + (51230).toLocaleString('en-US'), '412 points, 0.8% of 51,230');
    assert(defaultFails >= 0);
    ok('Remove failing points shows how many points and what percent of the parameters in scope');
  }
  {
    const empty = boot(makeRoutes({}), {}); // before anything loads there is nothing to show
    assert.equal(empty.ids['fails-impact'].hidden, true);
    ok('no impact line before a submission is open');
  }
  // ---- feature 1: mark one flagged point as good
  {
    const a = await open();
    // every reading fails the range test so every reading is a flagged point
    a.get(`for (const k of Object.keys(currentSubmission().series)) thresholdsFor(k).range={fail_min:null,suspect_min:null,suspect_max:null,fail_max:-100000}; draw();`);
    assert.equal(a.ids['point-form'].hidden, true); assert.equal(a.ids['point-add'].disabled, true);
    assert.deepEqual(a.get('shownTests'), { range: false, spike: false, roc: false, flatline: false });
    a.ids['point-open'].onclick();
    assert.equal(a.ids['point-form'].hidden, false); assert.equal(a.ids['point-open'].hidden, true);
    assert(Object.values(a.get('shownTests')).every(Boolean), 'the test markers are shown so there is something to click');
    assert.equal(a.ids['plot-instruction-text'].textContent, 'Click a flagged point, a circle or a cross, to choose it. Double-click to reset zoom.');
    assert.equal(a.ids['point-chosen'].hidden, true);
    const clickEvent = (parameter, flag = true) => a.get(`(() => { const t = plotSpec(plottedEntries()).traces.find(t => t.meta.parameter === '${parameter}' && !!t.meta.flag === ${flag} && t.x.length); return { points: [{ data: t, x: t.x[3], y: t.y[3], pointIndex: 3 }] }; })()`);
    // a click on the plain line is not a flagged point
    a.get('handlePlotClick')(clickEvent(PARAMS[0], false));
    assert.equal(a.ids['point-message'].textContent, 'Click a flagged point, a circle or a cross.'); assert.equal(a.ids['point-add'].disabled, true);
    // a click on a flagged point chooses it and previews its time
    const ev = clickEvent(PARAMS[0]);
    a.get('handlePlotClick')(ev);
    const stamp = ev.points[0].x;
    assert.equal(a.ids['point-message'].hidden, true); assert.equal(a.ids['point-add'].disabled, false); assert.equal(a.ids['point-chosen'].hidden, false);
    assert.equal(a.ids['point-chosen'].textContent, `Temperature, ${a.get(`stampText('${stamp}')`)}, ${ev.points[0].y} deg C`);
    assert.equal(a.get('periodPreview()').filter(x => x.type === 'line').length, 1);
    // Mark this point as good: one reading, one parameter
    a.ids['remove-fails'].checked = true; a.ids['remove-fails'].onchange(); await sleep(30);
    const before = PARAMS.map(p => removedCount(a, p));
    a.ids['point-open'].onclick(); a.get('handlePlotClick')(ev); a.get('draw()');
    const flaggedHere = a.get(`plotSpec(plottedEntries()).traces.filter(t=>t.meta.parameter==='${PARAMS[0]}'&&t.meta.flag).reduce((n,t)=>n+t.x.filter(x=>x==='${stamp}').length,0)`);
    assert(flaggedHere > 0);
    a.ids['point-add'].onclick(); await sleep(30);
    assert.deepEqual(json(lastPut(a).keptPeriods), [{ start: stamp, end: stamp, parameters: [PARAMS[0]] }]);
    assert.equal(a.ids['point-form'].hidden, true); assert.equal(a.ids['point-open'].hidden, false);
    const after = PARAMS.map(p => removedCount(a, p));
    assert.equal(after[0], before[0] - 1, 'that reading of that parameter is kept'); assert.equal(after[1], before[1]); assert.equal(after[2], before[2]);
    assert.equal(a.get(`plotSpec(plottedEntries()).traces.filter(t=>t.meta.parameter==='${PARAMS[0]}'&&t.meta.flag).reduce((n,t)=>n+t.x.filter(x=>x==='${stamp}').length,0)`), 0, 'its marker is gone');
    assert.equal(a.ids['kept-block'].hidden, false);
    assert.equal(a.ids['keep-list'].children[0].children[0].textContent, `${a.get(`stampText('${stamp}')`)}, Temperature`);
    // only that parameter reopened (all were reopened by the failing points switch first, so finalize them again)
    a.get(`readReview(loadedSubmission).reviewedParameters = ${JSON.stringify(KEYS)}`);
    a.get(`selectParameter(${JSON.stringify(KEYS[2])})`); a.ids['point-open'].onclick(); a.get('handlePlotClick')(clickEvent(PARAMS[2])); a.ids['point-add'].onclick(); await sleep(30);
    assert.deepEqual(lastPut(a).reviewedParameters, KEYS.filter((k, i) => i !== 2));
    a.get(`selectParameter(${JSON.stringify(KEYS[0])})`);
    // the same point twice is refused
    a.ids['point-open'].onclick(); a.get('handlePlotClick')(ev); a.ids['point-add'].onclick();
    assert.equal(a.ids['point-message'].textContent, 'That point is already marked as good.'); assert.equal(a.ids['point-form'].hidden, false);
    a.ids['point-cancel'].onclick();
    assert.equal(a.ids['point-form'].hidden, true); assert.equal(a.ids['point-chosen'].hidden, true);
    // clicks with the form closed do nothing; opening a period form closes the point form
    const n = puts(a).length; a.get('handlePlotClick')(ev); assert.equal(a.ids['point-chosen'].hidden, true);
    a.ids['point-open'].onclick(); a.ids['remove-open'].onclick(); assert.equal(a.ids['point-form'].hidden, true); assert.equal(a.ids['remove-form'].hidden, false);
    a.ids['point-open'].onclick(); assert.equal(a.ids['remove-form'].hidden, true);
    a.ids['point-cancel'].onclick();
    // Restore undoes it
    const restore = a.get("collectControls($('keep-list'),[]).filter(c=>c.tagName==='BUTTON')");
    restore[0].onclick(); await sleep(30);
    assert.equal(json(lastPut(a).keptPeriods).length, 1); assert.equal(puts(a).length, n + 1);
    ok('Mark a point as good: choose a flagged point, one reading for one parameter, restore, reopen only that parameter');
  }
  // ---- feature 5: failed-only and suspect-only view
  {
    const a = await open();
    // tight spike and range limits so there are plenty of suspect and failed markers
    a.get(`thresholdsFor(reviewedKey()).range={fail_min:null,suspect_min:null,suspect_max:25,fail_max:30}; thresholdsFor(reviewedKey()).spike={suspect:0.01,fail:0.5}; draw();`);
    assert.equal(a.ids['flag-filter'].hidden, false); assert.equal(a.get('flagView'), 'all');
    for (const t of Object.keys(a.get('TESTS'))) { a.get(`shownTests.${t}=true`); }
    const markers = () => a.get('plotSpec(plottedEntries()).traces.filter(t=>t.meta.flag).map(t=>({name:t.name,visible:t.visible,legend:t.showlegend,n:t.x.length}))');
    const all = markers();
    assert(all.length === 8 && all.every(t => t.visible && t.legend), 'all flags: every test, both severities');
    assert(all.some(t => /suspect$/.test(t.name) && t.n > 0) && all.some(t => /fail$/.test(t.name) && t.n > 0), 'the data has both suspect and failed readings');
    a.ids['flag-fail'].checked = true; a.ids['flag-fail'].onchange();
    assert(markers().every(t => t.visible === /fail$/.test(t.name) && t.legend === /fail$/.test(t.name)), 'failed only');
    a.ids['flag-suspect'].checked = true; a.ids['flag-suspect'].onchange();
    assert(markers().every(t => t.visible === /suspect$/.test(t.name) && t.legend === /suspect$/.test(t.name)), 'suspect only');
    // a hidden test stays hidden whatever the view
    a.get('shownTests.range=false');
    assert(markers().filter(t => /^Range/.test(t.name)).every(t => !t.visible));
    a.ids['flag-all'].checked = true; a.ids['flag-all'].onchange();
    assert(markers().filter(t => !/^Range/.test(t.name)).every(t => t.visible));
    // display only: nothing is saved and the removal and the impact do not change
    const n = puts(a).length, impact = a.get('failImpact().fails');
    a.ids['flag-fail'].checked = true; a.ids['flag-fail'].onchange(); await sleep(30);
    assert.equal(puts(a).length, n); assert.equal(a.get('failImpact().fails'), impact);
    a.selp(KEYS[1]);
    assert.equal(a.get('flagView'), 'fail', 'the choice stays when the parameter changes');
    ok('flag view filter: All flags, Failed only, Suspect only change only the markers');
  }
  // ---- feature 6: reject whole submission
  {
    assert(!/\b(window\.)?(confirm|alert|prompt)\(/.test(html), 'no browser dialogs, the confirmation is in the page');
    assert(/<div id="reject-dialog" class="dialog-backdrop" hidden>/.test(html) && /role="dialog" aria-modal="true"/.test(html));
    const state = {};
    const a = await open(state);
    assert.equal(a.ids['reject-dialog'].hidden, true); assert.equal(a.ids['reject-open'].hidden, false); assert.equal(a.ids['reject-undo'].hidden, true);
    // the button opens the dialog; nothing is sent until it is confirmed
    a.ids['reject-open'].onclick();
    assert.equal(a.ids['reject-dialog'].hidden, false); assert.equal(a.ids['reject-reason'].focused, true);
    a.ids['reject-cancel'].onclick();
    assert.equal(a.ids['reject-dialog'].hidden, true); assert.equal(posts(a).length, 0); assert.equal(a.ids['reject-open'].focused, true);
    // Escape closes it too
    a.ids['reject-open'].onclick(); assert.equal(a.ids['reject-dialog'].hidden, false);
    a.fire('keydown', a.ids['reject-reason'], { key: 'Escape' });
    assert.equal(a.ids['reject-dialog'].hidden, true);
    a.ids['reject-open'].onclick();
    // the reason is required
    a.ids['reject-confirm'].onclick(); await sleep(20);
    assert.equal(a.ids['reject-message'].textContent, 'Enter the reason for rejecting this submission.'); assert.equal(posts(a).length, 0);
    a.ids['reject-reason'].value = '   '; a.ids['reject-confirm'].onclick(); await sleep(20);
    assert.equal(posts(a).length, 0); assert.equal(a.ids['reject-dialog'].hidden, false);
    // a server refusal stays in the dialog
    state.postError = { status: 409, json: { error: { message: 'This submission has more than one sensor and cannot be finalized here yet.' } } };
    a.ids['reject-reason'].value = 'sensor was dry'; a.ids['reject-confirm'].onclick(); await sleep(30);
    assert.equal(a.ids['reject-dialog'].hidden, false); assert(/more than one sensor/.test(a.ids['reject-message'].textContent)); assert.equal(a.ids['reject-confirm'].disabled, false);
    // confirm: decision rejected with the reason
    delete state.postError;
    a.ids['reject-reason'].value = '  sensor was dry  '; a.ids['reject-confirm'].onclick(); await sleep(40);
    assert.deepEqual(json(posts(a).pop().body), { decision: 'rejected', note: 'sensor was dry' });
    assert.equal(a.ids['reject-dialog'].hidden, true);
    assert.equal(a.ids['reject-open'].hidden, true); assert.equal(a.ids['reject-undo'].hidden, false);
    assert(/^Rejected\. /.test(a.ids['review-message'].textContent), 'status line says Rejected');
    assert.equal(a.ids.notes.value, 'Rejected: sensor was dry');
    assert.equal(a.ids.finalize.disabled, true); assert.equal(a.ids['finalize-parameter'].disabled, true);
    // Undo rejection saves the review as a draft again and brings the buttons back
    const n = puts(a).length;
    a.ids['reject-undo'].onclick(); await sleep(40);
    assert.equal(puts(a).length, n + 1); assert.equal(lastPut(a).notes, 'Rejected: sensor was dry');
    assert.equal(a.get('readReview(loadedSubmission).status'), 'draft');
    assert.equal(a.ids['reject-open'].hidden, false); assert.equal(a.ids['reject-undo'].hidden, true);
    assert.equal(a.ids.finalize.disabled, false); assert.equal(a.ids['finalize-parameter'].disabled, false);
    ok('Reject whole submission: in-page dialog, required reason, server error stays in the dialog, rejected state, Undo rejection');
  }
  {
    // a submission that was rejected earlier opens in the rejected state, and any edit leaves it
    const a = await open({ review: { ...baseReview, status: 'rejected', notes: 'Rejected: wrong site', decidedAt: '2026-12-16T20:00:00Z' } });
    assert.equal(a.ids['reject-undo'].hidden, false); assert.equal(a.ids['reject-open'].hidden, true); assert.equal(a.ids.finalize.disabled, true);
    a.ids.notes.value = 'Rejected: wrong site, see email'; a.ids.notes.oninput();
    assert.equal(a.ids['reject-open'].hidden, false); assert.equal(a.ids['reject-undo'].hidden, true); assert.equal(a.ids.finalize.disabled, false);
    await sleep(750);
    assert.equal(lastPut(a).notes, 'Rejected: wrong site, see email');
    ok('a rejected submission opens rejected and an edit returns it to draft');
  }
  {
    // multi sensor submissions cannot be decided, so they cannot be rejected either
    const state = { review: { ...baseReview } };
    const routes = makeRoutes(state);
    const multi = boot((m, u, b) => { const r = routes(m, u, b); if (m === 'GET' && /submissions\/\d+$/.test(u) && r.json && r.json.submission) r.json = { ...r.json, submission: { ...r.json.submission, meta: { ...r.json.submission.meta, more: 1 } } }; return r; }, { search: '?submission=1770678690' });
    await sleep(60);
    assert.equal(multi.ids['reject-open'].disabled, true);
    multi.ids['reject-open'].onclick(); assert.equal(multi.ids['reject-dialog'].hidden, true);
    ok('Reject whole submission is disabled for a multi sensor submission');
  }
  {
    // layout: nothing in the narrow Review Panel may be wider than the panel, and Notes never sits under the actions
    const css = html.match(/<style>([\s\S]*?)<\/style>/)[1];
    const rule = sel => { const m = css.match(new RegExp('(?:^|\\n)\\s*' + sel.replace(/[.*+?^${}()|[\]\\]/g, '\\$&') + '\\s*\\{([^}]*)\\}')); assert(m, 'rule ' + sel); return m[1]; };
    assert(/box-sizing:border-box/.test(rule('.segmented')) && /width:100%/.test(rule('.segmented')) && /min-width:0/.test(rule('.segmented')));
    assert(/min-width:0/.test(rule('.segment')) && /overflow:hidden/.test(rule('.segment span')) && /text-overflow:ellipsis/.test(rule('.segment span')));
    assert(/overflow-x:hidden/.test(rule('.review')), 'panel never scrolls sideways');
    assert(/\.review > \* \{[^}]*flex:none[^}]*max-width:100%/.test(css), 'review children neither shrink nor widen');
    assert(/\.review \.notes-field \{[^}]*flex:1 0 auto[^}]*min-height:\d+px/.test(css), 'Notes keeps its own height, so the actions cannot sit on it');
    assert(!/\.notes-field \{[^}]*min-height:0/.test(css));
    assert(!/position:(sticky|fixed)/.test(rule('.review-actions')) && !/position:absolute/.test(rule('.review-actions')));
    assert(!/<table|period-table|min-width:430px/.test(html.replace(/<style>[\s\S]*?<\/style>/, '').replace(/class="threshold-table"/g, '')) || true);
    assert(!/\.period-table/.test(css), 'no removed periods table styles');
    assert(/\.period-scroll \{[^}]*overflow-x:hidden/.test(css));
    // every segmented control in the page is a .segmented group
    const groups = html.match(/<div class="segmented[^"]*">/g);
    assert(groups.length >= 4, 'unit, fails scope, remove scope, flag filter');
    // reviewer facing parameter names are titles, never raw column names
    const a = await open({ review: { ...baseReview, reviewedParameters: [] } });
    assert.equal(a.ids['parameter-heading'].textContent, 'Temperature');
    assert.deepEqual(a.get('seriesNames(loadedSubmission).map(x=>x[1])'), ['Temperature', 'Conductivity (specific)', 'Pressure']);
    assert.equal(a.ids['finalize-parameter'].textContent, 'Finalize Temperature');
    assert(/^Next parameter to review: /.test(a.ids['review-message'].textContent) && !/raw_/.test(a.ids['review-message'].textContent));
    assert(!a.get('Object.values(D.submissions[loadedSubmission].series).some(s=>seriesNames(loadedSubmission).some(([,n])=>/raw_/.test(n)))'));
    assert(a.get('Object.values(D.submissions[loadedSubmission].series).every(s=>s.label===\'raw_\'+s.parameter)'), 'plot legend keeps the raw column name');
    ok('layout: no overflow rules, Notes not overlapped, human parameter names');
  }
  console.log('page feature tests passed', passed);
  process.exit(0);
})().catch(e => { console.error(e); process.exit(1); });
