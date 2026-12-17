// Mock DOM harness for proj/templates/logger_review.html. No browser. Used by page_test.js and removal_dump.js.
const fs = require('fs'), vm = require('vm'), assert = require('assert'), path = require('path');
const ROOT = path.resolve(__dirname, '../..');
const html = fs.readFileSync(path.join(ROOT, 'proj/templates/logger_review.html'), 'utf8');
const qcSource = fs.readFileSync(path.join(ROOT, 'proj/static/logger_review/qc_tests.js'), 'utf8');

class Element {
  constructor(tag = 'div') {
    this.tagName = tag.toUpperCase(); this.children = []; this.options = []; this.selectedIndex = -1; this.hidden = false;
    this.attrs = {}; this.style = {}; this.dataset = {}; this.classes = new Set(); this.disabled = false; this.textContent = '';
    this.classList = { toggle: (c, on) => (on ? this.classes.add(c) : this.classes.delete(c)), add: c => this.classes.add(c), remove: c => this.classes.delete(c), contains: c => this.classes.has(c) };
    this.rect = { top: 100, bottom: 132, left: 0, right: 140 }; this.offsetHeight = 120; this.scrolled = null;
  }
  get value() { return this.tagName === 'SELECT' ? (this.options[this.selectedIndex]?.value || '') : (this._value ?? ''); }
  set value(v) { if (this.tagName === 'SELECT') this.selectedIndex = this.options.findIndex(o => o.value === v); else this._value = String(v); }
  get innerHTML() { return this._html; }
  set innerHTML(v) { this._html = v; this.children = []; if (this.tagName === 'SELECT') { this.options = []; this.selectedIndex = -1; } }
  add(o) { this.options.push(o); if (this.selectedIndex < 0) this.selectedIndex = 0; }
  appendChild(c) { c.parent = this; this.children.push(c); }
  getBoundingClientRect() { return this.rect; }
  scrollIntoView(o) { this.scrolled = o; }
  replaceChildren(...c) { this.children = c; }
  setAttribute(k, v) { this.attrs[k] = v; }
  removeAttribute(k) { delete this.attrs[k]; }
  contains(node) { return this === node || this.children.some(child => child.contains(node)); }
  focus() { this.focused = true; if (this.onfocusHook) this.onfocusHook(); }
}

// routes: function (method, url, body) -> {status, json} or a promise of it
// tourStorage: the only browser storage the page may use is the tour-seen flag; any other key fails.
// tourDriver: a fake Driver.js factory exposed as window.driver.js.driver.
function boot(routes, { storage = false, tourStorage = null, tourDriver = null, search = '' } = {}) {
  const ids = {}, calls = [], plots = [], docListeners = {}, pushes = [], replaces = [], location = { search, href: '' };
  for (const [, tag, before, id, after] of html.matchAll(/<([a-z][\w-]*)\b([^>]*?)\bid="([^"]+)"([^>]*)>/g)) {
    assert(!ids[id], 'duplicate id ' + id);
    ids[id] = new Element(tag); ids[id].hidden = /\bhidden\b/.test(before + after);
  }
  ids['parameter-picker'].children = [ids['parameter-toggle'], ids['parameter-options']];
  const fetchMock = async (url, opts = {}) => {
    const method = opts.method || 'GET', body = opts.body ? JSON.parse(opts.body) : undefined;
    calls.push({ method, url, body });
    const r = await routes(method, url, body);
    return { ok: r.status >= 200 && r.status < 300, status: r.status, json: async () => r.json };
  };
  const ctx = vm.createContext({
    console, location, history: { replaceState: (st, t, url) => { replaces.push(url); location.search = url.includes('?') ? url.slice(url.indexOf('?')) : ''; }, pushState: (st, t, url) => { pushes.push(url); location.search = url.includes('?') ? url.slice(url.indexOf('?')) : ''; } }, Float64Array, Uint8Array, setTimeout, clearTimeout, fetch: fetchMock,
    Option: function (text, value) { this.text = text; this.value = value; },
    window: { innerHeight: 800, ...(tourDriver ? { driver: { js: { driver: tourDriver } } } : {}) },
    document: { getElementById: id => ids[id], createElement: tag => new Element(tag), addEventListener: (ev, fn) => { (docListeners[ev] ||= []).push(fn); } },
    Plotly: { react: () => Promise.resolve(), newPlot: () => Promise.resolve(), relayout: () => Promise.resolve(), purge: () => Promise.resolve() },
    get localStorage() {
      if (!tourStorage) throw new Error('localStorage must not be used');
      const only = k => assert(['empa.logger-review.tour.v1', 'empa.logger-review.directory-tour.v1'].includes(k), 'only the tour flags may be stored');
      return { getItem: k => { only(k); return tourStorage[k] ?? null; }, setItem: (k, v) => { only(k); tourStorage[k] = String(v); } };
    },
  });
  vm.runInContext(qcSource, ctx);
  for (const [, attrs, code] of html.matchAll(/<script([^>]*)>([\s\S]*?)<\/script>/g)) {
    if (/\bsrc=/.test(attrs)) continue;
    if (code.trim()) vm.runInContext(code, ctx);
  }
  const fire = (ev, target, extra = {}) => (docListeners[ev] || []).forEach(fn => fn({ target, ...extra }));
  return { ids, calls, ctx, fire, pushes, replaces, location, selp: key => vm.runInContext('selectParameter(' + JSON.stringify(key) + ')', ctx), get: code => vm.runInContext(code, ctx) };
}
const sleep = ms => new Promise(r => setTimeout(r, ms));
module.exports = { boot, sleep, html, assert };
