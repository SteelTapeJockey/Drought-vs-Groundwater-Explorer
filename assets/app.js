
// Every control starts at its default, so what the controls say always matches what the page has drawn.
document.querySelectorAll('input, select, textarea').forEach(el => {
  if(el.tagName === 'SELECT'){ const opts = [...el.options], d = opts.findIndex(o => o.defaultSelected); el.selectedIndex = d >= 0 ? d : 0; return; }
  if(el.type === 'checkbox' || el.type === 'radio'){ el.checked = el.defaultChecked; return; }
  if(el.type !== 'file') el.value = el.defaultValue;
});

/* =========================================================================
   NM Drought vs Water Level Dashboard
   ========================================================================= */
(async function(){
"use strict";

/* -------------------------------------------------------------------- */
/* 0. Decompress embedded data                                          */
/* -------------------------------------------------------------------- */
function b64ToBytes(b64){
  const bin = atob(b64);
  const arr = new Uint8Array(bin.length);
  for(let i=0;i<bin.length;i++) arr[i] = bin.charCodeAt(i);
  return arr;
}
function loadGz(b64){
  const bytes = b64ToBytes(b64);
  const text = window.pako.inflate(bytes, {to:'string'});
  return JSON.parse(text);
}

const AQUIFEREXT_DATA = loadGz(AQUIFEREXT_B64); // {names:[...], polygons:[[ [ring,...], ... ], ...]} per name
const STUDY_AREAS = loadGz(STUDYAREAS_B64); // [{name,status,startYear,endYear,link,polys}, ...]
// Built-in site attributes the API does not serve yet (formation, USGS aquifer, aquifer-extent and study-area membership), keyed by source + id
const ENRICH = loadGz(ENRICH_B64);
const AQUIFER_EXTENT_POLYGONS = AQUIFEREXT_DATA.polygons || []; // per name: array of polygons, each = array of rings
const apiState = {live:'idle', liveMsg:'', clusters:'idle', layers:{}, popup:new Map()};
/* -------------------------------------------------------------------- */
/* 0b. Data comes from the NM Unified Water Data API (OGC API - Features) */
/* -------------------------------------------------------------------- */
const API_BASE = NMW.API_BASES[0];       // the Weaver address (nm-water-methods.js)
const API_OLD_BASE = NMW.API_BASES[1];   // the old Cloud Run address: same data, used only when the Weaver address can't be reached
const API_PAGE = 10000;                        // the server's maximum page size
const API_DTW = 'depth_to_water_below_ground_surface';
const CACHE_VER = 4;   // 4: readings re-flagged with the shared qualifier rule (2026-12-02)
const sleep = ms => new Promise(r=>setTimeout(r, ms));
async function apiFetch(url, tries, fopts){
  tries = tries || 4; let lastErr;
  for(let a=0; a<tries; a++){
    try{
      const r = await fetch(url, fopts || (a > 0 ? {cache:'no-store'} : undefined));
      if(r.status === 429 || r.status >= 500){ lastErr = new Error('HTTP '+r.status); await sleep(600 * Math.pow(2, a)); continue; }
      if(!r.ok){ const e = new Error('HTTP '+r.status); e.noRetry = true; throw e; }   // 4xx (not 429): retrying will not help
      return r;
    }catch(e){ lastErr = e; if(e.noRetry) break; if(a < tries-1) await sleep(600 * Math.pow(2, a)); }
  }
  if(url.startsWith(API_BASE) && !(lastErr && lastErr.noRetry)){
    try{ const r = await fetch(API_OLD_BASE + url.slice(API_BASE.length), fopts); if(r.ok) return r; }catch(e){}
  }
  throw lastErr || new Error('API unavailable');
}
async function apiJson(path, params, fopts){ const r = await apiFetch(API_BASE + path + '?' + new URLSearchParams(params), 4, fopts); return r.json(); }
async function apiPool(tasks, n, onDone){
  let next = 0, done = 0; const res = new Array(tasks.length);
  async function worker(){ while(next < tasks.length){ const k = next++; res[k] = await tasks[k](); done++; if(onDone) onDone(done, tasks.length); } }
  await Promise.all(Array.from({length:Math.min(n, tasks.length)}, worker));
  return res;
}
// every feature of a collection (all pages, 4 at a time). opts.geometry keeps the point geometry.
async function apiFeatures(collection, params, onProgress, opts){
  opts = opts || {};
  const base = Object.assign({f:'json', limit:API_PAGE}, opts.geometry ? {} : {skipGeometry:'true'}, params || {});
  let p0 = null;
  for(let a=0; a<4; a++){                       // the service sometimes answers 200 with an empty page while it warms up
    p0 = await apiJson('/collections/'+collection+'/items', Object.assign({offset:0}, base), a > 0 ? {cache:'no-store'} : undefined);
    if(p0 && p0.features && p0.features.length) break;
    if(p0 && p0.numberMatched === 0) break;      // a genuinely empty answer: no warm-up retries
    await sleep(1200 * (a+1));
  }
  if(!p0 || !p0.features) throw new Error('The API answered without a feature list.');
  const feats = p0.features.slice();
  const total = p0.numberMatched != null ? p0.numberMatched : feats.length;
  if(feats.length > 0 && feats.length < total){
    const step = feats.length, offs = [];
    for(let o=step; o<total; o+=step) offs.push(o);
    const pages = await apiPool(offs.map(o=>()=>apiJson('/collections/'+collection+'/items', Object.assign({}, base, {offset:o}))), 4, onProgress);
    pages.forEach(p=>{ for(const f of (p.features||[])) feats.push(f); });
  }
  return {features:feats, total};
}
function setLivePill(txt, tip, cls){
  const el = document.getElementById('live-pill'); if(!el) return;
  el.innerHTML = txt; el.title = tip || ''; el.className = 'pill live ' + (cls || '');
}

// ---- tiny IndexedDB key/value cache (wells + aggregated readings), best-effort ----
function idbOpen(){
  return new Promise((res, rej)=>{
    try{
      const rq = indexedDB.open('nm-hydrograph-cache', 1);
      rq.onupgradeneeded = ()=>rq.result.createObjectStore('kv');
      rq.onsuccess = ()=>res(rq.result); rq.onerror = ()=>rej(rq.error);
    }catch(e){ rej(e); }
  });
}
async function idbGet(key){
  try{ const db = await idbOpen(); return await new Promise((res, rej)=>{ const r = db.transaction('kv').objectStore('kv').get(key); r.onsuccess = ()=>res(r.result); r.onerror = ()=>rej(r.error); }); }
  catch(e){ return undefined; }
}
async function idbSet(key, val){
  try{ const db = await idbOpen(); await new Promise((res, rej)=>{ const tx = db.transaction('kv', 'readwrite'); tx.objectStore('kv').put(val, key); tx.oncomplete = res; tx.onerror = ()=>rej(tx.error); }); return true; }
  catch(e){ return false; }
}
async function idbClear(){ try{ const db = await idbOpen(); await new Promise(res=>{ const tx = db.transaction('kv', 'readwrite'); tx.objectStore('kv').clear(); tx.oncomplete = res; tx.onerror = res; }); }catch(e){} }
const packJson = o => window.pako.deflate(JSON.stringify(o));
const unpackJson = u8 => JSON.parse(window.pako.inflate(u8, {to:'string'}));

function bootUi(){
  const root = document.getElementById('boot'), msg = document.getElementById('boot-msg'), fill = document.getElementById('boot-fill'),
        detail = document.getElementById('boot-detail'), actions = document.getElementById('boot-actions');
  return {
    set(m, frac, d){ if(msg) msg.textContent = m; if(fill && frac != null) fill.style.width = Math.round(frac*100) + '%'; if(detail && d != null) detail.textContent = d; },
    fail(m){ if(msg) msg.textContent = 'Could not load the data'; if(detail) detail.textContent = m; if(fill) fill.style.width = '0%';
      if(actions) actions.innerHTML = '<button class="btn primary" onclick="location.reload()">Try again</button>'; },
    done(){ if(root) root.style.display = 'none'; }
  };
}

const SOURCE_ORDER = ['USGS-NWIS','ST2/CABQ','ST2/PVACD','ST2/BernCo','NMBGMR','ST2/EBID','ISCSevenRivers','ST2/NMOSE-Roswell','WQP'];
const todayStr = new Date().toISOString().slice(0,10);

// optional site attributes the API may start serving; used only if it lists them as queryables
async function apiSiteProps(){
  try{
    const q = await apiJson('/collections/nm_waterlevels_summary/queryables', {f:'json'});
    const have = Object.keys(q.properties || {});
    return ['formation','aquifer','vertical_datum','elevation'].filter(k=>have.includes(k));
  }catch(e){ return []; }
}
async function fetchSiteRows(ui){
  const extra = await apiSiteProps();
  const props = ['source','id','name','usgs_site_id','alternate_site_id','well_depth'].concat(extra).join(',');
  const {features, total} = await apiFeatures('nm_waterlevels_summary', {properties: props}, (d,t)=>ui.set('Loading wells from the API…', 0.02 + 0.06*d/t), {geometry:true});
  apiState.siteDiag = {features:features.length, total};
  return features.map(f=>{
    const p = f.properties || {}, c = (f.geometry && f.geometry.coordinates) || [null, null, null];
    const z = p.elevation != null ? Number(p.elevation) : (c[2] != null ? Number(c[2]) : null);
    return [p.source, String(p.id), p.name || '', c[0], c[1], z, p.well_depth == null ? null : Number(p.well_depth), p.usgs_site_id || null, p.alternate_site_id || '', p.formation || null, p.aquifer || null];
  }).filter(r=>r[3] != null && r[4] != null);
}

/* ---- aggregation of readings into month / year rows (same rules as the original build) ----
   Only depth-to-water readings with a real, non-future date; exact repeats (site, date, time, value) counted once. */
function newAgg(){ return {mon:new Map(), yr:new Map(), seen:new Set(), maxDate:''}; }
// Quality flags carried with every reading (bit set): 1 static, 2 disturbed (pumping / affected / foreign substance...), 4 approved, 8 provisional, 16 manual, 32 continuous logger
function readingFlags(p){
  const q = String(p.qualifier || ''), a = String(p.approval_status_normalized || '').toLowerCase(), sp = String(p.source_parameter_name || '');
  let fl = 0;
  if(/^\s*static\s*$/i.test(q)) fl |= 1;
  if(NMW.isDisturbed(q)) fl |= 2;   // the shared qualifier rule (nm-water-methods.js): "not affected" does not count
  if(a === 'approved') fl |= 4; else if(a === 'provisional') fl |= 8;
  if(/manual/i.test(sp)) fl |= 16; else if(/^\s*groundwater levels\s*$/i.test(sp)) fl |= 32;
  return fl;
}
// aggregate keys carry the flag set in their low 6 bits, so any quality filter can be applied later without re-downloading
function aggAdd(agg, s, d, t, v, fl){
  const dk = s + '|' + d + '|' + t + '|' + v;
  if(agg.seen.has(dk)) return; agg.seen.add(dk);
  fl = fl || 0;
  const y = +d.slice(0,4), m = +d.slice(5,7);
  const mk = (s*100000 + y*12 + (m-1))*64 + fl;
  let a = agg.mon.get(mk); if(!a){ a = [0,0]; agg.mon.set(mk, a); } a[0] += v; a[1]++;
  const yk = (s*10000 + y)*64 + fl; let b = agg.yr.get(yk); if(!b){ b = [0,0,v,v]; agg.yr.set(yk, b); } b[0] += v; b[1]++; if(v < b[2]) b[2] = v; if(v > b[3]) b[3] = v;
  if(d > agg.maxDate) agg.maxDate = d;
}
function aggAddFeature(agg, siteOf, p){
  if(p.parameter_name !== API_DTW) return;
  const v = Number(p.parameter_value); if(!isFinite(v)) return;
  const d = p.date_measured; if(!d || d > todayStr || d < '1800') return;      // drops bad dates such as year 2316
  const s = siteOf(p.source, p.id); if(s == null) return;
  aggAdd(agg, s, d, p.time_measured || '', v, readingFlags(p));
}
const TS_PROPS = 'source,id,parameter_name,parameter_value,date_measured,time_measured,qualifier,approval_status_normalized,source_parameter_name';
async function fetchReadingsInto(agg, siteOf, params, ui, label, fracLo, fracHi){
  const base = Object.assign({f:'json', limit:API_PAGE, skipGeometry:'true', properties:TS_PROPS}, params || {});
  let p0 = null;
  for(let a=0; a<4; a++){                       // warm-up: an empty first page while numberMatched says otherwise
    p0 = await apiJson('/collections/nm_waterlevels_timeseries/items', Object.assign({offset:0}, base), a > 0 ? {cache:'no-store'} : undefined);
    if(p0 && p0.features && (p0.features.length || p0.numberMatched === 0)) break;
    await sleep(1200 * (a+1));
  }
  if(!p0 || !p0.features) throw new Error('The API answered without a feature list.');
  const total = p0.numberMatched != null ? p0.numberMatched : p0.features.length;
  p0.features.forEach(f=>aggAddFeature(agg, siteOf, f.properties));
  let rows = p0.features.length;
  const step = p0.features.length;
  if(step > 0 && step < total){
    const offs = []; for(let o=step; o<total; o+=step) offs.push(o);
    const t0 = performance.now();
    await apiPool(offs.map(o=>async()=>{
      const p = await apiJson('/collections/nm_waterlevels_timeseries/items', Object.assign({}, base, {offset:o}));
      p.features.forEach(f=>aggAddFeature(agg, siteOf, f.properties)); rows += p.features.length;
    }), 6, (d, t)=>{
      const el = (performance.now() - t0) / 1000, eta = d > 0 ? Math.round(el * (t - d) / d) : null;
      ui.set(label, fracLo + (fracHi - fracLo) * (d / t), rows.toLocaleString() + ' of ' + total.toLocaleString() + ' readings' + (eta != null && t - d > 2 ? ' · about ' + (eta >= 90 ? Math.round(eta/60) + ' min' : eta + ' s') + ' left' : ''));
    });
  }
  if(rows < total) throw new Error(`Only ${rows.toLocaleString()} of ${total.toLocaleString()} readings arrived`);   // never keep a partial download
  return {rows, total};
}
function aggToCache(agg, keyOfSite){
  const keys = [], kidx = new Map(); const kOf = s => { let i = kidx.get(s); if(i == null){ i = keys.length; keys.push(keyOfSite(s)); kidx.set(s, i); } return i; };
  const mon = [], yr = [];
  agg.mon.forEach((a, mk)=>{ const fl = mk % 64, base = (mk - fl)/64, s = Math.floor(base/100000), ym = base % 100000; mon.push([kOf(s), Math.floor(ym/12), ym%12+1, a[0], a[1], fl]); });
  agg.yr.forEach((b, yk)=>{ const fl = yk % 64, base = (yk - fl)/64, s = Math.floor(base/10000); yr.push([kOf(s), base % 10000, b[0], b[1], b[2], b[3], fl]); });
  return {ver:CACHE_VER, keys, mon, yr, maxDate:agg.maxDate, savedAt:Date.now()};
}
function aggFromCache(c, siteOfKey){
  const agg = newAgg(); agg.maxDate = c.maxDate || '';
  const sOf = c.keys.map(siteOfKey);
  c.mon.forEach(r=>{ const s = sOf[r[0]]; if(s != null) agg.mon.set((s*100000 + r[1]*12 + (r[2]-1))*64 + r[5], [r[3], r[4]]); });
  c.yr.forEach(r=>{ const s = sOf[r[0]]; if(s != null) agg.yr.set((s*10000 + r[1])*64 + r[6], [r[2], r[3], r[4], r[5]]); });
  return agg;
}
// replace every month from cutKey (YYYYMM) onward with fresh API rows
function aggApplyDelta(agg, deltaAgg, cutKey){
  const cutY = Math.floor(cutKey/100), cutM = cutKey % 100, cutMK = cutY*12 + cutM - 1;
  const ymOf = mk => Math.floor(mk/64) % 100000, yOf = yk => Math.floor(yk/64) % 10000;
  const oldYr = new Map();
  agg.yr.forEach((b, yk)=>{ if(yOf(yk) >= cutY) oldYr.set(yk, b); });
  agg.mon.forEach((a, mk)=>{ if(ymOf(mk) >= cutMK) agg.mon.delete(mk); });
  deltaAgg.mon.forEach((a, mk)=>{ if(ymOf(mk) >= cutMK) agg.mon.set(mk, a); });
  const yks = new Set([...oldYr.keys(), ...[...deltaAgg.yr.keys()].filter(yk=>yOf(yk) >= cutY)]);
  yks.forEach(yk=>{
    const fl = yk % 64, base = (yk - fl)/64, s = Math.floor(base/10000), y = base % 10000; let sum = 0, n = 0;
    for(let m=0; m<12; m++){ const a = agg.mon.get((s*100000 + y*12 + m)*64 + fl); if(a){ sum += a[0]; n += a[1]; } }
    if(!n){ agg.yr.delete(yk); return; }
    const o = oldYr.get(yk), d = deltaAgg.yr.get(yk);
    let mn = Infinity, mx = -Infinity;
    if(o){ mn = Math.min(mn, o[2]); mx = Math.max(mx, o[3]); }
    if(d){ mn = Math.min(mn, d[2]); mx = Math.max(mx, d[3]); }
    agg.yr.set(yk, [sum, n, mn, mx]);
  });
  if(deltaAgg.maxDate > agg.maxDate) agg.maxDate = deltaAgg.maxDate;
}
// month / year rows (one per well and month) for the readings whose flag set passes `pass`
function collapseAgg(agg, finalOf, pass){
  const mon = new Map(), yr = new Map(), r2 = x => Math.round(x*100)/100;
  agg.mon.forEach((a, mk)=>{
    const fl = mk % 64; if(!pass(fl)) return;
    const base = (mk - fl)/64, s = finalOf.get(Math.floor(base/100000)); if(s == null) return;
    const k = s*100000 + base % 100000, t = mon.get(k); if(t){ t[0] += a[0]; t[1] += a[1]; } else mon.set(k, [a[0], a[1]]);
  });
  agg.yr.forEach((b, yk)=>{
    const fl = yk % 64; if(!pass(fl)) return;
    const base = (yk - fl)/64, s = finalOf.get(Math.floor(base/10000)); if(s == null) return;
    const k = s*10000 + base % 10000, t = yr.get(k);
    if(t){ t[0] += b[0]; t[1] += b[1]; if(b[2] < t[2]) t[2] = b[2]; if(b[3] > t[3]) t[3] = b[3]; } else yr.set(k, b.slice());
  });
  const siteMonth = [], siteYear = [];
  mon.forEach((a, k)=>{ const s = Math.floor(k/100000), ym = k % 100000; siteMonth.push([s, Math.floor(ym/12), ym%12+1, r2(a[0]/a[1]), a[1]]); });
  yr.forEach((b, k)=>{ siteYear.push([Math.floor(k/10000), k % 10000, r2(b[0]/b[1]), b[1], b[2], b[3]]); });
  siteMonth.sort((a,b)=>a[0]-b[0] || a[1]-b[1] || a[2]-b[2]);
  siteYear.sort((a,b)=>a[0]-b[0] || a[1]-b[1]);
  return {siteMonth, siteYear};
}
// per-well record fields shown in popups and filters (readings, first/last year, min, max, mean)
function finalizeSiteRecs(sites, siteYear){
  const r2 = x => Math.round(x*100)/100;
  const sum = new Float64Array(sites.length), cnt = new Float64Array(sites.length);
  sites.forEach(rec=>{ rec[5] = 0; rec[6] = null; rec[7] = null; rec[8] = null; rec[9] = null; rec[10] = null; });
  siteYear.forEach(y=>{
    const rec = sites[y[0]];
    rec[5] += y[3]; sum[y[0]] += y[2]*y[3]; cnt[y[0]] += y[3];
    if(rec[6] == null || y[1] < rec[6]) rec[6] = y[1];
    if(rec[7] == null || y[1] > rec[7]) rec[7] = y[1];
    if(rec[8] == null || y[4] < rec[8]) rec[8] = y[4];
    if(rec[9] == null || y[5] > rec[9]) rec[9] = y[5];
  });
  sites.forEach((rec, i)=>{ rec[10] = cnt[i] ? r2(sum[i]/cnt[i]) : null; });
}

async function dataBootstrap(){
  const ui = bootUi(); const t0 = performance.now(); const info = {offline:false, mode:'', rows:0};
  ui.set('Loading wells from the API…', 0.02, 'NM Unified Water Data API');
  // ---- 1. wells
  let rows = null, cachedSites = null;
  try{ rows = await fetchSiteRows(ui); if(rows.length) idbSet('sites', {ver:CACHE_VER, rows, savedAt:Date.now()}); }
  catch(e){ cachedSites = await idbGet('sites'); if(cachedSites && cachedSites.ver === CACHE_VER){ rows = cachedSites.rows; info.offline = true; } else throw new Error('The NM Unified Water Data API could not be reached (' + (e.message || e) + ') and there is no saved copy in this browser yet.'); }
  if(!rows.length){
    const c = await idbGet('sites');
    if(c && c.ver === CACHE_VER && c.rows && c.rows.length){ rows = c.rows; info.offline = true; }
    else { const d = apiState.siteDiag || {}; throw new Error('The API returned no usable wells (' + (d.features||0) + ' features received, ' + (d.total==null?'?':d.total) + ' reported). The service may be starting up; try again in a minute.'); }
  }
  const keyOf = r => r[0] + '\u0001' + r[1];
  const provIdx = new Map(); rows.forEach((r,i)=>provIdx.set(keyOf(r), i));
  const bareId = new Map(); rows.forEach((r,i)=>bareId.set(r[1], bareId.has(r[1]) ? -1 : i));
  const siteOf = (source, id) => { id = String(id); const i = provIdx.get(source + '\u0001' + id); if(i != null) return i; const j = bareId.get(id); return (j != null && j >= 0) ? j : null; };
  const siteOfKey = k => provIdx.has(k) ? provIdx.get(k) : null;
  // ---- 2. readings: cached aggregates + newest months, or everything
  let agg = null, cache = await idbGet('readings');
  // a saved copy older than 30 days is replaced by a full download, so late-posted or revised readings are picked up
  if(cache && cache.savedAt && Date.now() - cache.savedAt > 30*864e5) cache = null;
  if(cache && cache.savedAt) info.cacheDays = Math.floor((Date.now() - cache.savedAt) / 864e5);
  if(cache && cache.ver === CACHE_VER && cache.mon && cache.mon.length){
    agg = aggFromCache(cache, siteOfKey); info.mode = 'cache';
    if(!info.offline){
      try{
        // re-fetch from the start of the month before the newest reading, so late-posted readings are picked up too
        let cy = +agg.maxDate.slice(0,4), cm = +agg.maxDate.slice(5,7) - 1; if(cm < 1){ cm = 12; cy--; }
        const cutKey = cy * 100 + cm;
        const delta = newAgg();
        ui.set('Checking the API for newer readings…', 0.2, 'Saved copy through ' + agg.maxDate);
        const cutDate = Math.floor(cutKey/100) + '-' + String(cutKey % 100).padStart(2,'0') + '-01';
        const dr = await fetchReadingsInto(delta, siteOf, {datetime: cutDate + 'T00:00:00Z/..'}, ui, 'Checking the API for newer readings…', 0.2, 0.9);
        // the saved copy has readings in this window, so 0 new rows means the API failed: keep the saved copy
        if(!dr.rows) throw new Error('the API returned no readings for the latest months');
        aggApplyDelta(agg, delta, cutKey); info.mode = 'cache+delta';
        idbSet('readings', aggToCache(agg, s=>keyOf(rows[s])));
      }catch(e){ console.warn('delta failed, using saved copy', e); info.offline = true; }
    } else info.offline = true;
  } else {
    if(info.offline) throw new Error('The API could not be reached and no readings are saved in this browser yet.');
    agg = newAgg(); info.mode = 'full';
    ui.set('Downloading all water-level readings (first visit only)…', 0.1, 'This is saved in your browser, so later visits take seconds.');
    const r = await fetchReadingsInto(agg, siteOf, {}, ui, 'Downloading all water-level readings (first visit only)…', 0.1, 0.92);
    info.rows = r.rows;
    ui.set('Saving a copy in this browser…', 0.93);
    idbSet('readings', aggToCache(agg, s=>keyOf(rows[s])));
  }
  agg.seen = null;
  ui.set('Preparing wells…', 0.95);
  // ---- 3. keep wells that have readings; build the rows the app uses
  const have = new Set(); agg.mon.forEach((a, mk)=>have.add(Math.floor(Math.floor(mk/64)/100000)));
  const finalOf = new Map(); const keptRows = [];
  rows.forEach((r, i)=>{ if(have.has(i)){ finalOf.set(i, keptRows.length); keptRows.push(r); } });
  const sources = SOURCE_ORDER.slice(); keptRows.forEach(r=>{ if(r[0] && !sources.includes(r[0])) sources.push(r[0]); });
  const enrichIdx = new Map(); ENRICH.id.forEach((id, i)=>enrichIdx.set(ENRICH.src[i] + '\u0001' + id, i));
  const aquifers = ENRICH.aquifers.slice(), formations = ENRICH.formations.slice();
  const nameIdx = (list, name) => { if(!name) return -1; let i = list.indexOf(name); if(i < 0){ list.push(name); i = list.length - 1; } return i; };
  const extPieces = AQUIFER_EXTENT_POLYGONS.map(polys=>polys.map(rings=>({rings, bb:ringBBox2(rings[0])})));
  const saPieces = STUDY_AREAS.map(sa=>sa.polys.map(rings=>({rings, bb:ringBBox2(rings[0])})));
  const inPieces = (lng, lat, pcs)=> pcs.some(p=> lng>=p.bb[0] && lng<=p.bb[2] && lat>=p.bb[1] && lat<=p.bb[3] && pointInRing(lng, lat, p.rings[0]) && !p.rings.slice(1).some(h=>pointInRing(lng, lat, h)));
  const sites = keptRows.map(r=>{
    const e = enrichIdx.get(r[0] + '\u0001' + r[1]);
    let aq, fm, ext, sa;
    if(e != null){ aq = ENRICH.aq[e]; fm = ENRICH.fm[e]; ext = ENRICH.ext[e]; sa = ENRICH.sa[e]; }
    else {
      aq = -1; fm = -1; ext = []; sa = [];
      extPieces.forEach((pcs, i)=>{ if(inPieces(r[3], r[4], pcs)) ext.push(i); });
      saPieces.forEach((pcs, i)=>{ if(inPieces(r[3], r[4], pcs)) sa.push(i); });
    }
    if(r[10]) aq = nameIdx(aquifers, r[10]);          // attributes the API may serve in future override the built-in ones
    if(r[9]) fm = nameIdx(formations, r[9]);
    return [r[1], r[3], r[4], sources.indexOf(r[0]), r[6], 0, null, null, null, null, null, r[7], aq, fm, r[5], ext, sa];
  });
  // month / year rows, sorted by well (all readings; the app re-collapses with quality filters later)
  const first = collapseAgg(agg, finalOf, ()=>true);
  const siteMonth = first.siteMonth, siteYear = first.siteYear;
  finalizeSiteRecs(sites, siteYear);
  const flagCounts = {total:0, static:0, disturbed:0, approved:0, provisional:0, manual:0, logger:0};
  agg.mon.forEach((a, mk)=>{ const fl = mk % 64, n = a[1]; flagCounts.total += n; if(fl&1) flagCounts.static += n; if(fl&2) flagCounts.disturbed += n; if(fl&4) flagCounts.approved += n; if(fl&8) flagCounts.provisional += n; if(fl&16) flagCounts.manual += n; if(fl&32) flagCounts.logger += n; });
  info.flagCounts = flagCounts;
  info.seconds = Math.round((performance.now() - t0)/1000); info.maxDate = agg.maxDate; info.nWells = sites.length;
  // Add readings from a user file to the aggregates (wells already loaded from the API only).
  // A reading is skipped as a probable duplicate when that well's month already holds exactly one reading with the same value.
  function addReadings(list){
    const res = {added:0, dup:0, noWell:0, bad:0, wells:new Set()};
    agg.seen = new Set();
    for(const r of list){
      const v = Number(r.dtw), d = String(r.date || '').slice(0, 10);
      const dt = /^\d{4}-\d{2}-\d{2}$/.test(d) ? new Date(d + 'T00:00:00Z') : null;
      if(!isFinite(v) || !dt || isNaN(dt) || dt.toISOString().slice(0, 10) !== d || d > todayStr || d < '1800'){ res.bad++; continue; }
      let i = null;
      for(const k of r.keys){ const j = siteOf(k[0], k[1]); if(j != null && finalOf.has(j)){ i = j; break; } }
      if(i == null){ res.noWell++; continue; }
      const y = +d.slice(0,4), m = +d.slice(5,7), base = (i*100000 + y*12 + (m-1))*64;
      let dup = false;
      for(let fl=0; fl<64 && !dup; fl++){ const a = agg.mon.get(base + fl); if(a && a[1] === 1 && Math.abs(a[0] - v) <= 0.05) dup = true; }
      if(dup){ res.dup++; continue; }
      aggAdd(agg, i, d, 'user', v, 16);   // flagged as a manual measurement
      res.added++; res.wells.add(finalOf.get(i));
    }
    agg.seen = null;
    return res;
  }
  return {ui, info, sitesData:{sources, aquifers, formations, studyAreaNames:ENRICH.studyAreaNames, sites}, siteYear, siteMonth, collapse: pass => collapseAgg(agg, finalOf, pass), finalize: finalizeSiteRecs, addReadings};
}
function ringBBox2(r){ let a=Infinity,b=Infinity,c=-Infinity,d=-Infinity; for(const p of r){ if(p[0]<a)a=p[0]; if(p[0]>c)c=p[0]; if(p[1]<b)b=p[1]; if(p[1]>d)d=p[1]; } return [a,b,c,d]; }


// ---- load wells + readings from the API (cached in this browser after the first visit)
const BOOT = await dataBootstrap();
const SITES_DATA = BOOT.sitesData;           // {sources, aquifers, formations, studyAreaNames, sites:[[id,x,y,srcIdx,depth,nrec,firstYr,lastYr,min,max,mean,usgsId,aqIdx,fmIdx,elev,aqExtIdx[],studyAreaIdx[]], ...]}
let SITE_YEAR = BOOT.siteYear;             // [[siteIdx, year, avg, n, min, max], ...] sorted by siteIdx,year
let SITE_MONTH = BOOT.siteMonth;           // [[siteIdx, year, month, avg, n], ...] sorted by siteIdx,year,month
const SOURCES = SITES_DATA.sources;
const AQUIFERS = SITES_DATA.aquifers || [];
const FORMATIONS = SITES_DATA.formations || [];
const AQUIFER_EXTENT_NAMES = AQUIFEREXT_DATA.names || [];
const STUDY_AREA_NAMES = SITES_DATA.studyAreaNames || [];
const SITES = SITES_DATA.sites;             // array indexed by siteIdx
const NSITES = SITES.length;
// Coverage stats shown in hint text — computed from the loaded data so they can't go stale on a data refresh.
const COVERAGE = (()=>{
  let ext=0, fm=0, el=0, wd=0;
  for(const r of SITES){ if(r[15].length) ext++; if(r[13]>=0) fm++; if(r[14]!=null) el++; if(r[4]==null) wd++; }
  const pct = n => Math.round(100*n/SITES.length);
  return {extMatched:pct(ext), extOutside:100-pct(ext), formation:pct(fm), elevation:pct(el), depthMissing:pct(wd)};
})();

const SOURCE_COLORS = ['#c1652f','#2f7fc1','#7a9c3f','#a26bc2','#0f6e63','#c9a227','#6b7fd4','#c25d8f','#5a8f8c'];
const CURRENT_YEAR = new Date().getFullYear();
const AQUIFER_COLORS = ['#0f6e63','#c1652f','#2f7fc1','#c9a227','#7a9c3f','#a26bc2','#c25d8f','#5a8f8c'];

// Per-site reference elevation (ft), NaN if unknown. Water-surface elevation = elevation - depth-to-water.
const siteElevation = new Float32Array(NSITES);
for(let s=0; s<NSITES; s++){
  const e = SITES[s][14];
  siteElevation[s] = (e==null) ? NaN : e;
}
function hasElevation(s){ return !isNaN(siteElevation[s]); }
const escHtml = v => String(v == null ? '' : v).replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
// ---- precomputed kriged averages (kriged/ next to the page, or the published GitHub Pages copy) ----
const KRIG_FALLBACK = 'https://steeltapejockey.github.io/Hydrograph-Dashboard/kriged/';
let krigBaseP = null; const krigFiles = new Map();
function krigBase(){
  if(!krigBaseP) krigBaseP = (async()=>{
    for(const b of ['kriged/', KRIG_FALLBACK]){
      try{ const r = await fetch(b + 'index.json'); if(r.ok){ const j = await r.json(); if(j && j.units){ window._krigIndex = j; return b; } } }catch(e){}
    }
    return null;
  })();
  return krigBaseP;
}
function krigSeasonChanged(){ if(h10State && h10State.on && h10State.krig) h10Redraw(); }
function krigSeason(){
  const ms = state.season.monthStart, me = state.season.monthEnd;
  if(ms === 1 && me === 12) return 'all';
  const months = []; for(let m = ms; ; m = m % 12 + 1){ months.push(m); if(m === me || months.length > 12) break; }
  return months.every(m => [11,12,1,2].includes(m)) ? 'winter' : 'all';
}
let krigSeq = 0;
async function krigUpdate(){
  const my = ++krigSeq; try{ krigSeasonChanged(); }catch(e){}   // only the latest request may update the overlay
  const st = document.getElementById('krig-status');
  const sel = state.areaSelection;
  const huc = sel && sel.type === 'huc10' ? sel.huc : null;
  if(!state.krigShow || !huc){ if(state.krig){ state.krig = null; renderChart(); } if(st) st.textContent = state.krigShow ? 'Pick a HUC‑10 to see its kriged average.' : ''; return; }
  const season = krigSeason(), key = season + '/' + huc;
  if(state.krig && state.krig.key === key) return;
  const base = await krigBase();
  if(my !== krigSeq) return;
  if(!base){ if(st) st.textContent = location.protocol === 'file:' ? 'This page was opened from your computer, and the browser does not let it read the kriged folder beside it. It then reads the copy on the GitHub site, which was not found there either. Upload the kriged folder to GitHub and open the page from the GitHub site.' : 'Kriged averages were not found next to this page (folder kriged/) or on the GitHub site.'; return; }
  const h8 = huc.slice(0, 8), fk = season + '/' + h8;
  try{
    const fname = season + '.json';
    if(!krigFiles.has(fname)){ const r = await fetch(base + fname); krigFiles.set(fname, r.ok ? await r.json() : null); }
    if(my !== krigSeq) return;
    const ALL = krigFiles.get(fname);
    const F = ALL && ALL.huc8 ? ALL.huc8[h8] : null, U = F && F.units ? F.units[huc] : null;
    if(!F || !F.ok || !U || !U.chg_ft){
      state.krig = null;
      if(st) st.textContent = `No kriged average for ${huc} (${season === 'winter' ? 'winter' : 'all months'}): ` + ((U && U.note) || (F && F.note) || 'not computed') + '.';
      renderChart(); return;
    }
    const y0 = F.years[0];
    const rows = U.chg_ft.map((c, i) => ({year: y0 + i, chg: c, se: U.se_chg_ft[i]}));
    const M = F.model || {};
    state.krig = {key, name: 'HUC-10 average water level (kriged, ' + (season === 'winter' ? 'Nov–Feb' : 'all months') + ')', rows, base: F.base_year, unit: U.name, cover: U.cover_km2, area: U.area_km2, model: M};
    const seasonNote = (season === 'all' && !(state.season.monthStart === 1 && state.season.monthEnd === 12)) ? ' There is no kriged set for this season, so the all-months set is shown.' : '';
    const q = (M.loo_corr >= 0.9 && M.calibration_factor <= 2 && !U.unstable) ? 'good' : ((M.loo_corr >= 0.8 && M.calibration_factor <= 3) ? 'fair' : 'poor');
    state.krig.quality = q;
    if(st) st.innerHTML = `<b>Model quality: ${q}.</b> ` + escHtml(`${U.name} (${huc}): kriged ${season === 'winter' ? 'Nov–Feb' : 'all-months'} water-level change, ${y0}–${y0 + rows.length - 1}, relative to ${F.base_year} (the HUC‑8's best-measured year). Area covered: ${U.cover_km2.toLocaleString()} of ${U.area_km2.toLocaleString()} km² (within 5 km of a well). Model: ${F.n_wells.toLocaleString()} wells, cross-validation r = ${M.loo_corr}, ranges widened ×${M.calibration_factor}.` + (U.unstable ? ` Caution: ${U.note}.` : '') + seasonNote) + (otFeet(state.otp.method) ? ' Shown on the chart.' : ' <button class="btn" id="krig-to-chain" style="padding:2px 8px; margin-left:4px;">Show it: switch to matched wells (ft)</button>');
    const kb = document.getElementById('krig-to-chain'); if(kb) kb.onclick = ()=>{ state.otp.method = 'fe'; syncOtUi(); renderChart(); krigUpdate(); };
    renderChart();
  }catch(e){ if(st) st.textContent = 'Could not load the kriged average: ' + (e.message || e); }
}
// ---- USGS 3DEP elevations (ImageServer getSamples at 10 m, feet), cached in this browser ----
const siteElevApi = Float32Array.from(siteElevation, v => (v > 0 ? v : NaN));   // site elevation from the API (0 or below = missing)
const siteDem = new Float32Array(NSITES).fill(NaN);
const DEM_URL = 'https://elevation.nationalmap.gov/arcgis/rest/services/3DEPElevation/ImageServer/getSamples';
const demKey = s => { const r = SITES[s]; return (r[3]>=0 ? SOURCES[r[3]] : '') + ':' + r[0]; };
let demCacheLoaded = false;
async function demLoadCache(){
  if(demCacheLoaded) return; demCacheLoaded = true;
  try{ const c = await idbGet('dem3dep'); if(c && c.v){ for(let s=0; s<NSITES; s++){ const e = c.v[demKey(s)]; if(e != null) siteDem[s] = e; } } }catch(e){}
}
async function demSaveCache(){
  const v = {}; for(let s=0; s<NSITES; s++) if(!isNaN(siteDem[s])) v[demKey(s)] = Math.round(siteDem[s]*100)/100;
  try{ await idbSet('dem3dep', {v, savedAt: Date.now()}); }catch(e){}
}
async function demFetch(sites, onProgress){
  const todo = sites.filter(s => isNaN(siteDem[s]) && SITES[s][1] != null && SITES[s][2] != null);
  const batches = []; for(let i=0; i<todo.length; i+=150) batches.push(todo.slice(i, i+150));
  let done = 0, failed = 0;
  await apiPool(batches.map(b => async () => {
    const body = new URLSearchParams({geometry: JSON.stringify({points: b.map(s => [SITES[s][1], SITES[s][2]]), spatialReference:{wkid:4326}}),
      geometryType:'esriGeometryMultipoint', returnFirstValueOnly:'true', interpolation:'RSP_BilinearInterpolation',
      pixelSize: JSON.stringify({x:10, y:10, spatialReference:{wkid:3857}}), f:'json'});
    for(let t=0; t<3; t++){
      try{
        const r = await fetch(DEM_URL, {method:'POST', body});
        if(!r.ok) throw new Error('HTTP ' + r.status);
        const j = await r.json();
        if(j.error) throw new Error(j.error.message || 'service error');
        (j.samples || []).forEach(sm => { const v = parseFloat(sm.value); if(isFinite(v) && v > -500) siteDem[b[sm.locationId]] = v / 0.3048; });
        break;
      }catch(e){ if(t === 2) failed += b.length; }
    }
    done += b.length; if(onProgress) onProgress(done, todo.length);
  }), 4);
  return {asked: todo.length, failed};
}
function demApply(){
  // the API site elevation always wins; 3DEP only fills wells that have none
  let n = 0;
  for(let s=0; s<NSITES; s++){
    if(!isNaN(siteElevApi[s])){ siteElevation[s] = siteElevApi[s]; continue; }
    const useD = state.useDem && !isNaN(siteDem[s]);
    siteElevation[s] = useD ? siteDem[s] : NaN;
    if(useD) n++;
  }
  otDataVer = (otDataVer || 0) + 1;   // invalidates the composite caches
  return n;
}
async function demEnsure(){
  if(!state.useDem || state.valueMode !== 'elevation' || !state.activeSet) return;
  await demLoadCache();
  const want = [...state.activeSet];
  const noElev = want.filter(s => isNaN(siteElevApi[s]));
  const missing = noElev.filter(s => isNaN(siteDem[s]));
  const st = document.getElementById('dem-status');
  let failed = 0;
  if(missing.length){
    if(st) st.textContent = `Getting 3DEP elevations for ${missing.length.toLocaleString()} well(s) without a site elevation…`;
    const res = await demFetch(missing, (d, t) => { if(st) st.textContent = `Getting 3DEP elevations… ${d.toLocaleString()} of ${t.toLocaleString()}`; });
    await demSaveCache(); failed = res.failed;
  }
  demApply();
  if(st){
    const filled = noElev.filter(s => !isNaN(siteDem[s])).length;
    st.textContent = !noElev.length ? `All ${want.length.toLocaleString()} selected wells have a site elevation; 3DEP is not needed.`
      : `${noElev.length.toLocaleString()} of ${want.length.toLocaleString()} selected wells have no site elevation; ${filled.toLocaleString()} filled from 3DEP` + (failed ? `, ${failed.toLocaleString()} could not be reached (left out).` : '.');
  }
  renderChart();
  demCheck(want);
}
// Check site elevations against 3DEP (warning only, values are not changed)
const ELEV_FLAG_FT = 300;
window._elevFlags = new Map();   // site idx -> {api, dem}
let demCheckSeq = 0;
async function demCheck(want){
  const seq = ++demCheckSeq;
  const box = document.getElementById('dem-flags'); if(!box) return;
  const withElev = want.filter(s => !isNaN(siteElevApi[s]));
  const todo = withElev.filter(s => isNaN(siteDem[s]));
  if(todo.length){
    box.style.display = 'block'; box.style.color = 'var(--ink-2)';
    box.textContent = `Checking site elevations against 3DEP… 0 of ${todo.length.toLocaleString()}`;
    await demFetch(todo, (d, t) => { if(seq === demCheckSeq) box.textContent = `Checking site elevations against 3DEP… ${d.toLocaleString()} of ${t.toLocaleString()}`; });
    await demSaveCache();
  }
  if(seq !== demCheckSeq) return;
  const flags = [];
  withElev.forEach(s => { const d = siteDem[s]; if(!isNaN(d) && Math.abs(siteElevApi[s] - d) > ELEV_FLAG_FT) flags.push(s); });
  window._elevFlags = new Map(flags.map(s => [s, {api: siteElevApi[s], dem: siteDem[s]}]));
  const checked = withElev.filter(s => !isNaN(siteDem[s])).length;
  box.style.color = '#b45309';
  if(!flags.length){ box.style.color = 'var(--ink-2)'; box.textContent = `Site elevations checked against 3DEP for ${checked.toLocaleString()} wells: none differ by more than ${ELEV_FLAG_FT} ft.`; box.style.display = 'block'; return; }
  flags.sort((a, b) => Math.abs(siteElevApi[b] - siteDem[b]) - Math.abs(siteElevApi[a] - siteDem[a]));
  const rows = flags.slice(0, 200).map(s => { const r = SITES[s]; const src = r[3] >= 0 ? SOURCES[r[3]] : '';
    const d = siteElevApi[s] - siteDem[s];
    return `<tr><td>${escHtml(src)}</td><td>${escHtml(String(r[0]))}</td><td style="text-align:right">${Math.round(siteElevApi[s]).toLocaleString()}</td><td style="text-align:right">${Math.round(siteDem[s]).toLocaleString()}</td><td style="text-align:right">${d > 0 ? '+' : ''}${Math.round(d).toLocaleString()}</td></tr>`; }).join('');
  box.innerHTML = `<b>Warning:</b> ${flags.length.toLocaleString()} of ${checked.toLocaleString()} selected wells have a site elevation more than ${ELEV_FLAG_FT} ft from the USGS 3DEP land surface. Their water-level elevations are probably wrong. They are still used (the site elevation always wins); remove them from the selection if they look off. The per-well statistics CSV marks them.
    <details style="margin-top:4px; color:var(--ink-2);"><summary style="cursor:pointer;">Show the wells</summary>
    <table style="font-size:11px; border-collapse:collapse; margin-top:4px; width:100%;"><tr><th style="text-align:left">Source</th><th style="text-align:left">Well</th><th style="text-align:right">Site ft</th><th style="text-align:right">3DEP ft</th><th style="text-align:right">Diff</th></tr>${rows}</table>${flags.length > 200 ? `<p>First 200 of ${flags.length.toLocaleString()} shown.</p>` : ''}</details>`;
  box.style.display = 'block';
}
// Wells that NMBGMR and another agency both measure: the NMBGMR row names its partner through its
// usgs_site_id field. Each entry = [other agency well id, NMBGMR well id, NMBGMR name if different, NMBGMR alternate id].
const NMBGMR_LINKS_RAW = [["USGS-350726106222701","BC-0008","","82"],["USGS-350726106222301","BC-0011","","175"],["USGS-350726106223101","BC-0012","","176"],["USGS-350728106222301","BC-0013","","189"],["USGS-350357106262801","BC-0023","","14"],["USGS-350405106263501","BC-0024","","15"],["USGS-350531106224301","BC-0034","","25"],["USGS-350901106214201","BC-0083","","68"],["USGS-350930106210701","BC-0098","","84"],["USGS-351011106220401","BC-0099","","85"],["USGS-350949106184501","BC-0156","","137"],["USGS-350949106211801","BC-0160","","141"],["USGS-351358106202701","BC-0166","","146"],["USGS-354640105554501","EB-010","",""],["USGS-354131105571801","EB-011","","SF-25"],["USGS-354105105580401","EB-012","",""],["USGS-353749105580801","EB-014","","SF-14"],["USGS-353608106015701","EB-016","","SF-44"],["USGS-353358106054301","EB-019","",""],["USGS-353257106042101","EB-102","","SF-4"],["USGS-354401105574201","EB-107","",""],["USGS-353458106024801","EB-115","","SF-6"],["USGS-353544106030801","EB-130","",""],["USGS-354458106060601","EB-158","",""],["USGS-354623106025701","EB-160","","SF-35"],["USGS-354937106063701","EB-161","",""],["USGS-354119106023801","EB-164","","SF-19"],["USGS-353818106020201","EB-171","","SF-11"],["USGS-353754106024201","EB-172","",""],["USGS-352846105593301","EB-201","",""],["USGS-352805106035201","EB-203","",""],["USGS-353022106030201","EB-204","",""],["USGS-353108106042001","EB-205","",""],["USGS-352754106030701","EB-206","",""],["USGS-354013105580601","EB-207","","SF-27"],["USGS-354555105564501","EB-208","",""],["USGS-352647106024801","EB-209","",""],["USGS-352629106021401","EB-210","","SF-2"],["USGS-352834106011801","EB-211","","SF-45"],["USGS-352833106011601","EB-212","",""],["USGS-353024106100201","EB-213","",""],["USGS-353148106052001","EB-214","",""],["USGS-352902106044101","EB-215","",""],["USGS-353307105581901","EB-216","",""],["USGS-353636106021001","EB-218","","SF-5"],["USGS-353725106064401","EB-219","",""],["USGS-353516106035801","EB-220","","SF-52"],["USGS-353449106032401","EB-221","",""],["USGS-353449106031901","EB-222","","SF-8"],["USGS-353520106061801","EB-223","",""],["USGS-353845105555901","EB-224","",""],["USGS-353838105564301","EB-225","",""],["USGS-353906105583801","EB-226","","SF-9"],["USGS-353822106043601","EB-227","",""],["USGS-353810106002701","EB-228","","SF-12"],["USGS-353735105581201","EB-229","",""],["USGS-353636105554901","EB-230","",""],["USGS-353656105583901","EB-231","","SF-15"],["USGS-353649105575601","EB-232","","SF-17"],["USGS-353638105581101","EB-233","","SF-16"],["USGS-353738105544001","EB-234","",""],["USGS-353654105534301","EB-235","","SF-7"],["USGS-354100105562701","EB-236","","SF-26"],["USGS-354011105593201","EB-237","",""],["USGS-353958106002401","EB-238","","SF-29"],["USGS-354009106012101","EB-239","","SF-30"],["USGS-353918106013701","EB-240","","SF-31"],["USGS-353933106004901","EB-241","",""],["USGS-353925106002101","EB-243","","SF-33"],["USGS-353945105574501","EB-244","",""],["USGS-353945105574502","EB-245","",""],["USGS-353945105574503","EB-246","",""],["USGS-353943105564801","EB-247","","SF-46"],["USGS-353910105560801","EB-248","",""],["USGS-354053105552601","EB-249","",""],["USGS-353936105552701","EB-250","",""],["USGS-354744106065201","EB-251","","SF-34"],["USGS-354830105575801","EB-252","",""],["USGS-354612105560401","EB-253","",""],["USGS-354823105544401","EB-255","",""],["USGS-354800105551601","EB-256","",""],["USGS-354832105540401","EB-257","",""],["USGS-354738105553901","EB-258","","SF-47"],["USGS-354736105552801","EB-259","",""],["USGS-355006106094801","EB-260","",""],["USGS-355006106094803","EB-261","",""],["USGS-355003106094301","EB-262","",""],["USGS-355003106094302","EB-263","",""],["USGS-355003106094303","EB-264","",""],["USGS-355002106093701","EB-265","",""],["USGS-355002106093702","EB-266","",""],["USGS-355002106093703","EB-267","",""],["USGS-355000106092801","EB-268","",""],["USGS-355000106092802","EB-269","",""],["USGS-355000106092803","EB-270","",""],["USGS-355120105595201","EB-271","",""],["USGS-354341105572101","EB-272","",""],["USGS-354344105573301","EB-273","","SF-21"],["USGS-354403105580401","EB-274","","SF-23"],["USGS-354103105574401","EB-276","",""],["USGS-354501106014001","EB-287","",""],["USGS-354321105573701","EB-295","",""],["USGS-354321105573703","EB-297","",""],["USGS-354731106072003","EB-300","",""],["USGS-353406106071101","EB-307","",""],["USGS-353824106040901","EB-336","",""],["USGS-353824106040902","EB-337","",""],["USGS-353824106040903","EB-338","",""],["USGS-353756106000601","EB-341","","SF-13"],["USGS-353526106001301","EB-354","","SF-50"],["USGS-353355106033101","EB-383","",""],["USGS-353353106034301","EB-384","",""],["USGS-353357106031801","EB-385","",""],["USGS-353825105594701","EB-413","",""],["USGS-353825105594702","EB-414","",""],["USGS-353825105594703","EB-415","",""],["USGS-354041105581301","EB-429","",""],["USGS-354117105574701","EB-434","",""],["USGS-354022105584701","EB-455","",""],["USGS-354034105574301","EB-476","",""],["USGS-354931106083301","EB-483","",""],["USGS-353525106020101","EB-582","",""],["USGS-354034106014701","EB-586","",""],["USGS-353348106025101","EB-605","",""],["USGS-353348106025102","EB-606","",""],["USGS-353348106025103","EB-607","",""],["USGS-354228106044901","EB-608","",""],["USGS-354228106044902","EB-609","",""],["USGS-354228106044903","EB-610","",""],["USGS-354117106054301","EB-643","",""],["USGS-353407106115001","EB-644","",""],["USGS-354153106060001","EB-646","",""],["USGS-355353106045501","EB-647","",""],["USGS-355337106063701","EB-648","",""],["USGS-355313106040701","EB-649","",""],["USGS-355120105593901","EB-650","",""],["USGS-355120105593902","EB-651","",""],["USGS-355411106074001","EB-652","",""],["USGS-352630106014801","EB-686","","SF-3"],["USGS-320758104041601","ED-0352","","25S28E15.23"],["USGS-330743107062101","JM-015","",""],["USGS-330307107050301","JM-029","",""],["USGS-330131107070801","JM-033","",""],["USGS-330507107103401","JM-036","",""],["USGS-325329107040001","JM-046","",""],["USGS-325225107051701","JM-047","",""],["USGS-325816107073801","JM-049","",""],["USGS-324508107004001","JM-058","",""],["USGS-320118105064501","NM-00037","",""],["USGS-320125105081701","NM-00039","",""],["USGS-322637104142301","NM-00253","","La Huerta #13"],["USGS-322712104074501","NM-00257","",""],["USGS-324620104255101","NM-00367","",""],["USGS-331524104245101","NM-00643","",""],["USGS-341532106550001","NM-00904","",""],["USGS-351929106252301","NM-01326","",""],["USGS-320058107452001","NM-01941","",""],["USGS-322504107422401","NM-02402","","M-144"],["USGS-324325104233001","NM-02560","","N-2016-081"],["USGS-365339105373801","NM-03672","",""],["USGS-365644105363501","NM-03679","",""],["USGS-320932103443801","NM-05017","","S2016-026_C-2569"],["USGS-322738103263701","NM-06964","","CR-2015-004"],["USGS-322830107384201","NM-07039","","M-156"],["USGS-323022104122501","NM-07225","","CR-2015-002"],["USGS-351331106194701","NM-23243","","01 Prado Vista"],["USGS-351344106195201","NM-23274","","39 Via Entrada"],["USGS-351347106181801","NM-23281","","15 Canada Vista"],["USGS-351349106184501","NM-23288","","13 Camino Real"],["USGS-351354106180501","NM-23292","","14 Canada Vista"],["USGS-351356106210201","NM-23298","","13CanonEscondido"],["USGS-351401106182001","NM-23307","","20 Canada Vista"],["USGS-351412106185001","NM-23319","","06 La Canada Pl"],["USGS-351412106195201","NM-23320","","09VistaDeSandia"],["USGS-351437106203301","NM-23353","","02 CalleChiquita"],["USGS-351448106190702","NM-23363","","03 Ojo Chimal"],["USGS-364643103583701","NM-26614","",""],["USGS-365340105363301","NM-26724","",""],["USGS-365359105382301","NM-26726","",""],["USGS-365409105373801","NM-26729","",""],["USGS-365458105342301","NM-26733","",""],["USGS-365524105345601","NM-26737","",""],["USGS-365551105345401","NM-26741","",""],["USGS-365705105374001","NM-26755","",""],["USGS-351747106241701","PC-029","","PW-052"],["USGS-341611107381601","SA-0001","","SA-1_R00"],["USGS-341552107384501","SA-0002","","SA-2_R00"],["USGS-341545107384801","SA-0003","","SA-3_R00"],["USGS-341547107375401","SA-0004","","SA-4_R00"],["USGS-341712107462701","SA-0005","","SA-5_R00"],["USGS-341601107491801","SA-0006","","SA-6_R00"],["USGS-341458107381801","SA-0007","","SA-7_R00"],["USGS-341751107430202","SA-0008","","SA-8_R01"],["USGS-341243107404801","SA-0009","","SA-9_R00"],["USGS-341016107375601","SA-0010","","SA-10_R00"],["USGS-341251107433801","SA-0011","","SA-11_R00"],["USGS-341435107514001","SA-0012","","SA-12_R00"],["USGS-341228107512001","SA-0013","","SA-13_R00"],["USGS-340805107353701","SA-0014","","SA-14_R00"],["USGS-340827107460301","SA-0016","","SA-16_R00"],["USGS-340645107451501","SA-0017","","SA-17_R00"],["USGS-340723107425801","SA-0018","","SA-18_R00"],["USGS-340850107542801","SA-0019","","SA-19_R00"],["USGS-340817107512401","SA-0020","","SA-20_R00"],["USGS-340547107573801","SA-0022","","SA-22_R00"],["USGS-340507108080301","SA-0023","","SA-23_R00"],["USGS-340520108062601","SA-0024","","SA-24_R00"],["USGS-340503108031501","SA-0025","","SA-25_R00"],["USGS-340326107303701","SA-0026","","SA-26_R00"],["USGS-340225107340001","SA-0027","","SA-27_R00"],["USGS-340427107373601","SA-0028","","SA-28_R00"],["USGS-340118107424201","SA-0029","","SA-29_R00"],["USGS-340456107431601","SA-0030","","SA-30_R00"],["USGS-340336107552001","SA-0031","","SA-31_R00"],["USGS-340328107511201","SA-0032","","SA-32_R00"],["USGS-340223107543601","SA-0033","","SA-33_R00"],["USGS-340329107584201","SA-0034","","SA-34_R00"],["USGS-340121107582401","SA-0035","","SA-35_R00"],["USGS-340218108031601","SA-0036","","SA-36_R00"],["USGS-340153108065101","SA-0037","","SA-37_R01"],["USGS-340119108023901","SA-0038","","SA-38_R00"],["USGS-340312108102701","SA-0039","","SA-39_R01"],["USGS-335844107280601","SA-0040","","SA-40_R00"],["USGS-335904107404901","SA-0041","","SA-41_R01"],["USGS-335940107483801","SA-0042","","SA-42_R00"],["USGS-335431107481201","SA-0043","","SA-43_R00"],["USGS-335903107542201","SA-0044","","SA-44_R00"],["USGS-335439107541601","SA-0045","","SA-45_R00"],["USGS-335709108004201","SA-0046","","SA-46_R00"],["USGS-335727108042701","SA-0047","","SA-47_R00"],["USGS-335617108111801","SA-0048","","SA-48_R00"],["USGS-335535108112101","SA-0049","","SA-49_R00"],["USGS-335140107442801","SA-0051","","SA-51_R00"],["USGS-335151107582501","SA-0052","","SA-52_R00"],["USGS-335410108060901","SA-0053","","SA-53_R00"],["USGS-334930108043201","SA-0054","","SA-54_R00"],["USGS-335429108125801","SA-0055","","SA-55_R00"],["USGS-335243108100201","SA-0056","","SA-56_R00"],["USGS-334927108133301","SA-0057","","SA-57_R00"],["USGS-335134108171301","SA-0058","","SA-58_R00"],["USGS-335032108184501","SA-0059","","SA-59_R00"],["USGS-335149108355801","SA-0060","","SA-60_R00"],["USGS-334511107424301","SA-0061","","SA-61_R00"],["USGS-334819108084601","SA-0062","","SA-62_R00"],["USGS-334914108191901","SA-0063","","SA-63_R00"],["USGS-334516108173902","SA-0064","","SA-64_R00"],["USGS-334801108395201","SA-0065","","SA-65_R00"],["USGS-334629107365601","SA-0066","","SA-66_R01"],["USGS-335426108384401","SA-0067","","SA-67_R01"],["USGS-334109107402701","SA-0068","","SA-68_R00"],["USGS-333740107392301","SA-0069","","SA-69_R00"],["USGS-340450107451701","SA-0073","","SA-15_R02"],["USGS-340547107464401","SA-0074","","SA-16_R01"],["USGS-340216107281801","SA-0075","","SA-40_R01"],["USGS-340422107370801","SA-0076","","SA-28_R01"],["USGS-340451107452001","SA-0077","","SA-15_R03"],["USGS-340740107373601","SA-0078","","SA-11_R02"],["USGS-335856107374401","SA-0084","",""],["USGS-334335107401001","SA-0086","",""],["USGS-333235107360601","SA-0102","",""],["USGS-333131107434501","SA-0104","",""],["USGS-333116107415301","SA-0105","",""],["USGS-333150107402401","SA-0107","",""],["USGS-340153107483101","SA-0110","",""],["USGS-340034107545201","SA-0111","",""],["USGS-340103107461701","SA-0114","",""],["USGS-335706107571501","SA-0120","",""],["USGS-335400107562701","SA-0122","",""],["USGS-340525107515601","SA-0131","",""],["USGS-333136107361601","SA-0147","",""],["USGS-333702107420301","SA-0162","",""],["USGS-333416107414601","SA-0165","",""],["USGS-333356107404901","SA-0168","",""],["USGS-335130107431801","SA-0174","",""],["USGS-335441107411501","SA-0177","",""],["USGS-335244107454301","SA-0179","",""],["USGS-335430107435801","SA-0180","",""],["USGS-340238107382301","SA-0188","",""],["USGS-335707107460701","SA-0192","",""],["USGS-340032107425101","SA-0193","",""],["USGS-332612107420301","SA-0218","",""],["USGS-340945107403301","SA-0227","",""],["USGS-334202108152901","SA-0228","",""],["USGS-334536108150701","SA-0229","",""],["USGS-335344108023001","SA-0230","",""],["USGS-340711107253401","SA-0231","",""],["USGS-341517107383401","SA-0232","",""],["USGS-340727107523701","SA-0248","",""],["USGS-325920105241801","SM-0068","",""],["USGS-324629105275601","SM-0132","",""],["USGS-325324105290201","SM-0235","",""],["USGS-325237105103601","SM-0246","",""],["USGS-331950106020601","TB-0060","",""],["USGS-331237106022001","TB-0071","",""],["USGS-364812105460101","TC-205","","WG-18"],["USGS-364450105440801","TC-207","","WG-14"],["USGS-364940105442701","TC-210","","WG-21a"],["USGS-365504105465201","TC-211","","WG-28"],["USGS-365524105445201","TC-214","","WG-27"],["USGS-365038105530501","TC-217","","WG-23"],["USGS-365830105464701","TC-219","","WG-30"],["USGS-364543105572901","TC-221","","TP-37"],["USGS-365623105583501","TC-222","","WG-25"],["USGS-364336105434701","TC-225","","WG-13"],["USGS-365444105484701","TC-229","","WG-29"],["USGS-365624105511301","TC-230","","WG-26"],["USGS-364422105403201","TC-240","","CER-24"],["USGS-364057105401701","TC-249","","CER-23"],["USGS-365353105360101","TC-307","",""],["USGS-365116105375201","TC-327","",""],["USGS-362946103183301","UC-0068","",""],["USGS-361329103354101","UC-0069","",""],["USGS-362616103241401","UC-0070","",""],["USGS-362228103424801","UC-0072","",""],["USGS-362657103432401","UC-0073","",""],["USGS-364438103480701","UC-0074","",""],["USGS-364657103395301","UC-0075","",""],["USGS-364343103360901","UC-0076","",""],["USGS-355602103064001","UC-0078","",""],["USGS-355302103072201","UC-0079","",""],["USGS-363920103443101","UC-0083","",""],["USGS-362525103280701","UC-0084","",""],["USGS-364643103254801","UC-0085","",""],["USGS-363825103492301","UC-0086","",""],["USGS-362905103465601","UC-0087","",""],["USGS-363316103410601","UC-0088","",""],["USGS-363747103343801","UC-0089","",""],["USGS-365434103470901","UC-0090","",""],["USGS-365448103433701","UC-0091","",""],["USGS-365824103233801","UC-0092","",""],["USGS-365719103184801","UC-0093","",""],["USGS-365554103020902","UC-0094","",""],["USGS-363420103180101","UC-0095","",""],["USGS-365001103293201","UC-0096","",""],["USGS-364522104034501","UC-0134","",""],["USGS-360453103253501","UC-0136","",""],["USGS-354150103034302","UC-0138","",""],["USGS-320517105221401","WL-0034","",""],["USGS-340555106542101","WL-0132","",""],["USGS-340203106550701","WL-0134","",""],["USGS-324924106160201","WS-007","",""],["USGS-324854106160201","WS-008","",""],["USGS-324712106105901","WS-009","",""],["USGS-324648106102701","WS-010","",""],["USGS-324850106153001","WS-012","",""],["USGS-325227106090901","WS-016","",""]];
const clusterPeers = new Map();   // site idx -> [peer site idx at other agencies] (from the API's nm_well_correlation clusters)
const clusterInfo = new Map();    // site idx -> {cid, linked, method, conf}
const clusterDropSet = new Set(); // wells dropped by the "one well per cluster" de-duplication filter
const clusterKeep = new Map();     // dropped well -> the well that represents its cluster (receives its readings when merging)
const nmbgmrOfOther = new Map();   // other-agency well index -> {idx, id, alt}
const otherOfNmbgmr = new Map();   // NMBGMR well index -> [{idx, id, source}]
{
  const byId = new Map(); SITES.forEach((r,i)=>byId.set(r[0], i));
  NMBGMR_LINKS_RAW.forEach(([otherId, nmId, , alt])=>{
    const o = byId.get(otherId), n = byId.get(nmId);
    if(o==null || n==null || o===n) return;
    nmbgmrOfOther.set(o, {idx:n, id:nmId, alt:alt||''});
    if(!otherOfNmbgmr.has(n)) otherOfNmbgmr.set(n, []);
    otherOfNmbgmr.get(n).push({idx:o, id:otherId, source: SITES[o][3]>=0 ? SOURCES[SITES[o][3]] : 'other'});
  });
}
function isMultiAgency(s){ return nmbgmrOfOther.has(s) || otherOfNmbgmr.has(s) || clusterPeers.has(s); }
function linkedPartners(s){
  if(clusterPeers.has(s)) return clusterPeers.get(s).slice();
  if(nmbgmrOfOther.has(s)){ const n = nmbgmrOfOther.get(s).idx; const sibs = (otherOfNmbgmr.get(n)||[]).map(o=>o.idx).filter(i=>i!==s); return [n, ...sibs]; }
  if(otherOfNmbgmr.has(s)) return otherOfNmbgmr.get(s).map(o=>o.idx);
  return [];
}
function toDisplay(s, rawDepthVal){
  if(rawDepthVal==null) return null;
  if(state.valueMode === 'elevation'){
    if(!hasElevation(s)) return null;
    return siteElevation[s] - rawDepthVal;
  }
  return rawDepthVal;
}

// Per-well series maps: siteIdx -> [{year,avg,n,min,max}] (yearly) and [{year,month,avg,n}] (monthly).
// Rebuilt whenever the reading-quality filters change which readings count.
const siteYearMap = new Map(), siteMonthMap = new Map();
function buildSiteMaps(){
  siteYearMap.clear(); siteMonthMap.clear();
  for(let s=0; s<NSITES; s++){ siteYearMap.set(s, []); siteMonthMap.set(s, []); }
  for(const r of SITE_YEAR) siteYearMap.get(r[0]).push({year:r[1], avg:r[2], n:r[3], min:r[4], max:r[5]});
  for(const r of SITE_MONTH) siteMonthMap.get(r[0]).push({year:r[1], month:r[2], avg:r[3], n:r[4]});
  otDataVer = (otDataVer || 0) + 1;
  try{ rangeCache = {key:null, m:new Map()}; }catch(e){ /* not declared yet on the very first build */ }
}
buildSiteMaps();

function seasonIsFullYear(){ return state.season.monthStart === 1 && state.season.monthEnd === 12; }

// Bad-reading detector. A value is flagged only when it OVERSHOOTS the range of its two
// neighbors (i.e. it is a spike, not part of a trend) AND all of these hold:
//  (1) the overshoot is at least threshold x 25 ft,
//  (2) the overshoot, relative to the neighbors' depth, exceeds threshold x sqrt(n readings) —
//      a point backed by many readings is less likely to be a typo,
//  (3) the overshoot is more than 1.5x the gap between the two neighbors themselves, so a
//      genuine step change (neighbors already far apart) is not mistaken for an error.
// Run twice: on the monthly series (so one typo inside a year of many good readings is caught)
// and then on the yearly series. `timeOf` gives each point's position on the time axis.
function detectDespikeIndices(series, threshold, timeOf){
  timeOf = timeOf || (p=>p.year);
  const bad = [];
  if(series.length < 3) return bad;
  for(let i=1; i<series.length-1; i++){
    const prev = series[i-1], cur = series[i], next = series[i+1];
    const lo = Math.min(prev.avg, next.avg), hi = Math.max(prev.avg, next.avg);
    const over = cur.avg > hi ? cur.avg - hi : (cur.avg < lo ? lo - cur.avg : 0);
    if(over <= 0) continue;
    if(over < threshold*25) continue;
    const scale = Math.max(Math.abs(prev.avg), Math.abs(next.avg), 1);
    if(over/scale <= threshold*Math.sqrt(cur.n || 1)) continue;
    if(over <= 1.5*Math.abs(prev.avg - next.avg)) continue;
    const t0 = timeOf(prev), t1 = timeOf(next), t = timeOf(cur);
    const expected = t1===t0 ? (prev.avg+next.avg)/2 : prev.avg + (next.avg-prev.avg)*(t-t0)/(t1-t0);
    bad.push({index:i, expected, relDev: over/scale});
  }
  return bad;
}
function despikeSeries(series, threshold){
  if(!state.despike.enabled || series.length < 3) return series;
  const flagged = detectDespikeIndices(series, threshold);
  if(!flagged.length) return series;
  const badIdx = new Set(flagged.map(f=>f.index));
  return series.filter((_,i)=>!badIdx.has(i));
}

// --- Monthly-level check (cached per threshold) ---
const NO_MONTH_FLAGS = new Set();
let monthFlagCache = {t:null, flags:new Map(), clean:new Map()};
function monthKey(p){ return p.year*12 + p.month; }
function monthFlagDetails(s){
  const months = siteMonthMap.get(s);
  if(!months || months.length < 3) return [];
  return detectDespikeIndices(months, state.despike.threshold, monthKey).map(f=>({...f, pt:months[f.index]}));
}
function monthFlagsFor(s){
  if(!state.despike.enabled) return NO_MONTH_FLAGS;
  if(monthFlagCache.t !== state.despike.threshold) monthFlagCache = {t:state.despike.threshold, flags:new Map(), clean:new Map()};
  let set = monthFlagCache.flags.get(s);
  if(!set){
    const d = monthFlagDetails(s);
    set = d.length ? new Set(d.map(f=>monthKey(f.pt))) : NO_MONTH_FLAGS;
    monthFlagCache.flags.set(s, set);
  }
  return set;
}
// Full-year series with any flagged months left out: the median of each year's monthly means (the shared yearly value).
function cleanedFullYearSeries(s){
  if(state.waterYear) return yearSeriesForMonthRangeRaw(s, 1, 12);
  let out = monthFlagCache.clean.get(s);
  if(out) return out;
  const flags = monthFlagsFor(s), raw = siteYearMap.get(s) || [], byYear = new Map();
  for(const p of (siteMonthMap.get(s) || [])){
    if(flags.size && flags.has(monthKey(p))) continue;
    if(!byYear.has(p.year)) byYear.set(p.year, {m:[], n:0});
    const acc = byYear.get(p.year); acc.m.push(p.avg); acc.n += p.n;
  }
  const rawByYear = new Map(raw.map(p=>[p.year,p]));
  out = [];
  byYear.forEach((acc,year)=>{
    const r = rawByYear.get(year) || {};
    out.push({year, avg:OT.median(acc.m), n:acc.n, min:r.min, max:r.max});
  });
  out.sort((a,b)=>a.year-b.year);
  monthFlagCache.clean.set(s, out);
  return out;
}
// --- Year window (min/max year): readings outside it are ignored; a well with none inside drops out.
function yearInWindow(y){
  const w = state.yearWindow;
  return (w.min==null || y>=w.min) && (w.max==null || y<=w.max);
}
function applyYearWindow(series){
  const w = state.yearWindow;
  if(w.min==null && w.max==null) return series;
  return series.filter(p=>yearInWindow(p.year));
}
function baseSeriesForSeason(s){
  return seasonIsFullYear() ? cleanedFullYearSeries(s) : yearSeriesForMonthRangeRaw(s, state.season.monthStart, state.season.monthEnd);
}
// Number of readings treated as bad for one well under current settings (monthly + yearly level).
function flagCountForSite(s){
  if(!state.despike.enabled) return 0;
  const base = baseSeriesForSeason(s);
  return monthFlagsFor(s).size + (base.length>=3 ? detectDespikeIndices(base, state.despike.threshold).length : 0);
}

// Dataset-wide list of every flagged reading (monthly and yearly level), independent of the
// map selection — powers the "flagged readings" table.
let allDespikeFlags = [];
function recomputeAllDespikeFlags(){
  allDespikeFlags = [];
  if(!state.despike.enabled) return;
  for(let s=0; s<NSITES; s++){
    for(const f of monthFlagDetails(s)){
      const yr = (siteYearMap.get(s)||[]).find(p=>p.year===f.pt.year);
      allDespikeFlags.push({site:s, level:'month', year:f.pt.year, month:f.pt.month, avg:f.pt.avg, n:f.pt.n, expected:f.expected, relDev:f.relDev, yearAvg: yr?yr.avg:null});
    }
    const base = baseSeriesForSeason(s);
    if(base.length < 3) continue;
    for(const f of detectDespikeIndices(base, state.despike.threshold)){
      const pt = base[f.index];
      allDespikeFlags.push({site:s, level:'year', year:pt.year, month:null, avg:pt.avg, n:pt.n, expected:f.expected, relDev:f.relDev, yearAvg:pt.avg});
    }
  }
  allDespikeFlags.sort((a,b)=> b.relDev - a.relDev);
}
function renderFlagsTable(force){
  const modal = document.getElementById('flags-modal');
  if(!force && modal && modal.classList.contains('hidden')) return;   // built when the table is opened
  const countEl = document.getElementById('flags-modal-count');
  const bodyEl = document.getElementById('flags-table-body');
  if(!countEl || !bodyEl) return;
  countEl.textContent = '('+allDespikeFlags.length.toLocaleString()+')';
  if(!allDespikeFlags.length){
    bodyEl.innerHTML = `<tr><td colspan="9" style="text-align:center; color:var(--muted); font-family:var(--font-ui);">${state.despike.enabled ? 'No flagged readings at the current sensitivity.' : 'Bad-reading removal is currently turned off.'}</td></tr>`;
    return;
  }
  bodyEl.innerHTML = allDespikeFlags.map((f,i)=>{
    const rec = SITES[f.site];
    const src = rec[3]>=0 ? SOURCES[rec[3]] : '—';
    return `<tr>
      <td>${rec[0]}</td>
      <td>${src}</td>
      <td>${f.level==='month' ? f.year+'-'+String(f.month).padStart(2,'0') : f.year}</td>
      <td>${f.level==='month' ? 'month' : 'year'}</td>
      <td>${f.avg.toFixed(2)}</td>
      <td>${f.expected.toFixed(2)}</td>
      <td>${f.n}</td>
      <td>${(f.relDev*100).toFixed(0)}%</td>
      <td><button class="flags-locate" data-idx="${i}">Locate</button></td>
    </tr>`;
  }).join('');
  bodyEl.querySelectorAll('.flags-locate').forEach(btn=>{
    btn.addEventListener('click', ()=>{
      const f = allDespikeFlags[+btn.dataset.idx];
      const rec = SITES[f.site];
      document.getElementById('flags-modal').classList.add('hidden');
      if(rec[1]!=null && rec[2]!=null){
        map.flyTo([rec[2], rec[1]], Math.max(map.getZoom(), 14), {duration:0.6});
        const m = markers[f.site];
        if(m) setTimeout(()=>{ try{ onMarkerClick(f.site, m); }catch(e){} }, 650);
      }
    });
  });
}
/* ---- user readings (CSV or the OFR-vs-API workbook) ---- */
function importRowsFromTable(table, label){
  // table: array of arrays, first row = header
  const H = table[0].map(x => String(x == null ? '' : x).trim().toLowerCase());
  const col = names => H.findIndex(x => names.includes(x));
  const iRes = col(['result']), iFid = col(['api feature id(s)', 'feature_id', 'api_feature_id']), iSrc = col(['source']), iId = col(['id', 'site_id', 'well_id']);
  const iDate = col(['date', 'date_measured']), iV = col(['depth to water (ft)', 'depth_to_water', 'depth_to_water_ft', 'dtw', 'parameter_value', 'value']), iOfr = col(['ofr']);
  if(iDate < 0 || iV < 0 || (iFid < 0 && (iSrc < 0 || iId < 0))) throw new Error('The file needs a date column, a depth-to-water column, and either feature_id or source + id.');
  const out = [];
  for(let r=1; r<table.length; r++){
    const row = table[r]; if(!row || !row.length) continue;
    if(iRes >= 0 && !/^missing: measurement/i.test(String(row[iRes] || ''))) continue;   // workbook: only readings the API lacks
    const keys = [];
    if(iFid >= 0) String(row[iFid] || '').split(';').forEach(f => { const k = f.indexOf(':'); if(k > 0) keys.push([f.slice(0, k).trim(), f.slice(k + 1).trim()]); });
    if(iSrc >= 0 && iId >= 0 && row[iId] != null && row[iId] !== '') keys.push([String(row[iSrc] || '').trim(), String(row[iId]).trim()]);
    let d = row[iDate];
    if(d instanceof Date) d = d.toISOString().slice(0, 10);
    else if(typeof d === 'number') d = new Date(Math.round((d - 25569) * 864e5)).toISOString().slice(0, 10);   // Excel serial date
    else d = String(d || '').trim().replace(/^(\d{1,2})\/(\d{1,2})\/(\d{4}).*$/, (m, a, b, c) => c + '-' + a.padStart(2, '0') + '-' + b.padStart(2, '0')).slice(0, 10);
    out.push({keys, date:d, dtw:row[iV], ofr: iOfr >= 0 ? row[iOfr] : ''});
  }
  return out;
}
let importedInfo = null;
function applyImportedRows(rows, name, quiet){
  const res = BOOT.addReadings(rows);
  importedInfo = {name, rows:rows.length, ...res, wells:res.wells.size};
  if(res.added) applyReadingQuality();   // re-collapses months/years with the added readings and redraws
  const st = document.getElementById('import-status');
  if(st) st.textContent = `${name}: ${res.added.toLocaleString()} reading(s) added at ${res.wells.size.toLocaleString()} well(s)` +
    (res.dup ? `; ${res.dup.toLocaleString()} skipped as already in the data` : '') + (res.noWell ? `; ${res.noWell.toLocaleString()} for wells not in the tool` : '') + (res.bad ? `; ${res.bad.toLocaleString()} without a usable date or value` : '') + '.';
  document.getElementById('btn-import-clear').classList.toggle('hidden', !res.added);
  if(!quiet) toast(res.added ? `Added ${res.added.toLocaleString()} reading(s) to ${res.wells.size.toLocaleString()} well(s).` : 'No new readings were added (see the note under the file box).');
  return res;
}
async function loadXlsxLib(){
  if(window.XLSX) return window.XLSX;
  await new Promise((ok, bad) => { const s = document.createElement('script'); s.src = 'https://cdnjs.cloudflare.com/ajax/libs/xlsx/0.18.5/xlsx.full.min.js'; s.onload = ok; s.onerror = () => bad(new Error('Could not load the spreadsheet reader.')); document.head.appendChild(s); });
  return window.XLSX;
}
document.getElementById('import-file').addEventListener('change', async e => {
  const f = e.target.files[0]; if(!f) return;
  const st = document.getElementById('import-status'); st.textContent = 'Reading ' + f.name + '…';
  try{
    let table;
    if(/\.xlsx$/i.test(f.name)){
      const X = await loadXlsxLib();
      const wb = X.read(await f.arrayBuffer(), {type:'array', cellDates:true, dense:true});
      const sh = wb.Sheets['Records'] || wb.Sheets[wb.SheetNames[0]];
      table = X.utils.sheet_to_json(sh, {header:1, raw:true, defval:null});
    } else table = parseCsv(await f.text());
    const rows = importRowsFromTable(table, f.name);
    const res = applyImportedRows(rows, f.name);
    if(res.added){
      const prev = await idbGet('userReadings');
      const all = (prev && prev.rows ? prev.rows : []).concat(rows);
      idbSet('userReadings', {rows: all, name: (prev && prev.name ? prev.name + ' + ' : '') + f.name});
    }
  }catch(err){ st.textContent = 'Could not read ' + f.name + ': ' + (err.message || err); }
  e.target.value = '';
});
document.getElementById('btn-import-clear').addEventListener('click', async () => {
  await idbSet('userReadings', null);
  toast('Added readings removed. Reloading…');
  setTimeout(() => location.reload(), 600);
});
(async () => { try{ const u = await idbGet('userReadings'); if(u && u.rows && u.rows.length) applyImportedRows(u.rows, u.name || 'Saved readings', true); }catch(e){ console.warn('saved readings not applied', e); } litLoad(); })();
function litIsOn(){ try{ return localStorage.getItem('litReadings') !== 'off'; }catch(e){ return true; } }
async function litLoad(){
  const box = document.getElementById('lit-on'), st = document.getElementById('lit-status');
  if(box) box.checked = litIsOn();
  if(!litIsOn()){ if(st) st.textContent = 'Off: only API readings (and any file you add below) are used.'; return; }
  try{
    let r = null;
    for(const u of ['literature-readings.csv', 'https://steeltapejockey.github.io/Hydrograph-Dashboard/literature-readings.csv']){
      try{ const x = await fetch(u, {cache:'no-cache'}); if(x.ok){ r = x; break; } }catch(e){}
    }
    if(!r){ if(st) st.textContent = location.protocol === 'file:' ? 'This page was opened from your computer, and the browser does not let it read literature-readings.csv beside it; the GitHub site copy was not found either. Upload the file to GitHub and open the page from the GitHub site.' : 'No literature-readings.csv found next to this page, so only API readings are used.'; return; }
    const rows = importRowsFromTable(parseCsv(await r.text()), 'literature-readings.csv');
    const res = BOOT.addReadings(rows);
    if(res.added) applyReadingQuality();
    const reps = new Set(rows.map(x => x.ofr).filter(Boolean)).size;
    if(st) st.textContent = `${res.added.toLocaleString()} readings from ${reps} open-file reports added at ${res.wells.size.toLocaleString()} wells` +
      (res.dup ? `; ${res.dup.toLocaleString()} skipped because the API (or a file you added) already has them` : '') +
      (res.noWell ? `; ${res.noWell.toLocaleString()} for wells no longer in the API` : '') + '. They count as manual readings.';
  }catch(e){ if(st) st.textContent = 'Could not load literature-readings.csv: ' + (e.message || e); }
}
document.getElementById('lit-on').addEventListener('change', e => {
  try{ localStorage.setItem('litReadings', e.target.checked ? 'on' : 'off'); }catch(err){}
  toast('Reloading…'); setTimeout(() => location.reload(), 500);
});

document.getElementById('btn-show-flags-table').addEventListener('click', ()=>{
  renderFlagsTable(true);
  document.getElementById('flags-modal').classList.remove('hidden');
});
document.getElementById('flags-modal-close').addEventListener('click', ()=>{
  document.getElementById('flags-modal').classList.add('hidden');
});
document.getElementById('flags-modal').addEventListener('click', e=>{
  if(e.target.id === 'flags-modal') document.getElementById('flags-modal').classList.add('hidden');
});
document.getElementById('btn-export-flags').addEventListener('click', ()=>{
  if(!allDespikeFlags.length){ toast('No flagged readings to export.'); return; }
  const rows = [['well_id','source','year','month','level','yearly_avg_ft','flagged_value_ft','expected_value_ft','n_readings','severity_pct']];
  allDespikeFlags.forEach(f=>{
    const rec = SITES[f.site];
    const src = rec[3]>=0 ? SOURCES[rec[3]] : '';
    rows.push([rec[0], src, f.year, f.month==null?'':f.month, f.level, f.yearAvg==null?'':f.yearAvg.toFixed(2), f.avg.toFixed(2), f.expected.toFixed(2), f.n, (f.relDev*100).toFixed(0)]);
  });
  downloadCsv('nm_groundwater_flagged_readings.csv', rows);
  toast('Exported '+allDespikeFlags.length+' flagged reading(s).');
});
// Returns [{year,avg,n}, ...] for a site under the current season filter. Full year (default)
// uses the fast precomputed yearly map; a season filter recombines from monthly data instead,
// re-bucketing by each reading's own calendar year (a Dec reading counts toward that same year,
// not the following winter — a deliberate simplification, noted in the UI).
function getYearSeries(s){
  return applyYearWindow(despikeSeries(baseSeriesForSeason(s), state.despike.threshold));
}
// Same idea as getYearSeries but for an arbitrary month range, independent of the global season
// filter — used by the season-comparison overlay to recompute the same wells/years under a few
// different month ranges at once (e.g. Winter vs Summer) without touching the active filter state.
function yearSeriesForMonthRange(s, ms, me){
  return applyYearWindow(despikeSeries(yearSeriesForMonthRangeRaw(s, ms, me), state.despike.threshold));
}
var rangeCache = {key:null, m:new Map()};
function yearSeriesForMonthRangeRaw(s, ms, me){
  if(ms === 1 && me === 12 && !state.waterYear) return cleanedFullYearSeries(s);
  const ck = [state.waterYear, ms, me, state.despike.enabled, state.despike.threshold].join('|');
  if(rangeCache.key !== ck) rangeCache = {key:ck, m:new Map()};
  let hit = rangeCache.m.get(s);
  if(!hit){ hit = yearSeriesForMonthRangeCompute(s, ms, me); rangeCache.m.set(s, hit); }
  return hit;
}
function yearSeriesForMonthRangeCompute(s, ms, me){
  const months = siteMonthMap.get(s);
  if(!months || !months.length) return [];
  const inRange = ms <= me ? (m => m>=ms && m<=me) : (m => m>=ms || m<=me);
  const byYear = new Map();
  const bad = monthFlagsFor(s);
  for(const p of months){
    if(!inRange(p.month)) continue;
    if(bad.size && bad.has(monthKey(p))) continue;
    // water year (Oct-Dec -> next year), and a range that wraps the new year (e.g. Nov-Feb): months before the wrap count toward the following year
    const yr = ((state.waterYear && p.month >= 10) || (ms > me && p.month >= ms)) ? p.year + 1 : p.year;
    if(!byYear.has(yr)) byYear.set(yr, {m:[], n:0});
    const acc = byYear.get(yr);
    // the shared yearly value (nm-water-methods.js): the median of the year's monthly means, so a month with 20 readings
    // counts once, like a month with one (decided 2026-12-01 for every app)
    acc.m.push(p.avg); acc.n += p.n;
  }
  const out = [];
  byYear.forEach((acc,year)=> out.push({year, avg: OT.median(acc.m), n: acc.n}));
  out.sort((a,b)=>a.year-b.year);
  return out;
}

// Per-site trend (Theil-Sen slope of yearly values vs year) + per-site own mean (for
// normalization) + years-of-record count. Re-run whenever the season filter changes, since all
// three depend on which readings currently count as "this site's data".
const siteTrend = new Float32Array(NSITES);   // ft/year change in depth-to-water (positive = water table declining)
const siteOwnMean = new Float32Array(NSITES);
const siteNYears = new Int16Array(NSITES);
const apiTables = {};   // well statistics / water quality from the API: name -> Map(siteIdx -> properties)
function recomputeTrendAndMean(){
  for(let s=0; s<NSITES; s++){
    const yrs = getYearSeries(s);
    if(!yrs || !yrs.length){ siteTrend[s]=NaN; siteOwnMean[s]=NaN; siteNYears[s]=0; continue; }
    siteNYears[s] = yrs.length;
    let sumY=0, sumX=0, sumXY=0, sumXX=0, sumV=0;
    for(const p of yrs){ sumX+=p.year; sumV+=p.avg; sumY+=p.avg; sumXY+=p.year*p.avg; sumXX+=p.year*p.year; }
    const n = yrs.length;
    siteOwnMean[s] = sumV/n;
    if(n >= 3){
      // Theil-Sen (median of pairwise slopes), the estimator the composite and the trend tables use (as Hydrograph)
      const ts = OT.theilSen(yrs.map(p => p.year), yrs.map(p => p.avg));
      siteTrend[s] = isFinite(ts.slope) ? ts.slope : NaN;
    } else {
      siteTrend[s] = NaN;
    }
  }
}
function siteOwnMeanDisplay(s){
  if(isNaN(siteOwnMean[s])) return NaN;
  if(state.valueMode === 'elevation'){
    if(!hasElevation(s)) return NaN;
    return siteElevation[s] - siteOwnMean[s];
  }
  return siteOwnMean[s];
}

/* -------------------------------------------------------------------- */
/* 1. State                                                              */
/* -------------------------------------------------------------------- */
function defaultFilters(){
  return {
    sources:new Set(SOURCES.map((_,i)=>i)),
    aquiferExt:new Set([...AQUIFER_EXTENT_NAMES.map((_,i)=>i), -1]),
    studyArea:new Set([...STUDY_AREA_NAMES.map((_,i)=>i), -1]),
    formation:new Set([...FORMATIONS.map((_,i)=>i), -1]),
    usgsAq:new Set([...AQUIFERS.map((_,i)=>i), -1]),
    formationSearch:'', multiAgency:'merge',
    api:{slopeMin:null, slopeMax:null, sig:false, cat:'', span:null, obsYr:null, recentYrs:null, status:'', mcl:'', wtype:'', cb:null, hard:'', tds:''},
    depthMin:null, depthMax:null, depthRequire:false, dtwMin:null, dtwMax:null, yearMin:null, yearMax:null, minYears:null
  };
}
const state = {
  theme:'light',
  filters:{
    sources: new Set(SOURCES.map((_,i)=>i)),
    aquiferExt: new Set([...AQUIFER_EXTENT_NAMES.map((_,i)=>i), -1]),
    studyArea: new Set([...STUDY_AREA_NAMES.map((_,i)=>i), -1]),
    formationSearch:'', multiAgency:'merge',
    formation: null, usgsAq: null,
    depthMin:null, depthMax:null, depthRequire:false,
    dtwMin:null, dtwMax:null,
    yearMin:null, yearMax:null, minYears:null
  },
  areaSelection:null,     // {type:'polygon'|'county'|'huc'|'upload', rings:[[[lng,lat],...], ...], label:string}
  clickSelectedSites: new Set(), // manually clicked-on wells (union with area selection)
  qualifyingSites: new Set(),    // wells actually contributing to the current composite hydrograph (after exclusions)
  algoQualifyingSites: new Set(), // wells the schedule algorithm would include, before manual exclusions
  excludedSites: new Set(),      // manually excluded from the composite; persists until a new area selection
  activeSet: null,        // Set of site indices currently passing filters+area (recomputed)
  colorBy:'source',
  season:{ monthStart:1, monthEnd:12 },  // 1=Jan..12=Dec; default = all months (no seasonal filter)
  group:{ mode:'off', n:3, breaks:null },
  waterYear:true,                    // water years (Oct 1 - Sep 30, named by the year they end in) by default in every NM water app
  normalizeStyle:'ft',               // 'ft' = anomaly in feet; 'usgs' = % of each well's own range (Myers 2022, eq. 1)
  yearWindow:{ min:null, max:null }, // only readings inside [min,max] count; wells with none inside drop out
  despike:{ enabled:true, threshold:0.6 }, // filters lone data-entry-error readings out of every well's series
  seasonCompare:{ enabled:false, keys:new Set(['winter','summer']) },
  chartHighlightSite: null,  // site index clicked in the spaghetti chart, rung on the map
  valueMode:'depth',      // 'depth' (depth-to-water) or 'elevation' (water-surface elevation)
  showAllWells:false,
  krigShow:true,                   // draw the precomputed kriged average for HUC-10 selections
  krig:null,                       // {name, rows:[{year, chg, se}], base, key}
  ref:null,                        // reference hydrograph overlay {name, rows:[{year, chg, se}]}
  useDem:true,                    // water-level elevation from USGS 3DEP land elevation instead of the site elevation
  statewideOk:false,               // build a composite even with no area / wells picked (button)
  otp: otDefaults(),              // composite method settings (Over the Top)
  normalize:false,
  showSpaghetti:false,
  showBand:true,
  basemap:'topo',
  drawing:false,
  drawVerts:[]
};

/* -------------------------------------------------------------------- */
/* 2. Point-in-polygon helpers                                          */
/* -------------------------------------------------------------------- */
// ring: array of [lng,lat]. Standard ray casting.
function pointInRing(x, y, ring){
  let inside = false;
  for(let i=0, j=ring.length-1; i<ring.length; j=i++){
    const xi=ring[i][0], yi=ring[i][1], xj=ring[j][0], yj=ring[j][1];
    const intersect = ((yi>y) !== (yj>y)) && (x < (xj-xi)*(y-yi)/((yj-yi)||1e-12) + xi);
    if(intersect) inside = !inside;
  }
  return inside;
}
// polygons: array of rings-arrays (each a polygon = [outerRing, ...holes]); we treat first ring only (holes ignored for simplicity, fine for filtering use case)
const polyBoxes = new WeakMap();
function pointInPolygons(lng, lat, polygons){
  // bounding-box prefilter per polygon (cached), outer ring, then holes
  for(const poly of polygons){
    if(!poly.length) continue;
    let bb = polyBoxes.get(poly);
    if(!bb){ let a=Infinity,b=Infinity,c=-Infinity,d=-Infinity; for(const p of poly[0]){ if(p[0]<a)a=p[0]; if(p[0]>c)c=p[0]; if(p[1]<b)b=p[1]; if(p[1]>d)d=p[1]; } bb = [a,b,c,d]; polyBoxes.set(poly, bb); }
    if(lng < bb[0] || lng > bb[2] || lat < bb[1] || lat > bb[3]) continue;
    if(!pointInRing(lng, lat, poly[0])) continue;
    let inHole = false;
    for(let k=1; k<poly.length; k++) if(pointInRing(lng, lat, poly[k])){ inHole = true; break; }
    if(!inHole) return true;
  }
  return false;
}

/* -------------------------------------------------------------------- */
/* 3. Theme                                                              */
/* -------------------------------------------------------------------- */
function applyTheme(t){
  state.theme = t;
  document.body.setAttribute('data-theme', t);
  document.documentElement.setAttribute('data-theme', t);
  document.getElementById('theme-toggle').textContent = t==='light' ? '◐' : '◑';
  if(window._basemapLayer) setBasemap(state.basemap); // refresh tile choice re: dark variant
  renderChart();
}
document.getElementById('theme-toggle').addEventListener('click', ()=>{
  applyTheme(state.theme==='light' ? 'dark' : 'light');
});

/* -------------------------------------------------------------------- */
/* 4. Tabs                                                               */
/* -------------------------------------------------------------------- */
document.querySelectorAll('.tab-btn').forEach(btn=>{
  btn.addEventListener('click', ()=>{
    document.querySelectorAll('.tab-btn').forEach(b=>b.classList.remove('active'));
    document.querySelectorAll('.tabpanel').forEach(p=>p.classList.remove('active'));
    btn.classList.add('active');
    document.getElementById('tab-'+btn.dataset.tab).classList.add('active');
  });
});

/* -------------------------------------------------------------------- */
/* 5. Sidebar resize + drawer resize/collapse                           */
/* -------------------------------------------------------------------- */
(function(){
  const sb = document.getElementById('sidebar');
  const grip = document.getElementById('sidebar-resize');
  let dragging=false;
  grip.addEventListener('mousedown', e=>{dragging=true; e.preventDefault();});
  window.addEventListener('mousemove', e=>{
    if(!dragging) return;
    const rect = sb.getBoundingClientRect();
    const w = Math.min(window.innerWidth * 0.6, Math.max(260, e.clientX - rect.left));
    sb.style.width = w+'px';
  });
  window.addEventListener('mouseup', ()=>{ if(dragging){dragging=false; if(window._map) window._map.invalidateSize();} });
})();
// the map keeps its size in step with the rail; drawing needs room, so the map grows while a shape is drawn
const setMapBig = big => { document.body.classList.toggle('map-big', big); document.getElementById('map-toggle').textContent = big ? 'Shrink map' : 'Enlarge map'; };
let mapBigForDraw = false;
document.getElementById('map-toggle').addEventListener('click', () => { mapBigForDraw = false; setMapBig(!document.body.classList.contains('map-big')); });
document.getElementById('draw-cancel').addEventListener('click', () => { if(mapBigForDraw){ mapBigForDraw = false; setMapBig(false); } });
{ let raf = null; new ResizeObserver(() => { if(raf) return; raf = requestAnimationFrame(() => { raf = null; if(window._map) window._map.invalidateSize(); }); }).observe(document.getElementById('map')); }
document.getElementById('legend-head').addEventListener('click', ()=>{
  const lg = document.getElementById('legend'), shut = lg.classList.toggle('collapsed');
  document.getElementById('legend-collapse').textContent = shut ? '▸' : '▾';
  document.getElementById('legend-head').setAttribute('aria-expanded', String(!shut));
});

/* -------------------------------------------------------------------- */
/* 6. Toast                                                              */
/* -------------------------------------------------------------------- */
let toastTimer=null;
function toast(msg){
  const el = document.getElementById('toast');
  el.textContent = msg;
  el.classList.add('show');
  clearTimeout(toastTimer);
  toastTimer = setTimeout(()=>el.classList.remove('show'), 2600);
}

/* -------------------------------------------------------------------- */
/* 7. Map setup                                                          */
/* -------------------------------------------------------------------- */
const map = L.map('map', {preferCanvas:true, zoomControl:true}).setView([34.5, -106.1], 7);
{ const n = document.createElement('div'); n.id = 'zoom-note'; n.textContent = 'Zoom in or pick an area to see wells';
  n.style.cssText = 'position:absolute; left:50%; bottom:28px; transform:translateX(-50%); z-index:650; background:var(--surface-1); color:var(--ink-1); border:1px solid var(--border); border-radius:999px; padding:5px 12px; font-size:12px; box-shadow:var(--shadow); pointer-events:none;';
  document.getElementById('map').appendChild(n); }
let lastZoomGate = null;
map.on('zoomend', ()=>{ const g = map.getZoom() < 9; if(g !== lastZoomGate){ lastZoomGate = g; if(typeof restyleMarkers === 'function' && state.activeSet) restyleMarkers(); } });
window._map = map;

const BASEMAPS = {
  light: L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Light_Gray_Base/MapServer/tile/{z}/{y}/{x}', {maxZoom:16, attribution:'Esri, HERE, Garmin, OpenStreetMap contributors'}),
  dark: L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/Canvas/World_Dark_Gray_Base/MapServer/tile/{z}/{y}/{x}', {maxZoom:16, attribution:'Esri, HERE, Garmin, OpenStreetMap contributors'}),
  topo: L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Topo_Map/MapServer/tile/{z}/{y}/{x}', {maxZoom:19, attribution:'Esri, USGS, NOAA'}),
  imagery: L.tileLayer('https://server.arcgisonline.com/ArcGIS/rest/services/World_Imagery/MapServer/tile/{z}/{y}/{x}', {maxZoom:19, attribution:'Esri, Maxar, Earthstar Geographics'})
};
function setBasemap(key){
  Object.values(BASEMAPS).forEach(l=>{ if(map.hasLayer(l)) map.removeLayer(l); });
  const useKey = (key==='light' && state.theme==='dark') ? 'dark' : key;
  BASEMAPS[useKey].addTo(map);
  window._basemapLayer = BASEMAPS[useKey];
}
setBasemap('topo');
document.getElementById('basemap-select').addEventListener('change', e=>{
  state.basemap = e.target.value;
  setBasemap(state.basemap);
});

const wellsPane = map.createPane('wellsPane'); wellsPane.style.zIndex = 450;
const refPane = map.createPane('refPane'); refPane.style.zIndex = 420;
const selPane = map.createPane('selPane'); selPane.style.zIndex = 440;

const wellsLayer = L.layerGroup().addTo(map);
const countiesLayer = L.layerGroup();
const hucLayer = L.layerGroup();
const aquiferExtentLayer = L.layerGroup();
const studyAreaLayer = L.layerGroup();
const areaLayer = L.layerGroup().addTo(map); // drawn/uploaded/county/huc highlight outline

/* -------------------------------------------------------------------- */
/* 8. Well markers                                                       */
/* -------------------------------------------------------------------- */
function colorForSite(s, mode){
  if(mode.startsWith('api:')) return apiColor(s, mode);
  const rec = SITES[s];
  if(mode === 'source'){
    const idx = rec[3];
    return idx>=0 ? SOURCE_COLORS[idx % SOURCE_COLORS.length] : '#999';
  }
  if(mode === 'aquifer'){
    const idx = rec[12];
    return idx>=0 ? AQUIFER_COLORS[idx % AQUIFER_COLORS.length] : '#9aa39a';
  }
  if(mode === 'overlap'){
    const n = rec[15].length; return n>1 ? '#a23fb5' : (n===1 ? '#2f7fc1' : '#9aa39a');
  }
  if(mode === 'multi'){
    return isMultiAgency(s) ? '#a23fb5' : '#9aa39a';
  }
  if(mode === 'trend'){
    const t = siteTrend[s];
    if(isNaN(t)) return '#9aa39a';
    if(t > 0.15) return '#c1652f';   // declining water table (depth increasing)
    if(t < -0.15) return '#2f7fc1';  // recovering
    return '#9aa39a';                // stable
  }
  if(mode === 'recency'){
    const last = rec[7];
    if(!last) return '#9aa39a';
    if(last >= 2020) return '#0f6e63';
    if(last >= 2010) return '#5a9c8c';
    if(last >= 2000) return '#c9a227';
    return '#c1652f';
  }
  if(mode === 'depth'){
    const d = rec[4];
    if(d==null) return '#9aa39a';
    if(d < 100) return '#2f7fc1';
    if(d < 300) return '#5a9c8c';
    if(d < 600) return '#c9a227';
    return '#c1652f';
  }
  return '#0f6e63';
}

const markers = new Array(NSITES);
const markerHidden = new Uint8Array(NSITES);
state.showMultiRings = true;
state.onlySelected = true;   // when an area/selection exists, hide every well that is not in it
const multiPane = map.createPane('multiPane'); multiPane.style.zIndex = 445;
const multiLayer = L.layerGroup().addTo(map);
const multiRings = new Map();

// Precompute "nested well" groups (separate site IDs sharing the exact same coordinate) once,
// reused for both the marker spiderfy offset and the well popup annotation.
const nestedGroups = new Map(); // siteIdx -> array of sibling siteIdx sharing its coordinate
{
  const coordGroups = new Map();
  for(let s=0; s<NSITES; s++){
    const rec = SITES[s];
    if(rec[1]==null || rec[2]==null) continue;
    const key = rec[1].toFixed(5)+','+rec[2].toFixed(5);
    if(!coordGroups.has(key)) coordGroups.set(key, []);
    coordGroups.get(key).push(s);
  }
  coordGroups.forEach(group=>{
    if(group.length > 1) group.forEach(s=>nestedGroups.set(s, group));
  });
}

function buildMarkers(){
  wellsLayer.clearLayers(); multiLayer.clearLayers(); markerHidden.fill(1);
  for(let s=0; s<NSITES; s++){
    const rec = SITES[s];
    let lat = rec[2], lng = rec[1];
    if(lat==null || lng==null) continue;
    const group = nestedGroups.get(s);
    if(group){
      const idx = group.indexOf(s);
      const n = group.length;
      const rDeg = 0.00007 * Math.sqrt(n);
      const angle = (2*Math.PI*idx)/n;
      lat += rDeg * Math.sin(angle);
      lng += (rDeg * Math.cos(angle)) / Math.cos(lat*Math.PI/180);
    }
    const m = L.circleMarker([lat,lng], {
      pane:'wellsPane', radius:3, weight:0.6, color:'#222', opacity:0.35,
      fillColor: colorForSite(s, state.colorBy), fillOpacity:0.85, siteIdx:s
    });
    m.on('click', ()=>onMarkerClick(s, m));
    markers[s] = m;
    if(isMultiAgency(s)){
      const ring = L.circleMarker([lat,lng], {pane:'multiPane', radius:8, weight:2, color:'#a23fb5', dashArray:'3,2', fillOpacity:0, opacity:0.9, interactive:false});
      multiRings.set(s, ring);
    }
  }
}

const WELL_MIN_ZOOM = 9;   // with nothing selected, well points are drawn from this zoom in
function restyleMarkers(){
  const hasSelNow = !!(state.areaSelection || state.clickSelectedSites.size);
  const zoomGate = map.getZoom() < WELL_MIN_ZOOM;
  { const n = document.getElementById('zoom-note'); if(n) n.style.display = (!hasSelNow && zoomGate) ? 'block' : 'none'; }
  const useQual = !state.showAllWells && state.qualifyingSites.size > 0;
  const accent = getComputedStyle(document.body).getPropertyValue('--accent').trim() || '#0f6e63';
  for(let s=0; s<NSITES; s++){
    const m = markers[s];
    if(!m) continue;
    const inActive = state.activeSet.has(s);
    // with a composite drawn, show just the wells in it (plus manually excluded ones so they can be restored);
    // otherwise (no composite / overview mode) show every well in the selection
    const showSet = useQual ? (state.qualifyingSites.has(s) || (state.excludedSites.has(s) && state.algoQualifyingSites.has(s)) || state.chartHighlightSite === s) : inActive;
    const hide = (state.onlySelected && hasSelNow && !showSet) || (!hasSelNow && zoomGate);
    if(hide !== !!markerHidden[s]){
      markerHidden[s] = hide ? 1 : 0;
      if(hide){ wellsLayer.removeLayer(m); const rg = multiRings.get(s); if(rg) multiLayer.removeLayer(rg); }
      else { wellsLayer.addLayer(m); const rg = multiRings.get(s); if(rg) multiLayer.addLayer(rg); }
    }
    if(hide) continue;
    const clicked = state.clickSelectedSites.has(s);
    const qualifying = state.qualifyingSites.has(s);
    const excluded = state.excludedSites.has(s) && state.algoQualifyingSites.has(s);
    const chartHi = state.chartHighlightSite === s;
    let radius = 3, weight = 0.6, color = '#222';
    if(excluded){ radius = 5.5; weight = 2; color = '#c1652f'; }
    if(qualifying){ radius = 4.5; weight = 1.5; color = accent; }
    if(clicked){ radius = 6; weight = 2; color = '#ffd23f'; }
    if(chartHi){ radius = 8; weight = 3; color = '#e0455c'; }
    m.setStyle({
      fillColor: colorForSite(s, state.colorBy),
      fillOpacity: inActive ? 0.9 : 0.10,
      opacity: (qualifying || clicked || chartHi || excluded) ? 1 : (inActive ? 0.45 : 0.06),
      radius, weight, color
    });
    if(qualifying || clicked || chartHi || excluded) m.bringToFront();
    const ring = multiRings.get(s);
    if(ring) ring.setStyle({opacity: inActive ? 0.95 : 0.12, radius: radius + 3});
  }
}

function popupHtml(s){
  const rec = SITES[s];
  const [id, lng, lat, srcIdx, depth, nrec, firstYr, lastYr, minV, maxV, meanV, usgsId, aqIdx, fmIdx, elev, aqExtIdx, studyAreaIdxs] = rec;
  const src = srcIdx>=0 ? SOURCES[srcIdx] : 'Unknown';
  const aquifer = aqIdx>=0 ? AQUIFERS[aqIdx] : null;
  const aquiferExtent = (aqExtIdx && aqExtIdx.length) ? aqExtIdx.map(i=>AQUIFER_EXTENT_NAMES[i].replace(/_/g,' ')).join(', ') : null;
  const studyAreasTxt = (studyAreaIdxs && studyAreaIdxs.length) ? studyAreaIdxs.map(i=>STUDY_AREA_NAMES[i]).join(', ') : null;
  const formation = fmIdx>=0 ? FORMATIONS[fmIdx] : null;
  const t = siteTrend[s];
  let trendTxt = 'not enough data for a trend';
  if(!isNaN(t)){
    const dir = t>0.05 ? 'declining' : (t< -0.05 ? 'recovering' : 'roughly stable');
    trendTxt = `${dir} — ${(-t>=0?'+':'')}${(-t).toFixed(2)} ft/yr (+ = rising)`;
  }
  if(!seasonIsFullYear()) trendTxt += ' (season-filtered)';
  const inClicked = state.clickSelectedSites.has(s);
  const elevRangeTxt = (elev!=null && minV!=null) ? `${(elev-maxV).toFixed(1)}–${(elev-minV).toFixed(1)} ft` : '—';
  const nested = nestedGroups.get(s);
  const nestedTxt = nested ? `<div class="kv"><span>Nested well</span><span>${nested.length-1} other well(s) here</span></div>` : '';
  const usgsWaterdataUrl = (typeof id === 'string' && id.startsWith('USGS-'))
    ? `https://waterdata.usgs.gov/monitoring-location/${id}/#dataTypeId=measurements-72019-0&period=P1Y`
    : null;
  const inComposite = state.qualifyingSites.has(s);
  const algoQualifies = state.algoQualifyingSites.has(s);
  const isExcluded = state.excludedSites.has(s);
  const excludeBtn = algoQualifies
    ? `<button class="btn" id="pop-exclude-${s}">${isExcluded ? 'Include in composite' : 'Exclude from composite'}</button>`
    : '';
  return `<div class="pop">
    <h6>${id}</h6>
    <div class="kv"><span>Source</span><span>${src}</span></div>
    ${nmbgmrOfOther.has(s) ? `<div class="kv" style="background:var(--accent-soft); border-radius:4px; padding:2px 4px;"><span><b>NMBGMR site ID</b></span><span><b>${nmbgmrOfOther.get(s).id}</b>${nmbgmrOfOther.get(s).alt ? ' (alt. ID '+nmbgmrOfOther.get(s).alt+')' : ''}</span></div>` : ''}
    ${(clusterPeers.has(s) && !nmbgmrOfOther.has(s) && !otherOfNmbgmr.has(s)) ? `<div class="kv"><span>Same well at other agencies</span><span>${clusterPeers.get(s).map(o=>(SITES[o][3]>=0?SOURCES[SITES[o][3]]:'')+': '+SITES[o][0]).join('; ')}</span></div>` : ''}
    ${otherOfNmbgmr.has(s) ? `<div class="kv"><span>Also measured by</span><span>${otherOfNmbgmr.get(s).map(o=>o.source+': '+o.id).join('; ')}</span></div>` : ''}
    <div class="kv"><span>Aquifer extent</span><span>${aquiferExtent || '—'}</span></div>
    <div class="kv"><span>Aquifer (USGS, broad)</span><span>${aquifer || '—'}</span></div>
    ${studyAreasTxt ? `<div class="kv"><span>Study area(s)</span><span>${studyAreasTxt}</span></div>` : ''}
    ${formation ? `<div class="kv"><span>Formation</span><span>${formation}</span></div>` : ''}
    <div class="kv"><span>Elevation</span><span>${elev!=null ? elev.toFixed(1)+' ft' : '—'}</span></div>
    <div class="kv"><span>Well depth</span><span>${depth!=null ? depth+' ft' : '—'}</span></div>
    <div class="kv"><span>Record</span><span>${firstYr||'—'}–${lastYr||'—'} (${nrec} readings)</span></div>
    <div class="kv"><span>Depth-to-water range</span><span>${minV!=null?minV+'–'+maxV+' ft':'—'}</span></div>
    <div class="kv"><span>Water-surface elev. range</span><span>${elevRangeTxt}</span></div>
    ${usgsId ? `<div class="kv"><span>USGS site</span><span>${usgsId}</span></div>` : ''}
    ${usgsWaterdataUrl ? `<div class="kv"><span>USGS record</span><span><a href="${usgsWaterdataUrl}" target="_blank" rel="noopener" class="linklike">View on waterdata.usgs.gov ↗</a></span></div>` : ''}
    ${nestedTxt}
    <div class="trend">${trendTxt}</div>
    ${nested ? `<p style="margin:8px 0 0; font-size:11px; color:var(--muted);">Shown slightly spread out on the map — this well shares a physical borehole with ${nested.length-1} other screened interval(s) at the same location.</p>` : ''}
    ${inComposite ? `<p style="margin:8px 0 0; font-size:11px; color:var(--accent);">This well is in the current composite — clicking its marker highlights its trend line in the hydrograph (turns on "Show individual wells" if it's off).</p>` : ''}
    ${isExcluded ? `<p style="margin:8px 0 0; font-size:11px; color:var(--warn);">Manually excluded from the composite — stays excluded until you draw/pick a new area.</p>` : ''}
    <div id="pop-api-${s}" class="pop-api" style="font-size:12px;"></div>
    <div class="actions">
      <button class="btn" id="pop-toggle-${s}">${inClicked?'Remove from selection':'Add to selection'}</button>
      <button class="btn" id="pop-plot-${s}">Plot this well &amp; export</button>
      ${isMultiAgency(s) ? `<button class="btn" id="pop-link-${s}">Select this + linked well(s) (${linkedPartners(s).length})</button>` : ''}
      ${excludeBtn}
    </div>
  </div>`;
}
function highlightWellFromMap(s){
  if(!state.qualifyingSites.has(s)) return; // nothing to highlight if it's not part of the current composite
  if(!state.showSpaghetti){
    state.showSpaghetti = true;
    document.getElementById('toggle-spaghetti').checked = true;
  }
  state.chartHighlightSite = (state.chartHighlightSite === s) ? null : s;
  renderChart();
}
let markerClickHandled = false;
function onMarkerClick(s, m){
  if(state.drawing) return;
  markerClickHandled = true; setTimeout(()=>{ markerClickHandled = false; }, 0);
  highlightWellFromMap(s);
  showWellPopup(s, m);
}
function showWellPopup(s, m){
  m.bindPopup(popupHtml(s), {closeButton:true}).openPopup();
  setTimeout(()=>{
    if(typeof apiLoadPopup === 'function') apiLoadPopup(s);
    const btn = document.getElementById('pop-toggle-'+s);
    if(btn) btn.addEventListener('click', ()=>{
      if(state.clickSelectedSites.has(s)) state.clickSelectedSites.delete(s);
      else state.clickSelectedSites.add(s);
      recomputeActiveSet();
      m.closePopup();
    });
    const linkBtn = document.getElementById('pop-link-'+s);
    if(linkBtn) linkBtn.addEventListener('click', ()=>{
      state.clickSelectedSites.add(s); linkedPartners(s).forEach(p=>state.clickSelectedSites.add(p));
      recomputeActiveSet(); m.closePopup();
    });
    const plotBtn = document.getElementById('pop-plot-'+s);
    if(plotBtn) plotBtn.addEventListener('click', ()=>{ openSingleWell(s); });
    const exBtn = document.getElementById('pop-exclude-'+s);
    if(exBtn) exBtn.addEventListener('click', ()=>{
      if(state.excludedSites.has(s)) state.excludedSites.delete(s);
      else state.excludedSites.add(s);
      renderChart();
      m.closePopup();
    });
  }, 0);
}

/* -------------------------------------------------------------------- */
/* 9. Filters UI                                                         */
/* -------------------------------------------------------------------- */
function buildSourceList(){
  const wrap = document.getElementById('source-list');
  wrap.innerHTML = '';
  SOURCES.forEach((name, i)=>{
    const count = SITES.reduce((a,r)=> a + (r[3]===i?1:0), 0);
    const row = document.createElement('div');
    row.className = 'row';
    row.innerHTML = `<label><input type="checkbox" data-src="${i}" checked>
      <span class="swatch" style="background:${SOURCE_COLORS[i%SOURCE_COLORS.length]}"></span>${name}</label>
      <span class="count">${count.toLocaleString()}</span>`;
    wrap.appendChild(row);
  });
  wrap.querySelectorAll('input[type=checkbox]').forEach(cb=>{
    cb.addEventListener('change', ()=>{
      const i = +cb.dataset.src;
      if(cb.checked) state.filters.sources.add(i); else state.filters.sources.delete(i);
      recomputeActiveSet();
    });
  });
}
buildSourceList();

function buildAquiferList(){
  const wrap = document.getElementById('aquifer-list');
  wrap.innerHTML = '';
  const entries = AQUIFER_EXTENT_NAMES.map((name,i)=>({idx:i, name:name.replace(/_/g,' ')}))
    .sort((a,b)=>a.name.localeCompare(b.name));
  entries.push({idx:-1, name:'Outside any mapped extent'});
  entries.forEach(({idx,name})=>{
    const count = SITES.reduce((a,r)=> a + (idx===-1 ? (r[15].length?0:1) : (r[15].includes(idx)?1:0)), 0);
    const color = idx>=0 ? AQUIFER_COLORS[idx % AQUIFER_COLORS.length] : '#9aa39a';
    const row = document.createElement('div');
    row.className = 'row';
    row.innerHTML = `<label><input type="checkbox" data-aq="${idx}" checked>
      <span class="swatch" style="background:${color}"></span>${name}</label>
      <span class="count">${count.toLocaleString()}</span>`;
    wrap.appendChild(row);
  });
  wrap.querySelectorAll('input[type=checkbox]').forEach(cb=>{
    cb.addEventListener('change', ()=>{
      const i = +cb.dataset.aq;
      if(cb.checked) state.filters.aquiferExt.add(i); else state.filters.aquiferExt.delete(i);
      recomputeActiveSet();
    });
  });
}
buildAquiferList();

function buildStudyAreaList(){
  const wrap = document.getElementById('studyarea-list');
  wrap.innerHTML = '';
  const entries = STUDY_AREA_NAMES.map((name,i)=>({idx:i, name}))
    .sort((a,b)=>a.name.localeCompare(b.name));
  entries.push({idx:-1, name:'Outside any study area'});
  entries.forEach(({idx,name})=>{
    const count = SITES.reduce((a,r)=> a + ((idx===-1 ? !r[16] || !r[16].length : (r[16]||[]).includes(idx)) ? 1 : 0), 0);
    const color = idx>=0 ? AQUIFER_COLORS[idx % AQUIFER_COLORS.length] : '#9aa39a';
    const row = document.createElement('div');
    row.className = 'row';
    row.innerHTML = `<label><input type="checkbox" data-sa="${idx}" checked>
      <span class="swatch" style="background:${color}"></span>${name}</label>
      <span class="count">${count.toLocaleString()}</span>`;
    wrap.appendChild(row);
  });
  wrap.querySelectorAll('input[type=checkbox]').forEach(cb=>{
    cb.addEventListener('change', ()=>{
      const i = +cb.dataset.sa;
      if(cb.checked) state.filters.studyArea.add(i); else state.filters.studyArea.delete(i);
      recomputeActiveSet();
    });
  });
}
buildStudyAreaList();

function toggleAllCheckboxes(targetId){
  const wrap = document.getElementById(targetId);
  const checkboxes = Array.from(wrap.querySelectorAll('input[type=checkbox]'));
  const allChecked = checkboxes.length && checkboxes.every(cb=>cb.checked);
  const newChecked = !allChecked;
  checkboxes.forEach(cb=>cb.checked = newChecked);
  if(targetId === 'source-list'){
    state.filters.sources = newChecked ? new Set(SOURCES.map((_,i)=>i)) : new Set();
  } else if(targetId === 'aquifer-list'){
    state.filters.aquiferExt = newChecked ? new Set([...AQUIFER_EXTENT_NAMES.map((_,i)=>i), -1]) : new Set();
  } else if(targetId === 'studyarea-list'){
    state.filters.studyArea = newChecked ? new Set([...STUDY_AREA_NAMES.map((_,i)=>i), -1]) : new Set();
  }
  recomputeActiveSet();
}
document.querySelectorAll('.toggle-all-btn[data-target]').forEach(btn=>{
  btn.addEventListener('click', ()=> toggleAllCheckboxes(btn.dataset.target));
});

// ---- Formation and USGS principal-aquifer lists (separate filters, each with its own All/None) ----
function buildCatList(listId, attr, entries, onChange){
  // entries: [{idx, name, count}] ; builds rows with checkbox data-<attr>=idx
  const wrap = document.getElementById(listId);
  wrap.innerHTML = '';
  entries.forEach(({idx,name,count})=>{
    const row = document.createElement('div');
    row.className = 'row'; row.dataset.name = name.toLowerCase();
    row.innerHTML = `<label><input type="checkbox" data-${attr}="${idx}" checked>${name}</label><span class="count">${count.toLocaleString()}</span>`;
    wrap.appendChild(row);
  });
  wrap.querySelectorAll('input[type=checkbox]').forEach(cb=>{
    cb.addEventListener('change', ()=>{ onChange(+cb.dataset[attr], cb.checked); recomputeActiveSet(); });
  });
}
function buildFormationList(){
  const counts = new Map();
  for(const r of SITES) counts.set(r[13], (counts.get(r[13])||0)+1);
  const entries = FORMATIONS.map((n,i)=>({idx:i, name:n, count:counts.get(i)||0})).sort((a,b)=>b.count-a.count || a.name.localeCompare(b.name));
  entries.push({idx:-1, name:'No formation recorded', count:counts.get(-1)||0});
  buildCatList('formation-list','fm',entries,(i,on)=>{ if(on) state.filters.formation.add(i); else state.filters.formation.delete(i); });
}
function buildUsgsAqList(){
  const counts = new Map();
  for(const r of SITES) counts.set(r[12], (counts.get(r[12])||0)+1);
  const entries = AQUIFERS.map((n,i)=>({idx:i, name:n, count:counts.get(i)||0})).sort((a,b)=>b.count-a.count);
  entries.push({idx:-1, name:'No USGS aquifer recorded', count:counts.get(-1)||0});
  buildCatList('usgsaq-list','ua',entries,(i,on)=>{ if(on) state.filters.usgsAq.add(i); else state.filters.usgsAq.delete(i); });
}
state.filters.formation = new Set([...FORMATIONS.map((_,i)=>i), -1]);
state.filters.usgsAq = new Set([...AQUIFERS.map((_,i)=>i), -1]);
buildFormationList(); buildUsgsAqList();
function filterFormationList(q){
  q = (q||'').trim().toLowerCase();
  document.querySelectorAll('#formation-list .row').forEach(r=>{ r.style.display = (!q || r.dataset.name.includes(q)) ? '' : 'none'; });
}
document.getElementById('formation-search').addEventListener('input', e=> filterFormationList(e.target.value));
document.getElementById('fm-all-btn').addEventListener('click', ()=>{
  // acts on the rows currently shown, so searching "Santa Fe" then All/None selects/clears just those
  const boxes = Array.from(document.querySelectorAll('#formation-list .row')).filter(r=>r.style.display!=='none').map(r=>r.querySelector('input'));
  const allChecked = boxes.length && boxes.every(cb=>cb.checked);
  boxes.forEach(cb=>{ cb.checked = !allChecked; if(cb.checked) state.filters.formation.add(+cb.dataset.fm); else state.filters.formation.delete(+cb.dataset.fm); });
  recomputeActiveSet();
});
document.getElementById('ua-all-btn').addEventListener('click', ()=>{
  const boxes = Array.from(document.querySelectorAll('#usgsaq-list input[type=checkbox]'));
  const allChecked = boxes.every(cb=>cb.checked);
  boxes.forEach(cb=>{ cb.checked = !allChecked; if(cb.checked) state.filters.usgsAq.add(+cb.dataset.ua); else state.filters.usgsAq.delete(+cb.dataset.ua); });
  recomputeActiveSet();
});
// ---- A checkbox filter is only checked when that category actually occurs in the selected area ----
const FILTER_LISTS = [
  {id:'source-list',    attr:'src', key:'sources',    vals:r=> r[3]>=0 ? [r[3]] : []},
  {id:'aquifer-list',   attr:'aq',  key:'aquiferExt', vals:r=> r[15].length ? r[15] : [-1]},
  {id:'studyarea-list', attr:'sa',  key:'studyArea',  vals:r=> (r[16] && r[16].length) ? r[16] : [-1]},
  {id:'formation-list', attr:'fm',  key:'formation',  vals:r=> [r[13]]},
  {id:'usgsaq-list',    attr:'ua',  key:'usgsAq',     vals:r=> [r[12]]}
];
// inArea: Uint8Array over all sites (1 = inside the current area / manual selection, or everything when nothing is selected)
function syncFilterListsToSelection(inArea, hasSel){
  FILTER_LISTS.forEach(L=>{
    const counts = new Map();
    for(let s=0; s<NSITES; s++){
      if(!inArea[s]) continue;
      for(const v of L.vals(SITES[s])) counts.set(v, (counts.get(v)||0)+1);
    }
    const keep = new Set();
    document.querySelectorAll('#'+L.id+' .row').forEach(row=>{
      const cb = row.querySelector('input');
      const idx = +cb.dataset[L.attr];
      const n = counts.get(idx) || 0;
      row.querySelector('.count').textContent = n.toLocaleString();
      row.classList.toggle('absent', hasSel && n === 0);
      cb.checked = hasSel ? n > 0 : true;
      // picking ONE aquifer extent ticks only that extent (overlapping neighbours stay listed with counts, but unticked)
      if(L.key==='aquiferExt' && state.areaSelection && state.areaSelection.exactIdx != null) cb.checked = (idx === state.areaSelection.exactIdx);
      if(cb.checked) keep.add(idx);
    });
    state.filters[L.key] = keep;
  });
}
document.querySelectorAll('[data-clear]').forEach(btn=>{
  btn.addEventListener('click', ()=>{
    btn.dataset.clear.split(',').forEach(id=>{
      const el = document.getElementById(id);
      if(el.type === 'checkbox'){ el.checked = false; el.dispatchEvent(new Event('change')); }
      else { el.value = ''; el.dispatchEvent(new Event('input')); }
    });
  });
});
function bindNumField(id, key, parseFn){
  let tmr = null;   // debounced: recompute once typing pauses
  document.getElementById(id).addEventListener('input', e=>{
    const v = e.target.value.trim();
    state.filters[key] = v==='' ? null : parseFn(v);
    clearTimeout(tmr); tmr = setTimeout(recomputeActiveSet, 250);
  });
}
bindNumField('depth-min','depthMin', parseFloat);
bindNumField('depth-max','depthMax', parseFloat);
bindNumField('dtw-min','dtwMin', parseFloat);
bindNumField('dtw-max','dtwMax', parseFloat);
bindNumField('year-min','yearMin', parseInt);
bindNumField('year-max','yearMax', parseInt);
bindNumField('min-years','minYears', parseInt);
document.getElementById('depth-require').addEventListener('change', e=>{
  state.filters.depthRequire = e.target.checked;
  recomputeActiveSet();
});
document.getElementById('reset-filters').addEventListener('click', ()=>{
  state.filters = defaultFilters(); state._selSig = null; if(typeof afterFilterReset==='function') afterFilterReset(); syncMerge();
  document.querySelectorAll('#source-list input[type=checkbox], #aquifer-list input[type=checkbox], #studyarea-list input[type=checkbox], #formation-list input[type=checkbox], #usgsaq-list input[type=checkbox]').forEach(cb=>cb.checked=true);
  ['depth-min','depth-max','dtw-min','dtw-max','year-min','year-max','min-years'].forEach(id=>document.getElementById(id).value='');
  document.getElementById('depth-require').checked=false;
  document.getElementById('formation-search').value=''; filterFormationList('');
  recomputeActiveSet();
});

function passesFilters(s){
  const rec = SITES[s];
  const f = state.filters;
  if(!rec[5]) return false;                                   // no readings under the current reading-quality settings
  if((state.yearWindow.min != null || state.yearWindow.max != null) && siteNYears[s] === 0) return false;
  if(f.api && !passesApiFilters(s, f.api)) return false;
  if(rec[3]>=0 && !f.sources.has(rec[3])) return false;
  if(f.multiAgency && f.multiAgency !== 'all'){
    const multi = isMultiAgency(s);
    if(clusterDropSet.has(s)) return false;     // its readings are merged into the well that represents its cluster
  }
  {
    const ae = rec[15];
    if(!ae.length){ if(!f.aquiferExt.has(-1)) return false; }
    else if(!ae.some(i=>f.aquiferExt.has(i))) return false;
  }
  {
    const sa = rec[16];
    if(!sa || !sa.length){
      if(!f.studyArea.has(-1)) return false;
    } else if(!sa.some(idx => f.studyArea.has(idx))){
      return false;
    }
  }
  if(f.formation && !f.formation.has(rec[13])) return false;
  if(f.usgsAq && !f.usgsAq.has(rec[12])) return false;
  if(f.formationSearch){
    const fmIdx = rec[13];
    const name = fmIdx>=0 ? FORMATIONS[fmIdx].toLowerCase() : '';
    if(!name.includes(f.formationSearch)) return false;
  }
  const depth = rec[4];
  if(f.depthRequire && depth==null) return false;
  if(depth!=null){
    if(f.depthMin!=null && depth < f.depthMin) return false;
    if(f.depthMax!=null && depth > f.depthMax) return false;
  }
  if(f.dtwMin!=null || f.dtwMax!=null){
    const dtw = siteOwnMean[s]; // season-aware mean observed depth-to-water, ft
    if(isNaN(dtw)) return false;
    if(f.dtwMin!=null && dtw < f.dtwMin) return false;
    if(f.dtwMax!=null && dtw > f.dtwMax) return false;
  }
  const firstYr = rec[6], lastYr = rec[7];
  if(f.yearMin!=null && (lastYr==null || lastYr < f.yearMin)) return false;
  if(f.yearMax!=null && (firstYr==null || firstYr > f.yearMax)) return false;
  if(f.minYears!=null && siteNYears[s] < f.minYears) return false;
  return true;
}

/* -------------------------------------------------------------------- */
/* 10. Area selection (draw / upload / county / huc)                    */
/* -------------------------------------------------------------------- */
let drawPolyline = null, drawVertMarkers = [];
function startDraw(){
  cancelDraw();
  state.drawing = true;
  map.doubleClickZoom.disable();
  document.getElementById('draw-hint').style.display = 'flex';
  document.getElementById('draw-hint-text').textContent = 'Click the map to add vertices · double-click to finish';
  map.getContainer().style.cursor = 'crosshair';
}
function cancelDraw(){
  state.drawing = false;
  map.doubleClickZoom.enable();
  state.drawVerts = [];
  if(drawPolyline){ map.removeLayer(drawPolyline); drawPolyline=null; }
  drawVertMarkers.forEach(m=>map.removeLayer(m));
  drawVertMarkers = [];
  document.getElementById('draw-hint').style.display = 'none';
  map.getContainer().style.cursor = '';
}
function updateDrawLine(){
  if(drawPolyline) map.removeLayer(drawPolyline);
  if(state.drawVerts.length > 1){
    drawPolyline = L.polygon(state.drawVerts, {pane:'selPane', color:'#0f6e63', weight:2, fillOpacity:0.08, dashArray:'5,5'}).addTo(map);
  }
}
map.on('click', e=>{
  if(!state.drawing) return;
  state.drawVerts.push([e.latlng.lat, e.latlng.lng]);
  const vm = L.circleMarker(e.latlng, {pane:'selPane', radius:4, color:'#0f6e63', weight:2, fillColor:'#fff', fillOpacity:1}).addTo(map);
  drawVertMarkers.push(vm);
  updateDrawLine();
});
map.on('dblclick', e=>{
  if(!state.drawing) return;
  finishDraw();
});
function finishDraw(){
  // a double-click also fires two clicks: drop repeated vertices before counting
  state.drawVerts = state.drawVerts.filter((v,i,a)=> i === 0 || Math.abs(v[0]-a[i-1][0]) > 1e-9 || Math.abs(v[1]-a[i-1][1]) > 1e-9);
  if(state.drawVerts.length < 3){ toast('Add at least 3 points to make a polygon.'); return; }
  const ring = state.drawVerts.map(([lat,lng])=>[lng,lat]);
  ring.push(ring[0]);
  setAreaSelection({type:'polygon', polygons:[[ring]], label:`Drawn polygon (${state.drawVerts.length} pts)`});
  cancelDraw();
}
document.getElementById('draw-finish').addEventListener('click', finishDraw);
document.getElementById('draw-cancel').addEventListener('click', cancelDraw);
document.getElementById('btn-draw').addEventListener('click', ()=>{
  document.querySelector('.tab-btn[data-tab="select"]').click();
  if(!document.body.classList.contains('map-big')){ mapBigForDraw = true; setMapBig(true); }
  startDraw();
});

document.getElementById('btn-upload').addEventListener('click', ()=>document.getElementById('file-upload-input').click());
document.getElementById('file-upload-input').addEventListener('change', e=>{
  const file = e.target.files[0];
  if(!file) return;
  const reader = new FileReader();
  reader.onload = ev=>{
    try{
      const gj = JSON.parse(ev.target.result);
      const polys = extractPolygonsFromGeoJSON(gj);
      if(!polys.length){ toast('No polygon geometry found in that file.'); return; }
      setAreaSelection({type:'upload', polygons:polys, label:`Uploaded: ${file.name}`});
      toast(`Loaded ${polys.length} polygon(s) from ${file.name}`);
    }catch(err){
      toast('Could not parse that file as GeoJSON.');
    }
  };
  reader.readAsText(file);
  e.target.value = '';
});
function extractPolygonsFromGeoJSON(gj){
  const out = [];
  function addGeom(geom){
    if(!geom) return;
    if(geom.type === 'Polygon') out.push(geom.coordinates);
    else if(geom.type === 'MultiPolygon') geom.coordinates.forEach(c=>out.push(c));
    else if(geom.type === 'GeometryCollection') (geom.geometries||[]).forEach(addGeom);
  }
  if(gj.type === 'FeatureCollection') (gj.features||[]).forEach(f=>addGeom(f.geometry));
  else if(gj.type === 'Feature') addGeom(gj.geometry);
  else addGeom(gj);
  return out;
}

function setAreaSelection(sel){
  state.areaSelection = sel;
  if(mapBigForDraw){ mapBigForDraw = false; setMapBig(false); }
  state.clickSelectedSites.clear(); // starting a fresh area selection shouldn't drag along old individually-clicked wells
  state.excludedSites.clear(); // manual exclusions only persist until a new area selection is made
  areaLayer.clearLayers();
  const gjPolys = sel.polygons.map(rings => ({type:'Polygon', coordinates:rings}));
  gjPolys.forEach(g=>{
    L.geoJSON(g, {pane:'selPane', style:{color:'#0f6e63', weight:2, fillOpacity:0.06}}).addTo(areaLayer);
  });
  if(!map.hasLayer(areaLayer)) areaLayer.addTo(map);
  recomputeActiveSet();
  fitAreaBounds();
}
function fitAreaBounds(){
  try{
    const b = L.featureGroup(areaLayer.getLayers()).getBounds();
    if(b.isValid()) map.fitBounds(b, {padding:[20,20]});
  }catch(e){}
}
document.getElementById('btn-clear-selection').addEventListener('click', ()=>resetEverything(false));
document.getElementById('btn-reset-settings').addEventListener('click', ()=>resetEverything(true));

function resetEverything(keepArea){
  state.showAllWells = false; state.statewideOk = false; { const t=document.getElementById('toggle-allwells'); if(t) t.checked=false; }
  // area + manual selection (kept when only the settings/filters are being reset)
  state.excludedSites.clear();
  state.chartHighlightSite = null;
  if(!keepArea){
    state.areaSelection = null;
    state.clickSelectedSites.clear();
    areaLayer.clearLayers();
    document.querySelectorAll('.pickitem.sel').forEach(el=>el.classList.remove('sel'));
    document.getElementById('county-select').value = '';
    document.getElementById('huc-select').value = '';
    document.getElementById('ose-select').value = '';
    document.getElementById('huc10-select').value = ''; loadHuc10List(null);
    document.getElementById('aquext-select').value = '';
    document.getElementById('studyarea-select').value = '';
  }

  // filters back to defaults
  state.filters = defaultFilters(); state._selSig = null; if(typeof afterFilterReset==='function') afterFilterReset(); syncMerge();
  document.querySelectorAll('#source-list input[type=checkbox], #aquifer-list input[type=checkbox], #studyarea-list input[type=checkbox], #formation-list input[type=checkbox], #usgsaq-list input[type=checkbox]').forEach(cb=>cb.checked=true);
  ['depth-min','depth-max','dtw-min','dtw-max','year-min','year-max','min-years'].forEach(id=>document.getElementById(id).value='');
  document.getElementById('depth-require').checked=false;
  document.getElementById('formation-search').value=''; filterFormationList('');

  // composite hydrograph controls back to defaults
  state.otp = otDefaults(); syncOtUi();
  state.group = { mode:'off', n:3, breaks:null };
  document.getElementById('group-mode').value = 'off'; document.getElementById('group-n').value = '3'; document.getElementById('group-n').disabled = false;
  document.getElementById('group-breaks').value = ''; document.getElementById('group-options').classList.add('hidden');
  state.normalize = false;
  state.normalizeStyle = 'ft'; document.getElementById('normalize-style').value = 'ft';
  state.waterYear = true; document.getElementById('toggle-wateryear').checked = true;
  document.getElementById('toggle-normalize').checked = false;
  state.showSpaghetti = false;
  document.getElementById('spaghetti-cap').value = 500;
  document.getElementById('toggle-spaghetti').checked = false;
  state.showBand = true;
  document.getElementById('toggle-band').checked = true;
  state.valueMode = 'depth';
  document.querySelectorAll('.mode-btn').forEach(b=>b.classList.toggle('active', b.dataset.valuemode==='depth'));
  document.getElementById('elev-mode-hint').style.display = 'none';
  document.getElementById('dem-row').style.display = 'none'; state.useDem = true; document.getElementById('dem-source').value = 'dem'; demApply();

  state.season = { monthStart:1, monthEnd:12 };
  document.querySelectorAll('.season-btn').forEach(b=>b.classList.toggle('active', b.dataset.ms==='1' && b.dataset.me==='12'));
  document.getElementById('season-month-start').value = '1';
  document.getElementById('season-month-end').value = '12';
  recomputeTrendAndMean();

  state.seasonCompare = { enabled:false, keys:new Set(['winter','summer']) };
  document.getElementById('toggle-season-compare').checked = false;
  document.getElementById('season-compare-options').classList.add('hidden');
  document.getElementById('season-primary-lock-hint').classList.add('hidden');
  document.querySelectorAll('.season-btn').forEach(el=>{ el.disabled = false; });
  document.getElementById('season-month-start').disabled = false;
  document.getElementById('season-month-end').disabled = false;
  document.querySelectorAll('.season-compare-cb').forEach(cb=>{
    cb.checked = (cb.dataset.key==='winter' || cb.dataset.key==='summer');
  });

  state.yearWindow = { min:null, max:null };
  document.getElementById('yw-min').value = ''; document.getElementById('yw-max').value = '';
  document.getElementById('yw-note').textContent = '';
  state.despike = { enabled:true, threshold:0.6 };
  document.getElementById('toggle-despike').checked = true;
  document.querySelectorAll('.despike-btn').forEach(b=>b.classList.toggle('active', b.dataset.thresh==='0.6'));
  recomputeTrendAndMean();
  recomputeAllDespikeFlags();
  renderFlagsTable();
  document.getElementById('flags-modal').classList.add('hidden');

  recomputeActiveSet();
  updateAccSummaries();
  toast(keepArea ? 'Hydrograph settings and filters reset (your selected area was kept).' : 'Selection and all filters reset.');
}

/* -------------------------------------------------------------------- */
/* 11. Recompute active site set                                         */
/* -------------------------------------------------------------------- */
function recomputeActiveSet(){
  const set = new Set();
  const sel = state.areaSelection;
  // 1. which wells are inside the area (or manually clicked)? Independent of the checkbox filters.
  const hasSel = !!(sel || state.clickSelectedSites.size);
  let inArea;
  if(!sel){ inArea = new Uint8Array(NSITES).fill(hasSel ? 0 : 1); }
  else if(state._inAreaFor === sel && state._inAreaBase){ inArea = Uint8Array.from(state._inAreaBase); }   // area unchanged: reuse
  else {
    inArea = new Uint8Array(NSITES);
    for(let s=0; s<NSITES; s++){
      if(!sel){ inArea[s] = hasSel ? 0 : 1; continue; }
      const rec = SITES[s];
      if(sel.exactIdx != null) inArea[s] = rec[15].includes(sel.exactIdx) ? 1 : 0; // precomputed containment, more precise than a runtime test against the simplified display boundary
      else inArea[s] = pointInPolygons(rec[1], rec[2], sel.polygons) ? 1 : 0;
    }
    state._inAreaFor = sel; state._inAreaBase = Uint8Array.from(inArea);
  }

  state.clickSelectedSites.forEach(s=>{ inArea[s] = 1; });
  // 2. when the selection itself changed, re-tick every filter list to just what exists in it
  const sig = (sel ? (sel.type||'')+'|'+(sel.label||'') : '') + '#' + [...state.clickSelectedSites].join(',');
  if(sig !== state._selSig){ state._selSig = sig; syncFilterListsToSelection(inArea, hasSel); }
  // 3. apply the filters
  for(let s=0; s<NSITES; s++){
    if(!inArea[s]) continue;
    if(!passesFilters(s)) continue;
    set.add(s);
  }
  // union in manually clicked wells regardless of area (but still respect data filters lightly? keep as pure additive)
  state.clickSelectedSites.forEach(s=>set.add(s));
  { let hh = 2166136261 >>> 0; set.forEach(s=>{ hh = Math.imul(hh ^ s, 16777619) >>> 0; }); set._key = set.size + ':' + hh; }   // content key for the composite cache
  state.activeSet = set;
  if(state.useDem && state.valueMode === 'elevation') setTimeout(demEnsure, 0);
  setTimeout(krigUpdate, 0);
  restyleMarkers();
  updateSelectionSummary();
  refreshScheduleUI();
  renderChart();
}

function updateSelectionSummary(){
  const set = state.activeSet;
  const n = set.size;
  document.getElementById('sel-count').textContent = n.toLocaleString();
  document.getElementById('selcount-pill').style.display = (state.areaSelection || state.clickSelectedSites.size) ? 'flex' : 'none';
  document.getElementById('selcount-pill').innerHTML = `<b>${n.toLocaleString()}</b>&nbsp;selected`;
  if(n===0){
    document.getElementById('sel-depth-pct').textContent = '–';
    document.getElementById('sel-years-med').textContent = '–';
    return;
  }
  let withDepth=0; const yearsArr=[];
  set.forEach(s=>{
    if(SITES[s][4]!=null) withDepth++;
    yearsArr.push(siteNYears[s]);
  });
  yearsArr.sort((a,b)=>a-b);
  const med = yearsArr[Math.floor(yearsArr.length/2)];
  document.getElementById('sel-depth-pct').textContent = Math.round(100*withDepth/n)+'%';
  document.getElementById('sel-years-med').textContent = med + ' yrs';
}

/* -------------------------------------------------------------------- */
/* 12. Layers tab controls                                               */
/* -------------------------------------------------------------------- */
document.getElementById('layer-wells').addEventListener('change', e=>{
  if(e.target.checked) wellsLayer.addTo(map); else map.removeLayer(wellsLayer);
});
document.getElementById('layer-onlysel').addEventListener('change', e=>{ state.onlySelected = e.target.checked; restyleMarkers(); });
document.getElementById('layer-multi').addEventListener('change', e=>{
  state.showMultiRings = e.target.checked;
  if(e.target.checked) multiLayer.addTo(map); else map.removeLayer(multiLayer);
  renderLegend();
});
document.getElementById('colorby-select').addEventListener('change', e=>{
  state.colorBy = e.target.value;
  restyleMarkers();
  renderLegend();
  if(state.colorBy.startsWith('api:')) apiSelectLayer(state.colorBy.slice(4));
});
document.getElementById('layer-counties').addEventListener('change', e=>{
  if(e.target.checked) countiesLayer.addTo(map); else map.removeLayer(countiesLayer);
});
document.getElementById('layer-huc10').addEventListener('change', e=>{ h10SetOn(e.target.checked); });
document.getElementById('layer-h10krig').addEventListener('change', e=>{ h10SetKrig(e.target.checked); });
document.getElementById('layer-ose').addEventListener('change', e=>{ if(e.target.checked) oseLayer.addTo(map); else map.removeLayer(oseLayer); });
document.getElementById('ose-select').addEventListener('change', e=>{ if(e.target.value === '') return; selectOse(e.target.value); });
document.getElementById('layer-huc').addEventListener('change', e=>{
  if(e.target.checked) hucLayer.addTo(map); else map.removeLayer(hucLayer);
});
document.getElementById('layer-aquext').addEventListener('change', e=>{
  if(e.target.checked) aquiferExtentLayer.addTo(map); else map.removeLayer(aquiferExtentLayer);
});
document.getElementById('layer-studyareas').addEventListener('change', e=>{
  if(e.target.checked) studyAreaLayer.addTo(map); else map.removeLayer(studyAreaLayer);
});

function renderLegend(){
  const body = document.getElementById('legend-body');
  let rows = [];
  if(state.colorBy.startsWith('api:')){
    rows = apiLegendRows();
  } else if(state.colorBy === 'source'){
    rows = SOURCES.map((name,i)=>`<div class="lg-row"><span class="swatch" style="background:${SOURCE_COLORS[i%SOURCE_COLORS.length]}"></span><span class="k">${name}</span></div>`);
  } else if(state.colorBy === 'aquifer'){
    rows = AQUIFERS.map((name,i)=>`<div class="lg-row"><span class="swatch" style="background:${AQUIFER_COLORS[i%AQUIFER_COLORS.length]}"></span><span class="k">${name}</span></div>`);
    rows.push(`<div class="lg-row"><span class="swatch" style="background:#9aa39a"></span><span class="k">Unknown</span></div>`);
  } else if(state.colorBy === 'overlap'){
    rows = [
      `<div class="lg-row"><span class="swatch" style="background:#a23fb5"></span><span class="k">In 2+ overlapping aquifer extents</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#2f7fc1"></span><span class="k">In one aquifer extent</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#9aa39a"></span><span class="k">Outside mapped extents</span></div>`
    ];
  } else if(state.colorBy === 'multi'){
    rows = [
      `<div class="lg-row"><span class="swatch" style="background:#a23fb5"></span><span class="k">Measured by NMBGMR + another agency</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#9aa39a"></span><span class="k">Single agency</span></div>`
    ];
  } else if(state.colorBy === 'trend'){
    rows = [
      `<div class="lg-row"><span class="swatch" style="background:#c1652f"></span><span class="k">Declining water table</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#9aa39a"></span><span class="k">Roughly stable</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#2f7fc1"></span><span class="k">Recovering</span></div>`
    ];
  } else if(state.colorBy === 'recency'){
    rows = [
      `<div class="lg-row"><span class="swatch" style="background:#0f6e63"></span><span class="k">2020–present</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#5a9c8c"></span><span class="k">2010–2019</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#c9a227"></span><span class="k">2000–2009</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#c1652f"></span><span class="k">Before 2000</span></div>`
    ];
  } else if(state.colorBy === 'depth'){
    rows = [
      `<div class="lg-row"><span class="swatch" style="background:#2f7fc1"></span><span class="k">&lt; 100 ft</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#5a9c8c"></span><span class="k">100–300 ft</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#c9a227"></span><span class="k">300–600 ft</span></div>`,
      `<div class="lg-row"><span class="swatch" style="background:#c1652f"></span><span class="k">&gt; 600 ft</span></div>`
    ];
  }
  if(state.showMultiRings) rows.push(`<div class="lg-row" style="margin-top:6px; padding-top:6px; border-top:1px dashed var(--border);"><span class="swatch" style="background:transparent; border:2px dashed #a23fb5; border-radius:50%;"></span><span class="k">Multi-agency well (purple ring)</span></div>`);
  rows.push(`<div class="lg-row" style="margin-top:6px; padding-top:6px; border-top:1px dashed var(--border);"><span class="swatch" style="background:transparent; border:2px solid var(--accent);"></span><span class="k">Used in composite</span></div>`);
  rows.push(`<div class="lg-row"><span class="swatch" style="background:transparent; border:2px solid #c1652f;"></span><span class="k">Manually excluded</span></div>`);
  rows.push(`<div class="lg-row"><span class="swatch" style="background:transparent; border:2px solid #ffd23f;"></span><span class="k">Manually selected</span></div>`);
  rows.push(`<div class="lg-row"><span class="swatch" style="background:transparent; border:2px solid #e0455c;"></span><span class="k">Highlighted from chart</span></div>`);
  body.innerHTML = rows.join('');
}

/* -------------------------------------------------------------------- */
/* 13. Live reference layers: counties + HUC-8                          */
/* -------------------------------------------------------------------- */
const COUNTY_URL = 'https://services3.arcgis.com/btGPJYeJkAc5Bpuh/ArcGIS/rest/services/Counties/FeatureServer/0/query?where=1%3D1&outFields=NAME,GEOID&outSR=4326&f=geojson&geometryPrecision=4';
const HUC8_URL = "https://hydrowfs.nationalmap.gov/arcgis/rest/services/wbd/MapServer/4/query?where=states+LIKE+'%25NM%25'&outFields=huc8,name,states&outSR=4326&f=geojson&geometryPrecision=4";

let countyFeatures = [];
let hucFeatures = [];
let oseFeatures = [];
const oseLayer = L.layerGroup();
const OSE_URL = 'https://services2.arcgis.com/qXZbWTdPDbTjl7Dy/ArcGIS/rest/services/DeclaredGroundwaterBasins/FeatureServer/0/query?where=1%3D1&outFields=Basin&outSR=4326&geometryPrecision=4&f=geojson';
const oseSlug = s => String(s).toLowerCase().replace(/[^a-z0-9]+/g, '-').replace(/^-|-$/g, '');
(async () => {
  let gj = null;
  try{ const r = await fetch(OSE_URL); if(r.ok){ const j = await r.json(); if(j && j.features && j.features.length) gj = j; } }catch(e){}
  if(!gj){ try{ const base = await krigBase(); if(base){ const r = await fetch(base + 'ose_basins.geojson'); if(r.ok) gj = await r.json(); } }catch(e){} }
  const sel = document.getElementById('ose-select');
  if(!gj){ sel.innerHTML = '<option value="">Unavailable — check connection</option>'; document.getElementById('ose-hint').textContent = 'Could not reach the OSE basin service.'; return; }
  oseFeatures = gj.features.filter(f => f.properties && f.properties.Basin).sort((a,b) => a.properties.Basin.localeCompare(b.properties.Basin));
  oseFeatures.forEach(f => L.geoJSON(f, {pane:'refPane', interactive:false, style:{color:'#8a5a2b', weight:1.2, fillOpacity:0, dashArray:'5,3'}}).addTo(oseLayer));
  sel.innerHTML = '<option value="">Choose an OSE basin…</option>' + oseFeatures.map((f,i) => `<option value="${i}">${escHtml(f.properties.Basin)}</option>`).join('');
})();
function selectOse(i){
  const f = oseFeatures[+i];
  setAreaSelection({type:'ose', polygons:extractPolygonsFromGeoJSON(f), label:'OSE basin: '+f.properties.Basin, huc:oseSlug(f.properties.Basin)});
}

fetch(COUNTY_URL).then(r=>r.json()).then(gj=>{
  countyFeatures = (gj.features||[]).sort((a,b)=> (a.properties.NAME||'').localeCompare(b.properties.NAME||''));
  countyFeatures.forEach(f=>{
    L.geoJSON(f, {pane:'refPane', interactive:false, style:{color:'#7d8873', weight:1, fillOpacity:0, dashArray:'2,3'}}).addTo(countiesLayer);
  });
  const sel = document.getElementById('county-select');
  sel.innerHTML = '<option value="">Choose a county…</option>' + countyFeatures.map((f,i)=>`<option value="${i}">${f.properties.NAME}</option>`).join('');
  document.getElementById('county-hint').textContent = `${countyFeatures.length} counties loaded.`;
  if(state.areaSelection) renderChart(); // the Drought Monitor panel needs these boundaries
}).catch(()=>{
  document.getElementById('county-select').innerHTML = '<option value="">Unavailable — check connection</option>';
  document.getElementById('county-hint').textContent = 'Could not reach the county boundary service. Selection by drawn/uploaded polygon still works.';
});

fetch(HUC8_URL).then(r=>r.json()).then(gj=>{
  hucFeatures = (gj.features||[]).sort((a,b)=> (a.properties.name||'').localeCompare(b.properties.name||''));
  hucFeatures.forEach(f=>{
    L.geoJSON(f, {pane:'refPane', interactive:false, style:{color:'#5a8f8c', weight:1, fillOpacity:0, dashArray:'2,3'}}).addTo(hucLayer);
  });
  const sel = document.getElementById('huc-select');
  sel.innerHTML = '<option value="">Choose a HUC‑8…</option>' + hucFeatures.map((f,i)=>`<option value="${i}">${escHtml(f.properties.name)} (${escHtml(f.properties.huc8)})</option>`).join('');
}).catch(()=>{
  document.getElementById('huc-select').innerHTML = '<option value="">Unavailable — check connection</option>';
});

// Aquifer extents and study-area boundaries are embedded (no fetch needed) — build once at load.
// Each of the 59 extents gets its own color, spread evenly around the hue wheel, so adjacent or
// overlapping extents are actually distinguishable — a single flat color was useless here.
function hueSpreadColor(i, total, sat, light){
  // Golden-angle stepping (not a plain linear 360/total step) so that consecutive indices land
  // far apart on the hue wheel — alphabetically-adjacent extent names are sometimes geographically
  // adjacent too, and a linear step would give those neighbors nearly identical colors.
  const hue = Math.round((i * 137.508) % 360);
  return `hsl(${hue}, ${sat}%, ${light}%)`;
}
const AQUIFER_EXTENT_MAP_COLORS = AQUIFER_EXTENT_NAMES.map((_,i)=> hueSpreadColor(i, AQUIFER_EXTENT_NAMES.length, 68, 42));
AQUIFER_EXTENT_NAMES.forEach((name, idx)=>{
  const color = AQUIFER_EXTENT_MAP_COLORS[idx];
  AQUIFER_EXTENT_POLYGONS[idx].forEach(rings=>{
    // interactive:false — with the canvas renderer the top (wells) canvas swallows every mouse event,
    // so per-layer popups/tooltips can never fire. Names come from the map-level identify below instead.
    L.geoJSON({type:'Polygon', coordinates:rings}, {pane:'refPane', interactive:false,
      style:{color, weight:1.5, fillColor:color, fillOpacity:0.18}}).addTo(aquiferExtentLayer);
  });
});
STUDY_AREAS.forEach(sa=>{
  sa.polys.forEach(rings=>{
    L.geoJSON({type:'Polygon', coordinates:rings}, {pane:'refPane', interactive:false,
      style:{color: sa.status==='Ongoing' ? '#c9a227' : '#0f6e63', weight:1.2, fillOpacity:0.04, dashArray:'4,3'}}).addTo(studyAreaLayer);
  });
});

/* -------------------------------------------------------------------- */
/* Identify: which boundary layers are under the cursor / click          */
/* -------------------------------------------------------------------- */
function ringBBox(r){ let a=Infinity,b=Infinity,c=-Infinity,d=-Infinity; for(const p of r){ if(p[0]<a)a=p[0]; if(p[0]>c)c=p[0]; if(p[1]<b)b=p[1]; if(p[1]>d)d=p[1]; } return [a,b,c,d]; }
function piecesFromPolys(polys){ return polys.map(rings=>({rings, bbox:ringBBox(rings[0])})); }
function piecesFromGeom(g){
  const polys = !g ? [] : g.type==='Polygon' ? [g.coordinates] : g.type==='MultiPolygon' ? g.coordinates : [];
  return piecesFromPolys(polys);
}
function pointInPieces(lng, lat, pieces){
  for(const p of pieces){
    const b = p.bbox;
    if(lng<b[0] || lng>b[2] || lat<b[1] || lat>b[3]) continue;
    if(pointInRing(lng, lat, p.rings[0]) && !p.rings.slice(1).some(h=>pointInRing(lng, lat, h))) return true;
  }
  return false;
}
const IDENT_EXTENTS = AQUIFER_EXTENT_POLYGONS.map(piecesFromPolys);
const IDENT_STUDY = STUDY_AREAS.map(sa=>piecesFromPolys(sa.polys));
function identifyAt(latlng){
  const lng = latlng.lng, lat = latlng.lat;
  const out = {extents:[], studies:[], county:-1, huc:-1, ose:-1, h10:-1};
  if(map.hasLayer(aquiferExtentLayer)) IDENT_EXTENTS.forEach((pcs,i)=>{ if(pointInPieces(lng,lat,pcs)) out.extents.push(i); });
  if(map.hasLayer(studyAreaLayer)) IDENT_STUDY.forEach((pcs,i)=>{ if(pointInPieces(lng,lat,pcs)) out.studies.push(i); });
  if(map.hasLayer(countiesLayer)) out.county = countyFeatures.findIndex(f=> pointInPieces(lng,lat,(f._pieces||(f._pieces=piecesFromGeom(f.geometry)))));
  if(h10State.on && h10State.geo){ const F = h10State.geo.features; out.h10 = F.findIndex(f=> pointInPieces(lng,lat,(f._pieces||(f._pieces=piecesFromGeom(f.geometry))))); }
  if(map.hasLayer(oseLayer)) out.ose = oseFeatures.findIndex(f=> pointInPieces(lng,lat,(f._pieces||(f._pieces=piecesFromGeom(f.geometry)))));
  if(map.hasLayer(hucLayer)) out.huc = hucFeatures.findIndex(f=> pointInPieces(lng,lat,(f._pieces||(f._pieces=piecesFromGeom(f.geometry)))));
  return out;
}
function identifyIsEmpty(h){ return !h.extents.length && !h.studies.length && h.county<0 && h.huc<0 && h.ose<0 && h.h10<0; }
const anyIdentifyLayerOn = ()=> [aquiferExtentLayer, studyAreaLayer, countiesLayer, hucLayer, oseLayer].some(l=>map.hasLayer(l)) || h10State.on;

function identifyPopupContent(h){
  const root = document.createElement('div'); root.className = 'pop identify';
  const head = t=>{ const d=document.createElement('div'); d.className='ident-h'; d.textContent=t; root.appendChild(d); };
  const row = (color, label, sub, onSelect, link)=>{
    const r=document.createElement('div'); r.className='ident-row';
    if(color){ const sw=document.createElement('span'); sw.className='swatch'; sw.style.background=color; r.appendChild(sw); }
    const nm=document.createElement('span'); nm.className='ident-name'; nm.textContent=label;
    if(sub){ const s=document.createElement('small'); s.textContent=' '+sub; nm.appendChild(s); }
    r.appendChild(nm);
    if(link){ const a=document.createElement('a'); a.href=link; a.target='_blank'; a.rel='noopener'; a.className='linklike'; a.textContent='info ↗'; a.style.fontSize='11px'; r.appendChild(a); }
    const b=document.createElement('button'); b.className='btn'; b.textContent='Select';
    b.addEventListener('click', ()=>{ onSelect(); map.closePopup(); });
    r.appendChild(b); root.appendChild(r);
  };
  if(h.extents.length){
    head(h.extents.length>1 ? 'Aquifer extents here ('+h.extents.length+')' : 'Aquifer extent');
    h.extents.forEach(i=> row(AQUIFER_EXTENT_MAP_COLORS[i], AQUIFER_EXTENT_NAMES[i].replace(/_/g,' '), '', ()=>{
      setAreaSelection({type:'aquiferExtent', polygons:AQUIFER_EXTENT_POLYGONS[i], exactIdx:i, label:'Aquifer extent: '+AQUIFER_EXTENT_NAMES[i]});
      document.getElementById('aquext-select').value = String(i);
    }));
  }
  if(h.studies.length){
    head(h.studies.length>1 ? 'Study areas here ('+h.studies.length+')' : 'Aquifer mapping study area');
    h.studies.forEach(i=>{
      const sa = STUDY_AREAS[i];
      const yrs = (sa.startYear||sa.endYear) ? '('+(sa.startYear||'?')+'–'+(sa.endYear||'ongoing')+(sa.status?', '+sa.status.toLowerCase():'')+')' : (sa.status?'('+sa.status.toLowerCase()+')':'');
      row(sa.status==='Ongoing' ? '#c9a227' : '#0f6e63', sa.name, yrs, ()=>{
        setAreaSelection({type:'studyarea', polygons:sa.polys, label:'Study area: '+sa.name});
        document.getElementById('studyarea-select').value = String(i);
      }, sa.link);
    });
  }
  if(h.county>=0){
    const f = countyFeatures[h.county]; head('County');
    row('#7d8873', f.properties.NAME, '', ()=>{
      setAreaSelection({type:'county', fips:String(f.properties.GEOID), polygons:extractPolygonsFromGeoJSON(f), label:'County: '+f.properties.NAME});
      document.getElementById('county-select').value = String(h.county);
    });
  }
  if(h.h10>=0){
    const f = h10State.geo.features[h.h10], code = String(f.properties.huc10); head('HUC-10 watershed');
    row('#4f6f6c', f.properties.name, '(' + code + ') ' + h10Text(code), ()=> selectHuc10Feature(f));
  }
  if(h.ose>=0){
    const f = oseFeatures[h.ose]; head('OSE groundwater basin');
    row('#8a5a2b', f.properties.Basin, '', ()=>{ document.getElementById('ose-select').value = String(h.ose); selectOse(h.ose); });
  }
  if(h.huc>=0){
    const f = hucFeatures[h.huc]; head('HUC-8 subbasin');
    row('#5a8f8c', f.properties.name, '('+f.properties.huc8+')', ()=>{
      document.getElementById('huc-select').value = String(h.huc);
      selectHuc8(h.huc);
    });
  }
  return root;
}
// Click: a well's own click fires first and sets the flag, so a click on a well never also opens this.
map.on('click', e=>{
  if(state.drawing) return;
  if(markerClickHandled){ markerClickHandled = false; return; }
  if(!anyIdentifyLayerOn()) return;
  const h = identifyAt(e.latlng);
  if(identifyIsEmpty(h)) return;
  L.popup({maxWidth:340, className:'identify-popup'}).setLatLng(e.latlng).setContent(identifyPopupContent(h)).openOn(map);
});
// Hover readout: names under the cursor without needing to click (throttled).
(function(){
  const box = document.getElementById('hover-readout');
  let last = 0;
  map.on('mousemove', e=>{
    const now = performance.now();
    if(now-last < 70) return; last = now;
    if(state.drawing || !anyIdentifyLayerOn()){ box.classList.add('hidden'); return; }
    const h = identifyAt(e.latlng);
    if(identifyIsEmpty(h)){ box.classList.add('hidden'); return; }
    const parts = [];
    if(h.extents.length) parts.push('<b>Aquifer extent:</b> '+h.extents.map(i=>AQUIFER_EXTENT_NAMES[i].replace(/_/g,' ')).join(' · '));
    if(h.studies.length) parts.push('<b>Study area:</b> '+h.studies.map(i=>STUDY_AREAS[i].name).join(' · '));
    if(h.county>=0) parts.push('<b>County:</b> '+countyFeatures[h.county].properties.NAME);
    if(h.h10>=0){ const f = h10State.geo.features[h.h10]; parts.push('<b>HUC-10:</b> ' + escHtml(f.properties.name) + ' ' + escHtml(h10Text(String(f.properties.huc10)))); }
    if(h.ose>=0) parts.push('<b>OSE basin:</b> '+escHtml(oseFeatures[h.ose].properties.Basin));
    if(h.huc>=0) parts.push('<b>HUC-8:</b> '+hucFeatures[h.huc].properties.name);
    box.innerHTML = parts.join('<br>'); box.classList.remove('hidden');
  });
  map.on('mouseout', ()=> box.classList.add('hidden'));
})();

document.getElementById('county-select').addEventListener('change', e=>{
  const i = e.target.value;
  if(i==='') return;
  const f = countyFeatures[+i];
  const polys = extractPolygonsFromGeoJSON(f);
  setAreaSelection({type:'county', fips:String(f.properties.GEOID), polygons:polys, label:'County: '+f.properties.NAME});
});
function selectHuc8(i){
  const f = hucFeatures[+i];
  const polys = extractPolygonsFromGeoJSON(f);
  setAreaSelection({type:'huc', polygons:polys, label:'HUC-8: '+f.properties.name, huc:String(f.properties.huc8)});
  loadHuc10List(String(f.properties.huc8));
}
document.getElementById('huc-select').addEventListener('change', e=>{
  const i = e.target.value;
  if(i==='') return;
  selectHuc8(i);
});
/* ---- HUC-10s of the chosen HUC-8 (file next to the page first, else live from USGS WBD) ---- */
let huc10Features = [];
let huc10LoadP = null;
function huc10Load(){
  if(!huc10LoadP) huc10LoadP = (async () => {
    const base = await krigBase(); if(!base) return null;
    const r = await fetch(base + 'huc10.geojson'); if(!r.ok) return null;
    window._huc10All = await r.json(); return window._huc10All;
  })().catch(() => null);
  return huc10LoadP;
}
function huc10Fill(list, value){
  const sel = document.getElementById('huc10-select'), hint = document.getElementById('huc10-hint');
  huc10Features = list.slice().sort((a, b) => String(a.properties.name || '').localeCompare(String(b.properties.name || '')));
  sel.innerHTML = '<option value="">Choose a HUC‑10…</option>' + huc10Features.map((f, i) => `<option value="${i}">${escHtml(f.properties.name)} (${escHtml(f.properties.huc10)})</option>`).join('');
  sel.disabled = false; hint.textContent = `${huc10Features.length} HUC‑10 watersheds listed.`;
  if(value != null){ const i = huc10Features.findIndex(f => String(f.properties.huc10) === value); if(i >= 0) sel.value = String(i); }
}
async function loadHuc10List(h8){
  const sel = document.getElementById('huc10-select'), hint = document.getElementById('huc10-hint');
  const gj = await huc10Load();
  if(!gj || !gj.features){ sel.innerHTML = '<option value="">Unavailable — check connection</option>'; hint.textContent = 'Could not load the HUC‑10 boundaries.'; return; }
  huc10Fill(h8 ? gj.features.filter(f => String(f.properties.huc10).startsWith(h8)) : gj.features);
}
function selectHuc10Feature(f){
  const code = String(f.properties.huc10);
  setAreaSelection({type:'huc10', polygons:extractPolygonsFromGeoJSON(f), label:'HUC-10: '+f.properties.name, huc:code});
  ['county-select', 'ose-select', 'huc-select', 'aquext-select', 'studyarea-select'].forEach(id => { document.getElementById(id).value = ''; });
  if(window._huc10All) huc10Fill(window._huc10All.features, code);
}
document.getElementById('huc10-select').addEventListener('change', e=>{
  const i = e.target.value; if(i==='') return;
  const f = huc10Features[+i];
  setAreaSelection({type:'huc10', polygons:extractPolygonsFromGeoJSON(f), label:'HUC-10: '+f.properties.name, huc:String(f.properties.huc10)});
});
document.getElementById('huc10-on-map').addEventListener('click', () => { h10SetOn(true); });
['county-select', 'ose-select', 'aquext-select', 'studyarea-select'].forEach(id => document.getElementById(id).addEventListener('change', e => { if(e.target.value && huc10Features.length < 100) loadHuc10List(null); }));
setTimeout(() => loadHuc10List(null), 1500);   // after the page has settled; about 800 KB over the network

// Aquifer extent picker — data is embedded (no fetch needed). Wells were matched to these
// boundaries at full precision when the dataset was built; the polygons shown here are a
// simplified version for display only. Filtering uses the precomputed match, not a runtime
// point-in-polygon test against the (deliberately simplified) display geometry.
(function(){
  const sel = document.getElementById('aquext-select');
  const order = AQUIFER_EXTENT_NAMES.map((name,i)=>({name,i})).sort((a,b)=>a.name.localeCompare(b.name));
  sel.innerHTML = '<option value="">Choose an aquifer extent…</option>' +
    order.map(({name,i})=>`<option value="${i}">${name.replace(/_/g,' ')}</option>`).join('');
  sel.addEventListener('change', e=>{
    const i = e.target.value;
    if(i===''){ return; }
    const idx = +i;
    const polys = AQUIFER_EXTENT_POLYGONS[idx]; // array of polygons, each = array of rings
    setAreaSelection({type:'aquiferExtent', polygons:polys, exactIdx:idx, label:'Aquifer extent: '+AQUIFER_EXTENT_NAMES[idx]});
  });
})();

// Aquifer mapping study-area picker — lists all 44 individual project boundaries (a few names
// repeat for separate mapping phases, disambiguated with their year range). No precomputed exact
// index at this per-phase granularity, so this uses a runtime point-in-polygon test like
// County/HUC-8, not the exact match used for the Filters-tab study-area checkboxes.
(function(){
  const sel = document.getElementById('studyarea-select');
  const order = STUDY_AREAS.map((sa,i)=>{
    const years = (sa.startYear||sa.endYear) ? ` (${sa.startYear||'?'}–${sa.endYear||'ongoing'})` : '';
    return {label: sa.name+years, i};
  }).sort((a,b)=>a.label.localeCompare(b.label));
  sel.innerHTML = '<option value="">Choose a study area…</option>' +
    order.map(({label,i})=>`<option value="${i}">${label}</option>`).join('');
  sel.addEventListener('change', e=>{
    const i = e.target.value;
    if(i===''){ return; }
    const sa = STUDY_AREAS[+i];
    setAreaSelection({type:'studyarea', polygons:sa.polys, label:'Study area: '+sa.name});
  });
})();

/* -------------------------------------------------------------------- */
/* 13b. Season / month-range filter                                     */
/* -------------------------------------------------------------------- */
function onSeasonChange(){
  recomputeTrendAndMean();
  recomputeAllDespikeFlags();
  renderFlagsTable();
  recomputeActiveSet(); // re-filters (the depth-to-water filter depends on the now-updated
                         // season-aware mean), regenerates auto schedules, and re-renders
}
function setSeasonRange(ms, me, activeBtn){
  state.season.monthStart = ms;
  state.season.monthEnd = me;
  document.querySelectorAll('.season-btn').forEach(b=>b.classList.remove('active'));
  if(activeBtn) activeBtn.classList.add('active');
  document.getElementById('season-month-start').value = String(ms);
  document.getElementById('season-month-end').value = String(me);
  onSeasonChange();
}
document.querySelectorAll('.season-btn').forEach(btn=>{
  btn.addEventListener('click', ()=> setSeasonRange(+btn.dataset.ms, +btn.dataset.me, btn));
});
['season-month-start','season-month-end'].forEach(id=>{
  document.getElementById(id).addEventListener('change', ()=>{
    const ms = +document.getElementById('season-month-start').value;
    const me = +document.getElementById('season-month-end').value;
    document.querySelectorAll('.season-btn').forEach(b=>{
      b.classList.toggle('active', +b.dataset.ms===ms && +b.dataset.me===me);
    });
    state.season.monthStart = ms;
    state.season.monthEnd = me;
    onSeasonChange();
  });
});
document.getElementById('toggle-season-compare').addEventListener('change', e=>{
  state.seasonCompare.enabled = e.target.checked;
  document.getElementById('season-compare-options').classList.toggle('hidden', !e.target.checked);
  const primaryControls = ['.season-btn', '#season-month-start', '#season-month-end'];
  if(e.target.checked){
    // The base schedule/well cohort has to come from all-year data, or "compare seasons" would
    // secretly be comparing an already season-biased cohort against itself — lock the primary
    // season picker to All year while comparing so that bias can't creep back in.
    const allYearBtn = document.querySelector('.season-btn[data-ms="1"][data-me="12"]');
    setSeasonRange(1, 12, allYearBtn); // triggers its own recompute + render
    primaryControls.forEach(sel => document.querySelectorAll(sel).forEach(el=>{ el.disabled = true; }));
    document.getElementById('season-primary-lock-hint').classList.remove('hidden');
  } else {
    primaryControls.forEach(sel => document.querySelectorAll(sel).forEach(el=>{ el.disabled = false; }));
    document.getElementById('season-primary-lock-hint').classList.add('hidden');
    renderChart();
  }
});
document.querySelectorAll('.season-compare-cb').forEach(cb=>{
  cb.addEventListener('change', ()=>{
    const key = cb.dataset.key;
    if(cb.checked) state.seasonCompare.keys.add(key); else state.seasonCompare.keys.delete(key);
    renderChart();
  });
});

function onDespikeChange(){
  recomputeTrendAndMean();
  recomputeAllDespikeFlags();
  renderFlagsTable();
  recomputeActiveSet();
}
document.getElementById('toggle-despike').addEventListener('change', e=>{
  state.despike.enabled = e.target.checked;
  onDespikeChange();
});
document.querySelectorAll('.despike-btn').forEach(btn=>{
  btn.addEventListener('click', ()=>{
    document.querySelectorAll('.despike-btn').forEach(b=>b.classList.remove('active'));
    btn.classList.add('active');
    state.despike.threshold = +btn.dataset.thresh;
    onDespikeChange();
  });
});

/* -------------------------------------------------------------------- */
/* 14. Composite hydrograph — observation-year schedule matching        */
/* -------------------------------------------------------------------- */
let chart = null;

// Draws a small "⁄ ⁄" break mark (with the skipped span labeled) between any two adjacent
// schedule points whose real year-gap is much bigger than the rest — so a category axis (which
// otherwise spaces every point evenly) doesn't silently hide a 30-year jump next to a run of
// 2-year readings.
const gapBreakPlugin = {
  id: 'gapBreak',
  afterDraw(c){
    const opts = c.options.plugins && c.options.plugins.gapBreak;
    if(!opts || !opts.xvals || opts.xvals.length < 2) return;
    const xvals = opts.xvals;
    const {ctx, chartArea, scales} = c;
    const xScale = scales.x;
    const gaps = xvals.slice(1).map((v,i)=>v - xvals[i]);
    if(!gaps.length) return;
    const sorted = [...gaps].sort((a,b)=>a-b);
    const median = sorted[Math.floor(sorted.length/2)] || 1;
    const threshold = Math.max(median*2, median+4, 5);
    ctx.save();
    gaps.forEach((gap,i)=>{
      if(gap < threshold) return;
      const xA = xScale.getPixelForValue(i);
      const xB = xScale.getPixelForValue(i+1);
      const cx = (xA+xB)/2;
      const baseY = chartArea.bottom;
      ctx.fillStyle = opts.bandColor || 'rgba(125,136,120,0.05)';
      ctx.fillRect(xA, chartArea.top, xB-xA, chartArea.bottom-chartArea.top);
      ctx.strokeStyle = opts.markColor || '#7d8873';
      ctx.lineWidth = 1.6;
      ctx.lineCap = 'round';
      [cx-5, cx+5].forEach(x0=>{
        ctx.beginPath();
        ctx.moveTo(x0-4, baseY+5);
        ctx.lineTo(x0+4, baseY-5);
        ctx.stroke();
      });
      ctx.fillStyle = opts.markColor || '#7d8873';
      ctx.font = '10px ' + (opts.font || 'sans-serif');
      ctx.textAlign = 'center';
      ctx.fillText(gap+' yr gap', cx, chartArea.top+14);
    });
    ctx.restore();
  }
};
Chart.register(gapBreakPlugin);

/* ===================================================================== */
/* Composite method: "Over the Top" (replaces the old year-schedule,     */
/* year-matching and 5-year-bin methods).                                 */
/*  1. one value per well per year (median of its monthly values),        */
/*  2. spike filter on the annual values (ft/yr between kept years),      */
/*  3. record rules (min. years with data, min. span),                    */
/*  4. per-well Theil-Sen slope + Mann-Kendall test,                      */
/*  5. standardize each well (normal scores / z-scores), or chain-link    */
/*     year-to-year steps in feet,                                        */
/*  6. median (and mean) across wells for every year with >= minN wells,  */
/*  7. 95% bootstrap band (wells resampled with replacement).             */
/* Nothing is shifted between years and no gaps are filled.               */
/* ===================================================================== */
const OT = (()=>{
  const median = a=>{ if(!a.length) return NaN; const s = Float64Array.from(a).sort(); const m = s.length>>1; return s.length%2 ? s[m] : (s[m-1]+s[m])/2; };
  const quantile = (a,q)=>{ if(!a.length) return NaN; const s = Float64Array.from(a).sort(); const p = (s.length-1)*q, i = Math.floor(p), f = p-i; return i+1 < s.length ? s[i]*(1-f) + s[i+1]*f : s[i]; };
  const mean = a=>a.reduce((x,y)=>x+y,0)/a.length;
  const sd = a=>{ const m = mean(a); return Math.sqrt(a.reduce((x,y)=>x+(y-m)*(y-m),0)/(a.length-1)); };
  function erfc(x){ const z = Math.abs(x), t = 1/(1+.5*z); const r = t*Math.exp(-z*z-1.26551223+t*(1.00002368+t*(.37409196+t*(.09678418+t*(-.18628806+t*(.27886807+t*(-1.13520398+t*(1.48851587+t*(-.82215223+t*.17087277))))))))); return x>=0 ? r : 2-r; }
  const normCdf = x=>.5*erfc(-x/Math.SQRT2);
  function normInv(p){ // Acklam's rational approximation
    const a=[-39.69683028665376,220.9460984245205,-275.9285104469687,138.357751867269,-30.66479806614716,2.506628277459239];
    const b=[-54.47609879822406,161.5858368580409,-155.6989798598866,66.80131188771972,-13.28068155288572];
    const c=[-.007784894002430293,-.3223964580411365,-2.400758277161838,-2.549732539343734,4.374664141464968,2.938163982698783];
    const d=[.007784695709041462,.3224671290700398,2.445134137142996,3.754408661907416];
    if(p<=0) return -Infinity; if(p>=1) return Infinity;
    let q, r;
    if(p<.02425){ q = Math.sqrt(-2*Math.log(p)); return (((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5])/((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1); }
    if(p>1-.02425){ q = Math.sqrt(-2*Math.log(1-p)); return -(((((c[0]*q+c[1])*q+c[2])*q+c[3])*q+c[4])*q+c[5])/((((d[0]*q+d[1])*q+d[2])*q+d[3])*q+1); }
    q = p-.5; r = q*q; return (((((a[0]*r+a[1])*r+a[2])*r+a[3])*r+a[4])*r+a[5])*q/(((((b[0]*r+b[1])*r+b[2])*r+b[3])*r+b[4])*r+1);
  }
  function rng(seed){ let a = seed>>>0; return ()=>{ a |= 0; a = a + 0x6D2B79F5 | 0; let t = Math.imul(a ^ a>>>15, 1|a); t = t + Math.imul(t ^ t>>>7, 61|t) ^ t; return ((t ^ t>>>14)>>>0)/4294967296; }; }
  // Theil-Sen: median of pairwise slopes; intercept = median(y - b x)
  function theilSen(x, y){ const n = x.length, sl = []; for(let i=0;i<n;i++) for(let j=i+1;j<n;j++) if(x[j]!==x[i]) sl.push((y[j]-y[i])/(x[j]-x[i]));
    if(!sl.length) return {slope:NaN, intercept:NaN}; const b = median(sl); return {slope:b, intercept:median(y.map((v,i)=>v-b*x[i]))}; }
  // Mann-Kendall with tie correction; y in time order
  // Mann-Kendall: the shared test (nm-water-methods.js), tie-corrected, with the AR(1) correction for neighbouring years being
  // alike when the years x are given (every caller here passes them); significance p < 0.05 (NMW.ALPHA)
  function mannKendall(y, x){ const r = NMW.mannKendall(y, x); return {S: r.S, z: r.z, p: r.p, f: r.f}; }
  // drop a year when the jump to BOTH neighbours exceeds thr (ft/yr); end years need only their one neighbour
  function spikeFilter(years, vals, thr){ if(!thr || years.length<3) return {years, vals, dropped:0};
    const rate = (i,j)=>Math.abs(vals[j]-vals[i])/Math.abs(years[j]-years[i]), keep = []; let d = 0;
    for(let i=0;i<years.length;i++){ const p = i>0, n = i<years.length-1;
      const bad = (p ? rate(i-1,i)>thr : true) && (n ? rate(i,i+1)>thr : true);
      if(bad){ d++; continue; } keep.push(i); }
    return {years:keep.map(i=>years[i]), vals:keep.map(i=>vals[i]), dropped:d}; }
  function zscore(v){ const m = mean(v), s = sd(v); return v.map(x=>s>0 ? (x-m)/s : 0); }
  // Blom normal scores, average ranks for ties
  function normalScores(v){ const n = v.length, idx = v.map((x,i)=>i).sort((a,b)=>v[a]-v[b]), r = new Array(n); let i = 0;
    while(i<n){ let j = i; while(j+1<n && v[idx[j+1]]===v[idx[i]]) j++; const avg = (i+j)/2+1; for(let k=i;k<=j;k++) r[idx[k]] = avg; i = j+1; }
    return r.map(rk=>normInv((rk-.375)/(n+.25))); }
  function bootMedianCI(vals, B, seed){ if(vals.length<2) return [NaN,NaN]; const r = rng(seed), m = []; for(let b=0;b<B;b++){ const s = []; for(let i=0;i<vals.length;i++) s.push(vals[Math.floor(r()*vals.length)]); m.push(median(s)); } return [quantile(m,.025), quantile(m,.975)]; }
  function kmeans(X, k, seed, restarts, iters){ restarts = restarts||10; iters = iters||60;
    const n = X.length, d = X[0].length, r = rng(seed); let best = null;
    const d2 = (a,b)=>{ let s = 0; for(let i=0;i<d;i++){ const t = a[i]-b[i]; s += t*t; } return s; };
    for(let rs=0; rs<restarts; rs++){ const C = [X[Math.floor(r()*n)].slice()];
      while(C.length<k){ const D = X.map(x=>Math.min(...C.map(c=>d2(x,c)))), tot = D.reduce((a,b)=>a+b,0); let u = r()*tot, i = 0; while(i<n-1 && (u -= D[i])>0) i++; C.push(X[i].slice()); }
      let lab = new Array(n).fill(-1);
      for(let it=0; it<iters; it++){ let ch = false; for(let i=0;i<n;i++){ let bj = 0, bd = Infinity; for(let j=0;j<k;j++){ const dd = d2(X[i],C[j]); if(dd<bd){ bd = dd; bj = j; } } if(lab[i]!==bj){ lab[i] = bj; ch = true; } }
        if(!ch) break; for(let j=0;j<k;j++){ const m = []; for(let i=0;i<n;i++) if(lab[i]===j) m.push(X[i]); if(m.length) for(let t=0;t<d;t++) C[j][t] = mean(m.map(x=>x[t])); } }
      let sse = 0; for(let i=0;i<n;i++) sse += d2(X[i], C[lab[i]]);
      if(!best || sse<best.sse) best = {labels:lab.slice(), centers:C.map(c=>c.slice()), sse}; }
    return best; }
  return {median, quantile, mean, sd, normCdf, normInv, rng, theilSen, mannKendall, spikeFilter, zscore, normalScores, bootMedianCI, kmeans};
})();
function median(arr){
  const a = arr.slice().sort((x,y)=>x-y);
  const n = a.length;
  if(!n) return null;
  const mid = Math.floor(n/2);
  return n%2 ? a[mid] : (a[mid-1]+a[mid])/2;
}
function otDefaults(){ return { method:'ns', annual:'median', minN:5, minYears:5, minSpan:8, spike:65, boot:200, cellKm:5, fixed:0 }; }
const OT_METHOD_LABEL = { units:'area units (ft)', fe:'matched wells (ft)', ns:'normal score (SGI-style)', z:'z-score', chain:'chain-linked change (ft)' };
const otFeet = m => m === 'chain' || m === 'fe' || m === 'units';
const OT_THIN = 10;   // years plotted from fewer wells than this get hollow markers
function otUnits(){ return otFeet(state.otp.method) ? 'ft' : 'SD'; }
function candidatePoolForSchedule(){
  return Array.from(state.activeSet || []).filter(s => (siteMonthMap.get(s) || []).length);
}

// ---- 1. one value per well per year ------------------------------------------------------------
// Median of the well's monthly values in that year (Over the Top uses annual medians), with the
// season filter, water years and flagged (despiked) months applied exactly as elsewhere in the tool.
// "Reading-weighted mean" falls back to the tool's own yearly mean.
var otDataVer;   // bumped whenever the monthly data are rebuilt (buildSiteMaps)
let otAnnualCache = {key:null, m:new Map()};
function otAnnualRaw(s, ms, me, weighted){
  const months = siteMonthMap.get(s);
  if(!months || !months.length) return [];
  const inRange = ms <= me ? (m => m>=ms && m<=me) : (m => m>=ms || m<=me);
  const bad = monthFlagsFor(s), by = new Map();
  for(const p of months){
    if(!inRange(p.month)) continue;
    if(bad.size && bad.has(monthKey(p))) continue;
    // water year (Oct-Dec -> next year), and a range that wraps the new year (e.g. Nov-Feb): months before the wrap count toward the following year
    const yr = ((state.waterYear && p.month >= 10) || (ms > me && p.month >= ms)) ? p.year + 1 : p.year;
    let a = by.get(yr); if(!a){ a = {v:[], n:0, s:0}; by.set(yr, a); }
    a.v.push(p.avg); a.n += p.n; a.s += p.avg * p.n;
  }
  const out = [];
  by.forEach((a, year)=> out.push({year, avg:weighted ? a.s / a.n : OT.median(a.v), n:a.n, nm:a.v.length}));
  out.sort((a,b)=>a.year-b.year);
  return out;
}
function otAnnual(s, ms, me){
  if(ms == null){ ms = state.season.monthStart; me = state.season.monthEnd; }
  // "Reading-weighted mean" (an option; the shared default is the median of monthly means)
  if(state.otp.annual === 'mean') return applyYearWindow(despikeSeries(otAnnualRaw(s, ms, me, true), state.despike.threshold));
  const key = [otDataVer, state.waterYear, ms, me, state.despike.enabled, state.despike.threshold].join('|');
  if(otAnnualCache.key !== key) otAnnualCache = {key, m:new Map()};
  let raw = otAnnualCache.m.get(s);
  if(!raw){ raw = otAnnualRaw(s, ms, me); otAnnualCache.m.set(s, raw); }
  return applyYearWindow(despikeSeries(raw, state.despike.threshold));
}

// ---- 2-5. per-well series, rules, trend, standardization ------------------------------------------
// All standardized values are in "water-level sense": up = more water (depth is sign-flipped).
// The chain-linked mode works on the displayed value (depth or elevation) in feet.
// per-well results are cached: they do not depend on the composite method, min. wells or bootstrap
let otWellCaches = new Map();
function otWell(s, ms, me){
  if(ms == null){ ms = state.season.monthStart; me = state.season.monthEnd; }
  const o = state.otp;
  const key = [otDataVer, o.annual, o.minYears, o.minSpan, o.spike, ms, me, state.waterYear, state.despike.enabled, state.despike.threshold, state.yearWindow.min, state.yearWindow.max, state.valueMode].join('|');
  let m = otWellCaches.get(key);
  if(!m){ if(otWellCaches.size >= 6) otWellCaches = new Map(); m = new Map(); otWellCaches.set(key, m); }
  let w = m.get(s);
  if(!w){ w = otWellCompute(s, ms, me); m.set(s, w); }
  return w;
}
function otWellCompute(s, ms, me){
  const o = state.otp, ser = otAnnual(s, ms, me);
  let Y = [], W = [];
  const up = state.valueMode === 'elevation' ? 1 : -1;
  for(const p of ser){ const d = toDisplay(s, p.avg); if(d == null || !isFinite(d)) continue; Y.push(p.year); W.push(up*d); }
  const sf = OT.spikeFilter(Y, W, o.spike);
  Y = sf.years; W = sf.vals;
  const res = {site:s, dropped:sf.dropped, nYears:Y.length, span: Y.length ? Y[Y.length-1]-Y[0] : 0, ok:false};
  if(Y.length < Math.max(2, o.minYears) || res.span < o.minSpan) return res;
  const ts = OT.theilSen(Y, W), mk = OT.mannKendall(W, Y), z = OT.zscore(W), ns = OT.normalScores(W);
  res.ok = true; res.years = Y; res.slope = ts.slope; res.p = mk.p;
  res.mapDisp = new Map(Y.map((y,i)=>[y, up*W[i]]));
  res.mapZ = new Map(Y.map((y,i)=>[y, z[i]]));
  res.mapNs = new Map(Y.map((y,i)=>[y, ns[i]]));
  otTagMaps(res, s);
  return res;
}
function otMapOf(w){ const m = state.otp.method; return m === 'ns' ? w.mapNs : m === 'z' ? w.mapZ : w.mapDisp; }
// well position in km (for area weighting and the composition strip), carried on each of the well's maps
function otTagMaps(res, s){ const r = SITES[s]; const x = r[1] != null ? r[1]*111.32*Math.cos(34.4*Math.PI/180) : NaN, y = r[2] != null ? r[2]*110.57 : NaN;
  [res.mapDisp, res.mapZ, res.mapNs].forEach(m => { m._x = x; m._y = y; m._s = s; }); }

// ---- 6. composite across wells ---------------------------------------------------------------------
// maps: one Map(year -> value) per well. Returns median, mean and well count per year.
// 'chain': each year's step is the median (mean) of the changes of wells measured in BOTH that year and
// the last kept year, so wells joining or leaving cannot create steps. A year with too few wells is left
// empty and the next step bridges from the last kept year (nothing is lost across the gap).
// weighted median / mean; w = null means equal weights
function otWMedian(v, w){
  const n = v.length; if(!n) return NaN; if(!w) return OT.median(v);
  const ix = Array.from(v.keys()).sort((a,b)=>v[a]-v[b]); let tot = 0; for(const i of ix) tot += w[i];
  let c = 0; for(let k=0;k<n;k++){ c += w[ix[k]]; if(c >= tot/2 - 1e-12){ if(Math.abs(c - tot/2) < 1e-12 && k+1 < n) return (v[ix[k]] + v[ix[k+1]])/2; return v[ix[k]]; } }
  return v[ix[n-1]];
}
function otWMean(v, w){ if(!v.length) return NaN; if(!w) return v.reduce((a,b)=>a+b,0)/v.length; let s = 0, t = 0; for(let i=0;i<v.length;i++){ s += v[i]*w[i]; t += w[i]; } return s/t; }
// area weights for a set of wells: each grid cell of `km` shares one unit of weight (null when off)
function otCellWeights(maps, idx, km){
  if(!km) return null;
  const key = i => { const m = maps[i]; return isFinite(m._x) ? Math.floor(m._x/km) + ':' + Math.floor(m._y/km) : 'na' + i; };
  const ks = idx.map(key), cnt = new Map(); ks.forEach(k => cnt.set(k, (cnt.get(k)||0) + 1));
  return ks.map(k => 1/cnt.get(k));
}
// Matched wells: robust two-way fit  value(well, year) = a_well + b_year  over all wells at once (Huber-weighted
// least squares for the robust line, as in nm-water-methods.js; plain least squares for the mean line). Only the part of the well/year network
// connected to the best-measured year is used. b is shifted so the first reported year is 0.
function otFixedEffects(maps, years, minN, km, meanOnly){
  const L = years.length, W = maps.length, yi = new Map(years.map((y,i)=>[y,i]));
  const ow = [], ot = [], ov = [];
  for(let w=0; w<W; w++) maps[w].forEach((v,y)=>{ const t = yi.get(y); if(t !== undefined && isFinite(v)){ ow.push(w); ot.push(t); ov.push(v); } });
  const med = new Array(L).fill(null), mean = new Array(L).fill(null), n = new Array(L).fill(0), eff = new Float64Array(W).fill(NaN);
  const N = ow.length; if(!N) return {med, mean, n, anchor:null, eff};
  // connectivity (wells 0..W-1, years W..W+L-1)
  const par = new Int32Array(W+L).map((_,i)=>i), f = i => { while(par[i] !== i){ par[i] = par[par[i]]; i = par[i]; } return i; };
  const nT0 = new Int32Array(L); for(let i=0;i<N;i++){ nT0[ot[i]]++; const a = f(ow[i]), b = f(W+ot[i]); if(a !== b) par[a] = b; }
  let root = 0; for(let t=1;t<L;t++) if(nT0[t] > nT0[root]) root = t;
  const rc = f(W+root);
  const keep = []; for(let i=0;i<N;i++) if(f(ow[i]) === rc) keep.push(i);
  const byT = Array.from({length:L}, ()=>[]), byW = new Map();
  for(const i of keep){ byT[ot[i]].push(i); let a = byW.get(ow[i]); if(!a){ a = []; byW.set(ow[i], a); } a.push(i); }
  // per-year area weights
  const wt = new Float64Array(N).fill(1);
  const hasW = maps.some(m => m._wt != null && m._wt !== 1);
  if(hasW) for(let i=0;i<N;i++) wt[i] = maps[ow[i]]._wt != null ? maps[ow[i]]._wt : 1;
  if(km) for(let t=0;t<L;t++){ const I = byT[t]; if(!I.length) continue; const ww = otCellWeights(maps, I.map(i=>ow[i]), km); I.forEach((i,k)=> wt[i] *= ww[k]); }
  // least squares by alternating means (weights wt per reading, times robustness weights h when given), warm start
  const als = (a, b, h, iters, tol) => {
    for(let it=0; it<iters; it++){
      let ch = 0;
      for(let t=0;t<L;t++){ const I = byT[t]; if(!I.length) continue; let s = 0, q = 0;
        for(const i of I){ const w = wt[i] * (h ? h[i] : 1); s += w * (ov[i] - a[ow[i]]); q += w; }
        if(q > 0){ const nb = s/q; ch = Math.max(ch, Math.abs(nb - b[t])); b[t] = nb; } }
      byW.forEach((I, w) => { let s = 0, q = 0; for(const i of I){ const u = h ? h[i] : 1; s += u * (ov[i] - b[ot[i]]); q += u; } if(q > 0) a[w] = s/q; });
      if(ch < tol) break;
    }
  };
  const A = {a: new Float64Array(W).fill(NaN), b: new Float64Array(L).fill(0)};
  byW.forEach((I, w) => { A.a[w] = I.reduce((x,i)=>x+ov[i],0)/I.length; });
  als(A.a, A.b, null, 150, 0.001);
  // robust line: the same model fitted by iteratively reweighted least squares with Huber weights (c = 1.345 x robust
  // scale of the residuals), so outlying readings count less; replaces median polish, which is biased on unbalanced networks
  const M = {a: Float64Array.from(A.a), b: Float64Array.from(A.b)}, h = new Float64Array(N).fill(1);
  for(let k=0; !meanOnly && k<10; k++){
    const res = keep.map(i => Math.abs(ov[i] - M.a[ow[i]] - M.b[ot[i]]));
    const sc = Math.max(0.05, 1.4826 * OT.median(res)), c = 1.345 * sc;
    keep.forEach((i, j) => { h[i] = res[j] <= c ? 1 : c / res[j]; });
    const b0 = Float64Array.from(M.b); als(M.a, M.b, h, 25, 0.001);
    let ch = 0; for(let t=0;t<L;t++) ch = Math.max(ch, Math.abs(M.b[t] - b0[t])); if(ch < 0.002) break;
  }
  let first = -1;
  for(let t=0;t<L;t++){ n[t] = new Set(byT[t].map(i => maps[ow[i]]._s != null ? maps[ow[i]]._s : ow[i])).size; if(n[t] >= minN){ if(first < 0) first = t; med[t] = M.b[t]; mean[t] = A.b[t]; } }
  if(first >= 0){ const m0 = M.b[first], a0 = A.b[first]; for(let t=0;t<L;t++) if(med[t] != null){ med[t] -= m0; mean[t] -= a0; } }
  byW.forEach((I, w) => { eff[w] = M.a[w] + (first >= 0 ? M.b[first] : 0); });
  return {med, mean, n, anchor:null, eff};
}
// HUC-10 of every well, from the kriged folder's huc10.geojson (or USGS WBD), computed once in the background
let siteH10 = null, siteH10P = null; const h10Area = new Map();
function ensureSiteH10(){
  if(siteH10P) return siteH10P;
  siteH10P = (async () => {
    let gj = null;
    gj = await huc10Load();
    if(!gj || !gj.features) return null;
    const idx = window._krigIndex && window._krigIndex.units ? new Map(window._krigIndex.units.filter(u => u.level === 'huc10').map(u => [u.huc, u.area_km2])) : new Map();
    const P = gj.features.map(f => ({code: String(f.properties.huc10), pieces: piecesFromGeom(f.geometry)}));
    P.forEach(p => { p.bb = p.pieces.reduce((b, q) => [Math.min(b[0], q.bbox[0]), Math.min(b[1], q.bbox[1]), Math.max(b[2], q.bbox[2]), Math.max(b[3], q.bbox[3])], [Infinity, Infinity, -Infinity, -Infinity]);
      let a = idx.get(p.code); if(!a){ a = 0; p.pieces.forEach(q => { const r = q.rings[0]; let s = 0; for(let i=0, j=r.length-1; i<r.length; j=i++) s += (r[j][0] + r[i][0]) * (r[j][1] - r[i][1]); a += Math.abs(s/2) * 111.32 * 110.57 * Math.cos(34.4*Math.PI/180); }); }
      h10Area.set(p.code, a || 1); });
    const out = new Array(NSITES).fill(null);
    for(let s=0; s<NSITES; s++){ const r = SITES[s]; if(r[1] == null || r[2] == null) continue; const x = r[1], y = r[2];
      for(const p of P){ if(x < p.bb[0] || x > p.bb[2] || y < p.bb[1] || y > p.bb[3]) continue; if(pointInPieces(x, y, p.pieces)){ out[s] = p.code; break; } } }
    siteH10 = out; return out;
  })();
  return siteH10P;
}
setTimeout(() => { try{ ensureSiteH10(); }catch(e){} }, 8000);
// Area units: matched wells inside each HUC-10 (stage 1), then matched units weighted by area (stage 2).
// A HUC-10 whose own series covers less than half of the composite's years is pooled with the other short ones in
// its HUC-8, so units that appear late do not carry the area by themselves.
function otAreaUnits(maps, years, minN){
  const L = years.length;
  if(!siteH10) return Object.assign(otFixedEffects(maps, years, minN, 0), {unitsInfo: {pending: true}});
  const nAll = new Array(L).fill(0); maps.forEach(m => m.forEach((v, y) => { const t = y - years[0]; if(t >= 0 && t < L) nAll[t]++; }));
  const good = nAll.filter(c => c >= minN).length || 1;
  const groups = new Map(); maps.forEach(m => { const u = siteH10[m._s] || 'none'; if(!groups.has(u)) groups.set(u, []); groups.get(u).push(m); });
  const series = ms => { const c = otFixedEffects(ms, years, 1, 0), m = new Map(); years.forEach((y,i) => { if(c.med[i] != null) m.set(y, c.med[i]); }); return m; };
  const units = [], shortBy8 = new Map(); let nShort = 0;
  groups.forEach((ms, u) => { const s = series(ms); let cov = 0; s.forEach((v, y) => { const t = y - years[0]; if(nAll[t] >= minN) cov++; });
    if(cov >= 0.5 * good || u === 'none'){ s._wt = h10Area.get(u) || 1; s._n = ms.length; units.push(s); }
    else { nShort++; const k = u.slice(0, 8); if(!shortBy8.has(k)) shortBy8.set(k, {ms: [], area: 0}); const g = shortBy8.get(k); g.ms.push(...ms); g.area += h10Area.get(u) || 1; } });
  shortBy8.forEach(g => { const s = series(g.ms); if(s.size){ s._wt = g.area; s._n = g.ms.length; units.push(s); } });
  const c = otFixedEffects(units, years, 1, 0);
  const med = new Array(L).fill(null), mean = new Array(L).fill(null);
  // the area-weighted average (least-squares stage 2) is the estimate of the area's change; both lines show it
  let f = -1; for(let t=0;t<L;t++) if(nAll[t] >= minN && c.mean[t] != null){ if(f < 0) f = t; med[t] = c.mean[t]; mean[t] = c.mean[t]; }
  if(f >= 0){ const m0 = med[f], a0 = mean[f]; for(let t=0;t<L;t++) if(med[t] != null){ med[t] -= m0; mean[t] -= a0; } }
  return {med, mean, n: nAll, anchor: null, eff: new Float64Array(maps.length).fill(NaN), unitsInfo: {units: units.length, huc10: groups.size, pooled: nShort, pooledInto: shortBy8.size}};
}
// ---- HUC-10 selection layer and kriged map ----
const H10_COLORS = ['#b2182b','#ef8a62','#fddbc7','#f7f7f7','#d1e5f0','#67a9cf','#2166ac'], H10_BREAKS = [-50,-20,-5,5,20,50];
const h10State = {on:false, krig:false, year:2026, ref:1980, geo:null, layer:null, ctl:null, timer:null};
const h10Flat = new Map();
// one flat table of HUC-10 estimates for the season, from kriged/all.json or winter.json
async function h10Data(){
  const base = await krigBase(); if(!base) return null;
  const season = krigSeason(), fname = season + '.json';
  if(h10Flat.has(fname)) return h10Flat.get(fname);
  if(!krigFiles.has(fname)){ try{ const r = await fetch(base + fname); krigFiles.set(fname, r.ok ? await r.json() : null); }catch(e){ krigFiles.set(fname, null); } }
  const ALL = krigFiles.get(fname); if(!ALL || !ALL.huc8) return null;
  const units = {}; let years = null;
  Object.values(ALL.huc8).forEach(M => { if(!M.ok || !M.units) return; years = years || M.years; Object.entries(M.units).forEach(([code, u]) => { if(code.length === 10 && u.chg_ft) units[code] = {c: u.chg_ft, s: u.se_chg_ft, unstable: !!u.unstable}; }); });
  const D = {years: years || [1950, 2026], units};
  h10Flat.set(fname, D); return D;
}
function h10Color(d){ let i = 0; while(i < H10_BREAKS.length && d > H10_BREAKS[i]) i++; return H10_COLORS[i]; }
function h10Style(D, code){
  const outline = {stroke:true, color:'#4f6f6c', weight:0.8, opacity:0.75, fill:false};
  if(!h10State.krig) return outline;
  const u = D && D.units[code]; if(!u) return outline;
  const y0 = D.years[0], a = u.c[h10State.year - y0], b = u.c[h10State.ref - y0], sa = u.s[h10State.year - y0], sb = u.s[h10State.ref - y0];
  if(a == null || b == null) return outline;
  const d = a - b, unsure = u.unstable || 1.96 * Math.max(sa || 0, sb || 0) > Math.abs(d);
  return {stroke:true, color: unsure ? '#888' : '#555', weight: unsure ? 0.4 : 0.6, dashArray: unsure ? '2,2' : null, fill:true, fillColor:h10Color(d), fillOpacity: unsure ? 0.25 : 0.8};
}
async function h10Redraw(){
  const note = document.getElementById('h10-note');
  const gj = await huc10Load();
  if(!gj){ if(note) note.textContent = 'Could not load kriged/huc10.geojson.'; return; }
  h10State.geo = gj;
  const D = h10State.krig ? await h10Data() : null;
  if(h10State.krig && !D && note){ note.textContent = 'Could not load the kriged estimates (kriged/all.json).'; }
  if(!h10State.layer) h10State.layer = L.geoJSON(gj, {pane:'refPane', interactive:false, renderer: L.canvas({pane:'refPane'}), style: f => h10Style(D, String(f.properties.huc10))});
  else h10State.layer.setStyle(f => h10Style(D, String(f.properties.huc10)));
  if(h10State.on && !map.hasLayer(h10State.layer)) h10State.layer.addTo(map);
  if(note && D) note.textContent = `${Object.keys(D.units).length.toLocaleString()} of ${gj.features.length} HUC-10s have an estimate (${krigSeason() === 'winter' ? 'Nov–Feb' : 'all months'}). Faded and dashed: the change is smaller than its 95% range, or the estimate is unstable. Plain outline: no estimate.`;
  const k = document.getElementById('h10-key-years'); if(k) k.textContent = `${h10State.ref} to ${h10State.year}`;
}
function h10SetOn(on){
  h10State.on = on;
  const c = document.getElementById('layer-huc10'); if(c) c.checked = on;
  if(on){ h10Redraw(); return; }
  if(h10State.layer) map.removeLayer(h10State.layer);
  if(h10State.krig) h10SetKrig(false);
}
function h10SetKrig(on){
  h10State.krig = on;
  const c = document.getElementById('layer-h10krig'); if(c) c.checked = on;
  if(on){ h10Panel(); if(!h10State.on) h10SetOn(true); else h10Redraw(); return; }
  if(h10State.timer){ clearInterval(h10State.timer); h10State.timer = null; }
  const host = document.getElementById('h10-controls'); host.style.display = 'none'; host.innerHTML = '';
  if(h10State.ctl){ map.removeControl(h10State.ctl); h10State.ctl = null; }
  if(h10State.on) h10Redraw();
}
// the year controls live in the legend panel; the map keeps only a small color key, which fits the short map
function h10Panel(){
  const host = document.getElementById('h10-controls');
  host.style.display = 'block';
  host.innerHTML = `<div class="h10-panel">
      <div class="row2">From <select id="h10-ref"></select> to <b id="h10-yl">${h10State.year}</b> <button class="btn" id="h10-play" style="padding:1px 8px;" title="Step through the years">▶</button></div>
      <div class="row2"><input type="range" id="h10-year" min="1951" max="2026" value="${h10State.year}" aria-label="Year compared with the reference year"></div>
      <p id="h10-note" style="margin:4px 0 0; color:var(--muted); font-size:11px;">Loading…</p></div>`;
  const C = L.control({position:'bottomleft'});
  C.onAdd = () => { const d = L.DomUtil.create('div', 'h10-key');
    d.innerHTML = `<b>Water-level change, <span id="h10-key-years">${h10State.ref} to ${h10State.year}</span></b>
      <div class="h10-legend">${H10_COLORS.map(c => `<span style="background:${c}"></span>`).join('')}</div>
      <div class="h10-legend-l"><span>falling 50+ ft</span><span>±5</span><span>rising 50+ ft</span></div>`;
    L.DomEvent.disableClickPropagation(d); return d; };
  C.addTo(map); h10State.ctl = C;
  const ref = document.getElementById('h10-ref'); for(let y=1950; y<=2025; y++) ref.insertAdjacentHTML('beforeend', `<option value="${y}"${y === h10State.ref ? ' selected' : ''}>${y}</option>`);
  ref.addEventListener('change', e => { h10State.ref = +e.target.value; if(h10State.year <= h10State.ref){ h10State.year = Math.min(2026, h10State.ref + 1); } syncH10(); });
  document.getElementById('h10-year').addEventListener('input', e => { h10State.year = +e.target.value; syncH10(); });
  document.getElementById('h10-play').addEventListener('click', () => {
    if(h10State.timer){ clearInterval(h10State.timer); h10State.timer = null; document.getElementById('h10-play').textContent = '▶'; return; }
    if(h10State.year >= 2026) h10State.year = h10State.ref + 1;
    document.getElementById('h10-play').textContent = '❚❚';
    h10State.timer = setInterval(() => { if(h10State.year >= 2026){ clearInterval(h10State.timer); h10State.timer = null; document.getElementById('h10-play').textContent = '▶'; return; } h10State.year++; syncH10(); }, 450);
  });
  syncH10();
}
function h10Text(code){
  if(!h10State.krig) return '';
  const D = h10Flat.get(krigSeason() + '.json'), u = D && D.units[code];
  if(!u) return '— no kriged estimate';
  const y0 = D.years[0], a = u.c[h10State.year - y0], b = u.c[h10State.ref - y0];
  if(a == null || b == null) return '— no estimate for these years';
  const s = 1.96 * Math.max(u.s[h10State.year - y0] || 0, u.s[h10State.ref - y0] || 0), d = a - b;
  return `${h10State.ref}→${h10State.year}: ${d >= 0 ? '+' : ''}${d.toFixed(1)} ft (${d >= 0 ? 'rising' : 'falling'}; each year ±${s.toFixed(0)} ft)` + (s > Math.abs(d) ? ', not clearly different from no change' : '') + (u.unstable ? ', unstable' : '');
}
function syncH10(){ const s = document.getElementById('h10-year'); if(s){ s.min = h10State.ref + 1; s.value = h10State.year; } const l = document.getElementById('h10-yl'); if(l) l.textContent = h10State.year; h10Redraw(); }
function otCompose(maps, years, mode, minN){
  const L = years.length, med = new Array(L).fill(null), mean = new Array(L).fill(null), n = new Array(L).fill(0);
  const km = state.otp.cellKm || 0;
  if(mode === 'fe') return otFixedEffects(maps, years, minN, km);
  if(mode === 'units') return otAreaUnits(maps, years, minN);
 if(mode === 'chain'){
    // Start at the year with the most wells and grow the chain one year at a time, always adding the unlinked year
    // that shares the most wells with a year already linked (ties: the closer year). Its step is the median (mean)
    // change of the wells measured in both. This is a maximum spanning tree over years, so a thin year early in the
    // record cannot strand the rest. The result is then shifted so the first plotted year is 0.
    const anchor = new Array(L).fill(null);
    const present = years.map(y=>{ const ix = []; for(let w=0; w<maps.length; w++) if(maps[w].has(y)) ix.push(w); return ix; });
    let root = -1, rootN = 0;
    for(let i=0;i<L;i++) if(present[i].length > rootN){ root = i; rootN = present[i].length; }
    if(root < 0 || rootN < minN){ for(let i=0;i<L;i++) n[i] = present[i].length; return {med, mean, n, anchor}; }
    // shared-well counts between every pair of years
    const yi = new Map(years.map((y,i)=>[y,i])), S = Array.from({length:L}, ()=>new Int32Array(L));
    for(const m of maps){ const ix = []; m.forEach((v,y)=>{ const i = yi.get(y); if(i !== undefined) ix.push(i); });
      for(let p=0;p<ix.length;p++) for(let q=p+1;q<ix.length;q++){ S[ix[p]][ix[q]]++; S[ix[q]][ix[p]]++; } }
    const inT = new Uint8Array(L), bestN = new Int32Array(L), bestP = new Int32Array(L).fill(-1);
    const add = i=>{ inT[i] = 1; for(let j=0;j<L;j++) if(!inT[j]){ const c = S[j][i];
      if(c > bestN[j] || (c === bestN[j] && c > 0 && Math.abs(i-j) < Math.abs(bestP[j]-j))){ bestN[j] = c; bestP[j] = i; } } };
    med[root] = 0; mean[root] = 0; n[root] = rootN; add(root);
    for(;;){
      let j = -1;
      for(let t=0;t<L;t++) if(!inT[t] && bestN[t] >= minN && (j < 0 || bestN[t] > bestN[j] || (bestN[t] === bestN[j] && Math.abs(bestP[t]-t) < Math.abs(bestP[j]-j)))) j = t;
      if(j < 0) break;
      const p = bestP[j], ky = years[p], y = years[j], d = [], dw = [];
      for(const w of present[j]){ const a0 = maps[w].get(ky); if(a0 !== undefined){ d.push(maps[w].get(y) - a0); dw.push(w); } }
      const ww = otCellWeights(maps, dw, km);
      med[j] = med[p] + otWMedian(d, ww); mean[j] = mean[p] + otWMean(d, ww);
      n[j] = d.length; anchor[j] = ky; add(j);
    }
    for(let i=0;i<L;i++) if(!inT[i]) n[i] = bestN[i];
    const f = med.findIndex(v=>v != null), m0 = med[f], a0 = mean[f];
    for(let i=0;i<L;i++) if(med[i] != null){ med[i] -= m0; mean[i] -= a0; }
    return {med, mean, n, anchor};
  }
  for(let i=0;i<L;i++){
    const y = years[i], a = [], ix = [];
    for(let w=0; w<maps.length; w++){ const v = maps[w].get(y); if(v !== undefined){ a.push(v); ix.push(w); } }
    n[i] = a.length;
    if(a.length >= minN){ const ww = otCellWeights(maps, ix, km); med[i] = otWMedian(a, ww); mean[i] = otWMean(a, ww); }
  }
  return {med, mean, n};
}
// ---- 7. bootstrap band of the median (wells resampled with replacement) ----------------------------
const OT_BOOT_BUDGET = 6e6;   // wells x years x draws; keeps very large selections responsive
function otBootBand(maps, years, mode, minN, B, seed){
  const W = maps.length, L = years.length;
  const obsN = maps.reduce((s,m)=>s+m.size, 0);
  const Beff = Math.min(B, mode === 'units' ? Math.floor(2*OT_BOOT_BUDGET / Math.max(1, obsN*40)) : mode === 'chain' ? Math.floor(5*OT_BOOT_BUDGET / Math.max(1, obsN*Math.min(L, 60))) : mode === 'fe' ? Math.floor(4*OT_BOOT_BUDGET / Math.max(1, obsN*40)) : Math.floor(OT_BOOT_BUDGET / Math.max(1, W*L)));
  if(Beff < 10 || W < 2) return {lo:new Array(L).fill(null), hi:new Array(L).fill(null), B:0, asked:B};
  const r = OT.rng(seed), draws = [];
  for(let b=0;b<Beff;b++){ const smp = new Array(W); for(let i=0;i<W;i++) smp[i] = maps[Math.floor(r()*W)]; draws.push(otCompose(smp, years, mode, minN).med); }
  const lo = [], hi = [];
  for(let i=0;i<L;i++){ const c = []; for(const d of draws) if(d[i] != null) c.push(d[i]);
    lo.push(c.length > Beff*.5 ? OT.quantile(c,.025) : null); hi.push(c.length > Beff*.5 ? OT.quantile(c,.975) : null); }
  return {lo, hi, B:Beff, asked:B};
}
// ---- hydrograph clusters (k-means on each well's z-scores; Bloomfield et al. 2015 idea) -------------
// Window = years where >= minN wells have data; a well joins if it covers >= covPct of the window.
// Interior gaps are interpolated for the clustering ONLY (never for the plotted composite).
function otClusterize(perWell, xvals, k, covPct, minN){
  const cnt = xvals.map(y=>perWell.filter(pw=>pw.w.mapZ.has(y)).length);
  const good = xvals.filter((y,i)=>cnt[i] >= minN);
  if(good.length < 4) return null;
  const win = []; for(let y=good[0]; y<=good[good.length-1]; y++) win.push(y);
  const feats = [], members = []; let interp = 0;
  for(const pw of perWell){
    const mz = pw.w.mapZ, have = win.filter(y=>mz.has(y));
    if(have.length < win.length*covPct/100 || have.length < 4) continue;
    const f = win.map(y=>mz.get(y));
    for(let i=0;i<f.length;i++) if(f[i] === undefined){
      let a = i-1, b = i+1; while(a>=0 && f[a] === undefined) a--; while(b<f.length && f[b] === undefined) b++;
      if(a>=0 && b<f.length) f[i] = f[a] + (f[b]-f[a])*(i-a)/(b-a); else f[i] = a>=0 ? f[a] : f[b];
      interp++;
    }
    feats.push(f); members.push(pw);
  }
  if(feats.length < k*3) return null;
  const km = OT.kmeans(feats, k, 11, 10);
  return {win, members, labels:km.labels, interp, k, sse:km.sse};
}
const SEASON_PRESETS = {
  winter:     {ms:11, me:2,  color:'#2f7fc1', label:'Winter'},
  summer:     {ms:6,  me:8,  color:'#c1652f', label:'Summer'},
  irrigation: {ms:4,  me:10, color:'#7a9c3f', label:'Irrigation'},
  allyear:    {ms:1,  me:12, color:'#9aa39a', label:'All year'}
};
// Same wells (those qualifying all-year), same composite method, each season's months only.
function computeSeasonalOverlays(result){
  const o = state.otp, overlays = [];
  state.seasonCompare.keys.forEach(key=>{
    const P = SEASON_PRESETS[key];
    if(!P) return;
    const maps = [];
    result.qualifying.forEach(s=>{ const w = otWell(s, P.ms, P.me); if(w.ok) maps.push(otMapOf(w)); });
    const c = otCompose(maps, result.xvals, o.method, o.minN);
    overlays.push({key, label:P.label + ' (' + maps.length + ')', color:P.color, meanSeries:c.mean, medianSeries:c.med});
  });
  return overlays;
}
function refreshScheduleUI(){ /* the old year-schedule chips are gone; kept so older call sites stay harmless */ }

// ---- controls -------------------------------------------------------------------------------------
const OT_METHOD_HINT = {
  ns: 'Normal score: each well\'s years are ranked against that well\'s own history and put on a shared scale, so deep and shallow wells count equally. The line shows whether the typical well is high or low compared with its own past, not how many feet it moved. Up means more water.',
  z: 'Z-score: each year is measured by how far it is from that well\'s own average, relative to how much that well normally varies, so deep and shallow wells count equally. Up means more water. One extreme year can squash the rest of a well\'s record.',
  units: 'Area units: wells are combined within each HUC-10, then the HUC-10s are combined by land area, so every part of the area counts by its size and not by how many wells it has. The line shows feet of change since the first year plotted. It can\'t recreate years when part of the area had no wells.',
  fe: 'Matched wells: each well is compared only with itself, the way a home price index tracks the same houses when they resell, so wells joining or leaving the record don\'t shift the line by themselves. The line shows feet of change since the first year plotted. Solid uses averages and dashed uses medians, which resist unusual wells.',
  chain: 'Chain-linked: for each pair of linked years, the method takes the typical change in the wells measured in both years, then adds the changes up into feet of change since the first year plotted. It is easy to follow, but errors add up, and links with few shared wells are weak.'
};
function syncOtUi(){
  const o = state.otp;
  document.getElementById('ot-method').value = o.method;
  document.getElementById('ot-annual').value = o.annual;
  [['ot-minn','minN'],['ot-minyears','minYears'],['ot-minspan','minSpan'],['ot-spike','spike'],['ot-boot','boot']].forEach(([id,k])=>{ document.getElementById(id).value = o[k]; });
  document.getElementById('ot-method-hint').textContent = OT_METHOD_HINT[o.method];
  document.getElementById('hydro-method-plain').textContent = OT_METHOD_HINT[o.method];
  document.getElementById('ot-cell').value = String(o.cellKm || 0);
  document.getElementById('ot-fixed').value = String(o.fixed || 0);
}
document.getElementById('precip-show').addEventListener('change', () => renderChart());
document.getElementById('precip-net').addEventListener('change', () => renderChart());
document.getElementById('dr-detrend').addEventListener('change', () => renderChart());
document.getElementById('dr-k').addEventListener('change', () => renderChart());
document.getElementById('ot-cell').addEventListener('change', e=>{ state.otp.cellKm = +e.target.value; renderChart(); });
document.getElementById('ot-fixed').addEventListener('change', e=>{ state.otp.fixed = +e.target.value; renderChart(); });
document.getElementById('ot-method').addEventListener('change', e=>{ state.otp.method = e.target.value; syncOtUi(); renderChart(); if(state.krig){ state.krig = null; krigUpdate(); } });
document.getElementById('ot-annual').addEventListener('change', e=>{ state.otp.annual = e.target.value; renderChart(); });
[['ot-minn','minN',1,10000],['ot-minyears','minYears',2,200],['ot-minspan','minSpan',0,200],['ot-spike','spike',0,100000],['ot-boot','boot',0,5000]].forEach(([id,k,lo,hi])=>{
  document.getElementById(id).addEventListener('change', e=>{
    const v = parseFloat(e.target.value);
    state.otp[k] = isNaN(v) ? otDefaults()[k] : Math.max(lo, Math.min(hi, k==='spike' ? v : Math.round(v)));
    e.target.value = state.otp[k];
    renderChart();
  });
});
function parseRefCsv(text, name){
  const t = parseCsv(text).filter(r=>r.length && r.some(c=>String(c).trim() !== ''));
  const H = t[0].map(x=>String(x).trim().toLowerCase());
  const iy = H.indexOf('year'), ic = H.findIndex(x=>['change_ft','change','value','wl_change_ft'].includes(x)), is = H.findIndex(x=>['se_ft','se','std_error'].includes(x));
  if(iy < 0 || ic < 0) throw new Error('needs columns year and change_ft');
  const rows = t.slice(1).map(r=>({year: parseInt(r[iy]), chg: parseFloat(r[ic]), se: is >= 0 && r[is] !== '' ? parseFloat(r[is]) : null})).filter(r=>isFinite(r.year) && isFinite(r.chg));
  if(!rows.length) throw new Error('no usable rows');
  return {name: name.replace(/\.(csv|txt)$/i, ''), rows};
}
document.getElementById('krig-offer').addEventListener('click', () => { state.otp.method = 'fe'; syncOtUi(); renderChart(); krigUpdate(); });
document.getElementById('krig-show').addEventListener('change', e=>{ state.krigShow = e.target.checked; state.krig = null; krigUpdate(); renderChart(); });
document.getElementById('ref-file').addEventListener('change', async e=>{
  const f = e.target.files[0]; if(!f) return;
  try{ state.ref = parseRefCsv(await f.text(), f.name); idbSet('refHydrograph', state.ref); document.getElementById('btn-ref-clear').classList.remove('hidden'); renderChart(); }
  catch(err){ document.getElementById('ref-status').textContent = 'Could not read ' + f.name + ': ' + (err.message || err); }
  e.target.value = '';
});
document.getElementById('btn-ref-clear').addEventListener('click', ()=>{ state.ref = null; idbSet('refHydrograph', null); document.getElementById('ref-status').textContent = ''; document.getElementById('btn-ref-clear').classList.add('hidden'); renderChart(); });
(async()=>{ try{ const r = await idbGet('refHydrograph'); if(r && r.rows){ state.ref = r; document.getElementById('btn-ref-clear').classList.remove('hidden'); renderChart(); } }catch(e){} })();

document.getElementById('btn-ot-wells').addEventListener('click', ()=>{
  const c = window._lastComposite;
  if(!c || !c.wells || !c.wells.length){ toast('No composite yet - select wells and turn off Overview.'); return; }
  const cl = window._lastClusterOf || new Map();
  const rows = [['well_id','nmbgmr_site_id','source','longitude','latitude','n_years','first_year','last_year','span_yr','theil_sen_ft_per_yr_up_is_rising','mann_kendall_p','spike_years_dropped','cluster','site_elevation_ft','usgs_3dep_elevation_ft','elevation_check']];
  c.wells.forEach(w=>{ const r = SITES[w.site]; const ea = siteElevApi[w.site], ed = siteDem[w.site];
    rows.push([r[0], nmbgmrIdOf(w.site)||'', r[3]>=0 ? SOURCES[r[3]] : '', r[1], r[2], w.nYears, w.years[0], w.years[w.years.length-1], w.span, isFinite(w.slope) ? w.slope.toFixed(4) : '', w.p.toFixed(4), w.dropped, cl.has(w.site) ? cl.get(w.site) : '', isNaN(ea) ? '' : Math.round(ea*10)/10, isNaN(ed) ? '' : Math.round(ed*10)/10, (isNaN(ea) || isNaN(ed)) ? (isNaN(ea) && !isNaN(ed) ? '3DEP used (no site elevation)' : '') : (Math.abs(ea - ed) > ELEV_FLAG_FT ? 'differs from 3DEP by more than 300 ft' : 'ok')]); });
  downloadCsv('nm_composite_per_well_stats.csv', rows);
  toast('Exported statistics for ' + c.wells.length + ' wells.');
});
syncOtUi();

function onYearWindowChange(){
  const w = state.yearWindow;
  if(w.min!=null && w.max!=null && w.min > w.max){ const t=w.min; w.min=w.max; w.max=t;
    document.getElementById('yw-min').value = w.min; document.getElementById('yw-max').value = w.max; }
  recomputeTrendAndMean();
  recomputeActiveSet();   // drops wells with no reading in the window and re-renders
  const note = document.getElementById('yw-note');
  if(note){
    note.textContent = (w.min==null && w.max==null) ? '' :
      `Using only readings from ${w.min!=null?w.min:'the start'} to ${w.max!=null?w.max:'the present'}. ${state.activeSet ? state.activeSet.size.toLocaleString() : 0} wells have at least one reading in that window.`;
  }
}
['yw-min','yw-max'].forEach(id=>{
  document.getElementById(id).addEventListener('change', e=>{
    const v = parseInt(e.target.value);
    state.yearWindow[id==='yw-min'?'min':'max'] = isNaN(v) ? null : v;
    onYearWindowChange();
  });
});
document.getElementById('dem-source').addEventListener('change', e=>{ state.useDem = e.target.value === 'dem'; if(!state.useDem){ demApply(); renderChart(); if(state.activeSet) demCheck([...state.activeSet]); } else demEnsure(); });
document.getElementById('toggle-normalize').addEventListener('change', e=>{ state.normalize = e.target.checked; renderChart(); });
document.getElementById('normalize-style').addEventListener('change', e=>{ state.normalizeStyle = e.target.value; renderChart(); });
document.getElementById('toggle-wateryear').addEventListener('change', e=>{
  state.waterYear = e.target.checked;
  onSeasonChange();
});
document.getElementById('group-mode').addEventListener('change', e=>{
  state.group.mode = e.target.value;
  document.getElementById('group-options').classList.toggle('hidden', state.group.mode==='off');
  document.getElementById('group-breaks').style.display = (groupIsCategorical() || state.group.mode === 'cluster') ? 'none' : '';
  renderChart();
});
document.getElementById('group-n').addEventListener('change', e=>{ state.group.n = +e.target.value; renderChart(); });
document.getElementById('group-breaks').addEventListener('change', e=>{
  const nums = e.target.value.split(/[,;\s]+/).map(parseFloat).filter(v=>!isNaN(v));
  state.group.breaks = nums.length ? nums : null;
  document.getElementById('group-n').disabled = !!state.group.breaks;
  renderChart();
});
document.getElementById('spaghetti-cap').addEventListener('change', ()=>renderChart());
document.getElementById('toggle-spaghetti').addEventListener('change', e=>{
  state.showSpaghetti = e.target.checked;
  if(!state.showSpaghetti) state.chartHighlightSite = null;
  renderChart();
});
document.getElementById('toggle-band').addEventListener('change', e=>{ state.showBand = e.target.checked; renderChart(); });
document.querySelectorAll('.mode-btn').forEach(btn=>{
  btn.addEventListener('click', ()=>{
    document.querySelectorAll('.mode-btn').forEach(b=>b.classList.remove('active'));
    btn.classList.add('active');
    state.valueMode = btn.dataset.valuemode;
    document.getElementById('elev-mode-hint').style.display = state.valueMode==='elevation' ? 'block' : 'none';
    document.getElementById('dem-row').style.display = state.valueMode==='elevation' ? 'block' : 'none';
    renderChart();
    demEnsure();
    if(state.valueMode === 'elevation' && !state.useDem && state.activeSet) demLoadCache().then(() => demCheck([...state.activeSet]));
  });
});

// USGS normalization (Myers 2022, eq. 1): N = -1 * (x - mean) / (max - min) * 100, using each well's
// own values at the schedule points. The -1 makes "higher water level" positive for depth-to-water;
// in elevation mode higher is already more water, so no sign flip. Returns the values unchanged
// when the USGS style isn't selected.
function usgsNormalize(vals){
  const nums = vals.filter(v=>v!=null);
  if(!nums.length) return vals;
  const mean = nums.reduce((a,b)=>a+b,0)/nums.length;
  const range = Math.max(...nums) - Math.min(...nums);
  const sign = state.valueMode === 'elevation' ? 1 : -1;
  return vals.map(v => v==null ? null : (range===0 ? 0 : sign*(v-mean)/range*100));
}
function useUsgsNorm(){ return state.normalize && state.normalizeStyle === 'usgs'; }
// ---- Group by depth: split the qualifying wells into depth classes and draw a mean/median per class.
const GROUP_COLORS = ['#2f7fc1','#7a9c3f','#c9a227','#c1652f','#a26bc2','#0f6e63','#c25d8f','#5a8f8c'];
const GROUP_MODE_LABELS = {welldepth:'well depth', dtw:'depth to water', formation:'geologic formation', usgsaq:'USGS principal aquifer', extent:'aquifer extent (overlapping wells counted in each)', extentcombo:'aquifer extent combination', studyarea:'study area', source:'data source', cluster:'hydrograph cluster'};
function groupIsCategorical(){ return ['formation','usgsaq','extent','extentcombo','studyarea','source'].includes(state.group.mode); }
function groupCategoriesOf(s){
  const r = SITES[s];
  switch(state.group.mode){
    case 'formation': return [r[13]>=0 ? FORMATIONS[r[13]] : 'No formation recorded'];
    case 'usgsaq': return [r[12]>=0 ? AQUIFERS[r[12]] : 'No USGS aquifer recorded'];
    case 'extent': return r[15].length ? r[15].map(i=>AQUIFER_EXTENT_NAMES[i].replace(/_/g,' ')) : ['Outside mapped extents'];
    case 'extentcombo': return r[15].length ? [r[15].map(i=>AQUIFER_EXTENT_NAMES[i].replace(/_/g,' ')).sort().join(' + ')] : ['Outside mapped extents'];
    case 'studyarea': return (r[16]&&r[16].length) ? r[16].map(i=>STUDY_AREA_NAMES[i]) : ['Outside study areas'];
    case 'source': return [r[3]>=0 ? SOURCES[r[3]] : 'Unknown source'];
  }
  return [];
}
function groupValueOf(s){
  if(state.group.mode === 'welldepth') return SITES[s][4];          // construction depth, ft (may be null)
  const v = siteOwnMean[s];                                          // mean depth-to-water, ft (season-aware)
  return isNaN(v) ? null : v;
}
function quantile(sorted, q){
  const pos = (sorted.length-1)*q, lo = Math.floor(pos), hi = Math.ceil(pos);
  return sorted[lo] + (sorted[hi]-sorted[lo])*(pos-lo);
}
function groupSeries(wells, xvals){
  const c = otCompose(wells.map(pw=>pw.cmap), xvals, state.otp.method, state.otp.minN);
  return {meanSeries:c.mean, medianSeries:c.med};
}
function computeGroups(result){
  const g = state.group;
  const {xvals, perWell} = result;
  window._lastClusterOf = null;
  if(g.mode === 'cluster'){
    const cl = otClusterize(perWell, xvals, g.n, 60, state.otp.minN);
    if(!cl) return {groups:[], unknown:perWell.length, breaks:[], cluster:true, fail:true};
    const groups = [], of = new Map();
    for(let c=0;c<cl.k;c++){
      const mem = cl.members.filter((_,i)=>cl.labels[i]===c);
      if(!mem.length) continue;
      mem.forEach(pw=>of.set(pw.site, c+1));
      const sl = OT.median(mem.map(pw=>pw.w.slope).filter(isFinite));
      groups.push({label:`Cluster ${c+1} (${mem.length}, ${sl>=0?'+':''}${sl.toFixed(2)} ft/yr)`, color:GROUP_COLORS[c % GROUP_COLORS.length], n:mem.length, ...groupSeries(mem, xvals)});
    }
    window._lastClusterOf = of;
    return {groups, unknown:perWell.length - cl.members.length, breaks:[], cluster:true, cl};
  }
  if(groupIsCategorical()){
    const by = new Map();
    perWell.forEach(pw=> groupCategoriesOf(pw.site).forEach(c=>{ if(!by.has(c)) by.set(c, []); by.get(c).push(pw); }));
    const ranked = [...by.entries()].sort((a,b)=>b[1].length-a[1].length || a[0].localeCompare(b[0]));
    const keep = ranked.slice(0, g.n), rest = ranked.slice(g.n);
    const groups = keep.map(([name,wells],i)=>({label:`${name} (${wells.length})`, color:GROUP_COLORS[i % GROUP_COLORS.length], n:wells.length, ...groupSeries(wells, xvals)}));
    if(rest.length){
      const seen = new Set(), union = [];
      rest.forEach(([,wells])=>wells.forEach(pw=>{ if(!seen.has(pw.site)){ seen.add(pw.site); union.push(pw); } }));
      groups.push({label:`All other (${union.length})`, color:'#9aa39a', n:union.length, ...groupSeries(union, xvals)});
    }
    return {groups, unknown:0, breaks:[], categorical:true, total:ranked.length};
  }
  const known = perWell.map(pw=>({pw, v:groupValueOf(pw.site)}));
  const withV = known.filter(k=>k.v!=null);
  const unknown = known.length - withV.length;
  if(!withV.length) return {groups:[], unknown, breaks:[]};
  let breaks;
  if(g.breaks && g.breaks.length){
    breaks = g.breaks.slice().sort((a,b)=>a-b);
  } else {
    const sorted = withV.map(k=>k.v).sort((a,b)=>a-b);
    breaks = [];
    for(let i=1;i<g.n;i++) breaks.push(Math.round(quantile(sorted, i/g.n)));
    breaks = breaks.filter((b,i)=> i===0 || b>breaks[i-1]); // collapse duplicate cut points
  }
  const nG = breaks.length + 1;
  const buckets = Array.from({length:nG}, ()=>[]);
  withV.forEach(k=>{ let gi = 0; while(gi < breaks.length && k.v >= breaks[gi]) gi++; buckets[gi].push(k.pw); });
  const fmt = n => n.toLocaleString();
  const names = Array.from({length:nG}, (_,i)=> i===0 ? `< ${fmt(breaks[0])} ft` : (i===nG-1 ? `≥ ${fmt(breaks[nG-2])} ft` : `${fmt(breaks[i-1])}–${fmt(breaks[i])} ft`));
  const groups = [];
  buckets.forEach((wells,i)=>{
    if(!wells.length) return;
    groups.push({label:`${names[i]} (${wells.length})`, color:GROUP_COLORS[i % GROUP_COLORS.length], n:wells.length, ...groupSeries(wells, xvals)});
  });
  return {groups, unknown, breaks};
}
function SPAGHETTI_CAP(){
  const v = parseInt(document.getElementById('spaghetti-cap').value);
  return isNaN(v) ? 500 : Math.min(50000, Math.max(10, v));
}
// ---- the composite (cached: renderChart runs on every theme/legend/UI change) ----------------------
const otSetIds = new WeakMap(); let otSetSeq = 0;
let otCache = {key:null, val:null};
let otLastDiag = null;   // why no composite could be drawn (for the empty-chart message)
function otKey(){
  let id = state.activeSet && state.activeSet._key;
  if(id == null){ id = otSetIds.get(state.activeSet); if(id == null){ id = 'o' + (++otSetSeq); otSetIds.set(state.activeSet, id); } }
  return [id, otDataVer, JSON.stringify(state.otp), state.season.monthStart, state.season.monthEnd, state.waterYear,
    state.despike.enabled, state.despike.threshold, state.yearWindow.min, state.yearWindow.max, state.valueMode,
    state.showBand ? 1 : 0, [...state.excludedSites].sort((a,b)=>a-b).join(',')].join('|');
}
function computeComposite(){
  const pool = candidatePoolForSchedule();
  if(!pool.length){ otLastDiag = null; return null; }
  const key = otKey();
  if(otCache.key === key) return otCache.val;
  const val = computeCompositeFresh(pool);
  otCache = {key, val};
  return val;
}
function computeCompositeFresh(pool){
  const o = state.otp;
  const cand = state.valueMode === 'elevation' ? pool.filter(s => hasElevation(s)) : pool;
  let spikeDropped = 0, tooShort = 0;
  const wells = [];
  for(const s of cand){ const w = otWell(s); spikeDropped += w.dropped; if(w.ok) wells.push(w); else tooShort++; }
  otLastDiag = {pool:pool.length, cand:cand.length, tooShort, ok:wells.length, maxN:0};
  if(!wells.length) return null;
  const algoQualifying = wells.map(w=>w.site);
  let used = wells.filter(w=>!state.excludedSites.has(w.site));
  // fixed well set: wells measured within 2 years of both ends of the period and in at least o.fixed % of its years
  let fixedInfo = null;
  if(o.fixed > 0 && used.length){
    const cnt = new Map(); used.forEach(w => w.years.forEach(y => cnt.set(y, (cnt.get(y)||0) + 1)));
    const ys = [...cnt.keys()].filter(y => cnt.get(y) >= o.minN).sort((a,b)=>a-b);
    const passes = (w, a, b) => { if(w.years[0] > a + 2 || w.years[w.years.length-1] < b - 2) return false; const need = Math.ceil((b - a + 1) * o.fixed / 100); let k = 0, s0 = false, s1 = false;
      for(const y of w.years){ if(y >= a && y <= b){ k++; if(y <= a + 2) s0 = true; if(y >= b - 2) s1 = true; } } return s0 && s1 && k >= need; };
    let wy0 = state.yearWindow.min, wy1 = state.yearWindow.max, auto = false;
    if(wy0 == null && wy1 == null && ys.length > 1){
      // no period set: use the longest period that at least max(minN, 10) wells cover this well (ties: more wells)
      const target = Math.max(o.minN, 10); let best = null;
      for(let i=0;i<ys.length;i++) for(let j=ys.length-1;j>i;j--){
        const a = ys[i], b = ys[j]; if(best && b - a < best.b - best.a) break;
        let c = 0; for(const w of used) if(passes(w, a, b)) c++;
        if(c >= target && (!best || b - a > best.b - best.a || (b - a === best.b - best.a && c > best.c))){ best = {a, b, c}; break; }
      }
      if(best){ wy0 = best.a; wy1 = best.b; auto = true; }
    }
    if(wy0 == null) wy0 = ys[0]; if(wy1 == null) wy1 = ys[ys.length-1];
    if(wy0 != null && wy1 != null && wy1 > wy0){
      const need = Math.ceil((wy1 - wy0 + 1) * o.fixed / 100);
      const kept = used.filter(w => passes(w, wy0, wy1));
      fixedInfo = {wy0, wy1, pct:o.fixed, need, kept:kept.length, dropped:used.length - kept.length, auto};
      used = kept;
    }
  }
  const base = {algoQualifying, poolSize:pool.length, tooShort, spikeDropped, method:o.method, prov:null, scheduleMode:'years', fixedInfo};
  otLastDiag.fixedInfo = fixedInfo;
  if(!used.length) return Object.assign(base, {labels:[], xvals:[], qualifying:[], perWell:[], wells:[], meanSeries:[], medianSeries:[], minSeries:[], maxSeries:[], nSeries:[], scheduleUnits:[], despikeRemoved:0});
  let y0 = Infinity, y1 = -Infinity;
  used.forEach(w=>{ if(w.years[0] < y0) y0 = w.years[0]; if(w.years[w.years.length-1] > y1) y1 = w.years[w.years.length-1]; });
  let years = []; for(let y=y0; y<=y1; y++) years.push(y);
  const maps = used.map(otMapOf);
  let comp = otCompose(maps, years, o.method, o.minN);
  otLastDiag.maxN = Math.max(0, ...comp.n);
  let a = 0, b = years.length-1;
  while(a <= b && comp.med[a] == null) a++;
  while(b >= a && comp.med[b] == null) b--;
  if(a > b) return null;   // no year reaches the minimum number of wells
  years = years.slice(a, b+1);
  const unitsInfo = comp.unitsInfo || null;
  if(unitsInfo && unitsInfo.pending) ensureSiteH10().then(() => { otCache.key = null; renderChart(); });
  comp = {med:comp.med.slice(a,b+1), mean:comp.mean.slice(a,b+1), n:comp.n.slice(a,b+1), anchor: comp.anchor ? comp.anchor.slice(a,b+1) : null};
  const band = state.showBand ? otBootBand(maps, years, o.method, o.minN, o.boot, 3) : null;
  // individual-well lines: the standardized values; for chain mode each well's own feet, shifted so it
  // starts on the composite median at its first plotted year
  const perWell = used.map((w,idx)=>{
    const m = maps[idx];
    let values = years.map(y=> m.has(y) ? m.get(y) : null);
    if(otFeet(o.method)){
      const i0 = values.findIndex((v,i)=> v != null && comp.med[i] != null);
      const off = i0 >= 0 ? comp.med[i0] - values[i0] : null;
      values = values.map(v=> v == null || off == null ? null : v + off);
    }
    return {site:w.site, w, cmap:m, values, src:years.map(()=>null)};
  });
  // composition strip: how the wells measured each year differ from the whole set (own typical level, location)
  let composition = null;
  try{
    const dm = used.map(w=>w.mapDisp);
    const fe = (o.method === 'fe' && !o.cellKm) ? null : otFixedEffects(dm, years, o.minN, 0);
    const eff = fe ? fe.eff : otFixedEffects(dm, years, o.minN, 0).eff;
    const fin = [...eff].filter(isFinite), abar = fin.reduce((a,b)=>a+b,0) / Math.max(1, fin.length);
    let cx = 0, cy = 0, cn = 0; dm.forEach(m => { if(isFinite(m._x)){ cx += m._x; cy += m._y; cn++; } }); cx /= cn || 1; cy /= cn || 1;
    const lvl = [], dist = [];
    years.forEach((y,i) => {
      if(comp.med[i] == null){ lvl.push(null); dist.push(null); return; }
      let s = 0, k = 0, x = 0, yy = 0, kx = 0;
      dm.forEach((m,w) => { if(!m.has(y)) return; if(isFinite(eff[w])){ s += eff[w]; k++; } if(isFinite(m._x)){ x += m._x; yy += m._y; kx++; } });
      lvl.push(k ? s/k - abar : null); dist.push(kx ? Math.hypot(x/kx - cx, yy/kx - cy) : null);
    });
    // sustained move of the measured wells' centre: 10-year rolling median of the distance, relative to the RMS
    // distance of all wells from their centre (how spread out the wells are)
    let r2 = 0, rn = 0; dm.forEach(m => { if(isFinite(m._x)){ r2 += (m._x-cx)**2 + (m._y-cy)**2; rn++; } });
    const rad = Math.sqrt(r2 / Math.max(1, rn));
    const pts = years.map((y,i) => [y, dist[i]]).filter(p => p[1] != null);
    let worst = null;
    for(const [y] of pts){ const win = pts.filter(p => p[0] >= y - 4 && p[0] <= y + 5).map(p => p[1]); if(win.length < 4) continue;
      const md = OT.median(win); if(!worst || md > worst.km) worst = {km: md, from: Math.max(pts[0][0], y - 4), to: Math.min(pts[pts.length-1][0], y + 5)}; }
    const shift = worst && rad > 0 ? Object.assign(worst, {rad, ratio: worst.km / rad}) : null;
    // does it matter? the wells measured in those years must also behave differently: compare their own long-term
    // trends (Theil-Sen, ft/yr) with the trend of all wells, over years with at least OT_THIN wells
    const slAll = used.map(w => w.slope).filter(isFinite), sAll = slAll.length ? OT.median(slAll) : 0;
    const spts = [];
    years.forEach((y,i) => { if(comp.med[i] == null) return; const a = []; used.forEach((w,k) => { if(dm[k].has(y) && isFinite(w.slope)) a.push(w.slope); }); if(a.length >= OT_THIN) spts.push([y, OT.median(a) - sAll, dist[i]]); });
    let tw = null;
    for(const [y] of spts){ const win = spts.filter(p => p[0] >= y - 4 && p[0] <= y + 5); if(win.length < 4) continue;
      const d = OT.median(win.map(p => p[1])), km = OT.median(win.map(p => p[2]));
      if(!tw || Math.abs(d) > Math.abs(tw.dslope)) tw = {dslope: d, km, from: Math.max(spts[0][0], y - 4), to: Math.min(spts[spts.length-1][0], y + 5)}; }
    const warn = !!(tw && rad > 0 && tw.km / rad > 0.5 && Math.abs(tw.dslope) >= Math.max(0.3, 0.5 * Math.abs(sAll)));
    composition = {lvl, dist, shift: warn ? Object.assign({}, tw, {rad, sAll}) : shift, warn, diag: {shift, tw, rad, sAll}};
    window._lastCompositionDiag = composition.diag;
  }catch(e){ console.warn('composition strip', e); }
  const ok = years.map((y,i)=>[y, comp.med[i]]).filter(p=>p[1] != null);
  const compTrend = ok.length > 3 ? Object.assign(OT.theilSen(ok.map(p=>p[0]), ok.map(p=>p[1])), {p:OT.mannKendall(ok.map(p=>p[1]), ok.map(p=>p[0])).p, n:ok.length}) : null;
  const sl = used.map(w=>w.slope).filter(isFinite);
  const slopeStats = sl.length ? {median:OT.median(sl), ci:OT.bootMedianCI(sl, Math.max(50, Math.min(400, Math.floor(2e6/sl.length))), 5), falling:sl.filter(x=>x<0).length, n:sl.length, sig:used.filter(w=>w.p < .05).length} : null;
  return Object.assign(base, {
    labels: years.map(String), xvals: years, qualifying: used.map(w=>w.site), perWell, wells: used,
    meanSeries: comp.mean, medianSeries: comp.med, nSeries: comp.n, anchorSeries: comp.anchor,
    minSeries: band ? band.lo : years.map(()=>null), maxSeries: band ? band.hi : years.map(()=>null), band,
    scheduleUnits: years, compTrend, slopeStats, composition, unitsInfo,
    despikeRemoved: used.reduce((acc,w)=>acc+flagCountForSite(w.site),0)
  });
}

function handleChartWellClick(siteIdx){
  state.chartHighlightSite = (state.chartHighlightSite === siteIdx) ? null : siteIdx;
  if(state.chartHighlightSite != null){
    const rec = SITES[siteIdx];
    if(rec[1]!=null && rec[2]!=null){
      map.flyTo([rec[2], rec[1]], Math.max(map.getZoom(), 13), {duration:0.6});
      const m = markers[siteIdx];
      if(m) setTimeout(()=>{ try{ showWellPopup(siteIdx, m); }catch(e){} }, 650);
    }
  } else { try{ map.closePopup(); }catch(e){} }
  renderChart();
}
function updateExplainPanel(result, set, allExcluded){
  const el = document.getElementById('explain-text');
  if(!el) return;
  const parts = [], o = state.otp;
  const n = set ? set.size : 0;

  // 1. What's selected
  if(state.areaSelection){
    parts.push(`You've selected ${state.areaSelection.label || 'an area'}, which contains ${n.toLocaleString()} well(s) after your current filters.`);
  } else if(state.clickSelectedSites.size){
    parts.push(`You've manually picked ${state.clickSelectedSites.size} well(s) on the map (no area drawn).`);
  } else if(n > 0){
    parts.push(`No area is selected, so this reflects all ${n.toLocaleString()} wells statewide that pass your current filters — draw a polygon or pick a county/aquifer/HUC-8 to narrow it down.`);
  } else {
    parts.push(`Nothing is selected yet. Draw a polygon, pick an area from the Area tab, or click wells on the map to get started.`);
  }

  // 2. Season / window
  if(!seasonIsFullYear()){
    const monthName = m => ['','Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'][m];
    parts.push(`Only readings from ${monthName(state.season.monthStart)}–${monthName(state.season.monthEnd)} count toward each year, so this is a seasonal slice, not the full-year picture.`);
  }
  if(state.yearWindow.min!=null || state.yearWindow.max!=null){
    parts.push(`A year window is set (${state.yearWindow.min!=null?state.yearWindow.min:'earliest'}–${state.yearWindow.max!=null?state.yearWindow.max:'latest'}): readings outside it are ignored, and wells with no reading inside it are left out entirely.`);
  }
  if(state.waterYear) parts.push(`Years are water years (Oct 1–Sep 30, named for the year they end in).`);

  // 3. Method
  parts.push(`Method (Over the Top): each well gets one value per year (${o.annual==='median' ? 'the median of its monthly values' : 'the reading-weighted mean'}), years that jump more than ${o.spike} ft/yr from both neighbours are dropped${o.spike ? '' : ' (spike filter off)'}, and a well needs at least ${o.minYears} years of data spanning at least ${o.minSpan} years. ` +
    (o.method === 'units'
      ? `The composite is built from areas: within each HUC-10 the wells are matched against themselves, then the HUC-10 series are matched and averaged by area, so each part of the area counts by its size, not its number of wells (feet of change since the first plotted year).` + (result && result.unitsInfo && result.unitsInfo.units ? ` ${result.unitsInfo.huc10} HUC-10s had qualifying wells; ${result.unitsInfo.pooled} with short records were pooled into ${result.unitsInfo.pooledInto} HUC-8 group(s), giving ${result.unitsInfo.units} units.` : (result && result.unitsInfo && result.unitsInfo.pending ? ' (HUC-10 boundaries are still loading, so matched wells is shown for now.)' : ''))
      : o.method === 'fe'
      ? `The composite compares every well only with itself: like a home price index following the same houses when they resell, so wells joining or leaving the record don't shift the line by themselves (feet of change since the first plotted year).`
      : o.method === 'chain'
      ? `The composite is a chain of changes in feet, starting at 0: the chain starts at the best-measured year and each year is linked to the already-linked year that shares the most wells (earlier or later), and its step is the median change of the wells measured in both years.`
      : `Each well is then compared with its own history (${o.method === 'ns' ? 'normal scores: its years are ranked' : 'z-scores: distance from its own average'}), so deep and shallow wells count equally, and each year shows the middle well (up = more water).`) +
    ` A year is drawn only if at least ${o.minN} wells have a value in it; a well counts in every year it was measured, and nothing is shifted between years or interpolated.`);
  if(result && result.composition && result.composition.warn){ const S = result.composition.shift; parts.push(`Warning: where the measured wells are changes over the record (around ${S.from}–${S.to} their centre is about ${S.km.toFixed(0)} km from the centre of all wells, and their own trends differ from the rest by about ${Math.abs(S.dslope).toFixed(1)} ft/yr). No composite can correct for that; compare with the kriged basin average or split the area.`); }
  if(o.cellKm) parts.push(`Area weighting is on: each year, wells in the same ${o.cellKm} km grid cell share one vote, so clusters of wells don't outweigh the rest of the area.`);
  if(result && result.fixedInfo){ const f = result.fixedInfo; parts.push(`Fixed well set: only wells measured within 2 years of ${f.wy0} and of ${f.wy1} and in at least ${f.pct}% of the years between (${f.need}+ years) are used: ${f.kept.toLocaleString()} wells kept, ${f.dropped.toLocaleString()} left out.` + (f.auto ? ` ${f.wy0}–${f.wy1} is the longest period that at least ${Math.max(o.minN,10)} wells cover this well; set the period slider to choose another.` : '')); }
  else if(o.fixed && !result && otLastDiag && otLastDiag.fixedInfo) parts.push(`Fixed well set: no well was measured near both ${otLastDiag.fixedInfo.wy0} and ${otLastDiag.fixedInfo.wy1} and in ${otLastDiag.fixedInfo.pct}% of the years between. Narrow the period with the slider or lower the share.`);
  if(state.group.mode !== 'off') parts.push(state.group.mode === 'cluster'
    ? `The wells are clustered by hydrograph shape (k-means on each well's z-scores, ${state.group.n} clusters); each cluster gets its own median and mean line using the method above.`
    : `The wells are split into groups by ${GROUP_MODE_LABELS[state.group.mode]}, each with its own median and mean line, so unlike wells aren't combined.`);
  if(!state.despike.enabled) parts.push(`Automatic bad-reading removal is turned off, so isolated data-entry errors (if any) are still included.`);

  // 4. Result
  if(!result){
    const d = otLastDiag;
    if(d && !d.ok) parts.push(`No composite: none of the ${d.cand.toLocaleString()} wells has ${o.minYears}+ years of data over a ${o.minSpan}+ year span. Lower those rules or widen the period.`);
    else if(d) parts.push(`No composite: ${d.ok.toLocaleString()} wells pass the record rules, but no year has ${o.minN} of them measured (the most in any year is ${d.maxN}). Lower "Min. wells per year" or select more wells.`);
    else parts.push(`No composite line could be built with the current settings.`);
  } else {
    const {qualifying, algoQualifying, labels, medianSeries, poolSize, despikeRemoved} = result;
    if(allExcluded){
      parts.push(`${algoQualifying.length} well(s) pass the rules, but you've manually excluded all of them from the chart.`);
    } else {
      const drawn = medianSeries.filter(v=>v!=null).length;
      parts.push(`${qualifying.length.toLocaleString()} of the ${poolSize.toLocaleString()} selected well(s) pass the record rules (${result.tooShort.toLocaleString()} too short); ${drawn} year(s) from ${labels[0]} to ${labels[labels.length-1]} have at least ${o.minN} wells` + (drawn < labels.length ? `, and ${labels.length - drawn} year(s) in between are left empty` : '') + `. The bars show how many wells are in each year; years with fewer than ${OT_THIN} wells have hollow markers and deserve caution.`);
      if(result.spikeDropped) parts.push(`${result.spikeDropped} annual value(s) were dropped by the spike filter.`);
      if(despikeRemoved > 0) parts.push(`${despikeRemoved} likely bad reading(s) were excluded as data-entry errors.`);
      const u = otUnits();
      if(result.compTrend) parts.push(`Trend of the composite median: ${result.compTrend.slope>=0?'+':''}${result.compTrend.slope.toFixed(3)} ${u}/yr (Theil–Sen; Mann–Kendall p = ${result.compTrend.p.toFixed(3)}, optimistic because annual values are autocorrelated)` + (o.method === 'chain' ? (state.valueMode === 'depth' ? ` — positive means depth to water is increasing (water table falling).` : ` — positive means the water surface is rising.`) : ` — positive means water levels are rising.`));
      const ss = result.slopeStats;
      if(ss) parts.push(`Per well: median Theil–Sen slope ${ss.median>=0?'+':''}${ss.median.toFixed(2)} ft/yr of water level (95% CI ${ss.ci[0].toFixed(2)} to ${ss.ci[1].toFixed(2)}; negative = falling), ${Math.round(100*ss.falling/ss.n)}% of wells falling, ${ss.sig} with a significant trend (p < 0.05).`);
      if(result.band){
        if(!result.band.B) parts.push(`The bootstrap band is skipped for this many wells (it would be very narrow); select fewer wells to see it.`);
        else parts.push(`The shaded band is the 95% bootstrap range of the median (${result.band.B} resamples of the wells${result.band.B < result.band.asked ? `, reduced from ${result.band.asked} to keep a large selection responsive` : ''}). A wide band means the wells disagree or few wells are present.`);
      }
      if(seasonIsFullYear() && !state.seasonCompare.enabled) parts.push(`Season: all months are combined. Irrigation-season lows can differ from winter levels by more than the year-to-year change, so restricting every year to the same months (for example Nov–Feb) makes the comparison more reliable.`);
      if(state.normalize) parts.push(`"Normalize per well" only changes the Overview plot; the composite always uses the method above.`);
      if(qualifying.length < 10) parts.push(`Only a handful of wells qualify here, so treat this composite as suggestive rather than a robust regional signal.`);
    }
  }
  el.textContent = parts.join(' ');
}

// ---- Overview: every selected well on its own, no shared-year matching -----------------------
function overviewSeries(s){
  const pts = getYearSeries(s).map(p=>({x:p.year, y:toDisplay(s, p.avg)})).filter(p=>p.y!=null);
  if(!pts.length) return null;
  if(useUsgsNorm()){ const v = usgsNormalize(pts.map(p=>p.y)); pts.forEach((p,i)=>{ p.y = v[i]; }); }
  else if(state.normalize){ const b = siteOwnMeanDisplay(s); if(!isNaN(b)) pts.forEach(p=>{ p.y -= b; }); }
  return pts;
}
function renderAllWells(set){
  const empty = document.getElementById('hydrograph-empty'), canvas = document.getElementById('hydrograph-canvas');
  document.getElementById('drawer-sub').textContent = `${set.size.toLocaleString()} wells selected · overview of every well`;
  document.getElementById('hydro-sub').textContent = 'Each line is one well, with one value per year. No composite is built in this view.';
  const all = [];
  set.forEach(s=>{ const pts = overviewSeries(s); if(pts) all.push({site:s, pts}); });
  const noData = set.size - all.length;
  window._lastComposite = null; window._lastSeasonOverlays = null; window._lastGroups = null;
  const statIds = ['stat-nqual','stat-npoints','stat-meanchg','stat-medchg'];
  if(!all.length){
    empty.style.display = 'flex'; canvas.style.display = 'none';
    empty.querySelector('b').textContent = 'None of the selected wells have data under the current settings';
    empty.querySelector('span').textContent = 'Check the period shown, season, bad-reading removal or elevation mode — they can remove every reading.';
    const b = document.getElementById('btn-show-all-wells'); if(b) b.style.display = 'none';
    if(chart){ chart.destroy(); chart = null; }
    statIds.forEach(id=>document.getElementById(id).textContent='–');
    window._lastOverview = null; state.qualifyingSites = new Set(); restyleMarkers();
    const el = document.getElementById('explain-text'); if(el) el.textContent = `${set.size} well(s) are selected but none has any readings under the current period, season and elevation settings.`;
    return;
  }
  empty.style.display = 'none'; canvas.style.display = 'block';
  all.sort((a,b)=>b.pts.length - a.pts.length);
  const shown = all.slice(0, SPAGHETTI_CAP());   // longest records first, capped so a statewide selection cannot freeze the page
  window._lastOverview = shown;
  state.qualifyingSites = new Set(shown.map(w=>w.site)); restyleMarkers();
  const muted = getComputedStyle(document.body).getPropertyValue('--muted').trim();
  const palette = ['#c1652f','#2f7fc1','#7a9c3f','#a26bc2','#c9a227','#6b7fd4','#c25d8f','#5a8f8c','#b5533c','#3f8f7a','#8a6bb0','#c98f3e'];
  const dashes = [[], [5,3], [1,2], [7,2,1,2]];
  const datasets = shown.map((w,i)=>({
    label:SITES[w.site][0], _site:w.site, data:w.pts,
    borderColor: w.site===state.chartHighlightSite ? '#e0455c' : hexA(palette[i % palette.length], shown.length>60 ? 0.55 : 0.85), backgroundColor: w.site===state.chartHighlightSite ? '#e0455c' : hexA(palette[i % palette.length], 0.85),
    order: w.site===state.chartHighlightSite ? 0 : 1,
    borderWidth: w.site===state.chartHighlightSite ? 3.5 : (shown.length>60 ? 1 : 1.5), borderDash: shown.length>60 ? [] : dashes[Math.floor(i/palette.length) % dashes.length],
    pointRadius: w.pts.length < 3 ? 3.5 : (shown.length>600 ? 1 : 1.8), pointHoverRadius:5, spanGaps:true, tension:0
  }));
  const revAxis = state.valueMode === 'depth' && !useUsgsNorm();
  if(chart){ chart.destroy(); chart = null; }
  chart = new Chart(canvas.getContext('2d'), {
    type:'line', data:{datasets},
    options:{
      responsive:true, maintainAspectRatio:false, animation:false, parsing:false,
      interaction:{mode:'nearest', intersect:false},
      onClick:(e, els)=>{ if(els && els.length){ const ds = chart.data.datasets[els[0].datasetIndex]; if(ds && ds._site!=null) handleChartWellClick(ds._site); } },
      plugins:{
        legend:{display:false},
        tooltip:{callbacks:{title:items=>items.map(i=>i.dataset.label), label:c=>`${Math.round(c.parsed.x)}: ${c.parsed.y.toFixed(1)}${useUsgsNorm()?' %':' ft'}`}}
      },
      scales:{
        x:{type:'linear', ticks:{color:muted, callback:v=>Number.isInteger(v)?String(v):''}, grid:{color:'rgba(125,136,115,.2)'}, title:{display:true, text:'Year', color:muted}},
        y:{reverse:revAxis, ticks:{color:muted}, grid:{color:'rgba(125,136,115,.2)'}, title:{display:true, text:wrapAxisTitle(yAxisTitle(), canvas.clientHeight - 60), color:muted}}
      }
    }
  });
  renderKey('key-hydro', [{kind: 'line', color: '#7d8873', width: 1.5, label: 'Each line is one well (colors only separate them)'}]);
  document.getElementById('stat-nqual').textContent = shown.length.toLocaleString() + ' plotted';
  document.getElementById('stat-npoints').textContent = shown.reduce((a,w)=>a+w.pts.length,0).toLocaleString() + ' yr values';
  document.getElementById('stat-meanchg').textContent = '–'; document.getElementById('stat-medchg').textContent = '–';
  const note = document.getElementById('spaghetti-note');
  if(note){
    const over = all.length - shown.length;
    note.textContent = over>0 ? `Overview shows the ${shown.length} wells with the longest records; ${over} more are hidden by the "Max. wells to draw" limit — raise it or narrow the area.` : '';
    note.style.display = over>0 ? 'block' : 'none';
  }
  const el = document.getElementById('explain-text');
  if(el) el.textContent = `Overview mode: each of the ${shown.length} wells is drawn on its own with one value per year that has readings — no shared-year matching, no composite mean/median. ${noData ? noData+' selected well(s) have no readings under the current settings and are not shown. ' : ''}Click a line to highlight that well on the map and open its card (the card has a \"Plot this well & export\" button for its own hydrograph with CSV / GeoJSON / image export). Turn off "Overview" to return to the composite.`;
}
// ---- precipitation (RCC-ACIS) ----
const ACIS_URL = 'https://data.rcc-acis.org/MultiStnData';
// ---- precipitation stations on the map ----
const stnView = {list: null, loading: false, layer: L.layerGroup(), renderer: null, used: new Set(), picks: new Map(), chart: null};
const stnKeyOf = s => s.sids[0];
const stnCoco = s => s.sids.some(x => / 10$/.test(x));
const stnSpan = s => { const r = s.valid_daterange && s.valid_daterange[0]; return r && r[0] ? (Date.parse(r[1]) - Date.parse(r[0])) / 3.156e10 : 0; };
function stnStyle(s){
  const K = chartInk(), key = stnKeyOf(s), long = stnSpan(s) >= 5, on = stnView.picks.has(key) || stnView.used.has(key);
  return {radius: on ? 6 : long ? 3.5 : 2.5, color: on ? '#16324f' : K.wet, weight: on ? 2.5 : 1, fillColor: long ? K.wet : '#ffffff', fillOpacity: long ? .9 : .7};
}
function stnRestyle(){ if(!stnView.list) return; stnView.list.forEach(s => { if(s._m){ s._m.setStyle(stnStyle(s)); if(stnView.picks.has(stnKeyOf(s)) || stnView.used.has(stnKeyOf(s))) s._m.bringToFront(); } }); stnKey(); }
function stnKey(){
  const K = chartInk();
  const b = document.getElementById('stn-key'); b.style.display = document.getElementById('layer-stations').checked ? 'flex' : 'none';
  if(!stnView.list){ b.textContent = stnView.loading ? 'Loading stations…' : stnView.failed ? 'Could not load the station list.' : ''; return; }
  renderKey('stn-key', [
    {kind: 'dot', color: K.wet, label: 'Record spans 5+ years'},
    {kind: 'hollow', color: K.wet, label: 'Shorter record'},
    {kind: 'hollow', color: '#16324f', label: stnView.picks.size ? 'Picked or in use' : 'In use by the precipitation chart'}]);
}
function stnStatus(msg, retry){
  let el = document.getElementById('stn-status');
  if(!msg){ if(el) el.remove(); return; }
  if(!el){ el = document.createElement('div'); el.id = 'stn-status'; document.getElementById('mapwrap').appendChild(el); }
  el.textContent = msg;
  if(retry){ const b = document.createElement('button'); b.type = 'button'; b.textContent = 'Try again'; b.addEventListener('click', () => { stnView.failed = false; stnLoad(); }); el.appendChild(b); }
}
// the stored list first, because it draws at once and works however the page is opened; then the live service
function stnFromFile(){
  return new Promise((resolve, reject) => {
    const meta = document.querySelector('meta[name="stations"]'); if(!meta) return reject(new Error('no stored list'));
    const s = document.createElement('script'); s.src = meta.content;
    s.onload = () => { try{ resolve(loadGz(STATIONS_B64)); }catch(e){ reject(e); } }; s.onerror = () => reject(new Error('stored list missing'));
    document.head.appendChild(s);
  });
}
async function stnFromLive(){
  let err;
  for(let tries = 0; tries < 3; tries++){
    try{
      const r = await fetch('https://data.rcc-acis.org/StnMeta', {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({bbox: '-109.5,30.9,-102.5,37.4', meta: 'name,sids,ll,elev,valid_daterange', elems: 'pcpn'})});
      if(!r.ok) throw new Error('ACIS HTTP ' + r.status);
      const j = await r.json(); if(j.error) throw new Error(j.error);
      return j.meta || [];
    }catch(e){ err = e; await new Promise(res => setTimeout(res, 1500 * (tries + 1))); }
  }
  throw err;
}
async function stnLoad(){
  if(stnView.list || stnView.loading) return;
  stnView.loading = true; stnKey(); stnStatus('Loading precipitation stations…');
  try{
    let meta; try{ meta = await stnFromFile(); }catch(e){ meta = await stnFromLive(); }
    stnView.list = meta.filter(s => s.ll && s.sids && s.sids.length);
    stnView.list.forEach(s => {
      s._m = L.circleMarker([s.ll[1], s.ll[0]], Object.assign({pane: 'wellsPane'}, stnStyle(s))).bindPopup(() => stnPopup(s), {maxWidth: 340, minWidth: 300});
      s._m.on('popupopen', () => stnChart(s));
      s._m.on('popupclose', () => { if(stnView.chart){ stnView.chart.destroy(); stnView.chart = null; } });
      s._m.addTo(stnView.layer);
    });
    stnStatus('');
  }catch(e){ console.warn('stations', e); stnView.failed = true; stnStatus('Could not load the precipitation stations.', true); }
  stnView.loading = false; stnKey();
}
function stnSetOn(on){
  document.getElementById('layer-stations').checked = on;
  if(on){ stnView.layer.addTo(map); stnLoad(); } else map.removeLayer(stnView.layer);
  document.getElementById('stn-show').textContent = on ? 'Hide stations on map' : 'Show stations on map';
  stnKey();
}
function stnPopup(s){
  const key = stnKeyOf(s), r = s.valid_daterange && s.valid_daterange[0], d = document.createElement('div');
  d.className = 'stn-pop';
  d.innerHTML = `<b>${escHtml(s.name)}</b>
    <div class="stn-meta">${stnCoco(s) ? 'CoCoRaHS volunteer station' : 'NOAA COOP / GHCN station'}${s.elev != null ? ' · ' + Math.round(s.elev).toLocaleString() + ' ft' : ''}<br>Record: ${r && r[0] ? r[0] + ' to ' + r[1] : 'dates not listed'}</div>
    <div class="stn-chart"><canvas></canvas></div><div class="stn-note">Loading yearly totals…</div>`;
  const b = document.createElement('button'); b.className = 'btn'; b.type = 'button'; b.style.cssText = 'width:100%; margin-top:6px;';
  const label = () => { b.textContent = stnView.picks.has(key) ? 'Remove from my stations' : 'Use this station for precipitation'; };
  label();
  b.addEventListener('click', () => { if(stnView.picks.has(key)) stnView.picks.delete(key); else stnView.picks.set(key, s.name); label(); stnPicksChanged(); });
  d.appendChild(b);
  return d;
}
async function stnChart(s){
  const pop = s._m.getPopup().getElement(); if(!pop) return;
  const note = pop.querySelector('.stn-note'), cv = pop.querySelector('canvas');
  try{
    const now = new Date(), r = await fetch(ACIS_URL, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({sids: stnKeyOf(s), sdate: '1895-01', edate: now.getFullYear() + '-' + String(now.getMonth() + 1).padStart(2, '0'), elems: [{name: 'pcpn', interval: 'mly', duration: 'mly', reduce: 'sum', maxmissing: 3}], meta: ['name']})});
    if(!r.ok) throw new Error('ACIS HTTP ' + r.status);
    const j = await r.json(), row = j.data && j.data[0]; if(!row) throw new Error('no data');
    const by = new Map();
    row.data.forEach((v, i) => { const x = v[0]; if(x === 'M' || x == null) return; const y = 1895 + Math.floor(i / 12), a = by.get(y) || {s: 0, n: 0}; a.s += x === 'T' ? 0 : parseFloat(x); a.n++; by.set(y, a); });
    const ys = [...by.keys()].filter(y => by.get(y).n >= 10).sort((a, b) => a - b);
    if(!ys.length){ note.textContent = 'No year has at least 10 months of data, so this station adds nothing to a yearly total.'; cv.parentNode.style.display = 'none'; return; }
    const K = chartInk(), all = []; for(let y = ys[0]; y <= ys[ys.length - 1]; y++) all.push(y);
    const vals = all.map(y => by.has(y) && by.get(y).n >= 10 ? by.get(y).s * 12 / by.get(y).n : null), have = vals.filter(v => v != null), mean = have.reduce((a, b) => a + b, 0) / have.length;
    if(stnView.chart) stnView.chart.destroy();
    stnView.chart = new Chart(cv.getContext('2d'), {type: 'bar', data: {labels: all, datasets: [{data: vals, backgroundColor: vals.map(v => v == null ? 'transparent' : v >= mean ? K.wet : K.dry), borderWidth: 0, categoryPercentage: 1, barPercentage: .85}]},
      options: {responsive: true, maintainAspectRatio: false, animation: false, plugins: {legend: {display: false}, tooltip: {callbacks: {label: c => c.raw == null ? 'too few months' : c.raw.toFixed(1) + ' in'}}}, scales: {x: {grid: {display: false}, ticks: {color: K.muted, maxRotation: 0, autoSkipPadding: 14, font: {size: 10}}}, y: {min: 0, grid: {color: K.border}, ticks: {color: K.muted, maxTicksLimit: 4, font: {size: 10}}, title: {display: true, text: 'in/yr', color: K.muted, font: {size: 10}}}}}});
    note.textContent = `${have.length} year${have.length === 1 ? '' : 's'} with 10+ months, averaging ${mean.toFixed(1)} in. Blue is above this station's average, brown below.` + (have.length < 5 ? ' Too short to be used: the page needs at least 5 such years.' : '');
  }catch(e){ note.textContent = 'Could not load this station\'s record.'; }
}
function stnPicksChanged(){
  const n = stnView.picks.size, sel = document.getElementById('precip-net');
  const o = sel.querySelector('option[value="pick"]'); o.disabled = !n; o.textContent = n ? `Stations I picked on the map (${n})` : 'Stations I picked on the map (none yet)';
  if(n) sel.value = 'pick'; else if(sel.value === 'pick') sel.value = 'prism';
  stnMirror(); stnRestyle(); renderChart();
}
function stnMirror(){
  const a = document.getElementById('precip-net'), b = document.getElementById('precip-net2');
  b.innerHTML = a.innerHTML; b.value = a.value;
}
stnMirror();
// ---- yearly map keys share one small box in the corner of the map ----
const yearKeys = {ctl: null, usdm: '', prism: ''};
function yearKeyRefresh(){
  const html = [yearKeys.usdm, yearKeys.prism].filter(Boolean).join('');
  if(!html){ if(yearKeys.ctl){ map.removeControl(yearKeys.ctl); yearKeys.ctl = null; } return; }
  if(!yearKeys.ctl){ const C = L.control({position: 'bottomright'}); C.onAdd = () => { const d = L.DomUtil.create('div', 'year-key'); L.DomEvent.disableClickPropagation(d); return d; }; C.addTo(map); yearKeys.ctl = C; }
  yearKeys.ctl.getContainer().innerHTML = html;
}
const keyBar = (title, colors, labels, id) => `<div class="year-key-row"><b>${title}</b><div class="yk-bar">${colors.map(c => `<i style="background:${c}"></i>`).join('')}</div><div class="yk-lab">${labels.map(l => `<span>${l}</span>`).join('')}</div>${id ? `<div id="${id}" class="yk-val"></div>` : ''}</div>`;

// ---- Drought Monitor by year, from the stored weekly figures ----
const USDM_MAP_BINS = [50, 100, 200, 300, 400], USDM_MAP_COLORS = ['#f4f1e6', '#FFFF00', '#FCD37F', '#FFAA00', '#E60000', '#730000'];
const usdmMap = {on: false, layer: null, cache: new Map(), renderer: null, seq: 0};
function usdmMapValue(code, year){
  if(!USDM.c[code]) return null;
  const k = code + '|' + (state.waterYear ? 'w' : 'c');
  if(!usdmMap.cache.has(k)) usdmMap.cache.set(k, usdmYearly(usdmWeekly({w: [{fips: code, w: 1}]}).dsci));
  const v = usdmMap.cache.get(k).get(year);
  return v == null ? null : v;
}
async function usdmMapDraw(){
  const my = ++usdmMap.seq, level = document.getElementById('usdmmap-level').value, year = +document.getElementById('usdmmap-year').value, note = document.getElementById('usdmmap-note');
  document.getElementById('usdmmap-yl').textContent = year;
  let feats, codeOf, nameOf;
  if(level === 'county'){ feats = countyFeatures; codeOf = f => String(f.properties.GEOID); nameOf = f => f.properties.NAME + ' County'; }
  else if(level === 'huc8'){ feats = hucFeatures; codeOf = f => String(f.properties.huc8); nameOf = f => f.properties.name; }
  else {
    if(usdmH10.state === 'idle') usdmH10Load();
    if(usdmH10.state === 'loading'){ note.textContent = 'Loading HUC-10 figures…'; return; }
    if(usdmH10.state === 'failed'){ note.textContent = 'The HUC-10 figures could not be loaded. Try county or HUC-8.'; return; }
    const gj = await huc10Load(); if(my !== usdmMap.seq) return;
    feats = gj ? gj.features : []; codeOf = f => String(f.properties.huc10); nameOf = f => f.properties.name;
  }
  if(!feats || !feats.length){ note.textContent = 'Boundaries are still loading.'; return; }
  if(usdmMap.layer){ map.removeLayer(usdmMap.layer); usdmMap.layer = null; }
  usdmMap.renderer = usdmMap.renderer || L.canvas({pane: 'refPane'});
  const colorOf = v => { let i = 0; while(i < USDM_MAP_BINS.length && v >= USDM_MAP_BINS[i]) i++; return USDM_MAP_COLORS[i]; };
  let shown = 0;
  const list = feats.filter(f => { const v = usdmMapValue(codeOf(f), year); if(v == null) return false; shown++; return true; });
  usdmMap.layer = L.geoJSON({type: 'FeatureCollection', features: list}, {pane: 'refPane', renderer: usdmMap.renderer,
    style: f => ({stroke: true, color: '#6b6b5e', weight: .4, fill: true, fillColor: colorOf(usdmMapValue(codeOf(f), year)), fillOpacity: .68}),
    onEachFeature: (f, l) => l.bindTooltip(() => `${escHtml(nameOf(f))}: severity ${Math.round(usdmMapValue(codeOf(f), year))} of 500 in ${year}`, {sticky: true})}).addTo(map);
  const source = level === 'huc10' ? 'Calculated from the weekly maps, New Mexico part only.' : 'Published figures' + (level === 'huc8' ? ', which cover each whole HUC-8, including any part outside New Mexico.' : '.');
  note.textContent = `${shown} ${level === 'county' ? 'counties' : level === 'huc8' ? 'HUC-8s' : 'HUC-10s'}. Yearly average of the weekly severity index, 0 to 500. ${source} Years need at least 40 weeks.`;
  yearKeys.usdm = keyBar(`Drought Monitor severity, ${year}`, USDM_MAP_COLORS, ['0', '100', '200', '300', '400', '500']);
  yearKeyRefresh();
}
function usdmMapSet(on){
  usdmMap.on = on; document.getElementById('usdmmap-ctl').style.display = on ? 'block' : 'none';
  if(on){ usdmMapDraw(); return; }
  usdmMap.seq++; if(usdmMap.layer){ map.removeLayer(usdmMap.layer); usdmMap.layer = null; }
  yearKeys.usdm = ''; yearKeyRefresh();
}
document.getElementById('layer-usdmmap').addEventListener('change', e => usdmMapSet(e.target.checked));
document.getElementById('usdmmap-level').addEventListener('change', () => { if(usdmMap.on) usdmMapDraw(); });
document.getElementById('usdmmap-year').addEventListener('input', () => { if(usdmMap.on) usdmMapDraw(); });

// ---- PRISM by year: the 4 km grid, clipped to New Mexico ----
const PRISM_MAP_BINS = [5, 10, 15, 20, 30, 40], PRISM_MAP_COLORS = ['#f6e8c3', '#dfe8c7', '#b6dcc8', '#7fc4cd', '#4a97c9', '#2b63a8', '#16336e'];
const prismMap = {on: false, img: null, cache: new Map(), mask: null, grid: null, seq: 0};
const prismLastYear = new Date().getFullYear() - 1;
document.getElementById('prism-year').max = prismLastYear; document.getElementById('prism-year').value = 2011;
const mercY = lat => Math.log(Math.tan(Math.PI / 4 + lat * Math.PI / 360));
async function prismMapDraw(){
  const my = ++prismMap.seq, year = +document.getElementById('prism-year').value, note = document.getElementById('prism-note');
  document.getElementById('prism-yl').textContent = year;
  if(!countyFeatures.length){ note.textContent = 'County boundaries are still loading.'; return; }
  try{
    if(!prismMap.cache.has(year)){
      note.textContent = 'Loading…';
      const r = await fetch(PRISM_URL, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify({bbox: '-109.1,31.3,-103,37.05', sdate: String(year), edate: String(year), grid: '21', meta: 'll', elems: [{name: 'pcpn', interval: 'yly', duration: 'yly', reduce: 'sum'}]})});
      if(!r.ok) throw new Error('HTTP ' + r.status);
      const j = await r.json(); if(j.error) throw new Error(j.error);
      prismMap.cache.set(year, j.data[0][1]);
      if(!prismMap.grid) prismMap.grid = {lat: j.meta.lat.map(row => row[0]), lon: j.meta.lon[0]};
    }
    if(my !== prismMap.seq) return;
    const G = prismMap.grid, vals = prismMap.cache.get(year), nr = G.lat.length, nc = G.lon.length;
    if(!prismMap.mask){ countyFeatures.forEach(f => { f._pieces = f._pieces || piecesFromGeom(f.geometry); }); prismMap.mask = G.lat.map(la => G.lon.map(lo => countyFeatures.some(f => pointInPieces(lo, la, f._pieces)))); }
    // resample rows so the image lines up in the map's projection
    const dy = G.lat[1] - G.lat[0], dx = G.lon[1] - G.lon[0], top = G.lat[nr - 1] + dy / 2, bot = G.lat[0] - dy / 2, west = G.lon[0] - dx / 2, east = G.lon[nc - 1] + dx / 2;
    const H = nr * 2, cv = document.createElement('canvas'); cv.width = nc; cv.height = H;
    const c = cv.getContext('2d'), im = c.createImageData(nc, H), hex = PRISM_MAP_COLORS.map(h => [1, 3, 5].map(i => parseInt(h.slice(i, i + 2), 16)));
    const mT = mercY(top), mB = mercY(bot);
    for(let y = 0; y < H; y++){
      const m = mT - (y + .5) / H * (mT - mB), la = (2 * Math.atan(Math.exp(m)) - Math.PI / 2) * 180 / Math.PI, r = Math.min(nr - 1, Math.max(0, Math.round((la - G.lat[0]) / dy)));
      for(let x = 0; x < nc; x++){
        const v = vals[r][x]; if(!prismMap.mask[r][x] || v == null || v <= 0) continue;
        let i = 0; while(i < PRISM_MAP_BINS.length && v >= PRISM_MAP_BINS[i]) i++;
        const o = (y * nc + x) * 4, h = hex[i]; im.data[o] = h[0]; im.data[o + 1] = h[1]; im.data[o + 2] = h[2]; im.data[o + 3] = 185;
      }
    }
    c.putImageData(im, 0, 0);
    if(prismMap.img) map.removeLayer(prismMap.img);
    prismMap.img = L.imageOverlay(cv.toDataURL(), [[bot, west], [top, east]], {pane: 'refPane', interactive: false}).addTo(map);
    prismMap.year = year;
    note.textContent = 'Estimated total for the calendar year, from PRISM through RCC-ACIS. Hover over the map to read a value.';
    yearKeys.prism = keyBar(`PRISM precipitation, ${year} (in)`, PRISM_MAP_COLORS, ['0', '5', '10', '15', '20', '30', '40+'], 'prism-val');
    yearKeyRefresh();
  }catch(e){ if(my === prismMap.seq) note.textContent = 'Could not load PRISM for this year: ' + (e.message || e); }
}
function prismMapSet(on){
  prismMap.on = on; document.getElementById('prism-ctl').style.display = on ? 'block' : 'none';
  if(on){ prismMapDraw(); return; }
  prismMap.seq++; if(prismMap.img){ map.removeLayer(prismMap.img); prismMap.img = null; }
  yearKeys.prism = ''; yearKeyRefresh();
}
document.getElementById('layer-prism').addEventListener('change', e => prismMapSet(e.target.checked));
{ const sl = document.getElementById('prism-year'); let tm = null;
  sl.addEventListener('input', () => { document.getElementById('prism-yl').textContent = sl.value; clearTimeout(tm); tm = setTimeout(() => { if(prismMap.on) prismMapDraw(); }, 250); }); }
map.on('mousemove', e => {
  if(!prismMap.on || !prismMap.grid || !prismMap.img) return;
  const el = document.getElementById('prism-val'); if(!el) return;
  const G = prismMap.grid, r = Math.round((e.latlng.lat - G.lat[0]) / (G.lat[1] - G.lat[0])), x = Math.round((e.latlng.lng - G.lon[0]) / (G.lon[1] - G.lon[0])), row = prismMap.cache.get(prismMap.year);
  const ok = row && r >= 0 && r < G.lat.length && x >= 0 && x < G.lon.length && prismMap.mask[r][x] && row[r][x] > 0;
  el.textContent = ok ? `At the pointer: ${row[r][x].toFixed(1)} in` : '';
});
document.getElementById('precip-net2').addEventListener('change', e => { const a = document.getElementById('precip-net'); a.value = e.target.value; a.dispatchEvent(new Event('change')); });
document.getElementById('precip-net').addEventListener('change', e => { document.getElementById('precip-net2').value = e.target.value; });
document.getElementById('layer-stations').addEventListener('change', e => stnSetOn(e.target.checked));
document.getElementById('stn-show').addEventListener('click', () => stnSetOn(!document.getElementById('layer-stations').checked));
stnSetOn(document.getElementById('layer-stations').checked);   // on by default
const precip = {cache: new Map(), seq: 0, chart: null, last: null};
function precipArea(result){
  const sel = state.areaSelection;
  let polys = sel && sel.polygons && sel.polygons.length ? sel.polygons : null, bb = null;
  if(polys){ bb = [Infinity, Infinity, -Infinity, -Infinity]; polys.forEach(p => p[0].forEach(([x, y]) => { bb[0] = Math.min(bb[0], x); bb[1] = Math.min(bb[1], y); bb[2] = Math.max(bb[2], x); bb[3] = Math.max(bb[3], y); })); }
  else if(result && result.qualifying && result.qualifying.length && state.clickSelectedSites.size){
    bb = [Infinity, Infinity, -Infinity, -Infinity]; result.qualifying.forEach(s => { const r = SITES[s]; if(r[1] == null) return; bb[0] = Math.min(bb[0], r[1]); bb[1] = Math.min(bb[1], r[2]); bb[2] = Math.max(bb[2], r[1]); bb[3] = Math.max(bb[3], r[2]); });
    bb = [bb[0] - 0.1, bb[1] - 0.1, bb[2] + 0.1, bb[3] + 0.1];
  }
  if(!bb || !isFinite(bb[0])) return null;
  return {bb, pieces: polys ? piecesFromPolys(polys) : null, key: (sel ? sel.label : 'wells:' + result.qualifying.length) + '|' + bb.map(v => v.toFixed(3)).join(',')};
}
async function precipFetch(area, y0, net){
  const picks = net === 'pick' ? [...stnView.picks.keys()] : null;
  const key = (picks ? 'pick:' + picks.join(';') : area.key) + '|' + y0 + '|' + (picks ? '' : net);
  if(precip.cache.has(key)) return precip.cache.get(key);
  const now = new Date(), ed = now.getFullYear() + '-' + String(now.getMonth() + 1).padStart(2, '0');
  const body = {...(picks ? {sids: picks.join(',')} : {bbox: area.bb.map(v => v.toFixed(4)).join(',')}), sdate: Math.max(1895, y0 - 1) + '-01', edate: ed,
    elems: [{name: 'pcpn', interval: 'mly', duration: 'mly', reduce: 'sum', maxmissing: 3}], meta: ['name', 'sids', 'll']};
  const r = await fetch(ACIS_URL, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  if(!r.ok) throw new Error('ACIS HTTP ' + r.status);
  const j = await r.json(); if(j.error) throw new Error(j.error);
  const sy = Math.max(1895, y0 - 1);
  let st = (j.data || []).map(d => ({name: d.meta.name, ll: d.meta.ll, key: (d.meta.sids || [])[0], coco: (d.meta.sids || []).some(s => / 10$/.test(s)), m: d.data.map(v => { const x = v[0]; return x === 'M' || x == null ? null : (x === 'T' ? 0 : parseFloat(x)); })}));
  if(!picks && area.pieces) st = st.filter(s => s.ll && pointInPieces(s.ll[0], s.ll[1], area.pieces));
  const out = {stations: st, sy};
  precip.cache.set(key, out); return out;
}
// yearly totals per station (calendar or water year, at least 10 of 12 months), then the area series with the same
// matched fit as the composite (station = its own level), so stations opening and closing don't move it
const PRISM_URL = 'https://grid2.rcc-acis.org/GridData';
// the same area as the water levels: the published mean for a county, a mostly-New-Mexico HUC-8 or the state;
// otherwise the grid cells whose centres fall in the boundary and in New Mexico (the wells are New Mexico wells);
// hand-picked wells use the cells they sit in
function prismTarget(result, area){
  const sel = state.areaSelection;
  if(sel && sel.type === 'county' && sel.fips) return {query: {county: sel.fips}, reduce: 'county_mean', id: sel.fips, what: 'the county'};
  if(sel && sel.type === 'huc' && sel.huc && USDM.share[sel.huc] >= USDM_MIN_NM) return {query: {basin: sel.huc}, reduce: 'basin_mean', id: sel.huc, what: 'the HUC-8'};
  if(!sel && !state.clickSelectedSites.size && state.statewideOk) return {query: {state: 'NM'}, reduce: 'state_mean', id: 'NM', what: 'New Mexico'};
  return area ? {area, what: area.pieces ? 'the New Mexico part of this boundary' : 'the grid cells holding the selected wells'} : null;
}
async function prismFetch(result, T){
  const wy = state.waterYear, now = new Date(), yNow = now.getFullYear(), last = wy ? (now.getMonth() >= 9 ? yNow : yNow - 1) : yNow - 1;   // whole years only; a partial year comes back as a false total
  const first = Math.max(wy ? 1896 : 1895, result.xvals[0] - 15);
  const key = 'prism|' + (T.id || T.area.key + (T.area.pieces ? '' : ':' + result.qualifying.length)) + '|' + first + '|' + (wy ? 'wy' : 'cy') + (T.area && countyFeatures.length ? '|nm' : '');
  if(precip.cache.has(key)) return precip.cache.get(key);
  // Yearly sums are only right for whole calendar years: other forms come back as zero before 1981, when the daily grid starts.
  // So a named area is always read by month; a grid is read by year, or by month for water years.
  const byYear = !T.reduce && !wy;
  if(!T.reduce && wy && (T.area.bb[2] - T.area.bb[0]) * (T.area.bb[3] - T.area.bb[1]) * 576 * (last - first + 1) * 12 > 4e6) throw new Error('this area is too large for water years here; switch to calendar years on the Method tab');
  const elem = {name: 'pcpn', interval: byYear ? 'yly' : 'mly', duration: byYear ? 'yly' : 'mly', reduce: 'sum'};
  if(T.reduce) elem.area_reduce = T.reduce;
  const span = byYear ? {sdate: String(first), edate: String(last)} : (wy ? {sdate: (first - 1) + '-10', edate: last + '-09'} : {sdate: first + '-01', edate: last + '-12'});
  const body = Object.assign(span, {grid: '21', elems: [elem]}, T.query || {bbox: T.area.bb.map((v, i) => (v + (i < 2 ? -.05 : .05)).toFixed(3)).join(','), meta: 'll'});
  const r = await fetch(PRISM_URL, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
  if(!r.ok) throw new Error('PRISM HTTP ' + r.status);
  const j = await r.json(); if(j.error) throw new Error(j.error);
  let cells = null, rows;
  if(T.reduce) rows = (j.data || []).map(([d, v]) => [d, v[T.id]]);
  else {
    const lon = j.meta.lon, lat = j.meta.lat, idx = [];
    if(T.area.pieces){
      countyFeatures.forEach(f => { f._pieces = f._pieces || piecesFromGeom(f.geometry); });
      const inNM = (x, y) => !countyFeatures.length || countyFeatures.some(f => pointInPieces(x, y, f._pieces));
      lat.forEach((row, a) => row.forEach((y, b) => { const x = lon[a][b]; if(pointInPieces(x, y, T.area.pieces) && inNM(x, y)) idx.push([a, b]); }));
    } else {
      const seen = new Set(), snap = (arr, v) => { let k = 0, best = Infinity; arr.forEach((q, i) => { const d = Math.abs(q - v); if(d < best){ best = d; k = i; } }); return k; };
      result.qualifying.forEach(s => { const w = SITES[s]; if(w[1] == null) return; const a = snap(lat.map(row => row[0]), w[2]), b = snap(lon[0], w[1]), c = a + ':' + b; if(!seen.has(c)){ seen.add(c); idx.push([a, b]); } });
    }
    cells = idx.length;
    if(!cells) throw new Error('this area is smaller than one 4 km grid cell');
    rows = (j.data || []).map(([d, g]) => { let s = 0, n = 0; idx.forEach(([a, b]) => { const v = g[a][b]; if(v != null && v >= 0){ s += v; n++; } }); return [d, n >= cells * .9 ? s / n : null]; });
  }
  const yearly = new Map();
  if(byYear) rows.forEach(([d, v]) => { if(v != null && v > 0) yearly.set(parseInt(d, 10), v); });
  else {
    const acc = new Map();
    rows.forEach(([d, v]) => { if(v == null || v < 0) return; const y0 = +d.slice(0, 4), mo = +d.slice(5, 7), y = wy && mo >= 10 ? y0 + 1 : y0, a = acc.get(y) || {s: 0, n: 0}; a.s += v; a.n++; acc.set(y, a); });
    acc.forEach((a, y) => { if(a.n === 12 && a.s > 0) yearly.set(y, a.s); });
  }
  const out = {prism: true, yearly, cells, what: T.what, wy};
  precip.cache.set(key, out); return out;
}
function precipSeries(P, years, net){
  if(P.prism){ const ys = [...P.yearly.keys()].sort((a, b) => a - b); return ys.length ? {years: ys, tot: ys.map(y => P.yearly.get(y)), nSt: ys.map(() => 0), nStations: 0, prism: P} : null; }
  const wy = state.waterYear, maps = [];
  const usedKeys = [];
  P.stations.filter(s => net !== 'coco' || s.coco).forEach(s => {
    const by = new Map();
    s.m.forEach((v, i) => { const y0 = P.sy + Math.floor(i / 12), mo = i % 12 + 1, y = wy && mo >= 10 ? y0 + 1 : y0; let a = by.get(y); if(!a){ a = {s:0, n:0}; by.set(y, a); } if(v != null){ a.s += v; a.n++; } });
    const m = new Map(); by.forEach((a, y) => { if(a.n >= 10) m.set(y, a.s * 12 / a.n); });
    if(m.size >= 5){ maps.push(m); usedKeys.push(s.key); }
  });
  if(!maps.length) return null;
  const allY = []; for(let y = years[0]; y <= years[years.length - 1]; y++) allY.push(y);
  const c = otFixedEffects(maps, allY, 1, 0);
  // absolute level: mean station level at the first plotted year + change since then
  const eff = [...c.eff].filter(isFinite), lev = eff.reduce((a, b) => a + b, 0) / Math.max(1, eff.length);
  const tot = allY.map((y, i) => c.mean[i] == null ? null : Math.max(0, lev + c.mean[i]));
  const nSt = allY.map(y => maps.filter(m => m.has(y)).length);
  return {years: allY, tot, nSt, nStations: maps.length, usedKeys};
}
// drought comparison: correlation of the (detrended) composite with standardized precipitation over the last k years
function precipCorrelation(result, S){
  const o = state.otp, sign = (otFeet(o.method) && state.valueMode === 'depth') ? -1 : 1, detr = document.getElementById('dr-detrend') ? document.getElementById('dr-detrend').checked : true;
  const yv = result.xvals.map((y, i) => [y, result.medianSeries[i] == null ? null : sign * result.medianSeries[i]]).filter(p => p[1] != null);
  if(yv.length < 10) return null;
  const ts = OT.theilSen(yv.map(p => p[0]), yv.map(p => p[1]));
  const resA = yv.map(p => [p[0], detr ? p[1] - (ts.intercept + ts.slope * p[0]) : p[1]]);
  const gns = OT.normalScores(resA.map(p => p[1])), sgi = new Map(resA.map((p, i) => [p[0], gns[i]]));
  const P = new Map(S.years.map((y, i) => [y, S.tot[i]]));
  const spiK = k => { const acc = []; S.years.forEach(y => { let s = 0, n = 0; for(let j = 0; j < k; j++){ const v = P.get(y - j); if(v != null){ s += v; n++; } } if(n === k) acc.push([y, s / k]); });
    if(acc.length < 10) return null; const ns = OT.normalScores(acc.map(p => p[1])); return new Map(acc.map((p, i) => [p[0], ns[i]])); };
  const corr = spi => { const pr = []; sgi.forEach((v, y) => { if(spi.has(y)) pr.push([spi.get(y), v]); }); if(pr.length < 10) return null;
    const mx = OT.mean(pr.map(p => p[0])), my = OT.mean(pr.map(p => p[1])); let sxy = 0, sxx = 0, syy = 0; pr.forEach(([x, y]) => { sxy += (x - mx) * (y - my); sxx += (x - mx) ** 2; syy += (y - my) ** 2; });
    return {r: sxx > 0 && syy > 0 ? sxy / Math.sqrt(sxx * syy) : 0, n: pr.length}; };
  const all = []; let best = null;
  for(let k = 1; k <= 15; k++){ const spi = spiK(k); if(!spi) continue; const c = corr(spi); if(!c) continue; const e = {k, r: c.r, n: c.n, spi}; all.push(e); if(!best || c.r > best.r) best = e; }
  if(!best) return null;
  // Could it be chance? Picking the best of 15 periods with slow-changing water levels gives high r by chance, so the same
  // search is repeated with the years of precipitation shuffled (NMW.shuffleTest, shared with Small Water Systems: 300 tries,
  // fixed seed). A link is reported only when a match this strong came up in 5% of the tries or fewer.
  const spiQ = (k, Q) => { const acc = []; Q.forEach((v, y) => { let s = 0, n = 0; for(let j = 0; j < k; j++){ const x = Q.get(y - j); if(x != null){ s += x; n++; } } if(n === k) acc.push([y, s / k]); });
    if(acc.length < 10) return null; const ns = OT.normalScores(acc.map(p => p[1])); return new Map(acc.map((p, i) => [p[0], ns[i]])); };
  const T = NMW.shuffleTest(P, all, (k, Q) => { const spi = spiQ(k, Q), c = spi && corr(spi); return c ? c.r : null; });
  all.forEach(e => { e.pOne = T.pOne.get(e.k); });
  const pick = document.getElementById('dr-k') ? document.getElementById('dr-k').value : 'best';
  const chosen = pick === 'best' ? best : (all.find(e => e.k === +pick) || best);
  return {k: best.k, r: best.r, n: best.n, all, chosen, sgi, detr, p: T.p, r95: T.r95};
}
// ---- the time charts share one x layout, one hover line and one set of shaded drought years ----
const STACK_NARROW = window.innerWidth < 600, STACK_LEFT = STACK_NARROW ? 54 : 74, STACK_RIGHT = STACK_NARROW ? 40 : 58;
const STACK_IDS = new Set(['dr-ts', 'precip-canvas', 'hydrograph-canvas', 'comp-canvas', 'dist-canvas']);
const stackView = {dry: new Set(), hover: null};
function stackRedraw(except){ STACK_IDS.forEach(id => { const c = Chart.getChart(id); if(c && c !== except) c.draw(); }); }
Chart.register({id: 'stackSync',
  beforeDatasetsDraw(c){
    if(!STACK_IDS.has(c.canvas.id) || !stackView.dry.size) return;
    const x = c.scales.x, A = c.chartArea, labs = c.data.labels; if(!x || labs.length < 2) return;
    const w = x.getPixelForValue(1) - x.getPixelForValue(0), css = getComputedStyle(document.documentElement).getPropertyValue('--c-dry').trim();
    c.ctx.save(); c.ctx.fillStyle = hexA(css, 0.15);
    labs.forEach((l, i) => { if(stackView.dry.has(String(l))) c.ctx.fillRect(x.getPixelForValue(i) - w / 2, A.top, w, A.bottom - A.top); });
    c.ctx.restore();
  },
  afterDatasetsDraw(c){
    if(!STACK_IDS.has(c.canvas.id) || stackView.hover == null) return;
    const i = c.data.labels.findIndex(l => String(l) === stackView.hover); if(i < 0) return;
    const x = c.scales.x.getPixelForValue(i), A = c.chartArea, css = getComputedStyle(document.documentElement).getPropertyValue('--ink-2').trim();
    c.ctx.save(); c.ctx.strokeStyle = css; c.ctx.globalAlpha = .55; c.ctx.lineWidth = 1; c.ctx.beginPath(); c.ctx.moveTo(x, A.top); c.ctx.lineTo(x, A.bottom); c.ctx.stroke(); c.ctx.restore();
  },
  afterEvent(c, args){
    if(!STACK_IDS.has(c.canvas.id)) return;
    const e = args.event; let next = stackView.hover;
    if(e.type === 'mouseout') next = null;
    else if(e.type === 'mousemove'){ const inside = e.x >= c.chartArea.left && e.x <= c.chartArea.right; if(inside){ const l = c.data.labels[Math.round(c.scales.x.getValueForPixel(e.x))]; next = l == null ? null : String(l); } else next = null; }
    if(next !== stackView.hover){ stackView.hover = next; stackRedraw(c); args.changed = true; }
  }});
function chartInk(){ const s = getComputedStyle(document.documentElement), v = n => s.getPropertyValue(n).trim(); return {muted: v('--muted') || '#888', border: v('--border') || '#ddd', ink2: v('--ink-2') || '#555', water: v('--c-water'), index: v('--c-index'), dry: v('--c-dry'), wet: v('--c-wet')}; }
// kinds: line (dash, marker), box, band, dot, hollow. An item with ds toggles those datasets when clicked.
function keySwatch(it){
  const c = it.color, S = (b, w = 26) => `<svg width="${w}" height="12" viewBox="0 0 ${w} 12" aria-hidden="true">${b}</svg>`;
  if(it.kind === 'line') return S(`<line x1="1" y1="6" x2="25" y2="6" stroke="${c}" stroke-width="${it.width || 2}"${it.dash ? ` stroke-dasharray="${it.dash}"` : ''}/>` +
    (it.marker === 'diamond' ? `<rect x="10.5" y="3.5" width="5" height="5" transform="rotate(45 13 6)" fill="${c}"/>` : it.marker === 'circle' ? `<circle cx="13" cy="6" r="2.8" fill="${c}"/>` : ''));
  if(it.kind === 'dot') return S(`<circle cx="6" cy="6" r="4" fill="${c}"/>`, 12);
  if(it.kind === 'hollow') return S(`<circle cx="6" cy="6" r="3.6" fill="none" stroke="${c}" stroke-width="1.8"/>`, 12);
  return S(`<rect x="0.5" y="1" width="15" height="10" rx="1.5" fill="${c}"${it.edge ? ` stroke="${it.edge}"` : ''}/>`, 16);
}
function renderKey(id, items, ch){
  const el = document.getElementById(id); if(!el) return;
  el.innerHTML = '';
  items.forEach(it => {
    const b = document.createElement(it.ds ? 'button' : 'span');
    b.className = 'k-item'; b.innerHTML = keySwatch(it) + '<span>' + escHtml(it.label) + '</span>';
    if(it.ds){
      b.type = 'button'; b.title = 'Click to show or hide this on the chart';
      b.addEventListener('click', () => { const on = !ch.isDatasetVisible(it.ds[0]); it.ds.forEach(i => ch.setDatasetVisibility(i, on)); ch.update('none'); b.classList.toggle('off', !on); });
    }
    el.appendChild(b);
  });
}
const usdmHasSelection = () => !!(state.areaSelection || state.clickSelectedSites.size || state.statewideOk);
const DRY_LABEL = 'Shaded: drought year (precipitation index below −1)';
function hydroKey(){
  const el = document.getElementById('key-hydro'); if(!el) return;
  if(!chart || state.showAllWells || !chart.data || !chart.data.datasets || document.getElementById('hydrograph-empty').style.display === 'flex' || !usdmHasSelection()){ el.innerHTML = ''; return; }
  const cs = getComputedStyle(document.documentElement), ds = chart.data.datasets, items = [], muted = cs.getPropertyValue('--muted').trim(), warn = cs.getPropertyValue('--warn').trim();
  const find = l => ds.findIndex(d => d.label === l), pair = (a, b) => { const i = find(a), j = find(b); return i >= 0 && j >= 0 ? [i, j] : null; };
  ds.forEach((d, i) => {
    if(!d._show || d._nbar) return;
    const col = typeof d.borderColor === 'string' ? d.borderColor : muted;
    items.push({kind: 'line', color: col, dash: d.borderDash && d.borderDash.length ? d.borderDash.join(',') : '', marker: d.pointStyle === 'rectRot' ? 'diamond' : 'circle', width: d.borderWidth,
      label: d.label === 'Mean' ? 'Mean (average of the wells)' : d.label === 'Median' ? 'Median (the middle well)' : d.label, ds: [i]});
  });
  const b = pair('95% band (upper)', '95% band (lower)');
  if(b) items.push({kind: 'band', color: hexA(warn, .28), label: 'Band around the median: how much it depends on which wells are included', ds: b});
  const k = pair('_lastKrig_hi', '_lastKrig_lo');
  if(k) items.push({kind: 'band', color: hexA('#2a9d8f', .28), label: 'Band around the kriged line: its 95% range', ds: k});
  const r = pair('_lastRef_hi', '_lastRef_lo');
  if(r) items.push({kind: 'band', color: hexA('#6250d6', .28), label: 'Band around your reference line: its 95% range', ds: r});
  if(ds.some(d => /^well_/.test(d.label || ''))) items.push({kind: 'line', color: muted, width: 1, label: 'Thin lines: individual wells (colors only separate them)'});
  const n = ds.findIndex(d => d._nbar), bars = n >= 0 ? ds[n].data : [];
  if(n >= 0) items.push({kind: 'box', color: hexA(muted, .35), label: 'Grey bars: ' + (state.otp.method === 'chain' ? 'wells linking each year' : 'wells measured each year') + ' (right axis)', ds: [n]});
  if(bars.some(v => v > 0 && v < state.otp.minN)) items.push({kind: 'box', color: 'rgba(224,69,92,.45)', label: 'Red bars: too few wells, so the year is left blank'});
  if(items.some(i => /^Mean|^Median/.test(i.label)) && bars.some(v => v >= state.otp.minN && v < OT_THIN)) items.push({kind: 'hollow', color: cs.getPropertyValue('--accent').trim(), label: 'Hollow point: fewer than ' + OT_THIN + ' wells that year'});
  if(stackView.dry.size) items.push({kind: 'box', color: hexA(cs.getPropertyValue('--c-dry').trim(), .25), label: DRY_LABEL});
  renderKey('key-hydro', items, chart);
  ['key-precip', 'key-confidence'].forEach(id => {
    const k = document.getElementById(id); k.querySelectorAll('.k-dry').forEach(e => e.remove());
    if(stackView.dry.size){ const e = document.createElement('span'); e.className = 'k-item k-dry'; e.innerHTML = keySwatch({kind: 'box', color: hexA(cs.getPropertyValue('--c-dry').trim(), .25)}) + '<span>' + escHtml(DRY_LABEL) + '</span>'; k.appendChild(e); }
  });
}
function showPanel(id, on){ document.getElementById(id).style.display = on ? '' : 'none'; syncDashTabs(); }
const DASH_EMPTY = {precip: ['panel-precip', 'panel-pair'], usdm: ['panel-usdm'], conf: ['panel-confidence']};
function syncDashTabs(){ Object.entries(DASH_EMPTY).forEach(([tab, ids]) => { const e = document.getElementById('empty-' + tab); if(e) e.style.display = ids.every(i => document.getElementById(i).style.display === 'none') ? '' : 'none'; }); }
function showDashTab(name){
  document.querySelectorAll('.dash-tab').forEach(p => { p.hidden = p.id !== 'dt-' + name; });
  document.querySelectorAll('#dash-tabs [data-dash-tab]').forEach(b => { const on = b.dataset.dashTab === name; b.classList.toggle('active', on); b.setAttribute('aria-selected', String(on)); });
  document.getElementById('dash').scrollTop = 0;
}
document.addEventListener('click', e => { const b = e.target.closest('[data-dash-tab]'); if(!b) return; e.preventDefault(); showDashTab(b.dataset.dashTab); });
document.getElementById('dash-tabs').addEventListener('keydown', e => {
  if(e.key !== 'ArrowRight' && e.key !== 'ArrowLeft') return;
  const tabs = [...document.querySelectorAll('#dash-tabs [data-dash-tab]')], i = tabs.indexOf(document.activeElement); if(i < 0) return;
  const n = tabs[(i + (e.key === 'ArrowRight' ? 1 : tabs.length - 1)) % tabs.length]; n.focus(); showDashTab(n.dataset.dashTab);
});
syncDashTabs();
function setFindings(head, sub){
  document.getElementById('find-head').textContent = head;
  document.getElementById('dr-caption').textContent = sub || '';
  document.getElementById('dr-cards').innerHTML = '';
}
const drFmt = v => v == null ? '–' : (v >= 0 ? '+' : '−') + Math.abs(v).toFixed(2);
const drStrength = r => r < 0.1 ? 'no clear link' : r < 0.3 ? 'weak link' : r < 0.6 ? 'moderate link' : 'strong link';
// a link counts only when the best match beats 95% of the shuffled tries (NMW.DROUGHT_ALPHA = 0.05), as in Small Water Systems
const drPass = C => C && C.r >= 0.1 && C.p != null && C.p <= NMW.DROUGHT_ALPHA;
const drLinkWord = (C, E) => E === C.chosen && E.k === C.k ? (drPass(C) ? drStrength(E.r) : 'could be chance (p ' + (C.p < .01 ? '< 0.01' : '= ' + C.p.toFixed(2)) + ')') : (E.pOne != null && E.pOne <= NMW.DROUGHT_ALPHA ? drStrength(E.r) : 'could be chance');
const drHead = r => r < 0.1 ? 'No clear link between precipitation and water levels'
  : r < 0.3 ? 'Weak link: water levels only loosely follow precipitation'
  : r < 0.6 ? 'Moderate link: water levels partly follow precipitation'
  : 'Strong link: water levels follow wet and dry spells';
let drCharts = [];
function renderDrought(result, C){
  drCharts.forEach(c => c.destroy()); drCharts = [];
  const hadDry = stackView.dry.size; stackView.dry = new Set();
  if(!C){ showPanel('panel-compare', false); showPanel('panel-pair', false); if(hadDry){ stackRedraw(); hydroKey(); } return; }
  showPanel('panel-compare', true); showPanel('panel-pair', true);
  const K = chartInk(), E = C.chosen, yrs = result.xvals, g = yrs.map(y => C.sgi.has(y) ? C.sgi.get(y) : null), p = yrs.map(y => E.spi.has(y) ? E.spi.get(y) : null);
  const dry = yrs.filter((y, i) => p[i] != null && p[i] < -1), wet = yrs.filter((y, i) => p[i] != null && p[i] > 1);
  const mOf = ys => { const v = ys.map(y => C.sgi.get(y)).filter(v => v != null); return v.length ? OT.mean(v) : null; };
  const md = mOf(dry), mw = mOf(wet);
  result.labels.forEach((l, i) => { if(p[i] != null && p[i] < -1) stackView.dry.add(String(l)); });
  drCharts.push(new Chart(document.getElementById('dr-ts').getContext('2d'), {type: 'line',
    data: {labels: result.labels, datasets: [
      {label: 'Water level' + (C.detr ? ', trend removed' : '') + (STACK_NARROW ? '' : ' (up = more water)'), data: g, borderColor: K.water, backgroundColor: K.water, borderWidth: 2.25, pointRadius: 0, pointHoverRadius: 4, spanGaps: false},
      {label: `Precipitation index, ${E.k}-year` + (STACK_NARROW ? '' : ' (up = wetter)'), data: p, borderColor: K.index, backgroundColor: K.index, borderWidth: 1.75, borderDash: [5, 3], pointRadius: 0, pointHoverRadius: 4, spanGaps: false}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: 'index', intersect: false}, layout: {padding: {right: STACK_RIGHT}},
      plugins: {legend: {display: false}, tooltip: {callbacks: {label: c => c.raw == null ? '' : `${c.dataset.label.split(/[,(]/)[0].trim()}: ${drFmt(c.raw)} SD`}}},
      scales: {x: {offset: true, ticks: {color: K.muted, maxRotation: 0, autoSkipPadding: 16}, grid: {display: false}}, y: {min: -3, max: 3, afterFit: ax => { ax.width = STACK_LEFT; }, grid: {color: K.border}, ticks: {color: K.muted, stepSize: 1}, title: {display: true, text: 'Standardized (SD)', color: K.muted}}}}}));
  renderKey('key-compare', [
    {kind: 'line', color: K.water, width: 2.25, label: 'Water level' + (C.detr ? ', trend removed' : '') + ' (up = more water)', ds: [0]},
    {kind: 'line', color: K.index, width: 1.75, dash: '5,3', label: `Precipitation index, ${E.k}-year average (up = wetter)`, ds: [1]},
    {kind: 'box', color: hexA(K.dry, .25), label: DRY_LABEL}], drCharts[0]);
  renderKey('key-period', [
    {kind: 'box', color: K.water, label: `The ${E.k}-year period shown on the Summary tab`},
    {kind: 'box', color: hexA(K.water, .35), label: 'Other periods: water is higher after wetter periods'}].concat(C.all.some(e => e.r <= 0) ? [{kind: 'box', color: hexA(K.dry, .5), label: 'Below zero: water is lower after wetter periods'}] : []));
  renderKey('key-scatter', [
    {kind: 'dot', color: K.dry, label: 'Drought year (index below −1)'},
    {kind: 'dot', color: K.wet, label: 'Wet year (index above +1)'},
    {kind: 'dot', color: hexA(K.muted, .55), label: 'Other years'}]);
  drCharts.push(new Chart(document.getElementById('dr-k-chart').getContext('2d'), {type: 'bar',
    data: {labels: C.all.map(e => e.k), datasets: [{label: 'Correlation with water level', data: C.all.map(e => e.r), borderRadius: 2, backgroundColor: C.all.map(e => e.k === E.k ? K.water : e.r > 0 ? hexA(K.water, .35) : hexA(K.dry, .5))}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, plugins: {legend: {display: false}, tooltip: {callbacks: {title: c => c[0].label + '-year precipitation', label: c => `r = ${c.raw.toFixed(2)} (${C.all[c.dataIndex].n} years)`}}},
      scales: {x: {title: {display: true, text: 'Precipitation period (years)', color: K.muted}, ticks: {color: K.muted}, grid: {display: false}}, y: {min: -1, max: 1, grid: {color: K.border}, ticks: {color: K.muted, stepSize: .5}, title: {display: true, text: 'Correlation (r)', color: K.muted}}}}}));
  const pts = yrs.map((y, i) => p[i] != null && g[i] != null ? {x: p[i], y: g[i], yr: result.labels[i]} : null).filter(Boolean);
  drCharts.push(new Chart(document.getElementById('dr-scatter').getContext('2d'), {type: 'scatter',
    data: {datasets: [{label: 'Year', data: pts, pointRadius: 4, pointHoverRadius: 6, pointBorderWidth: 1, pointBorderColor: getComputedStyle(document.documentElement).getPropertyValue('--surface-1').trim(), pointBackgroundColor: pts.map(q => q.x < -1 ? K.dry : q.x > 1 ? K.wet : hexA(K.muted, .55))}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, plugins: {legend: {display: false}, tooltip: {callbacks: {title: c => String(c[0].raw.yr), label: c => `Precipitation index ${drFmt(c.raw.x)}, water level ${drFmt(c.raw.y)} SD`}}},
      scales: {x: {min: -3, max: 3, grid: {color: K.border}, ticks: {color: K.muted, stepSize: 1}, title: {display: true, text: `Precipitation index, ${E.k}-year (SD)`, color: K.muted}}, y: {min: -3, max: 3, grid: {color: K.border}, ticks: {color: K.muted, stepSize: 1}, title: {display: true, text: 'Water level (SD)', color: K.muted}}}}}));
  const tile = (k, v, s) => `<div class="dr-card"><span class="k">${k}</span><b>${v}</b><span class="s">${s}</span></div>`;
  document.getElementById('dr-cards').innerHTML =
    tile('Correlation with precipitation', `r = ${E.r.toFixed(2)}`, `${drLinkWord(C, E)}, ${E.n} years`) +
    tile('Precipitation period', `${E.k} yr`, E.k === C.k ? 'the best fit of 1 to 15 years' : `your choice; best fit is ${C.k} yr (r = ${C.r.toFixed(2)})`) +
    tile('Water level in drought years', `${drFmt(md)} SD`, `${dry.length} years, index below −1`) +
    tile('Water level in wet years', `${drFmt(mw)} SD`, `${wet.length} years, index above +1`);
  document.getElementById('find-head').textContent = drPass(C) ? drHead(E.r) : 'No link to precipitation that stands out from chance';
  document.getElementById('dr-caption').textContent = (!drPass(C)
      ? `Water levels here show no link to precipitation that stands out from chance over any period from 1 to 15 years (best: ${C.k} yr, r = ${C.r.toFixed(2)}; a match this strong came up in ${Math.round(C.p * 100)}% of ${NMW.SHUFFLES} tries with the years of precipitation shuffled). Pumping or other causes may dominate.`
      : `Water levels follow the precipitation of the previous ${C.k} year${C.k > 1 ? 's' : ''} most closely (r = ${C.r.toFixed(2)}): ${C.k >= 5 ? 'a slow aquifer response, typical of deep or thick aquifers.' : C.k >= 2 ? 'a response lagging dry and wet spells by a few years.' : 'a quick response to each year\'s rain and snow.'}`) +
    (C.k === 15 ? ' The correlation is still rising at 15 years, so the aquifer may respond to even longer dry and wet periods.' : '') +
    (E.k !== C.k ? ` The charts show the ${E.k}-year period you chose.` : '') +
    (drPass(C) ? ` A match this strong came up in ${C.p < .01 ? 'under 1' : Math.round(C.p * 100)}% of ${NMW.SHUFFLES} tries with the years of precipitation shuffled (5% or fewer counts as a link).` : '') +
    (C.detr ? ' Water levels have the long-term trend removed.' : '');
  stackRedraw(); hydroKey();
}
async function precipUpdate(result){
  const box = document.getElementById('precip-strip'), cap = document.getElementById('precip-caption'), st = document.getElementById('precip-status');
  const my = ++precip.seq;
  const hide = (msg, head, sub) => { if(precip.chart){ precip.chart.destroy(); precip.chart = null; } showPanel('panel-precip', false); precip.last = null; try{ renderDrought(null, null); }catch(e){} if(st && msg != null) st.textContent = msg; if(head) setFindings(head, sub); };
  if(!document.getElementById('precip-show').checked) return hide('', 'Precipitation is turned off', 'Turn on "Show precipitation" on the Method tab to compare water levels with drought.');
  if(state.showAllWells) return hide('Live from the RCC-ACIS web service when an area is selected.', 'Overview of every selected well', 'The drought comparison needs a composite. Turn off Overview on the Method tab to see it.');
  if(!result || !result.xvals || !result.xvals.length){
    const picked = state.areaSelection || state.clickSelectedSites.size || state.statewideOk;
    return hide('Live from the RCC-ACIS web service when an area is selected.', picked ? 'No composite for this selection' : 'Pick an area to compare drought and water levels', picked ? 'The Water levels tab says what is missing.' : 'Choose a county, basin, watershed or aquifer on the Area tab, or draw a polygon on the map.');
  }
  const net = document.getElementById('precip-net').value, area = precipArea(result), T = net === 'prism' ? prismTarget(result, area) : null;
  stnView.used = new Set(); stnRestyle();
  if(net === 'pick' ? false : net === 'prism' ? !T : !area) return hide('Select an area (or wells) to see its precipitation.', 'No precipitation for a statewide composite', 'Station precipitation needs a selected area. Choose PRISM on the Method tab, or pick an area on the Area tab.');
  const y0 = Math.max(1895, result.xvals[0]);
  if(st) st.textContent = 'Loading precipitation from RCC-ACIS…';
  setFindings('Loading precipitation…', net === 'prism' ? 'Fetching PRISM for the selected area.' : 'Fetching station records from RCC-ACIS for the selected area.');
  let P; try{ P = net === 'prism' ? await prismFetch(result, T) : await precipFetch(area, y0, net); }catch(e){ if(my === precip.seq){ const m = 'Could not load precipitation: ' + (e.message || e); hide(m, 'Could not load precipitation', (e.message || String(e)) + '. The Water levels tab is unaffected.'); } return; }
  if(my !== precip.seq) return;
  const S = precipSeries(P, result.xvals, net);
  if(!S || !S.tot.some(v => v != null)){ const m = net === 'pick' ? 'None of the stations you picked has 5 years with at least 10 months of data.' : net === 'prism' ? 'PRISM returned no values for this area.' : `No precipitation stations with 5+ complete years in this area${net === 'coco' ? ' (CoCoRaHS only)' : ''}.`; return hide(m, 'No precipitation record for this area', m); }
  const tot = result.xvals.map(y => { const i = S.years.indexOf(y); return i >= 0 ? S.tot[i] : null; });
  const vals = tot.filter(v => v != null), mean = OT.mean(vals);
  stnView.used = new Set(S.usedKeys || []); stnRestyle();
  const K = chartInk();
  if(precip.chart){ precip.chart.destroy(); precip.chart = null; }
  showPanel('panel-precip', true);
  precip.chart = new Chart(document.getElementById('precip-canvas').getContext('2d'), {
    type: 'bar',
    data: {labels: result.labels, datasets: [
      {type: 'bar', label: 'Precipitation', data: tot, backgroundColor: tot.map(v => v == null ? 'transparent' : v >= mean ? K.wet : K.dry), borderWidth: 0, borderRadius: 2, barPercentage: 0.82, categoryPercentage: 1},
      {type: 'line', label: 'Average ' + mean.toFixed(1) + ' in', data: tot.map(() => mean), borderColor: K.muted, borderDash: [4, 3], borderWidth: 1, pointRadius: 0, pointHoverRadius: 0}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: 'index', intersect: false}, layout: {padding: {right: STACK_RIGHT}},
      plugins: {legend: {display: false},
        tooltip: {callbacks: {label: c => c.raw == null ? '' : c.datasetIndex === 1 ? c.dataset.label : `Precipitation: ${c.raw.toFixed(1)} in` + (S.prism ? '' : ` (${S.nSt[S.years.indexOf(result.xvals[c.dataIndex])] || 0} stations)`)}}},
      scales: {x: {offset: true, grid: {display: false}, ticks: {color: K.muted, maxRotation: 0, autoSkipPadding: 16}}, y: {min: 0, afterFit: ax => { ax.width = STACK_LEFT; }, grid: {color: K.border}, ticks: {color: K.muted, maxTicksLimit: 4}, title: {display: true, text: 'Inches per year', color: K.muted}}}}
  });
  renderKey('key-precip', [
    {kind: 'box', color: K.wet, label: 'Wetter than average'},
    {kind: 'box', color: K.dry, label: 'Drier than average'},
    {kind: 'line', color: K.muted, width: 1, dash: '4,3', label: 'Average ' + mean.toFixed(1) + ' in'}]);
  const C = precipCorrelation(result, S);
  const nCoco = S.prism ? 0 : P.stations.filter(s => s.coco).length;
  cap.textContent = S.prism ? `Blue is wetter than the ${mean.toFixed(1)} in average, brown is drier (${state.waterYear ? 'water' : 'calendar'} years, whole years only). PRISM 4 km grid averaged over ${P.what}${P.cells ? ` (${P.cells.toLocaleString()} grid cell${P.cells === 1 ? '' : 's'})` : ''}. Source: PRISM Group, Oregon State University, through RCC-ACIS.` : `Blue is wetter than the ${mean.toFixed(1)} in average, brown is drier (${state.waterYear ? 'water' : 'calendar'} years). ${S.nStations} station${S.nStations === 1 ? '' : 's'} with 5+ complete years ${net === 'pick' ? 'that you picked on the map (a personal choice, so not tied to this boundary and not a like-for-like comparison)' : area.pieces ? 'inside this boundary' : 'in a box around the selected wells (hand-picked wells have no boundary)'}, ${nCoco} of the ${P.stations.length} on CoCoRaHS, combined so stations opening and closing don't move the series. Source: RCC-ACIS.`;
  if(st) st.textContent = S.prism ? `PRISM 4 km grid averaged over ${P.what}.` : `${S.nStations} precipitation station${S.nStations === 1 ? '' : 's'} used (RCC-ACIS: ${net === 'pick' ? 'picked on the map' : net === 'coco' ? 'CoCoRaHS only' : 'NOAA COOP / GHCN and CoCoRaHS'}).`;
  precip.last = {result, S, C};
  try{
    renderDrought(result, C);
    if(!C) setFindings('Too few overlapping years to compare', 'Water levels and precipitation need at least 10 years in common. Widen the period or choose a larger area.');
  }catch(e){ console.warn('drought', e); }
  window._lastPrecip = {years: result.xvals, tot, best: C};
  try{ renderUsdm(result); }catch(e){ console.warn('usdm', e); }
}
let compCharts = [];
function renderCompStrip(result){
  const cap = document.getElementById('comp-caption'), fw = document.getElementById('find-warn');
  compCharts.forEach(c => c.destroy()); compCharts = [];
  const C = result && result.composition;
  fw.style.display = 'none';
  document.querySelector('#dash-tabs .tab-flag').hidden = true;
  if(!C || !chart || state.showAllWells){ showPanel('panel-confidence', false); return; }
  showPanel('panel-confidence', true);
  const K = chartInk(), dep = state.valueMode === 'depth';
  const lv = C.lvl.filter(v => v != null), mx = lv.length ? Math.max(...lv.map(Math.abs)) : 0;
  const levelName = dep ? 'How deep the wells measured usually are, compared with the full set (ft). 0 means the same; higher on the chart means shallower.' : 'How high the water in the wells measured usually stands, compared with the full set (ft). 0 means the same; higher on the chart means higher water.';
  document.getElementById('comp-label').innerHTML = '<b>Are they the same kind of well?</b> ' + levelName;
  const strip = (id, data, color, reverse, unit, min, signed) => new Chart(document.getElementById(id).getContext('2d'), {type: 'line',
    data: {labels: result.labels, datasets: [{label: unit, data, borderColor: color, backgroundColor: color, borderWidth: 1.75, pointRadius: 0, pointHoverRadius: 3, spanGaps: false}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: 'index', intersect: false}, layout: {padding: {right: STACK_RIGHT}},
      plugins: {legend: {display: false}, tooltip: {callbacks: {label: c => c.raw == null ? '' : `${signed && c.raw >= 0 ? '+' : ''}${c.raw.toFixed(1)} ${unit}`}}},
      scales: {x: {offset: true, grid: {display: false}, ticks: {color: K.muted, maxRotation: 0, autoSkipPadding: 16}}, y: {reverse, min, afterFit: ax => { ax.width = STACK_LEFT; }, grid: {color: K.border}, ticks: {color: K.muted, maxTicksLimit: 4}, title: {display: true, text: unit, color: K.muted}}}}});
  compCharts.push(strip('comp-canvas', C.lvl, K.ink2, dep, 'ft', undefined, true));
  compCharts.push(strip('dist-canvas', C.dist, K.muted, false, 'km', 0, false));
  const S = C.shift;
  if(C.warn){
    fw.style.display = 'block';
    document.querySelector('#dash-tabs .tab-flag').hidden = false;
    fw.innerHTML = `<b>Check the wells behind this result.</b> Around ${S.from}–${S.to}, the wells measured sit about ${S.km.toFixed(0)} km from the middle of all the wells, and their water levels were trending differently from the rest. Part of what the composite shows in those years could come from that. <a href="#" data-dash-tab="conf">See the Data confidence tab.</a>`;
  }
  const sameWell = {
    ns: 'This method compares each well with its own history, so differences in depth don\'t enter directly.',
    z: 'This method compares each well with its own history, so differences in depth don\'t enter directly.',
    fe: 'This method compares each well only with itself, so differences in depth don\'t enter directly.',
    units: 'This method compares each well only with itself and weights areas by size, which reduces this problem but can\'t recreate years when part of the area had no wells.',
    chain: 'This method uses only wells measured in both of two linked years, so differences in depth don\'t enter directly.'
  }[state.otp.method];
  cap.innerHTML = (C.warn
    ? `<span style="display:block; margin-bottom:6px; padding:6px 10px; border-left:3px solid var(--warn); background:var(--warn-soft); color:var(--ink-1);"><b>Warning for this selection.</b> Around ${S.from}–${S.to}, the middle of the wells measured sits about ${S.km.toFixed(0)} km from the middle of all the wells, which are spread about ${S.rad.toFixed(0)} km around it. Those wells' long-term trends also differ from the rest by about ${Math.abs(S.dslope).toFixed(1)} ft/yr. Don't rely on the composite for those years; the section below says what to do.</span>`
    : '<b>No warning for this selection.</b> ') +
    escHtml((mx ? `The typical ${dep ? 'depth to water' : 'water elevation'} of the wells measured differs from the full set by up to ${mx.toFixed(0)} ft in some years. ` : '') + sameWell);
}
// ---- U.S. Drought Monitor (embedded snapshot; the service sends no CORS headers, so a page cannot fetch it) ----
const USDM = (() => {
  const s = loadGz(USDM_B64), c = {};
  Object.keys(s.c).forEach(f => { c[f] = s.c[f].map(col => { let v = 0; return col.map(d => (v += d) / 10); }); });
  const t0 = Date.parse(s.first + 'T00:00:00Z'), dates = [], x = [];
  for(let i = 0; i < s.n; i++){ const d = new Date(t0 + i * 7 * 864e5); dates.push(d.toISOString().slice(0, 10)); const y = d.getUTCFullYear(); x.push(y + (d - Date.UTC(y, 0, 1)) / (Date.UTC(y + 1, 0, 1) - Date.UTC(y, 0, 1))); }
  return {c, dates, x, last: s.last, share: s.share};
})();
const USDM_CATS = [['D0', 'Abnormally dry', '#FFFF00'], ['D1', 'Moderate drought', '#FCD37F'], ['D2', 'Severe drought', '#FFAA00'], ['D3', 'Extreme drought', '#E60000'], ['D4', 'Exceptional drought', '#730000']];
const USDM_MIN_NM = 90;   // a HUC-8 must be at least this % in New Mexico: the wells here are New Mexico wells, the published figure covers the whole HUC-8
const usdmH10 = {state: 'idle'};
function usdmH10Load(){
  if(usdmH10.state !== 'idle') return;
  usdmH10.state = 'loading';
  const done = ok => { usdmH10.state = ok ? 'ready' : 'failed'; if(usdmResult) renderUsdm(usdmResult); if(usdmMap.on) usdmMapDraw(); };
  const s = document.createElement('script');
  const meta = document.querySelector('meta[name="usdm-huc10"]');
  s.src = meta ? meta.content : 'assets/usdm-huc10.js';
  s.onload = () => { try{
      const d = loadGz(USDM_H10_B64);
      if(d.first !== USDM.dates[0] || d.n !== USDM.dates.length) throw new Error('HUC-10 file covers different weeks');
      Object.keys(d.c).forEach(code => { USDM.c[code] = d.c[code].map(col => { let v = 0; return col.map(x => (v += x) / 10); }); });
      done(true);
    }catch(e){ console.warn('USDM HUC-10', e); done(false); } };
  s.onerror = () => done(false);
  document.head.appendChild(s);
}
function usdmMatch(){
  const sel = state.areaSelection, one = (id, name) => ({w: [{fips: id, name, w: 1}], name});
  if(sel && sel.type === 'huc10'){
    if(usdmH10.state === 'idle') usdmH10Load();
    if(usdmH10.state === 'loading') return {why: 'loading the HUC-10 figures…'};
    if(usdmH10.state === 'failed') return {why: 'the HUC-10 figures could not be loaded.'};
    if(USDM.c[sel.huc]) return Object.assign(one(sel.huc, sel.label.replace(/^HUC-10: /, '') + ' (HUC-10 ' + sel.huc + ')'), {computed: true});
    return {why: 'this HUC-10 has no area in New Mexico, so there is nothing to compare.'};
  }
  if(sel && sel.type === 'county' && USDM.c[sel.fips]) return one(sel.fips, sel.label.replace(/^County: /, '') + ' County');
  if(sel && sel.type === 'huc' && USDM.c[sel.huc]){
    const pct = USDM.share[sel.huc];
    if(pct >= USDM_MIN_NM) return Object.assign(one(sel.huc, sel.label.replace(/^HUC-8: /, '') + ' (HUC-8 ' + sel.huc + ')'), {pct});
    return {why: `Only ${Math.round(pct)}% of this HUC-8 is in New Mexico. The Drought Monitor figure covers the whole HUC-8 while the wells cover only the New Mexico part, so they aren't compared.`};
  }
  if(!sel && !state.clickSelectedSites.size && state.statewideOk) return one('NM', 'New Mexico');
  if(sel || state.clickSelectedSites.size) return {why: 'Figures exist for counties, HUC-8s, HUC-10s and the state. It isn\'t compared for this selection because the boundaries wouldn\'t match; choose one of those for a same-boundary comparison.'};
  return null;
}
function usdmWeekly(W){
  const cols = [0, 1, 2, 3, 4].map(k => USDM.dates.map((_, i) => W.w.reduce((a, e) => a + e.w * USDM.c[e.fips][k][i], 0)));
  return {cols, dsci: USDM.dates.map((_, i) => cols.reduce((a, c) => a + c[i], 0))};
}
function usdmYearly(dsci){
  const by = new Map();
  USDM.dates.forEach((d, i) => { const y0 = +d.slice(0, 4), mo = +d.slice(5, 7), y = state.waterYear && mo >= 10 ? y0 + 1 : y0; let a = by.get(y); if(!a){ a = {s: 0, n: 0}; by.set(y, a); } a.s += dsci[i]; a.n++; });
  const m = new Map(); by.forEach((a, y) => { if(a.n >= 40) m.set(y, a.s / a.n); });
  return m;
}
function usdmAssoc(rows, key, detr){
  const ts = OT.theilSen(rows.map(r => r.y), rows.map(r => r.wl));
  const wlS = OT.normalScores(rows.map(r => detr ? r.wl - (ts.intercept + ts.slope * r.y) : r.wl)), xS = OT.normalScores(rows.map(r => r[key]));
  const mx = OT.mean(xS), my = OT.mean(wlS); let sxy = 0, sxx = 0, syy = 0; rows.forEach((_, i) => { sxy += (xS[i] - mx) * (wlS[i] - my); sxx += (xS[i] - mx) ** 2; syy += (wlS[i] - my) ** 2; });
  const r = sxx > 0 && syy > 0 ? sxy / Math.sqrt(sxx * syy) : 0;
  const lag1 = s => { let a = 0, b = 0, c = 0; const m = OT.mean(s); s.forEach((v, i) => { c += (v - m) ** 2; if(rows[i + 1] && rows[i + 1].y === rows[i].y + 1){ a += (v - m) * (s[i + 1] - m); b++; } }); return c > 0 && b ? a / c : 0; };
  const r1 = lag1(wlS) * lag1(xS), nEff = Math.min(rows.length, rows.length * (1 - r1) / (1 + r1));
  let lo = null, hi = null; if(nEff > 3.5){ const z = Math.atanh(Math.max(-.999, Math.min(.999, r))), se = 1 / Math.sqrt(nEff - 3); lo = Math.tanh(z - 1.96 * se); hi = Math.tanh(z + 1.96 * se); }
  return {r, nEff, lo, hi, wlS, xS};
}
// precipitation over the very same years and averaging period as the Drought Monitor row set
function usdmPrecipK(rows, pm, k, detr){
  const sub = rows.map(q => { let s = 0, n = 0; for(let j = 0; j < k; j++){ const v = pm.get(q.y - j); if(v != null){ s += v; n++; } } return n === k ? {y: q.y, wl: q.wl, p: s / k} : null; });
  const kept = sub.filter(Boolean); if(kept.length < 10) return null;
  sub.forEach((v, i) => { rows[i].p = v ? v.p : null; });
  const A = usdmAssoc(kept, 'p', detr);
  return {r: A.r, lo: A.lo, hi: A.hi, n: kept.length, same: kept.length === rows.length};
}
function usdmCompare(result, yearly){
  const pl = precip.last && precip.last.result === result ? precip.last.S : null, precipMap = pl ? new Map(pl.years.map((y, i) => [y, pl.tot[i]])) : null;
  const sign = (otFeet(state.otp.method) && state.valueMode === 'depth') ? -1 : 1, detr = document.getElementById('dr-detrend').checked;
  const all = [];
  for(let k = 1; k <= 5; k++){
    const rows = [];
    result.xvals.forEach((y, i) => { const v = result.medianSeries[i]; if(v == null) return; let s = 0, n = 0; for(let j = 0; j < k; j++){ const d = yearly.get(y - j); if(d != null){ s += d; n++; } } if(n === k) rows.push({y, wl: sign * v, d: s / k, nw: result.nSeries[i]}); });
    if(precipMap) for(let i = rows.length - 1; i >= 0; i--){ for(let j = 0; j < k; j++) if(precipMap.get(rows[i].y - j) == null){ rows.splice(i, 1); break; } }
    if(rows.length < 10) continue;
    const A = usdmAssoc(rows, 'd', detr);
    rows.forEach((q, i) => { q.wlS = A.wlS[i]; q.dS = A.xS[i]; });
    const P = precipMap ? usdmPrecipK(rows, precipMap, k, detr) : null;
    all.push({k, r: A.r, n: rows.length, nEff: A.nEff, lo: A.lo, hi: A.hi, rows, P});
  }
  if(!all.length) return null;
  const best = all.reduce((a, e) => e.r < a.r ? e : a), pick = document.getElementById('usdm-k').value;
  return {all, best, chosen: pick === 'best' ? best : (all.find(e => e.k === +pick) || best), detr};
}
let usdmCharts = [], usdmLast = null;
const usdmFmt = v => (v < 0 ? '−' : '+') + Math.abs(v).toFixed(2);
const usdmWord = E => { const a = -E.r; return a < 0.1 ? 'no clear link' : a < 0.3 ? 'weak link' : a < 0.6 ? 'moderate link' : 'strong link'; };
function renderUsdm(result){
  usdmCharts.forEach(c => c.destroy()); usdmCharts = []; usdmLast = null; usdmResult = result;
  const fu = document.getElementById('find-usdm'); fu.style.display = 'none'; fu.textContent = '';
  const W = result && result.xvals && result.xvals.length && !state.showAllWells ? usdmMatch() : null;
  if(!W || W.why){ showPanel('panel-usdm', false); if(W){ fu.style.display = ''; fu.textContent = 'U.S. Drought Monitor: ' + W.why; } return; }
  showPanel('panel-usdm', true);
  const K = chartInk(), W7 = usdmWeekly(W), yearly = usdmYearly(W7.dsci), C = usdmCompare(result, yearly);
  const dLast = new Date(USDM.last + 'T00:00:00Z').toLocaleDateString('en-US', {year: 'numeric', month: 'short', day: 'numeric', timeZone: 'UTC'});
  const how = (W.computed ? `Computed from the weekly Drought Monitor maps for the New Mexico part of ${W.name}` : `Published figures for ${W.name}`) + (W.pct != null && W.pct < 99.5 ? ` (${Math.round(W.pct)}% in New Mexico)` : '');
  document.getElementById('usdm-sub').textContent = `${how}. Data through ${dLast}. Source: National Drought Mitigation Center, USDA and NOAA.`;
  const n = USDM.dates.length - 1, tile = (v, s) => `<div class="hstat"><b>${v}</b><span>${s}</span></div>`;
  const shared = C ? C.chosen.rows.map(r => r.y) : [];
  const x0 = shared.length ? Math.floor(Math.min(...shared) - C.chosen.k + 1) : 2000, x1 = shared.length ? Math.max(...shared) + 1 : Math.ceil(USDM.x[n]);
  const xAxis = {type: 'linear', min: x0, max: x1, grid: {display: false}, ticks: {color: K.muted, maxRotation: 0, autoSkipPadding: 16, stepSize: 1, callback: v => Number.isInteger(v) ? String(v) : ''}};
  usdmCharts.push(new Chart(document.getElementById('usdm-area').getContext('2d'), {type: 'line',
    data: {datasets: USDM_CATS.map((c, k) => ({label: `${c[0]} ${c[1]}`, order: 5 - k, data: USDM.x.map((x, i) => ({x, y: W7.cols[k][i]})), borderWidth: 0, pointRadius: 0, pointHoverRadius: 0, backgroundColor: c[2], borderColor: c[2], fill: 'origin'}))},
    options: {responsive: true, maintainAspectRatio: false, animation: false, parsing: false, normalized: true, interaction: {mode: 'index', intersect: false}, layout: {padding: {right: STACK_RIGHT}},
      plugins: {legend: {display: false}, tooltip: {callbacks: {title: c => USDM.dates[c[0].dataIndex], label: c => `${USDM_CATS[c.datasetIndex][0]} or worse: ${c.raw.y.toFixed(1)}%`, footer: c => `DSCI ${Math.round(W7.dsci[c[0].dataIndex])}`}}},
      scales: {x: xAxis, y: {min: 0, max: 100, afterFit: ax => { ax.width = STACK_LEFT; }, grid: {color: K.border}, ticks: {color: K.muted, stepSize: 25}, title: {display: true, text: '% of area', color: K.muted}}}}}));
  renderKey('key-usdm-area', USDM_CATS.map(c => ({kind: 'box', color: c[2], edge: 'rgba(0,0,0,.25)', label: c[0] + ' ' + c[1]})).concat([{kind: 'box', color: 'transparent', edge: K.muted, label: 'Blank: no drought category'}]));
  const note = document.getElementById('usdm-note'), statsEl = document.getElementById('usdm-stats'), wrap = document.getElementById('usdm-compare-wrap');
  if(!C){
    wrap.style.display = 'none'; statsEl.innerHTML = ''; fu.style.display = ''; fu.textContent = 'U.S. Drought Monitor: fewer than 10 years in common with these water levels, so there is no comparison.';
    note.textContent = 'Water levels and the Drought Monitor need at least 10 years in common for a comparison. The record starts in 2000, so widen the period shown or choose an area with more recent measurements.';
    return;
  }
  wrap.style.display = '';
  const E = C.chosen, mid = y => state.waterYear ? y + .25 : y + .5;
  usdmCharts.push(new Chart(document.getElementById('usdm-compare').getContext('2d'), {type: 'line',
    data: {datasets: [
      {label: 'Water level' + (C.detr ? ', trend removed' : '') + (STACK_NARROW ? '' : ' (up = more water)'), data: E.rows.map(r => ({x: mid(r.y), y: r.wlS})), borderColor: K.water, backgroundColor: K.water, borderWidth: 2.25, pointRadius: 2, pointHoverRadius: 4},
      {label: `Drought Monitor, ${E.k}-year, flipped` + (STACK_NARROW ? '' : ' (up = less drought)'), data: E.rows.map(r => ({x: mid(r.y), y: -r.dS})), borderColor: K.index, backgroundColor: K.index, borderWidth: 1.75, borderDash: [5, 3], pointRadius: 0, pointHoverRadius: 4}]},
    options: {responsive: true, maintainAspectRatio: false, animation: false, interaction: {mode: 'index', intersect: false}, layout: {padding: {right: STACK_RIGHT}},
      plugins: {legend: {display: false},
        tooltip: {callbacks: {title: c => String(E.rows[c[0].dataIndex].y), label: c => c.datasetIndex === 0 ? `Water level: ${usdmFmt(c.raw.y)} SD (${E.rows[c.dataIndex].nw} wells)` : `Drought severity: DSCI ${Math.round(E.rows[c.dataIndex].d)}`}}},
      scales: {x: Object.assign({}, xAxis), y: {min: -3, max: 3, afterFit: ax => { ax.width = STACK_LEFT; }, grid: {color: K.border}, ticks: {color: K.muted, stepSize: 1}, title: {display: true, text: 'Standardized (SD)', color: K.muted}}}}}));
  renderKey('key-usdm-compare', [
    {kind: 'line', color: K.water, width: 2.25, marker: 'circle', label: 'Water level' + (C.detr ? ', trend removed' : '') + ' (up = more water)', ds: [0]},
    {kind: 'line', color: K.index, width: 1.75, dash: '5,3', label: `Drought severity, ${E.k}-year average, flipped (up = less drought)`, ds: [1]}], usdmCharts[usdmCharts.length - 1]);
  const hiY = E.rows.filter(r => r.dS > 1), mHi = hiY.length ? OT.mean(hiY.map(r => r.wlS)) : null;
  const range = E.lo == null ? 'range not available' : `95% range ${usdmFmt(E.lo)} to ${usdmFmt(E.hi)}`;
  statsEl.innerHTML = tile(`r = ${usdmFmt(E.r)}`, `${usdmWord(E)}; ${range}; ${E.n} years`) +
    tile(`${E.k} yr`, E.k === C.best.k ? 'Drought Monitor period, best fit of 1 to 5 years' : `your choice; best fit is ${C.best.k} yr (r = ${usdmFmt(C.best.r)})`) +
    (mHi != null ? tile(`${usdmFmt(mHi)} SD`, `water level in the ${hiY.length} years of worst drought (${hiY.map(r => r.y).join(', ')})`) : '') +
    (E.P ? tile(`r = ${usdmFmt(E.P.r)}`, `precipitation over the same ${E.P.n} years and ${E.k}-year period; positive means water is lower when it's drier`) : '');
  const thin = E.rows.filter(r => r.nw < OT_THIN).length, spans0 = E.lo != null && E.lo <= 0 && E.hi >= 0;
  note.textContent = `A negative r means water levels are lower when drought is worse. ${spans0 ? 'The 95% range includes zero, so this record cannot rule out no link. ' : ''}${E.k === C.best.k && document.getElementById('usdm-k').value === 'best' ? 'The period is the best of five tried, which flatters r. ' : ''}By period, r is ${C.all.map(e => `${e.k} yr ${usdmFmt(e.r)}`).join(', ')}. ${E.P ? `For precipitation over the same years: ${C.all.filter(e => e.P).map(e => `${e.k} yr ${usdmFmt(e.P.r)}`).join(', ')}. ` : ''}${C.best.k === 5 ? 'The link is still strengthening at 5 years, the longest period tried. ' : ''}${thin ? `${thin} of these ${E.n} year${E.n === 1 ? '' : 's'} ${thin === 1 ? 'has' : 'have'} fewer than ${OT_THIN} wells. ` : ''}${C.detr ? 'The trend removed here is the one over these years, not the whole record. ' : ''}`;
  fu.style.display = ''; fu.textContent = `U.S. Drought Monitor, ${E.rows[0].y}–${E.rows[E.rows.length - 1].y}: ${usdmWord(E)} (r = ${usdmFmt(E.r)}, ${range}), using the ${E.k}-year average of drought severity.${spans0 ? ' The range includes zero, so no link cannot be ruled out.' : ''}${E.P ? ` Precipitation over the same ${E.P.n} years and period: r = ${usdmFmt(E.P.r)}.` : ''}`;
  usdmLast = {W, W7, C, yearly};
}
let usdmResult = null;
// only one area applies at a time, so the other lists shouldn't keep showing an old choice
{ const ids = ['county-select', 'ose-select', 'huc-select', 'huc10-select', 'aquext-select', 'studyarea-select'];
  ids.forEach(id => document.getElementById(id).addEventListener('change', e => { if(!e.target.value) return; ids.forEach(o => { if(o !== id && !(id === 'huc10-select' && o === 'huc-select')) document.getElementById(o).value = ''; }); })); }
document.getElementById('usdm-k').addEventListener('change', () => { if(usdmResult) renderUsdm(usdmResult); });
document.getElementById('btn-export-usdm-weekly').addEventListener('click', () => {
  const W = usdmResult && usdmMatch(); if(!W || W.why){ toast('Select a county or HUC-8 first.'); return; }
  const w = usdmWeekly(W), rows = [['map_date', 'pct_d0_or_worse', 'pct_d1_or_worse', 'pct_d2_or_worse', 'pct_d3_or_worse', 'pct_d4_or_worse', 'dsci', 'area']], desc = W.name;
  USDM.dates.forEach((d, i) => rows.push([d, ...w.cols.map(c => +c[i].toFixed(2)), +w.dsci[i].toFixed(1), desc]));
  downloadCsv('usdm_weekly.csv', rows);
});
document.getElementById('btn-export-usdm-yearly').addEventListener('click', () => {
  if(!usdmLast){ toast('No Drought Monitor comparison to export yet.'); return; }
  const E = usdmLast.C.chosen, rows = [['year', 'dsci_annual', 'dsci_' + E.k + 'yr', 'dsci_' + E.k + 'yr_normal_score', 'precip_in_' + E.k + 'yr', 'water_level_normal_score' + (usdmLast.C.detr ? '_trend_removed' : ''), 'wells_in_year']];
  E.rows.forEach(r => rows.push([r.y, +usdmLast.yearly.get(r.y).toFixed(1), +r.d.toFixed(1), +r.dS.toFixed(3), r.p == null ? '' : +r.p.toFixed(2), +r.wlS.toFixed(3), r.nw]));
  downloadCsv('usdm_vs_water_level_yearly.csv', rows);
});
function compositeAxisTitle(){
  const m = state.otp.method;
  if(m === 'ns') return 'Composite normal score (SD units, up = more water)';
  if(m === 'z') return 'Composite z-score (SD units, up = more water)';
  return state.valueMode === 'elevation' ? 'Change in water-surface elevation since first year (ft, up = more water)' : 'Change in depth to water since first year (ft, deeper ↓)';
}
function renderChart(){
  document.getElementById('key-hydro').innerHTML = '';
  document.getElementById('ctx-area').textContent = state.areaSelection ? (state.areaSelection.label || 'Selected area') : (state.clickSelectedSites.size ? state.clickSelectedSites.size + ' hand-picked wells' : (state.statewideOk ? 'Statewide' : 'No area selected'));
  try{ renderCompStrip(null); }catch(e){}
  try{ precipUpdate(null); }catch(e){}
  try{ renderUsdm(null); }catch(e){ console.warn('usdm', e); }
  const empty = document.getElementById('hydrograph-empty');
  const canvas = document.getElementById('hydrograph-canvas');
  const set = state.activeSet;
  updateAccSummaries(); // keeps the period slider + group summaries in sync even when no composite can be drawn
  if(state.showAllWells && set && set.size){ renderAllWells(set); return; }
  window._lastOverview = null;
  if(!(state.areaSelection || state.clickSelectedSites.size) && !state.statewideOk){
    // nothing picked yet: don't build a statewide composite on open (tens of thousands of wells)
    empty.style.display = 'flex'; canvas.style.display = 'none';
    empty.querySelector('b').textContent = 'Pick an area or wells to build a composite';
    empty.querySelector('span').textContent = 'Draw a polygon, choose a county, HUC-8, aquifer or study area, or click wells on the map (zoom in to see them). ' + (set && set.size ? 'Or build one from all ' + set.size.toLocaleString() + ' wells that pass your filters (slower).' : '');
    const btn = document.getElementById('btn-show-all-wells');
    if(btn){ btn.style.display = set && set.size ? 'inline-block' : 'none'; btn.textContent = 'Build statewide composite'; btn.dataset.statewide = '1'; }
    if(chart){ chart.destroy(); chart = null; }
    ['stat-nqual','stat-npoints','stat-meanchg','stat-medchg'].forEach(id=>{ const e = document.getElementById(id); e.textContent = '–'; e.title = ''; });
    window._lastComposite = null; window._lastGroups = null; window._lastSeasonOverlays = null;
    if(state.qualifyingSites.size || state.algoQualifyingSites.size){ state.qualifyingSites = new Set(); state.algoQualifyingSites = new Set(); restyleMarkers(); }
    const ex = document.getElementById('explain-text');
    if(ex) ex.textContent = 'Nothing is selected yet. Draw a polygon, pick an area from the Area tab, or click wells on the map (well points appear once you zoom in to about county scale or pick an area). The composite is built from the selected wells; a statewide composite of every well is available with the button in the chart, but it takes a few seconds.';
    return;
  }
  { const btn = document.getElementById('btn-show-all-wells'); if(btn) delete btn.dataset.statewide; }
  const result = computeComposite();
  const o = state.otp;

  document.getElementById('drawer-sub').textContent = set && set.size ? `${set.size.toLocaleString()} wells selected` : 'Select wells to build a composite';

  const clearStats = ()=>{
    ['stat-nqual','stat-npoints','stat-meanchg','stat-medchg'].forEach(id=>{ const e = document.getElementById(id); e.textContent='–'; e.title=''; });
  };

  if(!result){
    setFindings('No composite for this selection', 'The Water levels tab says what is missing.');
    empty.style.display = 'flex';
    canvas.style.display = 'none';
    const hasSelection = set && set.size > 0, d = otLastDiag;
    empty.querySelector('b').textContent = !hasSelection ? 'No wells selected yet' : (d && !d.ok ? 'No well has a long enough record' : 'Too few wells in any one year');
    empty.querySelector('span').textContent =
      !hasSelection ? "Draw a polygon, pick a county/HUC‑8, or click wells on the map, then the composite is built from every well with enough years of data."
      : (d && !d.ok)
        ? `None of the ${d.cand.toLocaleString()} selected wells has ${o.minYears}+ years of data spanning ${o.minSpan}+ years in the period shown. Lower "Min. years" / "Min. span" in Composite method, widen the period, or use "Show all selected wells" to see what exists.`
        : d ? `${d.ok.toLocaleString()} wells pass the record rules, but no year has ${o.minN} of them measured (the most in any year is ${d.maxN}). Lower "Min. wells per year" or select more wells.`
        : 'No composite could be built with the current settings.';
    { const b = document.getElementById('btn-show-all-wells'); if(b){ b.style.display = hasSelection ? 'inline-block' : 'none'; b.textContent = `Show all ${set ? set.size.toLocaleString() : 0} selected well(s) anyway`; } }
    if(chart){ chart.destroy(); chart=null; }
    clearStats();
    window._lastComposite = null;
    document.getElementById('despike-removed-note').textContent = '';
    if(state.qualifyingSites.size || state.algoQualifyingSites.size){
      state.qualifyingSites = new Set(); state.algoQualifyingSites = new Set(); restyleMarkers();
    }
    updateExplainPanel(null, set);
    return;
  }

  state.algoQualifyingSites = new Set(result.algoQualifying);

  if(!result.qualifying.length){
    // Every well the algorithm would have used has been manually excluded.
    empty.style.display = 'flex';
    canvas.style.display = 'none';
    empty.querySelector('b').textContent = 'All matching wells excluded';
    empty.querySelector('span').textContent =
      `${result.algoQualifying.length} well(s) pass the composite rules but were manually excluded. Click one of their markers (still ringed on the map) and choose "Include in composite" to bring it back.`;
    if(chart){ chart.destroy(); chart=null; }
    clearStats();
    window._lastComposite = null;
    document.getElementById('despike-removed-note').textContent = '';
    state.qualifyingSites = new Set();
    restyleMarkers();
    updateExplainPanel(result, set, true);
    return;
  }

  empty.style.display = 'none';
  canvas.style.display = 'block';
  document.getElementById('hydro-sub').textContent = compositeAxisTitle() + '. Grey bars count the wells measured each year.';

  const {labels, xvals, qualifying, poolSize, perWell, meanSeries, medianSeries, minSeries, maxSeries, nSeries, despikeRemoved} = result;
  state.qualifyingSites = new Set(qualifying);
  if(state.chartHighlightSite!=null && !state.qualifyingSites.has(state.chartHighlightSite)){
    state.chartHighlightSite = null; // the previously-highlighted well dropped out of the composite
  }
  restyleMarkers();

  const border = getComputedStyle(document.body).getPropertyValue('--border').trim();
  const accent = getComputedStyle(document.body).getPropertyValue('--accent').trim();
  const warn = getComputedStyle(document.body).getPropertyValue('--warn').trim();
  const muted = getComputedStyle(document.body).getPropertyValue('--muted').trim();
  const units = otUnits();
  const surf = getComputedStyle(document.body).getPropertyValue('--surface-1').trim() || '#ffffff';

  const datasets = [];
  const compareOn = state.seasonCompare.enabled && state.seasonCompare.keys.size > 0;
  const groupOn = state.group.mode !== 'off' && !compareOn;

  if(state.showBand && !compareOn && !groupOn && result.band && result.band.B){
    datasets.push({ label:'95% band (upper)', data:maxSeries, borderWidth:0, pointRadius:0, backgroundColor:hexA(warn,0.14), fill:'+1', tension:0.15, order:9, spanGaps:false });
    datasets.push({ label:'95% band (lower)', data:minSeries, borderWidth:0, pointRadius:0, backgroundColor:hexA(warn,0.14), fill:false, tension:0.15, order:9, spanGaps:false });
  }

  const HIGHLIGHT_COLOR = '#e0455c';
  {
    const note = document.getElementById('spaghetti-note');
    if(note){
      const tooMany = state.showSpaghetti && !compareOn && perWell.length > SPAGHETTI_CAP();
      note.textContent = tooMany ? `${perWell.length.toLocaleString()} wells qualify — more than the ${SPAGHETTI_CAP()} line limit, so individual lines are hidden. Raise the limit or narrow the filters.` : '';
      note.style.display = tooMany ? 'block' : 'none';
    }
  }
  const crowded = perWell.length > 60;
  if(state.showSpaghetti && !compareOn && perWell.length <= SPAGHETTI_CAP()){
    const spaghettiPalette = ['#c1652f','#2f7fc1','#7a9c3f','#a26bc2','#c9a227','#6b7fd4','#c25d8f','#5a8f8c','#b5533c','#3f8f7a','#8a6bb0','#c98f3e'];
    const dashPatterns = [[], [5,3], [1,2], [7,2,1,2]];
    perWell.forEach((pw,idx)=>{
      const isHi = pw.site === state.chartHighlightSite;
      const color = spaghettiPalette[idx % spaghettiPalette.length];
      const dash = dashPatterns[Math.floor(idx/spaghettiPalette.length) % dashPatterns.length];
      datasets.push({
        label:'well_'+pw.site, data: pw.values,
        borderColor: isHi ? HIGHLIGHT_COLOR : hexA(color, crowded ? 0.4 : 0.6),
        borderWidth: isHi ? 3.2 : (crowded ? 0.9 : 1.4),
        borderDash: (isHi || crowded) ? [] : dash,
        pointRadius:0, spanGaps:true, tension:0.1, order: isHi ? 4 : 5
      });
    });
  }

  window._lastGroups = null;
  const gres = groupOn ? computeGroups(result) : null;
  if(groupOn && gres.groups.length){
    gres.groups.forEach(gp=>{
      datasets.push({ label: gp.label+' mean', data: gp.meanSeries, borderColor: gp.color, backgroundColor:'transparent',
        borderWidth:2.5, pointRadius:2.5, pointBackgroundColor:gp.color, tension:0.15, order:1, _show:true });
      datasets.push({ label: gp.label+' median', data: gp.medianSeries, borderColor: gp.color, backgroundColor:'transparent',
        borderWidth:1.6, borderDash:[5,3], pointRadius:2, pointStyle:'rectRot', pointBackgroundColor:gp.color, tension:0.15, order:2, _show:true });
    });
    window._lastGroups = gres.groups;
  }
  const groupsShown = groupOn && gres.groups.length > 0;
  {
    const info = document.getElementById('group-info');
    if(info){
      if(!groupOn) info.textContent = state.group.mode==='off' ? '' : 'Turn off "Compare seasons" to group wells.';
      else if(gres.cluster && gres.fail) info.textContent = `Not enough wells cover enough of the record to form ${state.group.n} clusters (each needs 3+ wells covering 60% of the years with ${o.minN}+ wells). Try fewer clusters, a larger area or a shorter period.`;
      else if(gres.cluster) info.textContent = `${gres.cl.members.length} of ${perWell.length} wells clustered over ${gres.cl.win[0]}–${gres.cl.win[gres.cl.win.length-1]} (wells must cover 60% of those years); ${gres.cl.interp} interior gap value(s) were interpolated for the clustering only, never for the plotted lines. Cluster labels give each cluster's median well trend (+ = rising). Per-well cluster numbers are in the per-well statistics CSV.`;
      else if(!gres.groups.length) info.textContent = 'None of the qualifying wells has a value for this depth measure.';
      else if(gres.categorical) info.textContent = (gres.total <= state.group.n ? `Showing all ${gres.total} ${GROUP_MODE_LABELS[state.group.mode]} categor${gres.total===1?'y':'ies'} among the qualifying wells.` : `Showing the ${state.group.n} largest of ${gres.total} ${GROUP_MODE_LABELS[state.group.mode]} categories among the qualifying wells; the rest are combined as "All other".`) + (['extent','studyarea'].includes(state.group.mode) ? ' Wells in overlapping areas appear in each of their groups.' : '');
      else info.textContent = `Groups split at ${gres.breaks.map(b=>b.toLocaleString()).join(', ')} ft` + (state.group.breaks && state.group.breaks.length ? ' (your breakpoints).' : ' (evenly by well count among the qualifying wells).') + (gres.unknown ? ` ${gres.unknown} well(s) without this value are left out of the groups.` : '');
      if(groupOn && gres.groups.length) info.textContent += ` Each group needs ${o.minN}+ wells in a year to plot that year.`;
    }
  }
  if(groupsShown){
    // group lines replace the single overall median/mean
  } else if(compareOn){
    const overlays = computeSeasonalOverlays(result);
    overlays.forEach(ov=>{
      datasets.push({ label: ov.label+' mean', data: ov.meanSeries, borderColor: ov.color, backgroundColor:'transparent',
        borderWidth:2.5, pointRadius:2.5, pointBackgroundColor:ov.color, tension:0.15, order:1, _show:true });
      datasets.push({ label: ov.label+' median', data: ov.medianSeries, borderColor: ov.color, backgroundColor:'transparent',
        borderWidth:1.6, borderDash:[5,3], pointRadius:2, pointStyle:'rectRot', pointBackgroundColor:ov.color, tension:0.15, order:2, _show:true });
    });
    window._lastSeasonOverlays = overlays;
  } else {
    datasets.push({
      label:'Mean', data: meanSeries, borderColor: accent, backgroundColor:hexA(accent,0.12),
      borderWidth:2.5, pointRadius: nSeries.map(v=> v < OT_THIN ? 4 : 2.5), pointBorderWidth: nSeries.map(v=> v < OT_THIN ? 2 : 1), pointBackgroundColor: nSeries.map(v=> v < OT_THIN ? surf : accent), tension:0.15, order:1, _show:true, spanGaps:false
    });
    datasets.push({
      label:'Median', data: medianSeries, borderColor: warn, backgroundColor:'transparent',
      borderWidth:2, borderDash:[5,3], pointRadius: nSeries.map(v=> v < OT_THIN ? 4 : 2.5), pointBorderWidth: nSeries.map(v=> v < OT_THIN ? 2 : 1), pointStyle:'rectRot', pointBackgroundColor: nSeries.map(v=> v < OT_THIN ? surf : warn), tension:0.15, order:2, _show:true, spanGaps:false
    });
    window._lastSeasonOverlays = null;
  }
  if(groupsShown) window._lastSeasonOverlays = null;
  // ---- overlays: precomputed kriged average and/or a user reference hydrograph (chain-linked feet only) ----
  window._lastRef = null; window._lastKrig = null;
  document.getElementById('krig-offer').style.display = state.krig && state.krigShow && !otFeet(o.method) ? '' : 'none';
  const overlaysR = [];
  if(state.krig && state.krigShow) overlaysR.push({R: state.krig, color: '#2a9d8f', status: 'krig-status', slot: '_lastKrig', alignYear: state.krig.base});
  if(state.ref) overlaysR.push({R: state.ref, color: '#6250d6', status: 'ref-status', slot: '_lastRef'});
  if(overlaysR.length && !groupsShown && !compareOn){
    for(const ov of overlaysR){
      const st = document.getElementById(ov.status), R = ov.R;
      if(!otFeet(o.method)){ if(st && ov.slot === '_lastRef') st.textContent = `${R.name} is loaded; switch the composite to a feet method (matched wells or chain-linked) to see it.`; continue; }
      const sign = state.valueMode === 'elevation' ? 1 : -1;   // depth mode plots change in depth to water
      const byY = new Map(R.rows.map(r=>[r.year, r]));
      let k0 = -1;
      if(ov.alignYear != null){ const i = xvals.indexOf(ov.alignYear); if(i >= 0 && medianSeries[i] != null) k0 = i; }
      if(k0 < 0) for(let i=0;i<xvals.length;i++){ if(medianSeries[i] != null && byY.has(xvals[i])){ k0 = i; break; } }
      if(k0 < 0){ if(st && ov.slot === '_lastRef') st.textContent = `${R.name} has no year in common with the composite.`; continue; }
      const off = medianSeries[k0] - sign * byY.get(xvals[k0]).chg;
      const val = xvals.map(y=> byY.has(y) ? off + sign*byY.get(y).chg : null);
      const se = xvals.map(y=> byY.has(y) && byY.get(y).se != null ? byY.get(y).se : null);
      const hasSe = se.some(v=>v != null);
      if(hasSe){
        datasets.push({ label:ov.slot+'_hi', data: val.map((v,i)=> v==null || se[i]==null ? null : v + 1.96*se[i]), borderWidth:0, pointRadius:0, backgroundColor:hexA(ov.color,0.13), fill:'+1', tension:0.15, order:8, spanGaps:true });
        datasets.push({ label:ov.slot+'_lo', data: val.map((v,i)=> v==null || se[i]==null ? null : v - 1.96*se[i]), borderWidth:0, pointRadius:0, backgroundColor:hexA(ov.color,0.13), fill:false, tension:0.15, order:8, spanGaps:true });
      }
      datasets.push({ label: R.name, data: val, borderColor: ov.color, backgroundColor: ov.color, borderWidth:2, pointRadius:1.5, tension:0.15, order:3, _show:true, _ref:true, _se:se, spanGaps:true });
      window[ov.slot] = {name: R.name, val, se, alignedAt: xvals[k0]};
      if(st && ov.slot === '_lastRef') st.textContent = `${R.name}: ${R.rows.length} years, aligned to the composite in ${xvals[k0]}` + (hasSe ? ', with its 95% range.' : '.');
    }
  }
  // wells per year (per step for chain-linked), on a hidden right-hand axis along the bottom of the chart
  const maxN = Math.max(1, ...nSeries);
  datasets.push({ type:'bar', label: o.method === 'chain' ? 'Wells in step' : 'Wells in year', data: nSeries, yAxisID:'yN',
    backgroundColor: nSeries.map(v=> v >= o.minN ? hexA(muted, 0.22) : 'rgba(224,69,92,.25)'), borderWidth:0, barPercentage:0.9, categoryPercentage:1, order:20, _show:true, _nbar:true });

  if(chart) chart.destroy();
  chart = new Chart(canvas.getContext('2d'), {
    type:'line',
    data:{labels, datasets},
    options:{
      responsive:true, maintainAspectRatio:false, animation:{duration:250},
      interaction:{mode:'index', intersect:false},
      onClick: (evt, elements, c) => {
        const pts = c.getElementsAtEventForMode(evt, 'nearest', {intersect:false}, true);
        if(!pts.length) return;
        const ds = c.data.datasets[pts[0].datasetIndex];
        if(!ds.label || !ds.label.startsWith('well_')) return;
        handleChartWellClick(parseInt(ds.label.slice(5), 10));
      },
      plugins:{
        legend:{display:false},
        tooltip:{
          filter: item => !!(item.dataset && item.dataset._show),
          callbacks:{
            title: items => items[0].label,
            label: item => item.dataset._nbar
              ? `${item.dataset.label}: ${item.raw}${item.raw < o.minN ? ' (below the minimum of ' + o.minN + ', year left empty)' : ''}`
              : `${item.dataset.label}: ${item.raw==null ? 'n/a' : item.raw.toFixed(units === 'SD' ? 3 : 2)+' '+units}`,
            afterLabel: item => {
              const lab = item.dataset.label, i = item.dataIndex, extra = [];
              if((lab === 'Mean' || lab === 'Median') && nSeries[i] < OT_THIN) extra.push('only ' + nSeries[i] + ' wells: treat this year with caution');
              if(lab === 'Mean' && result.anchorSeries && result.anchorSeries[i] != null) extra.push('step measured from ' + result.anchorSeries[i] + ' (wells measured in both years)');
              if(lab === 'Ref' || item.dataset._ref){ const rr = item.dataset._se && item.dataset._se[i]; return rr ? '95% range \u00b1' + (1.96*rr).toFixed(1) + ' ft' : ''; }
              if(lab !== 'Median' || !result.band || !result.band.B) return extra.join('\n');
              const lo = minSeries[item.dataIndex], hi = maxSeries[item.dataIndex];
              return (lo == null ? '' : `95% band ${lo.toFixed(units === 'SD' ? 2 : 1)} to ${hi.toFixed(units === 'SD' ? 2 : 1)} ${units}`) + (extra.length ? '\n' + extra.join('\n') : '');
            }
          }
        },
        gapBreak:{ xvals, markColor: muted, bandColor: hexA(muted, 0.08) }
      },
      scales:{
        x:{ offset:true, grid:{display:false}, ticks:{color:muted, maxRotation:0, autoSkipPadding:16} },
        y:{
          reverse: otFeet(o.method) && state.valueMode === 'depth',  // standardized values already point up = more water
          grid:{color:border}, ticks:{color:muted}, afterFit: ax => { ax.width = STACK_LEFT; },
          title:{display:true, text: otFeet(o.method) ? (state.valueMode === 'elevation' ? 'Change, ft (up = more water)' : 'Change, ft (deeper = down)') : 'SD (up = more water)', color:muted}
        },
        yN:{ position:'right', display:true, min:0, max:maxN*3, grid:{display:false},
             afterBuildTicks: ax => { const st = [1,2,5,10,20,25,50,100,200,250,500,1000,2000,2500,5000,10000].find(v => maxN / v <= 4) || Math.ceil(maxN/4);
               const t = []; for(let v=0; v<=maxN; v+=st) t.push({value:v}); ax.ticks = t; },
             ticks:{color:muted, precision:0},
             afterFit: ax => { ax.width = STACK_RIGHT; }, title:{display:true, text: o.method === 'chain' ? 'Wells linking year' : 'Wells per year', color:muted, align:'start'} }
      }
    }
  });
  hydroKey();

  const excludedCount = state.algoQualifyingSites.size - qualifying.length;
  document.getElementById('stat-nqual').textContent = qualifying.length.toLocaleString()+' / '+poolSize.toLocaleString()
    + (excludedCount > 0 ? ` (${excludedCount} excluded)` : '');
  document.getElementById('stat-npoints').textContent = medianSeries.filter(v=>v!=null).length;
  const dec = units === 'SD' ? 2 : 1;
  const fmtChg = (a,b)=>{
    if(a==null||b==null) return '–';
    const d = b-a;
    return (d>=0?'+':'')+d.toFixed(dec)+' '+units;
  };
  const firstLast = arr=>[arr.find(v=>v!=null), [...arr].reverse().find(v=>v!=null)];
  const tEl = document.getElementById('stat-meanchg'), mEl = document.getElementById('stat-medchg');
  const ct = result.compTrend;
  tEl.textContent = ct ? (ct.slope>=0?'+':'') + ct.slope.toFixed(units === 'SD' ? 3 : 2) + ' ' + units : '–';
  tEl.title = ct ? `Theil–Sen slope of the composite median of all qualifying wells over ${ct.n} years (Mann–Kendall p = ${ct.p.toFixed(3)})` : 'Needs 4+ plotted years';
  if(groupsShown && window._lastGroups){
    mEl.textContent = window._lastGroups.map(gp=>{ const [f,l] = firstLast(gp.medianSeries); return gp.label.split(' (')[0]+' '+fmtChg(f,l); }).join(' · ');
    mEl.title = 'Median change, first to last plotted year, per group';
  } else if(compareOn && window._lastSeasonOverlays){
    mEl.textContent = window._lastSeasonOverlays.map(ov=>{ const [f,l] = firstLast(ov.medianSeries); return ov.label.slice(0,3)+' '+fmtChg(f,l); }).join(' · ');
    mEl.title = 'Median change, first to last plotted year, per season';
  } else {
    const [f,l] = firstLast(medianSeries);
    mEl.textContent = fmtChg(f,l); mEl.title = 'Composite median, last plotted year minus first';
  }

  window._lastComposite = {labels, xvals, meanSeries, medianSeries, minSeries, maxSeries, nSeries, anchorSeries: result.anchorSeries, band: result.band, qualifying, poolSize, perWell, wells: result.wells, ids: qualifying.map(s=>SITES[s][0]), method: o.method, compTrend: result.compTrend, prov: null};
  try{ renderCompStrip(result); }catch(e){ console.warn('strip', e); }
  try{ precipUpdate(result); }catch(e){ console.warn('precip', e); }
  try{ renderUsdm(result); }catch(e){ console.warn('usdm', e); }
  document.getElementById('despike-removed-note').textContent = state.despike.enabled
    ? (despikeRemoved > 0 ? `${despikeRemoved} likely bad reading(s) removed from wells in this composite.` : 'No likely bad readings found in this composite.')
    : '';
  updateExplainPanel(result, set, false);
  updateAccSummaries();
}
// Chart.js draws an axis title on ONE line unless it gets an array; a long title on a short axis is
// clipped at both ends. Break the text into lines that fit the axis length (px) so it always wraps.
function wrapAxisTitle(text, axisPx){
  const maxChars = Math.max(14, Math.floor((axisPx || 300) / 6.6) - 2);
  if(String(text).length <= maxChars) return text;
  const lines = []; let cur = '';
  String(text).split(/\s+/).forEach(w=>{
    if(cur && (cur + ' ' + w).length > maxChars){ lines.push(cur); cur = w; } else cur = cur ? cur + ' ' + w : w;
  });
  if(cur) lines.push(cur);
  return lines;
}
function yAxisTitle(){
  if(useUsgsNorm()) return 'Normalized water level (% of each well\'s range; up = higher water)';
  if(state.valueMode === 'elevation'){
    return state.normalize ? 'Water-surface elevation anomaly (ft)' : 'Water-surface elevation (ft, higher ↑ = more water)';
  }
  return state.normalize ? 'Depth-to-water anomaly (ft, deeper ↓)' : 'Depth-to-water (ft below ground, deeper ↓)';
}
function hexA(hex, a){
  hex = hex.replace('#','').trim();
  if(hex.length===3) hex = hex.split('').map(c=>c+c).join('');
  const r=parseInt(hex.slice(0,2),16), g=parseInt(hex.slice(2,4),16), b=parseInt(hex.slice(4,6),16);
  return `rgba(${r},${g},${b},${a})`;
}


/* -------------------------------------------------------------------- */
/* 15. Export CSV                                                        */
/* -------------------------------------------------------------------- */
function downloadCsv(filename, rows){
  const csv = rows.map(r => r.map(v=>{
    if(v==null) return '';
    let s = String(v);
    if(typeof v !== 'number' && /^[=+\-@\t\r]/.test(s) && !/^[-+]?\d/.test(s)) s = "'" + s;   // spreadsheet formula injection guard
    return /[",\n]/.test(s) ? '"'+s.replace(/"/g,'""')+'"' : s;
  }).join(',')).join('\n');
  const blob = new Blob([csv], {type:'text/csv'});
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a');
  a.href = url; a.download = filename;
  document.body.appendChild(a); a.click(); document.body.removeChild(a);
  URL.revokeObjectURL(url);
}
document.getElementById('btn-export-sites').addEventListener('click', ()=>{
  const set = state.activeSet;
  if(!set || !set.size){ toast('No wells selected.'); return; }
  const rows = [['site_id','longitude','latitude','source','aquifer_extent','study_areas','aquifer_usgs_broad','formation','elevation_ft','well_depth_ft','n_readings','first_year','last_year','min_depth_to_water_ft','max_depth_to_water_ft','mean_depth_to_water_ft','usgs_site_id']];
  set.forEach(s=>{
    const r = SITES[s];
    const aquifer = r[12]>=0 ? AQUIFERS[r[12]] : '';
    const formation = r[13]>=0 ? FORMATIONS[r[13]] : '';
    const aquiferExtent = r[15].map(i=>AQUIFER_EXTENT_NAMES[i]).join('; ');
    const studyAreas = (r[16]&&r[16].length) ? r[16].map(i=>STUDY_AREA_NAMES[i]).join('; ') : '';
    rows.push([r[0], r[1], r[2], r[3]>=0?SOURCES[r[3]]:'', aquiferExtent, studyAreas, aquifer, formation, r[14], r[4], r[5], r[6], r[7], r[8], r[9], r[10], r[11]]);
  });
  downloadCsv('nm_groundwater_selected_wells.csv', rows);
  toast('Exported '+set.size+' wells.');
});
document.getElementById('btn-toggle-explain').addEventListener('click', ()=>{
  const panel = document.getElementById('explain-panel');
  const nowHidden = panel.classList.toggle('hidden');
  document.getElementById('btn-toggle-explain').classList.toggle('active', !nowHidden);
});
document.getElementById('explain-close').addEventListener('click', ()=>{
  document.getElementById('explain-panel').classList.add('hidden');
  document.getElementById('btn-toggle-explain').classList.remove('active');
});
document.getElementById('export-list').addEventListener('click', () => { document.getElementById('export-menu').open = false; });
document.addEventListener('click', e => { const m = document.getElementById('export-menu'); if(m.open && !m.contains(e.target)) m.open = false; });
document.getElementById('btn-export-drought').addEventListener('click', () => {
  const L = precip.last; if(!L || !L.C){ toast('No drought comparison to export yet.'); return; }
  const E = L.C.chosen, rows = [['year', 'precipitation_in', 'precip_index_' + E.k + 'yr', 'water_level_sd' + (L.C.detr ? '_trend_removed' : ''), 'drought_year', 'wet_year', 'wells_in_year']];
  L.result.xvals.forEach((y, i) => { const s = L.S.years.indexOf(y), P = E.spi.has(y) ? E.spi.get(y) : null, W = L.C.sgi.has(y) ? L.C.sgi.get(y) : null;
    rows.push([y, s >= 0 && L.S.tot[s] != null ? +L.S.tot[s].toFixed(2) : '', P == null ? '' : +P.toFixed(3), W == null ? '' : +W.toFixed(3), P != null && P < -1 ? 1 : 0, P != null && P > 1 ? 1 : 0, L.result.nSeries[i]]); });
  downloadCsv('nm_drought_comparison.csv', rows);
});

function setShowAllWells(on){
  state.showAllWells = !!on;
  document.getElementById('toggle-allwells').checked = state.showAllWells;
  updateAccSummaries(); renderChart();
}
document.getElementById('toggle-allwells').addEventListener('change', e=>setShowAllWells(e.target.checked));
document.getElementById('btn-show-all-wells').addEventListener('click', e=>{
  if(e.currentTarget.dataset.statewide){ state.statewideOk = true; renderChart(); return; }
  setShowAllWells(true);
});
document.getElementById('btn-export-raw').addEventListener('click', ()=>{
  downloadRawData([...state.qualifyingSites], 'hydrograph_wells');
});
document.getElementById('btn-export-hydrograph').addEventListener('click', ()=>{
  if(window._lastOverview){
    const rows = [['well_id','nmbgmr_site_id','source','longitude','latitude','year','value','units']];
    const units = useUsgsNorm() ? 'percent of well range' : (state.valueMode==='elevation' ? 'ft elevation' : 'ft depth to water');
    window._lastOverview.forEach(w=>{ const r=SITES[w.site]; w.pts.forEach(p=>rows.push([r[0], nmbgmrIdOf(w.site)||'', r[3]>=0?SOURCES[r[3]]:'', r[1], r[2], p.x, Math.round(p.y*100)/100, units])); });
    downloadCsv('nm_groundwater_overview_all_wells.csv', rows); return;
  }
  const c = window._lastComposite;
  if(!c){ toast('No composite hydrograph to export yet.'); return; }
  const overlays = window._lastSeasonOverlays || window._lastGroups;
  const u = otFeet(c.method) ? 'ft' : 'sd';
  const f = v => v==null ? '' : v.toFixed(4);
  if(overlays && overlays.length){
    const header = ['year'];
    overlays.forEach(ov=>{ header.push(ov.label+'_median_'+u, ov.label+'_mean_'+u); });
    header.push('method','n_wells_qualifying');
    const rows = [header];
    c.labels.forEach((label,i)=>{
      const row = [label];
      overlays.forEach(ov=>{ row.push(f(ov.medianSeries[i]), f(ov.meanSeries[i])); });
      row.push(c.method, c.qualifying.length);
      rows.push(row);
    });
    downloadCsv('nm_composite_hydrograph_groups.csv', rows);
  } else {
    const header = ['year','median_'+u,'mean_'+u,'boot95_lo_'+u,'boot95_hi_'+u, c.method === 'chain' ? 'n_wells_in_step' : 'n_wells_in_year','n_wells_qualifying','method'];
    const R = window._lastRef; if(R) header.push('reference_' + R.name.replace(/[^A-Za-z0-9]+/g,'_') + '_ft', 'reference_se_ft');
    const KR = window._lastKrig; if(KR) header.push('basin_average_kriged_ft', 'basin_average_kriged_se_ft');
    const PR = window._lastPrecip && document.getElementById('precip-show').checked ? window._lastPrecip : null; if(PR) header.push('precipitation_in');
    if(c.method === 'chain') header.push('step_from_year');
    const includeWells = state.showSpaghetti && c.perWell && c.perWell.length;
    if(includeWells) c.perWell.forEach(pw => { const nm = nmbgmrIdOf(pw.site); header.push('well_'+SITES[pw.site][0] + ((nm && nm !== SITES[pw.site][0]) ? ' (NMBGMR '+nm+')' : '')); });
    const rows = [header];
    c.labels.forEach((label,i)=>{
      const row = [label, f(c.medianSeries[i]), f(c.meanSeries[i]), f(c.minSeries[i]), f(c.maxSeries[i]), c.nSeries[i], c.qualifying.length, c.method];
      if(R) row.push(f(R.val[i]), f(R.se[i]));
      if(KR) row.push(f(KR.val[i]), f(KR.se[i]));
      if(PR){ const k = PR.years.indexOf(c.xvals[i]); row.push(k >= 0 ? f(PR.tot[k]) : ''); }
      if(c.method === 'chain') row.push(c.anchorSeries && c.anchorSeries[i] != null ? c.anchorSeries[i] : '');
      if(includeWells) c.perWell.forEach(pw => row.push(f(pw.values[i])));
      rows.push(row);
    });
    downloadCsv('nm_composite_hydrograph.csv', rows);
  }
  toast('Exported composite hydrograph ('+c.qualifying.length+' qualifying wells'+(state.showSpaghetti && c.perWell && c.perWell.length ? ', with individual well columns' : '')+').');
});

/* -------------------------------------------------------------------- */
/* 16. Help                                                               */
/* -------------------------------------------------------------------- */
document.getElementById('help-toggle').addEventListener('click', ()=> document.getElementById('help-modal').classList.remove('hidden'));
document.getElementById('help-close').addEventListener('click', ()=> document.getElementById('help-modal').classList.add('hidden'));
document.getElementById('help-modal').addEventListener('click', e => { if(e.target.id === 'help-modal') e.target.classList.add('hidden'); });
document.addEventListener('keydown', e => { if(e.key === 'Escape') document.getElementById('help-modal').classList.add('hidden'); });
document.querySelectorAll('#help-toc a, #help-body a[href^="#h-"]').forEach(a => a.addEventListener('click', e => { e.preventDefault(); const t = document.querySelector(a.getAttribute('href')); if(t) t.scrollIntoView({behavior:'smooth', block:'start'}); }));

/* -------------------------------------------------------------------- */
/* 17. Init                                                               */
/* -------------------------------------------------------------------- */
document.querySelectorAll('[data-stat]').forEach(el=>{ el.textContent = COVERAGE[el.dataset.stat]; });
document.getElementById('wellcount-pill').innerHTML = `<b>${NSITES.toLocaleString()}</b>&nbsp;wells loaded`;
recomputeTrendAndMean();
recomputeAllDespikeFlags();
buildMarkers();
recomputeActiveSet();
renderLegend();


/* Collapsible control groups + one-line summaries of what each group currently has set */
document.querySelectorAll('.acc-head').forEach(btn=>{
  btn.addEventListener('click', ()=> btn.parentElement.classList.toggle('open'));
});
const YR_MIN = Math.min(...SITES.map(r=>r[6]).filter(v=>v!=null));
const YR_MAX = CURRENT_YEAR;
function paintYearSlider(){
  const lo = document.getElementById('yr-lo'), hi = document.getElementById('yr-hi');
  const span = YR_MAX - YR_MIN || 1;
  const a = (+lo.value - YR_MIN)/span*100, b = (+hi.value - YR_MIN)/span*100;
  document.getElementById('yr-fill').style.cssText = 'left:'+a+'%; width:'+Math.max(0,b-a)+'%;';
  document.getElementById('yr-readout').textContent = lo.value + ' \u2013 ' + hi.value + ((+lo.value===YR_MIN && +hi.value===YR_MAX) ? '  (full record)' : '');
}
function syncYearSlider(){
  const lo = document.getElementById('yr-lo'), hi = document.getElementById('yr-hi');
  if(!lo) return;
  lo.min = hi.min = YR_MIN; lo.max = hi.max = YR_MAX;
  lo.value = state.yearWindow.min != null ? state.yearWindow.min : YR_MIN;
  hi.value = state.yearWindow.max != null ? state.yearWindow.max : YR_MAX;
  paintYearSlider();
}
['yr-lo','yr-hi'].forEach(id=>{
  const el = document.getElementById(id);
  el.addEventListener('input', ()=>{
    const lo = document.getElementById('yr-lo'), hi = document.getElementById('yr-hi');
    if(+lo.value > +hi.value){ if(id==='yr-lo') lo.value = hi.value; else hi.value = lo.value; }
    paintYearSlider();
  });
  el.addEventListener('change', ()=>{
    const lo = +document.getElementById('yr-lo').value, hi = +document.getElementById('yr-hi').value;
    state.yearWindow.min = lo <= YR_MIN ? null : lo;
    state.yearWindow.max = hi >= YR_MAX ? null : hi;
    document.getElementById('yw-min').value = state.yearWindow.min != null ? state.yearWindow.min : '';
    document.getElementById('yw-max').value = state.yearWindow.max != null ? state.yearWindow.max : '';
    onYearWindowChange();
  });
});
function updateAccSummaries(){
  try{ syncYearSlider(); }catch(e){ /* slider constants not defined yet during the very first render */ }
  const set = (k,t)=>{ const el=document.getElementById('sum-'+k); if(el){ el.textContent=t; el.title=t; } };
  set('schedule', {units:'area units', fe:'matched wells', ns:'normal score', z:'z-score', chain:'chain-linked ft'}[state.otp.method] + (state.otp.cellKm ? ' \u00b7 ' + state.otp.cellKm + ' km cells' : '') + (state.otp.fixed ? ' \u00b7 fixed set ' + state.otp.fixed + '%' : '') + ' \u00b7 \u2265' + state.otp.minN + ' wells/yr \u00b7 \u2265' + state.otp.minYears + ' yrs, ' + state.otp.minSpan + '-yr span');
  const w=state.yearWindow;
  const wp=[];
  if(w.min!=null||w.max!=null) wp.push((w.min!=null?w.min:'start')+'\u2013'+(w.max!=null?w.max:'now'));
  if(state.waterYear) wp.push('water yrs');
  set('window', wp.length ? wp.join(' \u00b7 ') : 'full record');
  set('quality', state.despike.enabled ? ({0.25:'strict',0.4:'moderate',0.6:'lenient'}[state.despike.threshold]||'on')+' removal' : 'removal off');
  const sp=[];
  if(state.group.mode!=='off') sp.push(GROUP_MODE_LABELS[state.group.mode]+' groups');
  if(state.seasonCompare.enabled) sp.push('comparing seasons'); else if(!seasonIsFullYear()) sp.push('season '+state.season.monthStart+'\u2013'+state.season.monthEnd);
  set('split', sp.length ? sp.join(' \u00b7 ') : 'none');
  const dp=[state.valueMode==='elevation'?'elevation':'depth'];
  if(state.normalize) dp.push(state.normalizeStyle==='usgs'?'USGS norm.':'normalized');
  if(state.showSpaghetti) dp.push('well lines');
  if(state.showBand) dp.push('95% band');
  if(state.showAllWells) dp.unshift('overview');
  set('display', dp.join(' \u00b7 '));
}


/* -------------------------------------------------------------------- */
/* 12. Single-well hydrograph + export (CSV / GeoJSON / PNG)             */
/* -------------------------------------------------------------------- */
const singleWell = { site:null, chart:null, flag:true, mode:'depth', method:'median' };   // the shared yearly value
// Raw monthly readings of one well, optionally with likely-bad months flagged, plus yearly means
// (reading-weighted, flagged months left out). Pure function of the data -> easy to test.
function singleWellData(s, flag, method){
  method = method || 'weighted'; // yearly line: weighted = reading-weighted mean | mean = mean of monthly values | median = median of monthly values
  const months = siteMonthMap.get(s) || [];
  const flags = new Set(flag ? monthFlagDetails(s).map(f=>monthKey(f.pt)) : []);
  const elev = hasElevation(s) ? siteElevation[s] : null;
  const rows = months.map(p=>({
    year:p.year, month:p.month, t:p.year + (p.month-0.5)/12, depth:p.avg,
    elev: elev==null ? null : elev - p.avg, n:p.n, flagged:flags.has(monthKey(p))
  }));
  const by = new Map();
  rows.forEach(r=>{ if(r.flagged) return; const a = by.get(r.year) || {sum:0,n:0,vals:[]}; a.sum += r.depth*r.n; a.n += r.n; a.vals.push(r.depth); by.set(r.year,a); });
  const yearly = [...by.entries()].sort((a,b)=>a[0]-b[0]).map(([year,a])=>{
    const depth = method==='median' ? median(a.vals) : (method==='mean' ? a.vals.reduce((x,y)=>x+y,0)/a.vals.length : a.sum/a.n);
    return {year, depth, elev: elev==null ? null : elev-depth, n:a.n, months:a.vals.length};
  });
  return {rows, yearly, flagged: rows.filter(r=>r.flagged).length, elev};
}
function src_isNmbgmr(s){ const r = SITES[s]; return r[3]>=0 && SOURCES[r[3]] === 'NMBGMR'; }
// 'BC-0008' for a well NMBGMR also measures (or that is NMBGMR's own), else null
function nmbgmrIdOf(s){ return nmbgmrOfOther.has(s) ? nmbgmrOfOther.get(s).id : (src_isNmbgmr(s) ? SITES[s][0] : null); }
function wellMeta(s){
  const rec = SITES[s];
  const ext = (rec[15] && rec[15].length) ? rec[15].map(i=>AQUIFER_EXTENT_NAMES[i].replace(/_/g,' ')).join('; ') : null;
  return {
    well_id: rec[0], source: rec[3]>=0 ? SOURCES[rec[3]] : null, longitude: rec[1], latitude: rec[2],
    land_surface_elevation_ft: hasElevation(s) ? siteElevation[s] : null, well_depth_ft: rec[4],
    aquifer_extent: ext, aquifer_usgs: rec[12]>=0 ? AQUIFERS[rec[12]] : null, formation: rec[13]>=0 ? FORMATIONS[rec[13]] : null,
    usgs_site: rec[11] || null,
    nmbgmr_site_id: nmbgmrOfOther.has(s) ? nmbgmrOfOther.get(s).id : (src_isNmbgmr(s) ? rec[0] : null),
    nmbgmr_alternate_id: nmbgmrOfOther.has(s) ? (nmbgmrOfOther.get(s).alt || null) : null
  };
}
const MON_ABBR = ['Jan','Feb','Mar','Apr','May','Jun','Jul','Aug','Sep','Oct','Nov','Dec'];
// Decimal year -> date label. x for a monthly reading is year+(month-0.5)/12, so flooring gives the month back.
function decYearToLabel(v){
  const y = Math.floor(v + 1e-9), mi = Math.min(11, Math.max(0, Math.floor((v - y)*12 + 1e-9)));
  return MON_ABBR[mi] + ' ' + y;
}
const r2 = v => v==null ? null : Math.round(v*100)/100;
function singleWellCsvRows(s, flag, method){
  const d = singleWellData(s, flag, method), m = wellMeta(s);
  const yr = new Map(d.yearly.map(y=>[y.year,y]));
  const rows = [['well_id','nmbgmr_site_id','source','longitude','latitude','land_surface_elev_ft','year','month','date','depth_to_water_ft','water_surface_elev_ft','n_readings','flagged_bad_reading','yearly_value_depth_ft','yearly_value_elev_ft','yearly_method']];
  d.rows.forEach(r=>{
    const y = yr.get(r.year);
    rows.push([m.well_id, m.nmbgmr_site_id||'', m.source, m.longitude, m.latitude, m.land_surface_elevation_ft==null?'':r2(m.land_surface_elevation_ft),
      r.year, r.month, r.year+'-'+String(r.month).padStart(2,'0'), r2(r.depth), r.elev==null?'':r2(r.elev), r.n, r.flagged?1:0,
      y?r2(y.depth):'', (y && y.elev!=null)?r2(y.elev):'', method||'weighted']);
  });
  return rows;
}
function singleWellGeoJSON(s, flag, method){
  const d = singleWellData(s, flag, method), m = wellMeta(s);
  return {type:'FeatureCollection', features:[{
    type:'Feature', geometry:{type:'Point', coordinates:[m.longitude, m.latitude]},
    properties:{...m,
      bad_reading_filter: !!flag, yearly_method: method||'weighted', n_months_with_data: d.rows.length, n_flagged: d.flagged,
      first_year: d.rows.length ? d.rows[0].year : null, last_year: d.rows.length ? d.rows[d.rows.length-1].year : null,
      trend_ft_per_yr_depth: isNaN(siteTrend[s]) ? null : r2(siteTrend[s]),
      depth_units:'feet below land surface', elevation_units:'feet above datum of land-surface elevation',
      monthly_readings: d.rows.map(r=>({year:r.year, month:r.month, depth_to_water_ft:r2(r.depth), water_surface_elev_ft:r2(r.elev), n_readings:r.n, flagged:r.flagged})),
      yearly_values: d.yearly.map(y=>({year:y.year, depth_to_water_ft:r2(y.depth), water_surface_elev_ft:r2(y.elev), n_readings:y.n}))
    }}]};
}
function downloadBlob(filename, blob){
  const url = URL.createObjectURL(blob);
  const a = document.createElement('a'); a.href = url; a.download = filename;
  document.body.appendChild(a); a.click(); document.body.removeChild(a);
  setTimeout(()=>URL.revokeObjectURL(url), 1000);
}

/* -------------------------------------------------------------------- */
/* Raw data download. Readings come live from the API; sites.csv / summary.csv rows come from a small static file next to the page */
/* -------------------------------------------------------------------- */
const RAW_FILE = 'nm-site-metadata.json';
let _rawMeta = null;      // {R, sitesLines, summaryLines} or false when unavailable
function rawInflate(b64){ return window.pako.inflate(b64ToBytes(b64), {to:'string'}); }
async function rawEnsureLoaded(){
  if(_rawMeta !== null) return _rawMeta;
  try{
    const resp = await fetch(RAW_FILE); if(!resp.ok) throw new Error('HTTP '+resp.status);
    _rawMeta = {R: await resp.json(), sitesLines:null, summaryLines:null};
  }catch(e){ _rawMeta = false; }
  return _rawMeta;
}
// first two CSV fields (source,id) of a line, honouring quotes
function csvFirstTwo(line){
  const out = []; let i = 0, cur = '', q = false;
  for(; i<line.length && out.length<2; i++){
    const c = line[i];
    if(q){ if(c === '"'){ if(line[i+1] === '"'){ cur += '"'; i++; } else q = false; } else cur += c; }
    else if(c === '"') q = true;
    else if(c === ','){ out.push(cur); cur = ''; }
    else cur += c;
  }
  if(out.length<2) out.push(cur);
  return out;
}
function rawWellKey(s){ const r = SITES[s]; return (r[3]>=0 ? SOURCES[r[3]] : '') + '\u0001' + r[0]; }
const RAW_SITE_COLS = ['name','latitude','longitude','elevation','elevation_units','horizontal_datum','vertical_datum','usgs_site_id','alternate_site_id','formation','aquifer','aquifer_extent','well_depth','well_depth_units'];
const RAW_SUM_COLS = ['nrecords','min','max','mean','earliest_date','earliest_time','earliest_value','earliest_units','latest_date','latest_time','latest_value','latest_units'];
// live site metadata + summary statistics for the wells being exported (nm_waterlevels_summary)
async function fetchRawSummary(siteIdxs){
  const out = new Map(); const wanted = new Map(); siteIdxs.forEach(s=>wanted.set(rawWellKey(s), s));
  const take = f=>{
    const p = f.properties || {}; const k = p.source + '\u0001' + p.id; if(!wanted.has(k)) return;
    const c = (f.geometry && f.geometry.coordinates) || [];
    const prev = out.get(k); if(prev && prev.props.parameter_name === API_DTW) return;
    out.set(k, {props:p, lon:c[0], lat:c[1], z:c[2]});
  };
  if(siteIdxs.length <= 40){
    await apiPool([...wanted.keys()].map(k=>async()=>{
      const rec = SITES[wanted.get(k)];
      try{ const j = await apiJson('/collections/nm_waterlevels_summary/items', {f:'json', source: rec[3]>=0 ? SOURCES[rec[3]] : '', id: rec[0], limit:20}); (j.features||[]).forEach(take); }catch(e){}
    }), 6);
  } else {
    const {features} = await apiFeatures('nm_waterlevels_summary', {}, null, {geometry:true});
    features.forEach(take);
  }
  return out;
}
function buildRawFiles(siteIdxs, ts, meta, sum){
  sum = sum || new Map();
  const crlf = '\r\n', wanted = new Set(siteIdxs.map(rawWellKey));
  // original site rows (vertical datum, formation, aquifer as supplied) when the small metadata file is next to the page
  const metaSite = new Map(), metaSum = new Map();
  if(meta){
    const load = (b64, key, header, dest)=>{
      if(!meta[key]) meta[key] = rawInflate(b64).split('\n');
      const hd = parseCsv(header.replace(/\r$/, ''))[0] || [];
      meta[key].forEach(l=>{ if(!l) return; const f = csvFirstTwo(l); const k = f[0] + '\u0001' + f[1]; if(!wanted.has(k)) return;
        const v = parseCsv(l.replace(/\r$/, ''))[0] || []; const o = {}; hd.forEach((c,i)=>o[c] = v[i]); dest.set(k, o); });
    };
    load(meta.R.sites, 'sitesLines', meta.R.sites_header, metaSite);
    load(meta.R.summary, 'summaryLines', meta.R.summary_header, metaSum);
  }
  const blank = v => v == null || v === '';
  const frag = new Map(); let nSum = 0, nMeta = 0;
  siteIdxs.forEach(s=>{
    const k = rawWellKey(s), rec = SITES[s], wm = wellMeta(s), A = sum.get(k), P = A ? A.props : {}, MS = metaSite.get(k) || {}, MM = metaSum.get(k) || {};
    if(A) nSum++; if(metaSite.has(k)) nMeta++;
    const pick = (...vals)=>{ for(const v of vals) if(!blank(v)) return v; return ''; };
    const site = {
      name: pick(P.name, MS.name, MM.name),
      latitude: pick(A && A.lat, MS.latitude, rec[2]), longitude: pick(A && A.lon, MS.longitude, rec[1]),
      elevation: pick(P.elevation, A && A.z, MS.elevation, wm.land_surface_elevation_ft), elevation_units: pick(P.elevation_units, MS.elevation_units, 'ft'),
      horizontal_datum: pick(P.horizontal_datum, MS.horizontal_datum), vertical_datum: pick(MS.vertical_datum),
      usgs_site_id: pick(P.usgs_site_id, MS.usgs_site_id, rec[11]), alternate_site_id: pick(P.alternate_site_id, MS.alternate_site_id),
      formation: pick(MS.formation, wm.formation), aquifer: pick(MS.aquifer, wm.aquifer_usgs), aquifer_extent: pick(wm.aquifer_extent),
      well_depth: pick(P.well_depth, MS.well_depth, rec[4]), well_depth_units: pick(P.well_depth_units, MS.well_depth_units, 'ft')
    };
    const st = {}; RAW_SUM_COLS.forEach(c=>{ st[c] = pick(P[c], MM[c]); });
    frag.set(k, ',' + RAW_SITE_COLS.map(c=>csvCell(site[c])).join(',') + ',' + RAW_SUM_COLS.map(c=>csvCell(st[c])).join(','));
  });
  const header = RAW_TS_HEADER.concat(RAW_SITE_COLS, RAW_SUM_COLS.map(c=>'summary_' + c)).join(',') + crlf;
  const parts = [header]; let unmatched = 0;
  ts.rows.forEach(r=>{
    const k = r[0] + '\u0001' + r[1]; let f = frag.get(k); if(f == null){ f = ',' + new Array(RAW_SITE_COLS.length + RAW_SUM_COLS.length).fill('').join(','); unmatched++; }
    parts.push(r.map(csvCell).join(',') + f + crlf);
  });
  const text = parts.join('');
  const counts = {wells: siteIdxs.length, timeseries: ts.rows.length, sites: nMeta, summary: nSum, unmatched};
  return {files:[{name:'water_levels_with_site_metadata.csv', text}], counts, text};
}
// Minimal "stored" ZIP writer (no compression), so no extra library is needed
const CRC_TABLE = (()=>{ const t = new Uint32Array(256); for(let n=0;n<256;n++){ let c=n; for(let k=0;k<8;k++) c = c&1 ? 0xEDB88320 ^ (c>>>1) : c>>>1; t[n]=c>>>0; } return t; })();
function crc32(u8){ let c = 0xFFFFFFFF; for(let i=0;i<u8.length;i++) c = CRC_TABLE[(c ^ u8[i]) & 0xFF] ^ (c>>>8); return (c ^ 0xFFFFFFFF)>>>0; }
function makeZip(files){
  const enc = new TextEncoder(), parts = [], central = [];
  let offset = 0;
  const d = new Date(), dosTime = (d.getHours()<<11)|(d.getMinutes()<<5)|(d.getSeconds()>>1), dosDate = ((d.getFullYear()-1980)<<9)|((d.getMonth()+1)<<5)|d.getDate();
  files.forEach(f=>{
    const name = enc.encode(f.name), data = enc.encode(f.text), crc = crc32(data);
    const lh = new DataView(new ArrayBuffer(30));
    lh.setUint32(0,0x04034b50,true); lh.setUint16(4,20,true); lh.setUint16(6,0x0800,true); lh.setUint16(8,0,true);
    lh.setUint16(10,dosTime,true); lh.setUint16(12,dosDate,true); lh.setUint32(14,crc,true);
    lh.setUint32(18,data.length,true); lh.setUint32(22,data.length,true); lh.setUint16(26,name.length,true); lh.setUint16(28,0,true);
    parts.push(lh.buffer, name, data);
    const ch = new DataView(new ArrayBuffer(46));
    ch.setUint32(0,0x02014b50,true); ch.setUint16(4,20,true); ch.setUint16(6,20,true); ch.setUint16(8,0x0800,true); ch.setUint16(10,0,true);
    ch.setUint16(12,dosTime,true); ch.setUint16(14,dosDate,true); ch.setUint32(16,crc,true);
    ch.setUint32(20,data.length,true); ch.setUint32(24,data.length,true); ch.setUint16(28,name.length,true);
    ch.setUint32(42,offset,true);
    central.push(ch.buffer, name);
    offset += 30 + name.length + data.length;
  });
  const cdSize = central.reduce((a,b)=>a+(b.byteLength!=null?b.byteLength:b.length),0);
  const end = new DataView(new ArrayBuffer(22));
  end.setUint32(0,0x06054b50,true); end.setUint16(8,files.length,true); end.setUint16(10,files.length,true);
  end.setUint32(12,cdSize,true); end.setUint32(16,offset,true);
  return new Blob([...parts, ...central, end.buffer], {type:'application/zip'});
}
function downloadRawData(siteIdxs, baseName){
  if(!siteIdxs.length){ toast('No wells to download — build a hydrograph first.'); return; }
  toast('Fetching readings and site metadata from the API for ' + siteIdxs.length + ' well(s)…');
  setTimeout(async ()=>{
    try{
      const [ts, sum, meta] = await Promise.all([
        fetchRawTimeseries(siteIdxs, (d,t)=> toast('Downloading from the API… ' + d + ' / ' + t + ' requests')),
        fetchRawSummary(siteIdxs).catch(e=>{ console.warn('summary fetch failed', e); return new Map(); }),
        rawEnsureLoaded()
      ]);
      const r = buildRawFiles(siteIdxs, ts, meta, sum);
      downloadBlob(baseName + '_water_levels_with_site_metadata.csv', new Blob([r.text], {type:'text/csv;charset=utf-8'}));
      toast(r.counts.timeseries.toLocaleString() + ' readings joined to site metadata for ' + r.counts.wells + ' well(s)' + (ts.failures.length ? ' (' + ts.failures.length + ' well(s) failed to download)' : '') + (r.counts.summary < r.counts.wells ? ' — ' + (r.counts.wells - r.counts.summary) + ' without live API metadata' : '') + '.');
    }catch(err){ console.error(err); toast('Could not download from the API: ' + err.message); }
  }, 30);
}
const safeName = id => String(id).replace(/[^A-Za-z0-9._-]+/g,'_');
// Shared PNG exporter: title + settings line on top, the chart (its own legend hidden), and a drawn legend strip below.
function legendFromChart(ci, filterFn){
  const out = [];
  ((ci && ci.data && ci.data.datasets) || []).forEach(ds=>{
    if(filterFn && !filterFn(ds)) return;
    const col = (typeof ds.borderColor === 'string') ? ds.borderColor : '#888';
    if(ds._nbar){ out.push({label:'Grey bars: ' + ds.label.toLowerCase(), color:'#b9bfb2', box:true, width:2}); return; }
    out.push({label:ds.label, color:col, dash:ds.borderDash||[], width:Math.max(1.5, ds.borderWidth||2), point: ds.showLine===false});
  });
  return out;
}
function exportChartPng(opts){
  const src = opts.canvas;
  const dpr = Math.max(1, src.width / Math.max(1, src.clientWidth || src.width));
  const cs = getComputedStyle(document.body);
  const bg = cs.getPropertyValue('--surface-1').trim() || '#ffffff', ink1 = cs.getPropertyValue('--ink-1').trim() || '#20291f', ink2 = cs.getPropertyValue('--ink-2').trim() || '#485245';
  // hide the in-chart legend while capturing, so it is not drawn twice
  let restored = null;
  try{
    const ci = opts.chartInst;
    if(ci && ci.options && ci.options.plugins && ci.options.plugins.legend){ restored = ci.options.plugins.legend.display; ci.options.plugins.legend.display = false; ci.update('none'); }
  }catch(e){ restored = null; }
  const items = opts.items || [];
  const fs = Math.round(12*dpr), rowH = Math.round(20*dpr), sw = Math.round(30*dpr), gap = Math.round(18*dpr), m = Math.round(14*dpr);
  const probe = document.createElement('canvas').getContext('2d');
  const wrapPx = (text, font, maxW)=>{
    probe.font = font; const out = []; let cur = '';
    String(text).split(/\s+/).forEach(w=>{
      if(cur && probe.measureText(cur + ' ' + w).width > maxW){ out.push(cur); cur = w; } else cur = cur ? cur + ' ' + w : w;
    });
    if(cur) out.push(cur); return out;
  };
  const titleFont = 'bold ' + Math.round(17*dpr) + 'px Georgia, serif', subFont = Math.round(11.5*dpr) + 'px sans-serif';
  const titleLines = wrapPx(opts.title, titleFont, src.width - 2*m), subLines = wrapPx(opts.subtitle || '', subFont, src.width - 2*m);
  const titleH = Math.round(22*dpr), subH = Math.round(16*dpr);
  const pad = Math.round(10*dpr) + titleLines.length*titleH + (subLines.length && subLines[0] ? subLines.length*subH : 0) + Math.round(10*dpr);
  probe.font = fs + 'px sans-serif';
  items.forEach(it=>{  // a label wider than the image would run off the edge: shorten it
    const maxW = src.width - 2*m - sw - Math.round(12*dpr);
    if(probe.measureText(it.label).width > maxW){ let t = it.label; while(t.length > 4 && probe.measureText(t + '\u2026').width > maxW) t = t.slice(0,-1); it.label = t + '\u2026'; }
  });
  const rows = [[]]; let x = m;
  items.forEach(it=>{
    const w = sw + Math.round(6*dpr) + probe.measureText(it.label).width + gap;
    if(x + w > src.width - m && rows[rows.length-1].length){ rows.push([]); x = m; }
    rows[rows.length-1].push(Object.assign({w}, it)); x += w;
  });
  const legendH = items.length ? rows.length*rowH + Math.round(14*dpr) : 0;
  const out = document.createElement('canvas'); out.width = src.width; out.height = pad + src.height + legendH;
  const g = out.getContext('2d');
  g.fillStyle = bg; g.fillRect(0,0,out.width,out.height); g.textBaseline = 'top';
  let ty = Math.round(10*dpr);
  g.fillStyle = ink1; g.font = titleFont; titleLines.forEach(l=>{ g.fillText(l, m, ty); ty += titleH; });
  g.fillStyle = ink2; g.font = subFont; subLines.forEach(l=>{ g.fillText(l, m, ty); ty += subH; });
  g.drawImage(src, 0, pad);
  let y = pad + src.height + Math.round(8*dpr);
  g.font = fs + 'px sans-serif';
  rows.forEach(row=>{
    let cx = m;
    row.forEach(it=>{
      const cy = y + Math.round(fs/2) + 1;
      g.strokeStyle = it.color; g.fillStyle = it.color; g.lineWidth = it.width*dpr/ (dpr>1?1:1);
      if(it.box){ g.globalAlpha = 0.35; g.fillRect(cx, cy - Math.round(5*dpr), sw, Math.round(10*dpr)); g.globalAlpha = 1; }
      else if(it.point){ g.beginPath(); g.arc(cx + sw/2, cy, Math.round(3.5*dpr), 0, Math.PI*2); g.fill(); }
      else { g.setLineDash((it.dash||[]).map(d=>d*dpr)); g.beginPath(); g.moveTo(cx, cy); g.lineTo(cx+sw, cy); g.stroke(); g.setLineDash([]); }
      g.fillStyle = ink2; g.fillText(it.label, cx + sw + Math.round(6*dpr), y);
      cx += it.w;
    });
    y += rowH;
  });
  // restore the live chart
  try{ if(restored !== null && opts.chartInst){ opts.chartInst.options.plugins.legend.display = restored; opts.chartInst.update('none'); } }catch(e){}
  out.toBlob(b=>downloadBlob(opts.filename, b), 'image/png');
}
function singleWellImage(){
  if(!singleWell.chart) return;
  const m = wellMeta(singleWell.site);
  const bits = [m.source, (m.nmbgmr_site_id && m.nmbgmr_site_id !== m.well_id) ? 'NMBGMR ID: ' + m.nmbgmr_site_id + (m.nmbgmr_alternate_id ? ' (alt. ' + m.nmbgmr_alternate_id + ')' : '') : null, m.formation || m.aquifer_extent || m.aquifer_usgs, m.well_depth_ft!=null ? 'well depth '+m.well_depth_ft+' ft' : null,
    singleWell.mode==='elevation' ? 'water-surface elevation' : 'depth to water'].filter(Boolean);
  exportChartPng({canvas:singleWell.chart.canvas, chartInst:singleWell.chart, title:'Hydrograph — '+m.well_id, subtitle:bits.join('  ·  '),
    items: legendFromChart(singleWell.chart), filename:'hydrograph_'+safeName(m.well_id)+'.png'});
}
function renderSingleWell(){
  const s = singleWell.site; if(s==null) return;
  const d = singleWellData(s, singleWell.flag, singleWell.method);
  const elevMode = singleWell.mode === 'elevation' && d.elev != null;
  const val = r => elevMode ? r.elev : r.depth;
  const ok = d.rows.filter(r=>!r.flagged), bad = d.rows.filter(r=>r.flagged);
  const ink = getComputedStyle(document.body).getPropertyValue('--ink-2').trim() || '#485245';
  const muted = getComputedStyle(document.body).getPropertyValue('--muted').trim() || '#7d8873';
  const accent = getComputedStyle(document.body).getPropertyValue('--accent').trim() || '#0f6e63';
  const m = wellMeta(s);
  document.getElementById('sw-title').textContent = m.well_id;
  document.getElementById('sw-sub').textContent = [m.source, (m.nmbgmr_site_id && m.nmbgmr_site_id !== m.well_id) ? 'NMBGMR ID: ' + m.nmbgmr_site_id + (m.nmbgmr_alternate_id ? ' (alt. ' + m.nmbgmr_alternate_id + ')' : '') : null, m.formation || m.aquifer_extent || m.aquifer_usgs, m.well_depth_ft!=null ? 'well depth '+m.well_depth_ft+' ft' : null,
    d.rows.length+' monthly values'+(d.flagged ? ' ('+d.flagged+' flagged)' : '')].filter(Boolean).join('  ·  ');
  document.getElementById('sw-mode-elev').disabled = d.elev == null;
  const datasets = [
    {label:'Monthly reading', data: ok.map(r=>({x:r.t, y:val(r)})), showLine:false, pointRadius:2.5, pointBackgroundColor:hexA(accent,0.55), borderColor:accent, order:3},
    {label: ({weighted:'Yearly mean (reading-weighted)', mean:'Yearly mean of monthly values', median:'Yearly median of monthly values'})[singleWell.method], data: d.yearly.map(y=>({x:y.year+0.5, y: elevMode ? y.elev : y.depth})), borderColor:'#c1652f', backgroundColor:'#c1652f', borderWidth:2, pointRadius:3, tension:0, order:2}
  ];
  if(bad.length) datasets.push({label:'Flagged as likely bad', data: bad.map(r=>({x:r.t, y:val(r)})), showLine:false, pointStyle:'crossRot', pointRadius:7, borderWidth:2, borderColor:'#e0455c', order:1});
  if(singleWell.chart){ singleWell.chart.destroy(); singleWell.chart = null; }
  const canvas = document.getElementById('sw-canvas');
  singleWell.chart = new Chart(canvas.getContext('2d'), {
    type:'line', data:{datasets},
    options:{
      responsive:true, maintainAspectRatio:false, animation:false, parsing:false,
      plugins:{ legend:{labels:{color:ink, usePointStyle:true}}, tooltip:{callbacks:{title:items=>items.map(i=> i.dataset.label.indexOf('Yearly')===0 ? 'Year '+Math.floor(i.parsed.x) : decYearToLabel(i.parsed.x)), label:c=>`${c.dataset.label}: ${c.parsed.y.toFixed(2)} ${elevMode?'ft (elevation)':'ft below land surface'}`}} },
      scales:{
        x:{type:'linear', ticks:{color:muted, maxRotation:0, autoSkipPadding:14, callback:v=>decYearToLabel(v)}, grid:{color:'rgba(125,136,115,.2)'}, title:{display:true, text:'Date', color:muted}},
        y:{reverse: !elevMode, ticks:{color:muted}, grid:{color:'rgba(125,136,115,.2)'}, title:{display:true, text: wrapAxisTitle(elevMode ? 'Water-surface elevation (ft)' : 'Depth to water (ft below land surface)', canvas.clientHeight - 60), color:muted}}
      }
    }
  });
}
function openSingleWell(s){
  singleWell.site = s;
  singleWell.flag = state.despike.enabled;
  singleWell.mode = state.valueMode === 'elevation' ? 'elevation' : 'depth';
  document.getElementById('sw-flag').checked = singleWell.flag;
  singleWell.method = 'median'; document.getElementById('sw-method').value = 'median';
  document.getElementById('sw-mode-depth').classList.toggle('active', singleWell.mode==='depth');
  document.getElementById('sw-mode-elev').classList.toggle('active', singleWell.mode==='elevation');
  document.getElementById('single-well-modal').classList.remove('hidden');
  document.getElementById('sw-chem-sel').value = ''; swChemClear('');
  renderSingleWell();
}
function closeSingleWell(){
  document.getElementById('single-well-modal').classList.add('hidden');
  if(singleWell.chart){ singleWell.chart.destroy(); singleWell.chart = null; }
  swChemClear('');
}
document.getElementById('sw-close').addEventListener('click', closeSingleWell);
document.getElementById('single-well-modal').addEventListener('click', e=>{ if(e.target.id==='single-well-modal') closeSingleWell(); });
document.getElementById('sw-method').addEventListener('change', e=>{ singleWell.method = e.target.value; renderSingleWell(); });
document.getElementById('sw-flag').addEventListener('change', e=>{ singleWell.flag = e.target.checked; renderSingleWell(); });
document.getElementById('sw-mode-depth').addEventListener('click', ()=>{ singleWell.mode='depth'; document.getElementById('sw-mode-depth').classList.add('active'); document.getElementById('sw-mode-elev').classList.remove('active'); renderSingleWell(); });
document.getElementById('sw-mode-elev').addEventListener('click', ()=>{ if(document.getElementById('sw-mode-elev').disabled) return; singleWell.mode='elevation'; document.getElementById('sw-mode-elev').classList.add('active'); document.getElementById('sw-mode-depth').classList.remove('active'); renderSingleWell(); });
document.getElementById('sw-raw').addEventListener('click', ()=>{ downloadRawData([singleWell.site], 'well_'+safeName(wellMeta(singleWell.site).well_id)); });
document.getElementById('sw-csv').addEventListener('click', ()=>{ downloadCsv('hydrograph_'+safeName(wellMeta(singleWell.site).well_id)+'.csv', singleWellCsvRows(singleWell.site, singleWell.flag, singleWell.method)); });
document.getElementById('sw-geojson').addEventListener('click', ()=>{
  downloadBlob('hydrograph_'+safeName(wellMeta(singleWell.site).well_id)+'.geojson', new Blob([JSON.stringify(singleWellGeoJSON(singleWell.site, singleWell.flag, singleWell.method), null, 1)], {type:'application/geo+json'}));
});
document.getElementById('sw-png').addEventListener('click', singleWellImage);
// Composite / overview chart -> PNG with a title block (area, well count, schedule, settings)
document.getElementById('btn-export-hydrograph-png').addEventListener('click', ()=>{
  showDashTab('water'); if(chart) chart.resize();
  if(!chart || document.getElementById('hydrograph-canvas').style.display === 'none'){ toast('No hydrograph to export yet.'); return; }
  const src = document.getElementById('hydrograph-canvas'), dpr = Math.max(1, src.width / Math.max(1, src.clientWidth || src.width));
  const cs = getComputedStyle(document.body);
  const overview = !!window._lastOverview, c = window._lastComposite;
  const area = state.areaSelection ? (state.areaSelection.label || 'selected area') : (state.clickSelectedSites.size ? 'hand-picked wells' : 'all wells');
  const title = (overview ? 'Overview of all wells' : 'Composite hydrograph') + ' \u2014 ' + area;
  const bits = [];
  if(overview) bits.push((window._lastOverview.length) + ' wells plotted');
  else if(c) bits.push(c.qualifying.length + ' of ' + c.poolSize + ' wells');
  if(!overview && c){
    bits.push(OT_METHOD_LABEL[state.otp.method] + ', \u2265' + state.otp.minN + ' wells/yr, wells with \u2265' + state.otp.minYears + ' yrs over \u2265' + state.otp.minSpan + ' yrs');
    if(c.labels.length) bits.push(c.labels[0] + ' to ' + c.labels[c.labels.length-1]);
  }
  bits.push(state.valueMode==='elevation' ? 'water-surface elevation' : 'depth to water');
  if(overview){ if(useUsgsNorm()) bits.push('USGS % of range'); else if(state.normalize) bits.push('anomaly from well mean'); }
  if(!seasonIsFullYear()) bits.push('season ' + state.season.monthStart + '\u2013' + state.season.monthEnd);
  if(state.waterYear) bits.push('water years');
  if(state.despike.enabled) bits.push('bad readings removed');
  const accent = cs.getPropertyValue('--accent').trim() || '#0f6e63';
  let items = [];
  if(overview){
    items.push({label:'Each line = one well ('+window._lastOverview.length+' plotted; colors only separate lines)', color:'#7d8873', width:1.5});
  } else {
    items = legendFromChart(chart, ds=>ds._show);
    const grouped = !!(window._lastGroups && window._lastGroups.length), compare = !!window._lastSeasonOverlays;
    if(state.showBand && !grouped && !compare && c && c.band && c.band.B) items.push({label:'95% bootstrap band of the median', color:cs.getPropertyValue('--warn').trim() || '#c1652f', box:true, width:2});
    if(state.showSpaghetti && !grouped && !compare && c && c.perWell.length <= SPAGHETTI_CAP()) items.push({label:'Thin lines = individual wells (' + c.perWell.length + ')', color:'#7d8873', width:1.5});
    if(grouped) items.push({label:'Solid = group mean, dashed = group median', color:'#7d8873', width:1.5});
    if(compare) items.push({label:'Solid = mean, dashed = median, per season', color:'#7d8873', width:1.5});
  }
  if(!overview && window._lastKrig && window._lastKrig.se && window._lastKrig.se.some(v => v != null)) items.push({label:'Band around the kriged line: its 95% range', color:'#2a9d8f', box:true, width:2});
  if(!overview && !(window._lastGroups && window._lastGroups.length) && !window._lastSeasonOverlays && c && c.nSeries && c.nSeries.some(v => v >= state.otp.minN && v < OT_THIN)) items.push({label:'Hollow point: fewer than ' + OT_THIN + ' wells that year', color:'#7d8873', width:1.5});
  if(!overview && stackView.dry.size) items.push({label:'Shaded: drought years (precipitation index below −1)', color:'#b0702d', box:true, width:2});
  if(state.chartHighlightSite != null) items.push({label:'Highlighted well: ' + SITES[state.chartHighlightSite][0] + ((nmbgmrIdOf(state.chartHighlightSite) && nmbgmrIdOf(state.chartHighlightSite) !== SITES[state.chartHighlightSite][0]) ? ' (NMBGMR ' + nmbgmrIdOf(state.chartHighlightSite) + ')' : ''), color:'#e0455c', width:3});
  exportChartPng({canvas:src, chartInst:chart, title, subtitle:bits.join('  \u00b7  '), items, filename:'nm_groundwater_' + (overview ? 'overview' : 'composite') + '_hydrograph.png'});
});
document.addEventListener('keydown', e=>{ if(e.key==='Escape' && !document.getElementById('single-well-modal').classList.contains('hidden')) closeSingleWell(); });

updateAccSummaries(); // initial slider + summaries



/* -------------------------------------------------------------------- */
/* 18. Live data from the NM Unified Water Data API (OGC API - Features)  */
/* -------------------------------------------------------------------- */
// (source,id) -> site index. Some partner IDs are listed under another source label (e.g. "WQP/NWIS"), so fall back to a unique bare-id match.
const siteByKey = new Map(), siteByBareId = new Map();
SITES.forEach((r,i)=>{
  siteByKey.set((r[3]>=0 ? SOURCES[r[3]] : '') + '\u0001' + r[0], i);
  siteByBareId.set(r[0], siteByBareId.has(r[0]) ? -1 : i);
});
function apiSiteIdx(source, id){
  id = String(id);
  const i = siteByKey.get(source + '\u0001' + id);
  if(i != null) return i;
  const j = siteByBareId.get(id);
  return (j != null && j >= 0) ? j : null;
}

/* ---- B. Cross-agency well clusters (nm_well_correlation) ---- */
function refreshMultiRings(){
  multiLayer.clearLayers(); multiRings.clear();
  for(let s=0; s<NSITES; s++){
    if(!isMultiAgency(s) || !markers[s]) continue;
    const ring = L.circleMarker(markers[s].getLatLng(), {pane:'multiPane', radius:8, weight:2, color:'#a23fb5', dashArray:'3,2', fillOpacity:0, opacity:0.9, interactive:false});
    multiRings.set(s, ring);
    if(!markerHidden[s]) multiLayer.addLayer(ring);
  }
  restyleMarkers();
}
async function apiLoadClusters(){
  apiState.clusters = 'loading';
  const parts = await Promise.all([2,3,4,5,6,7,8].map(n=>apiFeatures('nm_well_correlation', {n_agencies:n, properties:'source,id,cluster_id,n_agencies,linked_site_ids,match_method,match_confidence,is_ose_pod'}).then(r=>r.features, ()=>[])));
  const feats = [].concat(...parts);
  const groups = new Map();
  for(const f of feats){
    const p = f.properties; if(p.is_ose_pod) continue;
    if(!groups.has(p.cluster_id)) groups.set(p.cluster_id, {members:new Set(), linked:new Set(), method:p.match_method, conf:p.match_confidence});
    const g = groups.get(p.cluster_id);
    const self = apiSiteIdx(p.source, p.id); if(self != null) g.members.add(self);
    String(p.linked_site_ids || '').split(',').filter(Boolean).forEach(tok=>{
      g.linked.add(tok);
      const k = tok.indexOf(':'); if(k < 0) return;
      const j = apiSiteIdx(tok.slice(0,k), tok.slice(k+1)); if(j != null) g.members.add(j);
    });
  }
  clusterPeers.clear(); clusterInfo.clear(); clusterDropSet.clear(); clusterKeep.clear();
  let nClusters = 0;
  groups.forEach((g, cid)=>{
    const mem = [...g.members];
    const agencies = new Set(mem.map(s=>SITES[s][3]));
    if(agencies.size < 2) return;
    nClusters++;
    mem.forEach(s=>{
      clusterPeers.set(s, mem.filter(o=>o !== s && SITES[o][3] !== SITES[s][3]));
      clusterInfo.set(s, {cid, linked:[...g.linked].join(', '), method:g.method, conf:g.conf});
    });
    // keep the NMBGMR cross-reference maps in step so the existing popup/export/filter code sees API clusters too
    const nm = mem.find(s=>src_isNmbgmr(s));
    if(nm != null){
      mem.forEach(o=>{
        if(o === nm || src_isNmbgmr(o)) return;
        if(!nmbgmrOfOther.has(o)) nmbgmrOfOther.set(o, {idx:nm, id:SITES[nm][0], alt:''});
        if(!otherOfNmbgmr.has(nm)) otherOfNmbgmr.set(nm, []);
        if(!otherOfNmbgmr.get(nm).some(x=>x.idx===o)) otherOfNmbgmr.get(nm).push({idx:o, id:SITES[o][0], source: SITES[o][3]>=0 ? SOURCES[SITES[o][3]] : 'other'});
      });
    }
    const keep = nm != null ? nm : mem.slice().sort((a,b)=>(SITES[b][5]||0)-(SITES[a][5]||0))[0];
    mem.forEach(o=>{ if(o !== keep){ clusterDropSet.add(o); clusterKeep.set(o, keep); } });
  });
  // static NMBGMR pairs that the API did not return still de-duplicate sensibly
  otherOfNmbgmr.forEach((list, n)=> list.forEach(o=>{ if(!clusterInfo.has(o.idx)){ clusterDropSet.add(o.idx); if(!clusterKeep.has(o.idx)) clusterKeep.set(o.idx, n); } }));
  apiState.clusters = {n:nClusters, wells:clusterPeers.size};
  refreshMultiRings(); mergeApplied = null; if(!syncMerge()) recomputeActiveSet(); renderLegend();
  const el = document.getElementById('multi-count'); if(el) el.textContent = isFinite(apiState.clusters.wells) ? apiState.clusters.wells.toLocaleString() : '';
  return apiState.clusters;
}

/* ---- C. API-derived map colouring (water-level and water-quality indicators) ---- */
const API_CAT_COLORS = {
  'increasing':'#c1652f','decreasing':'#2f7fc1','stable':'#9aa39a','not enough data':'#d3d7cf','insufficient':'#d3d7cf',
  'much below normal':'#b2182b','below normal':'#ef8a62','normal':'#9aa39a','above normal':'#67a9cf','much above normal':'#2166ac',
  'active':'#0f6e63','stale':'#c9a227','declining':'#c1652f','rising':'#2f7fc1',
  'fresh':'#2f7fc1','brackish':'#c9a227','saline':'#c1652f','brine':'#6e1d1d',
  'soft':'#2f7fc1','moderate':'#5a9c8c','hard':'#c9a227','very hard':'#c1652f',
  'suspect':'#c1652f','balanced':'#0f6e63','acceptable':'#7a9c3f',
  'low':'#2f7fc1','medium':'#c9a227','high':'#e08a3c','very high':'#c1652f',
  'excellent':'#2f7fc1','good':'#5a9c8c','fair':'#c9a227','marginal':'#e08a3c','poor':'#c1652f',
  'no exceedance':'#2f7fc1','1 exceedance':'#c9a227','2 exceedances':'#e08a3c','3+ exceedances':'#c1652f'
};
const API_CAT_ORDER = ['much below normal','below normal','normal','above normal','much above normal','increasing','stable','decreasing','active','stale','declining','rising',
  'fresh','brackish','saline','brine','soft','moderate','hard','very hard','balanced','acceptable','suspect','excellent','good','fair','marginal','poor','low','medium','high','very high',
  'no exceedance','1 exceedance','2 exceedances','3+ exceedances','not enough data','insufficient'];
const API_FALLBACK = ['#0f6e63','#2f7fc1','#c9a227','#a26bc2','#7a9c3f','#c25d8f','#5a8f8c','#e08a3c','#6b7fd4','#c1652f'];
const mclClasses = (mcl, unit) => [[mcl*0.5,'#2f7fc1','< 50% of MCL ('+mcl+' '+unit+')'],[mcl,'#c9a227','50–100% of MCL'],[Infinity,'#c1652f','Exceeds MCL']];
const API_LAYERS = [
  {id:'wl_trend',   group:'Water levels', label:'Water-level trend (Mann‑Kendall)', coll:'nm_waterlevel_trends', props:'trend_category', val:p=>p.trend_category, note:'"increasing" = depth to water increasing (water table declining)'},
  {id:'wl_status',  group:'Water levels', label:'Current level vs well’s own record', coll:'nm_waterlevel_status', props:'status', val:p=>p.status},
  {id:'wl_recency', group:'Water levels', label:'Monitoring status (active / stale)', coll:'nm_monitoring_recency', props:'status', val:p=>p.status},
  {id:'wl_change',  group:'Water levels', label:'5-year water-level change', coll:'nm_waterlevel_change', props:'direction,status', val:p=>p.direction || p.status},
  {id:'wl_density', group:'Water levels', label:'Measurement frequency', coll:'nm_waterlevel_data_density', props:'observations_per_year', num:p=>p.observations_per_year,
    classes:[[1,'#c1652f','≤ 1 reading / yr'],[4,'#c9a227','1–4 / yr'],[12,'#5a9c8c','4–12 / yr'],[Infinity,'#0f6e63','> 12 / yr']]},
  {id:'wl_amp',     group:'Water levels', label:'Seasonal amplitude (mean, ft)', coll:'nm_seasonal_amplitude', props:'mean_amplitude_ft', num:p=>p.mean_amplitude_ft,
    classes:[[1,'#2f7fc1','< 1 ft'],[5,'#5a9c8c','1–5 ft'],[15,'#c9a227','5–15 ft'],[Infinity,'#c1652f','> 15 ft']]},
  {id:'wq_mcl',     group:'Water quality', label:'Drinking-water standard exceedances (MCL or secondary)', coll:'nm_mcl_exceedance', props:'any_exceedance,exceedance_count',
    val:p=> p.any_exceedance==null ? null : (!p.any_exceedance ? 'no exceedance' : (p.exceedance_count>=3 ? '3+ exceedances' : p.exceedance_count+(p.exceedance_count===1?' exceedance':' exceedances')))},
  {id:'wq_wqi',     group:'Water quality', label:'Water quality index (CCME)', coll:'nm_wqi', props:'wqi_class', val:p=>p.wqi_class},
  {id:'wq_tds',     group:'Water quality', label:'TDS class', coll:'nm_tds_summary', props:'tds_class', val:p=>p.tds_class},
  {id:'wq_hard',    group:'Water quality', label:'Hardness', coll:'nm_hardness', props:'hardness_class', val:p=>p.hardness_class},
  {id:'wq_type',    group:'Water quality', label:'Water type (same-date ions)', coll:'nm_water_type', props:'water_type', val:p=>p.water_type},
  {id:'wq_sar',     group:'Water quality', label:'Sodium adsorption ratio class', coll:'nm_sar', props:'sar_class', val:p=>p.sar_class},
  {id:'wq_ion',     group:'Water quality', label:'Ion-balance QA', coll:'nm_ion_balance', props:'balance_class', val:p=>p.balance_class},
  {id:'wq_as',      group:'Water quality', label:'Arsenic, latest (vs 0.01 mg/L MCL)', coll:'nm_arsenic_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(0.01,'mg/L')},
  {id:'wq_no3',     group:'Water quality', label:'Nitrate as N, latest (vs 10 mg/L MCL)', coll:'nm_nitrate_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(10,'mg/L')},
  {id:'wq_f',       group:'Water quality', label:'Fluoride, latest (vs 4 mg/L MCL)', coll:'nm_fluoride_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(4,'mg/L')},
  {id:'wq_u',       group:'Water quality', label:'Uranium, latest (vs 0.03 mg/L MCL)', coll:'nm_uranium_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(0.03,'mg/L')},
  {id:'wq_so4',     group:'Water quality', label:'Sulfate, latest (vs 250 mg/L secondary standard)', coll:'nm_sulfate_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(250,'mg/L')},
  {id:'wq_cl',      group:'Water quality', label:'Chloride, latest (vs 250 mg/L secondary standard)', coll:'nm_chloride_summary', props:'latest_value', num:p=>p.latest_value, classes:mclClasses(250,'mg/L')}
];
function apiLayerById(id){ return API_LAYERS.find(l=>l.id === id); }
function apiClassOf(spec, p){
  if(spec.classes){
    const v = spec.num(p); if(v == null || isNaN(v)) return null;
    const c = spec.classes.find(c=>v <= c[0]); return c ? c[2] : null;
  }
  const v = spec.val(p); return v == null || v === '' ? null : String(v);
}
async function apiLoadLayer(id){
  const spec = apiLayerById(id); if(!spec) return null;
  const cached = apiState.layers[id];
  if(cached && cached.byIdx) return cached;
  if(cached && cached.promise) return cached.promise;
  const promise = (async()=>{
    // the corrected chemistry published by the Chemistry Explorer (nitrate as N, non-detects 0, water type and charge balance
    // from same-date ions) replaces the API's own tables; if it can't be read, the API's rows with the nitrate fix
    let features = null;
    if(NMW.WQ_CORRECTED_COLLECTIONS.includes(spec.coll)){
      try{ features = NMW.correctedFeatures(await NMW.loadCorrectedWQ(), spec.coll); }catch(e){ console.warn('corrected chemistry', e); }
    }
    if(!features) features = (await apiFeatures(spec.coll, {properties:'source,id,' + spec.props})).features.map(f => ({properties: NMW.fixApiProperties(spec.coll, f.properties || {})}));
    const byIdx = new Map(), counts = new Map();
    for(const f of features){
      const p = f.properties, s = apiSiteIdx(p.source, p.id); if(s == null) continue;
      const cls = apiClassOf(spec, p); if(cls == null) continue;
      byIdx.set(s, cls); counts.set(cls, (counts.get(cls)||0) + 1);
    }
    const order = spec.classes ? spec.classes.map(c=>c[2]) : [...counts.keys()].sort((a,b)=>{
      const ia = API_CAT_ORDER.indexOf(a.toLowerCase()), ib = API_CAT_ORDER.indexOf(b.toLowerCase());
      if(ia >= 0 && ib >= 0) return ia - ib; if(ia >= 0) return -1; if(ib >= 0) return 1; return (counts.get(b)||0) - (counts.get(a)||0);
    });
    const colors = new Map(); let fb = 0;
    order.forEach(c=>{
      const k = spec.classes ? spec.classes.find(x=>x[2]===c)[1] : (API_CAT_COLORS[c.toLowerCase()] || API_FALLBACK[fb++ % API_FALLBACK.length]);
      colors.set(c, k);
    });
    const res = {byIdx, counts, order, colors, matched:byIdx.size, total:features.length};
    apiState.layers[id] = res; return res;
  })();
  apiState.layers[id] = {promise};
  try{ return await promise; }catch(e){ delete apiState.layers[id]; throw e; }
}
function apiColor(s, mode){
  const L_ = apiState.layers[mode.slice(4)];
  if(!L_ || !L_.byIdx) return '#c9cdc4';
  const c = L_.byIdx.get(s); return c == null ? '#c9cdc4' : L_.colors.get(c);
}
function apiLegendRows(){
  const id = state.colorBy.slice(4), spec = apiLayerById(id), L_ = apiState.layers[id];
  if(!spec) return [];
  if(!L_ || !L_.byIdx) return [`<div class="lg-row"><span class="k">${L_ && L_.promise ? 'Loading ' + spec.label + ' from the API…' : 'Not loaded'}</span></div>`];
  const rows = L_.order.map(c=>`<div class="lg-row"><span class="swatch" style="background:${L_.colors.get(c)}"></span><span class="k">${c} <span style="color:var(--muted)">(${(L_.counts.get(c)||0).toLocaleString()})</span></span></div>`);
  rows.push(`<div class="lg-row"><span class="swatch" style="background:#c9cdc4"></span><span class="k">No API record <span style="color:var(--muted)">(${(NSITES - L_.matched).toLocaleString()})</span></span></div>`);
  if(spec.note) rows.push(`<div class="lg-row" style="color:var(--muted); font-size:10.5px;">${spec.note}</div>`);
  rows.push(`<div class="lg-row" style="color:var(--muted); font-size:10.5px;">Source: NM Unified Water Data API · ${spec.coll}${NMW.WQ_CORRECTED_COLLECTIONS.includes(spec.coll) ? ', corrected by the NM Water Chemistry Explorer (nitrate as N, non-detects 0, same-date ions)' : ''}</div>`);
  return rows;
}
async function apiSelectLayer(id){
  try{
    toast('Loading ' + apiLayerById(id).label + ' from the API…');
    renderLegend();
    await apiLoadLayer(id);
    if(state.colorBy === 'api:' + id){ restyleMarkers(); renderLegend(); toast('Loaded: ' + apiLayerById(id).label); }
  }catch(e){
    console.error(e); toast('Could not load that layer from the API: ' + e.message);
    state.colorBy = 'source'; document.getElementById('colorby-select').value = 'source'; restyleMarkers(); renderLegend();
  }
}

/* ---- D. Popup: live per-well attributes ---- */
const POPUP_API = [
  ['nm_waterlevel_trends',   (p,s)=>'API trend: <b>' + (p.trend_category || 'n/a') + '</b>' + (p.slope_per_year != null ? ' (' + (Math.round(-p.slope_per_year * 1000) / 1000) + ' ' + (p.slope_units || 'ft/yr') + ', + = rising' + (p.mk_p_value != null ? ', p ' + (p.mk_p_value < 0.001 ? '< 0.001' : '= ' + p.mk_p_value) : '') + (p.mk_tau != null ? ', tau ' + p.mk_tau : '') + (p.span_years != null ? ', ' + p.span_years + ' yr span' : '') + ')' : '') + (s != null && !isNaN(siteTrend[s]) ? ' · this tool: ' + (siteTrend[s] >= 0 ? '+' : '') + siteTrend[s].toFixed(2) + ' ft/yr' : '')],
  ['nm_waterlevel_data_density', p=>p.observations_per_year != null ? 'Sampling: <b>' + Number(p.observations_per_year).toLocaleString() + ' readings/yr</b>' + (p.mean_interval_days != null ? ' (every ' + p.mean_interval_days + ' d on average)' : '') : null],
  ['nm_monitoring_recency',  p=>'Monitoring: <b>' + p.status + '</b>' + (p.days_since_last != null ? ' (' + Number(p.days_since_last).toLocaleString() + ' d since last reading)' : '')],
  ['nm_mcl_exceedance',      p=>'MCL: <b>' + (p.any_exceedance ? 'exceeds ' + (()=>{ try{ return JSON.parse(p.exceeded_analytes).join(', '); }catch(e){ return p.exceeded_analytes; } })() : 'none exceeded') + '</b>'],
  ['nm_tds_summary',         p=>'TDS: <b>' + p.latest_value + ' ' + p.latest_units + '</b> (' + p.tds_class + ')'],
  ['nm_water_type',          p=>'Water type: <b>' + p.water_type + '</b>' + (p.charge_balance_pct != null ? ' (charge balance ' + Number(p.charge_balance_pct).toFixed(1) + '%)' : '')],
  ['nm_hardness',            p=>'Hardness: <b>' + p.hardness_caco3 + ' mg/L</b> (' + p.hardness_class + ')']
];
async function apiLoadPopup(s){
  const box = document.getElementById('pop-api-' + s); if(!box) return;
  const rec = SITES[s], source = rec[3]>=0 ? SOURCES[rec[3]] : '';
  let cached = apiState.popup.get(s);
  if(!cached){
    box.textContent = 'Loading live indicators…';
    const out = await Promise.all(POPUP_API.map(async([coll, fmt])=>{
      try{
        const j = await apiJson('/collections/'+coll+'/items', {f:'json', limit:1, skipGeometry:'true', source, id:rec[0]});
        const f = j.features && j.features[0]; if(!f) return null;
        return fmt(f.properties, s);
      }catch(e){ return null; }
    }));
    cached = out.filter(Boolean); apiState.popup.set(s, cached);
  }
  const b2 = document.getElementById('pop-api-' + s); if(!b2) return;
  b2.innerHTML = cached.length ? '<div style="font-size:11px; color:var(--muted); margin-top:6px; border-top:1px solid var(--border); padding-top:4px;">Live from NM Unified Water Data API</div>' + cached.map(t=>'<div class="kv" style="display:block;">' + t + '</div>').join('') : '<div style="font-size:11px; color:var(--muted); margin-top:6px;">No live indicators for this well in the API.</div>';
}

/* ---- E. Raw data download, straight from the API ---- */
const RAW_TS_HEADER = ['source','id','parameter_name','parameter_value','parameter_units','date_measured','time_measured','source_parameter_name','source_parameter_units','conversion_factor','approval_status','approval_status_normalized','qualifier','datetime'];
function parseCsv(text){
  const rows = []; let row = [], cur = '', q = false;
  for(let i=0; i<text.length; i++){
    const c = text[i];
    if(q){ if(c === '"'){ if(text[i+1] === '"'){ cur += '"'; i++; } else q = false; } else cur += c; }
    else if(c === '"') q = true;
    else if(c === ','){ row.push(cur); cur = ''; }
    else if(c === '\n'){ row.push(cur.replace(/\r$/, '')); rows.push(row); row = []; cur = ''; }
    else cur += c;
  }
  if(cur !== '' || row.length){ row.push(cur.replace(/\r$/, '')); rows.push(row); }
  return rows;
}
const csvCell = v => /[",\n\r]/.test(v) ? '"' + v.replace(/"/g, '""') + '"' : v;
async function apiCsvRows(params){      // all rows of the time-series collection matching params, as arrays in RAW_TS_HEADER order
  const out = []; let offset = 0;
  for(;;){
    const r = await apiFetch(API_BASE + '/collections/nm_waterlevels_timeseries/items?' + new URLSearchParams(Object.assign({f:'csv', limit:API_PAGE, offset}, params)));
    const rows = parseCsv(await r.text());
    if(rows.length < 2) break;
    const idx = RAW_TS_HEADER.map(h=>rows[0].indexOf(h));
    if(idx.slice(0,10).some(i=>i<0)) throw new Error('unexpected CSV columns from the API');
    for(let i=1; i<rows.length; i++) if(rows[i].length > 1) out.push(idx.map(k=>k<0 ? '' : rows[i][k]));
    if(rows.length - 1 < API_PAGE) break;
    offset += API_PAGE;
  }
  return out;
}
async function fetchRawTimeseries(siteIdxs, onProgress){
  const wanted = new Map(); siteIdxs.forEach(s=>wanted.set(rawWellKey(s), s));
  const failures = []; let rows = [];
  // Strategy: one request per well, unless the wells are dense enough that paging a bounding box is cheaper.
  let lats = [], lons = [];
  siteIdxs.forEach(s=>{ lons.push(SITES[s][1]); lats.push(SITES[s][2]); });
  let useBbox = false, bbox = null;
  if(siteIdxs.length > 40){
    const pad = 0.0005;
    bbox = [Math.min(...lons)-pad, Math.min(...lats)-pad, Math.max(...lons)+pad, Math.max(...lats)+pad].join(',');
    try{
      const probe = await apiJson('/collections/nm_waterlevels_timeseries/items', {f:'json', limit:1, skipGeometry:'true', bbox});
      useBbox = Math.ceil(probe.numberMatched / API_PAGE) < siteIdxs.length / 2;
      if(useBbox) bbox = {bbox, pages:Math.ceil(probe.numberMatched / API_PAGE)};
    }catch(e){ useBbox = false; }
  }
  if(useBbox){
    const tasks = Array.from({length:bbox.pages}, (_,k)=> async()=>{
      const r = await apiFetch(API_BASE + '/collections/nm_waterlevels_timeseries/items?' + new URLSearchParams({f:'csv', limit:API_PAGE, offset:k*API_PAGE, bbox:bbox.bbox}));
      const parsed = parseCsv(await r.text()); if(parsed.length < 2) return [];
      const idx = RAW_TS_HEADER.map(h=>parsed[0].indexOf(h));
      const out = [];
      for(let i=1; i<parsed.length; i++){ const p = parsed[i]; if(p.length < 2) continue; if(wanted.has(p[idx[0]] + '\u0001' + p[idx[1]])) out.push(idx.map(k=>p[k])); }
      return out;
    });
    const pages = await apiPool(tasks, 4, onProgress);
    pages.forEach(p=>{ for(const r of p) rows.push(r); });
    // bbox rows may interleave wells; order them by well then as served
    const order = new Map(); [...wanted.keys()].forEach((k,i)=>order.set(k,i));
    rows = rows.map((r,i)=>[r,i]).sort((a,b)=> order.get(a[0][0]+'\u0001'+a[0][1]) - order.get(b[0][0]+'\u0001'+b[0][1]) || a[1]-b[1]).map(x=>x[0]);
  } else {
    const keys = [...wanted.keys()];
    const per = await apiPool(keys.map(k=>async()=>{
      const s = wanted.get(k), rec = SITES[s];
      try{ return await apiCsvRows({source: rec[3]>=0 ? SOURCES[rec[3]] : '', id: rec[0]}); }
      catch(e){ failures.push(k.replace('\u0001',':')); return []; }
    }), 6, onProgress);
    per.forEach(p=>{ for(const r of p) rows.push(r); });
  }
  return {rows, failures, mode: useBbox ? 'bbox' : 'per-well'};
}

// header chip: where the data came from
(function(){
  const i = BOOT.info, rows = BOOT.info.nWells.toLocaleString();
  if(i.offline) setLivePill('API unreachable \u00b7 saved copy through <b>' + i.maxDate + '</b>', 'Could not reach the NM Unified Water Data API, so the copy saved in this browser (' + rows + ' wells, readings through ' + i.maxDate + ') is being used. Click to retry.', 'off');
  else setLivePill('API data through <b>' + i.maxDate + '</b>', 'Wells and readings come from the NM Unified Water Data API (' + rows + ' wells; ' + (i.mode === 'full' ? 'full download in ' + i.seconds + ' s' : 'saved copy updated in ' + i.seconds + ' s') + '). Click to refresh; Shift+click to re-download everything.', 'ok');
  document.getElementById('live-pill').addEventListener('click', async e=>{ if(e.shiftKey) await idbClear(); location.reload(); });
})();

/* -------------------------------------------------------------------- */
/* 19. Reading quality, API well statistics / water-quality filters, chemistry series */
/* -------------------------------------------------------------------- */
state.readQ = {static:false, noDisturbed:true, approved:false, method:'all'};   // disturbed readings left out by default in every NM water app
if(!state.filters.api) state.filters.api = defaultFilters().api;
function readQDefault(){ const q = state.readQ; return !q.static && q.noDisturbed && !q.approved && q.method === 'all'; }
function readPass(){
  const q = state.readQ;
  return fl=>{
    if(q.static && !(fl & 1)) return false;
    if(q.noDisturbed && (fl & 2)) return false;
    if(q.approved && !(fl & 4)) return false;
    if(q.method === 'noLogger' && (fl & 32)) return false;
    if(q.method === 'logger' && !(fl & 32)) return false;
    return true;
  };
}
let mergeApplied = null;
// true when the data had to be rebuilt (applyReadingQuality also refreshes the selection)
function syncMerge(){
  const want = state.filters.multiAgency === 'merge' && clusterKeep.size > 0;
  if(want === mergeApplied) return false;
  applyReadingQuality(); return true;
}
// Fold each cluster's other-agency rows into the well that represents it. Month rows: a month whose value matches
// (within 0.05 ft) a month already in the merged record is the same measurement stored twice and is skipped.
function mergeClusterRows(siteMonth, siteYear){
  const stats = {wells:0, monthsAdded:0, monthsDup:0};
  if(!clusterKeep.size) return {siteMonth, siteYear, stats};
  const keeps = new Set(clusterKeep.values());
  const monOf = new Map(), yrOf = new Map();
  siteMonth.forEach(r => { const k = clusterKeep.get(r[0]); const g = k != null ? k : (keeps.has(r[0]) ? r[0] : null); if(g == null) return; if(!monOf.has(g)) monOf.set(g, []); monOf.get(g).push(r); });
  siteYear.forEach(r => { const k = clusterKeep.get(r[0]); const g = k != null ? k : (keeps.has(r[0]) ? r[0] : null); if(g == null) return; if(!yrOf.has(g)) yrOf.set(g, []); yrOf.get(g).push(r); });
  const newMon = [], newYr = [], r2 = x => Math.round(x*100)/100;
  keeps.forEach(g => {
    const rows = monOf.get(g) || []; if(!rows.length) return;
    // own rows first, so the representative well's own values win ties
    rows.sort((a, b) => (a[0] === g ? 0 : 1) - (b[0] === g ? 0 : 1));
    const byM = new Map(), yAdd = new Map();
    rows.forEach(r => {
      const mk = r[1]*12 + r[2] - 1; let L = byM.get(mk); if(!L){ L = []; byM.set(mk, L); }
      if(L.some(x => Math.abs(x[3] - r[3]) <= 0.05)){ if(r[0] !== g) stats.monthsDup++; return; }
      L.push(r); if(r[0] !== g){ stats.monthsAdded++; if(!yAdd.has(r[1])) yAdd.set(r[1], new Set()); yAdd.get(r[1]).add(r[0]); }
    });
    if(!yAdd.size) return;
    stats.wells++;
    const ys = new Map();
    byM.forEach((L, mk) => {
      let s = 0, n = 0; L.forEach(x => { s += x[3]*x[4]; n += x[4]; });
      newMon.push([g, Math.floor(mk/12), mk % 12 + 1, r2(s/n), n]);
      const y = Math.floor(mk/12); let Y = ys.get(y); if(!Y){ Y = [0, 0, Infinity, -Infinity]; ys.set(y, Y); } Y[0] += s; Y[1] += n;
    });
    (yrOf.get(g) || []).forEach(r => { const Y = ys.get(r[1]); if(!Y) return; if(r[0] === g || (yAdd.get(r[1]) && yAdd.get(r[1]).has(r[0]))){ Y[2] = Math.min(Y[2], r[4]); Y[3] = Math.max(Y[3], r[5]); } });
    ys.forEach((Y, y) => newYr.push([g, y, r2(Y[0]/Y[1]), Y[1], isFinite(Y[2]) ? Y[2] : r2(Y[0]/Y[1]), isFinite(Y[3]) ? Y[3] : r2(Y[0]/Y[1])]));
    stats.replace = stats.replace || new Set(); stats.replace.add(g);
  });
  if(!stats.wells) return {siteMonth, siteYear, stats};
  const rp = stats.replace;
  const sm = siteMonth.filter(r => !rp.has(r[0])).concat(newMon).sort((a,b)=>a[0]-b[0] || a[1]-b[1] || a[2]-b[2]);
  const sy = siteYear.filter(r => !rp.has(r[0])).concat(newYr).sort((a,b)=>a[0]-b[0] || a[1]-b[1]);
  return {siteMonth: sm, siteYear: sy, stats};
}
function applyReadingQuality(){
  let c = BOOT.collapse(readPass());
  mergeApplied = state.filters.multiAgency === 'merge' && clusterKeep.size > 0;
  if(mergeApplied){
    const m = mergeClusterRows(c.siteMonth, c.siteYear); c = m;
    window._mergeStats = m.stats;
    const el = document.getElementById('merge-note');
    if(el) el.textContent = `Now: ${m.stats.wells.toLocaleString()} merged wells gained ${m.stats.monthsAdded.toLocaleString()} months from their partner agencies; ${m.stats.monthsDup.toLocaleString()} duplicate months were counted once.`;
  } else { const el = document.getElementById('merge-note'); if(el) el.textContent = ''; }
  SITE_MONTH = c.siteMonth; SITE_YEAR = c.siteYear;
  BOOT.finalize(SITES, SITE_YEAR);
  buildSiteMaps();
  monthFlagCache = {t:null, flags:new Map(), clean:new Map()};
  recomputeTrendAndMean();
  recomputeAllDespikeFlags();
  renderFlagsTable();
  recomputeActiveSet();
}
function readQFromControls(){
  state.readQ = {static:document.getElementById('rq-static').checked, noDisturbed:document.getElementById('rq-nodist').checked, approved:document.getElementById('rq-approved').checked, method:document.getElementById('rq-method').value};
  applyReadingQuality();
}
['rq-static','rq-nodist','rq-approved','rq-method'].forEach(id=>document.getElementById(id).addEventListener('change', readQFromControls));
function resetReadQ(apply){
  const was = !readQDefault();
  state.readQ = {static:false, noDisturbed:true, approved:false, method:'all'};
  document.getElementById('rq-static').checked = false; document.getElementById('rq-nodist').checked = true; document.getElementById('rq-approved').checked = false; document.getElementById('rq-method').value = 'all';
  if(was && apply) applyReadingQuality();
}
(()=>{
  const fc = BOOT.info.flagCounts, pct = n => fc.total ? (100*n/fc.total).toFixed(1) + '%' : '0%';
  const el = document.getElementById('rq-hint');
  if(el && fc) el.textContent = 'Of ' + fc.total.toLocaleString() + ' readings: ' + pct(fc.static) + ' marked static, ' + pct(fc.disturbed) + ' pumping/affected, ' + pct(fc.approved) + ' approved (' + pct(fc.provisional) + ' provisional), ' + pct(fc.manual) + ' manual, ' + pct(fc.logger) + ' continuous logger. Only some agencies (mainly USGS) supply qualifiers and approval status, so "static only" and "approved only" drop everyone else’s readings.';
})();

// ---- API statistics tables (loaded in the background after the page is up) ----
const API_TABLES = [
  ['trend', 'nm_waterlevel_trends',    'source,id,slope_per_year,mk_p_value,mk_tau,span_years,trend_category,observation_count'],
  ['dens',  'nm_waterlevel_data_density', 'source,id,observations_per_year,mean_interval_days'],
  ['rec',   'nm_monitoring_recency',   'source,id,days_since_last,status'],
  ['mcl',   'nm_mcl_exceedance',       'source,id,any_exceedance,exceedance_count,exceeded_analytes,arsenic_exceeds,chloride_exceeds,fluoride_exceeds,nitrate_exceeds,sulfate_exceeds,tds_exceeds,uranium_exceeds'],
  ['wt',    'nm_water_type',           'source,id,water_type,charge_balance_pct'],
  ['hard',  'nm_hardness',             'source,id,hardness_class,hardness_caco3'],
  ['tds',   'nm_tds_summary',          'source,id,tds_class,latest_value']
];
let apiTablesPromise = null;
function ensureApiTables(){
  if(apiTablesPromise) return apiTablesPromise;
  const setMsg = t=>{ ['ws-load','wq-load'].forEach(id=>{ const e = document.getElementById(id); if(e) e.textContent = t; }); };
  setMsg('(loading from the API…)');
  let done = 0;
  apiTablesPromise = apiPool(API_TABLES.map(([name, coll, props])=>async()=>{
    try{
      const {features} = await apiFeatures(coll, {properties: props});
      const m = new Map();
      for(const f of features){ const p = f.properties || {}; const s = apiSiteIdx(p.source, p.id); if(s != null && !m.has(s)) m.set(s, p); }
      apiTables[name] = m;
    }catch(e){ console.warn('API table failed', name, e); }
    done++; setMsg('(loading from the API… ' + done + '/' + API_TABLES.length + ')');
  }), 3).then(()=>{
    fillApiSelects(); syncApiFilterControls();
    setMsg(Object.keys(apiTables).length === API_TABLES.length ? '' : '(some tables could not be loaded)');
  });
  return apiTablesPromise;
}
function fillApiSelects(){
  const fill = (id, table, field, label)=>{
    const sel = document.getElementById(id), m = apiTables[table]; if(!sel || !m) return;
    const cur = sel.value, vals = new Map();
    m.forEach(p=>{ const v = p[field]; if(v != null && v !== '') vals.set(v, (vals.get(v)||0) + 1); });
    sel.innerHTML = '<option value="">' + label + '</option>' + [...vals.entries()].sort((a,b)=>b[1]-a[1]).map(([v,n])=>'<option value="' + String(v).replace(/"/g,'&quot;') + '">' + v + ' (' + n.toLocaleString() + ')</option>').join('');
    sel.value = cur;
  };
  fill('ws-cat','trend','trend_category','Any trend category'); fill('ws-status','rec','status','Any monitoring status');
  fill('wq-type','wt','water_type','Any water type'); fill('wq-hard','hard','hardness_class','Any hardness class'); fill('wq-tds','tds','tds_class','Any TDS class');
}
function apiFilterActive(A){ return A.slopeMin!=null || A.slopeMax!=null || A.sig || A.cat || A.span!=null || A.obsYr!=null || A.recentYrs!=null || A.status || A.mcl || A.wtype || A.cb!=null || A.hard || A.tds; }
function passesApiFilters(s, A){
  if(!apiFilterActive(A)) return true;
  const t = apiTables.trend && apiTables.trend.get(s);
  if(A.slopeMin!=null || A.slopeMax!=null || A.sig || A.cat || A.span!=null){
    if(!apiTables.trend) return true;
    if(!t) return false;
    // the API's slope is in depth to water (+ = deeper); the filter's numbers are water level, + = rising (shared sign convention)
    const sl = t.slope_per_year == null ? null : -t.slope_per_year;
    if((A.slopeMin!=null || A.slopeMax!=null) && sl == null) return false;
    if(A.slopeMin!=null && sl < A.slopeMin) return false;
    if(A.slopeMax!=null && sl > A.slopeMax) return false;
    if(A.sig && !(t.mk_p_value != null && t.mk_p_value < 0.05)) return false;
    if(A.cat && t.trend_category !== A.cat) return false;
    if(A.span!=null && !(t.span_years >= A.span)) return false;
  }
  if(A.obsYr!=null && apiTables.dens){ const d = apiTables.dens.get(s); if(!d || !(d.observations_per_year >= A.obsYr)) return false; }
  if((A.recentYrs!=null || A.status) && apiTables.rec){
    const r = apiTables.rec.get(s); if(!r) return false;
    if(A.recentYrs!=null && !(r.days_since_last <= A.recentYrs*365.25)) return false;
    if(A.status && r.status !== A.status) return false;
  }
  if(A.mcl && apiTables.mcl){
    const m = apiTables.mcl.get(s); if(!m) return false;
    if(A.mcl === 'any' && !m.any_exceedance) return false;
    if(A.mcl === 'none' && m.any_exceedance) return false;
    if(A.mcl !== 'sampled' && A.mcl !== 'any' && A.mcl !== 'none' && !m[A.mcl + '_exceeds']) return false;
  }
  if((A.wtype || A.cb!=null) && apiTables.wt){
    const w = apiTables.wt.get(s); if(!w) return false;
    if(A.wtype && w.water_type !== A.wtype) return false;
    if(A.cb!=null && !(Math.abs(w.charge_balance_pct) <= A.cb)) return false;
  }
  if(A.hard && apiTables.hard){ const h = apiTables.hard.get(s); if(!h || h.hardness_class !== A.hard) return false; }
  if(A.tds && apiTables.tds){ const d = apiTables.tds.get(s); if(!d || d.tds_class !== A.tds) return false; }
  return true;
}
const API_CTRL = [['ws-slope-min','slopeMin','num'],['ws-slope-max','slopeMax','num'],['ws-sig','sig','chk'],['ws-cat','cat','sel'],['ws-span','span','num'],['ws-obsyr','obsYr','num'],['ws-recent','recentYrs','num'],['ws-status','status','sel'],['wq-mcl','mcl','sel'],['wq-type','wtype','sel'],['wq-cb','cb','num'],['wq-hard','hard','sel'],['wq-tds','tds','sel']];
API_CTRL.forEach(([id, key, kind])=>{
  const el = document.getElementById(id);
  el.addEventListener('change', async ()=>{
    const v = kind === 'chk' ? el.checked : (kind === 'num' ? (el.value === '' ? null : +el.value) : el.value);
    state.filters.api[key] = v;
    if(apiFilterActive(state.filters.api)){ await ensureApiTables(); }
    recomputeActiveSet();
  });
});
function syncApiFilterControls(){
  const A = state.filters.api;
  API_CTRL.forEach(([id, key, kind])=>{ const el = document.getElementById(id); if(!el) return; if(kind === 'chk') el.checked = !!A[key]; else el.value = A[key] == null ? '' : A[key]; });
}
function afterFilterReset(){ if(!state.readQ) return; resetReadQ(true); syncApiFilterControls(); }
// open the stats tables shortly after the page is interactive so the dropdowns are populated
// statistics tables load when the Data filters tab is first opened (or a statistics filter is used)
document.querySelector('.tab-btn[data-tab="filters"]').addEventListener('click', ()=>{ ensureApiTables().catch(e=>console.warn('API tables', e)); }, {once:true});

// ---- water-quality time series under the single-well hydrograph ----
const swChem = {chart:null, seq:0};
function swChemClear(msg){
  if(swChem.chart){ swChem.chart.destroy(); swChem.chart = null; }
  const w = document.getElementById('sw-chem-wrap'); if(w) w.style.display = 'none';
  const m = document.getElementById('sw-chem-msg'); if(m) m.textContent = msg || '';
}
async function swChemLoad(){
  const analyte = document.getElementById('sw-chem-sel').value, s = singleWell.site;
  swChemClear('');
  if(!analyte || s == null) return;
  const my = ++swChem.seq, rec = SITES[s], source = rec[3] >= 0 ? SOURCES[rec[3]] : '';
  document.getElementById('sw-chem-msg').textContent = 'Loading ' + analyte + ' from the API…';
  let feats;
  try{ feats = (await apiFeatures('nm_' + analyte + '_timeseries', {source, id: rec[0], properties:'parameter_value,parameter_units,date_measured,time_measured,qualifier'})).features; }
  catch(e){ if(my === swChem.seq) swChemClear('Could not load: ' + e.message); return; }
  if(my !== swChem.seq) return;
  const pts = []; let units = '';
  feats.forEach(f=>{
    const p = f.properties || {}, v = Number(p.parameter_value), d = p.date_measured; if(!isFinite(v) || !d) return;
    const y = +d.slice(0,4); if(!y || d > todayStr) return;
    const t = y + (Date.UTC(y, +d.slice(5,7)-1, +d.slice(8,10)) - Date.UTC(y,0,1)) / (365.25*864e5);
    pts.push({x:t, y:v}); if(p.parameter_units) units = p.parameter_units;
  });
  pts.sort((a,b)=>a.x-b.x);
  if(!pts.length){ swChemClear('No ' + analyte + ' results for this well.'); return; }
  document.getElementById('sw-chem-msg').textContent = pts.length.toLocaleString() + ' ' + analyte + ' result(s)' + (units ? ' (' + units + ')' : '');
  document.getElementById('sw-chem-wrap').style.display = 'block';
  const cs = getComputedStyle(document.body), muted = cs.getPropertyValue('--muted').trim() || '#7d8873', accent = cs.getPropertyValue('--rise').trim() || '#c1652f';
  const xs = singleWell.chart && singleWell.chart.scales && singleWell.chart.scales.x;
  swChem.chart = new Chart(document.getElementById('sw-chem-canvas').getContext('2d'), {
    type:'line', data:{datasets:[{label:analyte + (units ? ' (' + units + ')' : ''), data:pts, borderColor:accent, backgroundColor:accent, pointRadius:3, borderWidth:1.2, tension:0}]},
    options:{responsive:true, maintainAspectRatio:false, animation:false, parsing:false,
      plugins:{legend:{display:false}, tooltip:{callbacks:{title:items=>items.map(i=>decYearToLabel(i.parsed.x)), label:c=>c.parsed.y + (units ? ' ' + units : '')}}},
      scales:{x:{type:'linear', min: xs && xs.min != null ? xs.min : undefined, max: xs && xs.max != null ? xs.max : undefined, ticks:{color:muted, maxRotation:0, autoSkipPadding:14, callback:v=>decYearToLabel(v)}, grid:{color:'rgba(125,136,115,.2)'}},
              y:{beginAtZero:false, ticks:{color:muted}, grid:{color:'rgba(125,136,115,.2)'}, title:{display:true, text:analyte + (units ? ' (' + units + ')' : ''), color:muted}}}}
  });
}
document.getElementById('sw-chem-sel').addEventListener('change', swChemLoad);

setTimeout(()=>{ apiLoadClusters().catch(e=>{ console.warn('clusters failed', e); apiState.clusters = 'error'; }); }, 400);
BOOT.ui.done();
})().catch(e=>{ console.error(e); if(window.__bootFail) window.__bootFail(e); });

// ---- vertical datum: NGVD 1929 site elevations converted to NAVD 1988 ------------------------------------
// About 17,000 USGS wells (and a few NMBGMR wells) give their land-surface elevation in NGVD 1929, the rest (and USGS 3DEP)
// in NAVD 1988. In New Mexico NAVD 88 is 0.5 to 6 ft higher than NGVD 29, so mixing them puts wells several feet apart in
// elevation mode for no physical reason. The shift below is NOAA's VERTCON 3 (NCAT service, geodesy.noaa.gov/api/ncat),
// sampled on a 0.25-degree grid over the state (31-37.5 N, 109.5-102.25 W, values in 0.01 ft, sampled 2026-11-09) and
// interpolated bilinearly; within a cell the grid differs from VERTCON by a few tenths of a foot at most. Each well's datum
// comes from nm-site-metadata.json (the site table next to the page), loaded the first time elevation mode is used.
var HX_VC = {lat0: 31.0, lon0: -109.5, step: 0.25, ny: 27, nx: 30, v: [265,252,309,262,248,239,235,238,222,212,206,203,203,203,202,196,176,185,182,178,166,179,151,96,92,105,109,92,77,75,267,256,272,295,250,240,228,234,206,200,196,193,189,199,209,189,189,192,215,162,173,143,127,101,48,86,94,86,81,114,258,271,309,300,248,235,227,212,199,193,192,183,182,180,192,219,204,179,199,163,170,147,136,113,95,111,102,99,105,119,240,292,280,268,247,254,235,207,190,189,185,181,157,202,215,224,194,171,176,210,180,162,153,142,139,129,116,117,128,125,235,253,242,253,256,262,234,209,180,206,190,193,182,204,242,225,216,166,170,212,179,165,151,159,158,137,131,138,137,115,158,191,267,263,248,253,236,216,202,200,205,173,203,194,203,220,188,195,195,213,179,166,157,171,169,139,131,133,143,124,187,216,240,252,304,278,259,275,228,240,193,192,213,192,186,216,231,222,236,186,169,156,162,162,158,126,111,122,119,116,208,242,230,252,290,293,277,307,235,194,201,196,192,190,203,319,252,233,201,175,158,157,152,157,156,126,108,102,97,102,252,242,307,298,273,312,314,327,244,234,201,224,195,195,210,295,259,225,211,182,178,160,159,172,159,134,123,119,107,108,245,271,280,337,350,281,338,310,248,225,211,252,212,205,228,290,250,231,218,191,188,158,156,175,158,150,136,136,127,119,289,306,287,322,352,334,317,315,268,248,221,213,237,212,225,306,244,238,208,190,161,178,173,181,171,157,148,134,130,127,358,362,324,283,374,307,336,320,341,262,231,217,232,261,238,252,242,244,228,201,183,187,199,202,187,169,154,147,141,140,399,355,371,334,343,350,300,289,312,319,254,251,228,262,265,260,280,250,236,222,198,191,204,203,194,170,171,168,155,155,381,295,329,312,321,326,333,323,334,275,258,252,261,282,277,305,273,254,249,226,210,194,209,195,178,179,185,187,174,161,282,297,286,296,303,333,342,312,284,297,280,239,262,291,267,279,274,255,248,235,219,201,204,206,204,206,194,179,170,160,295,286,314,326,330,349,347,368,315,325,289,248,267,289,279,276,271,263,242,233,217,231,238,227,214,210,198,186,179,170,327,323,301,335,345,349,392,361,330,286,282,272,265,294,286,325,303,280,254,241,234,242,215,205,201,193,198,188,180,169,309,308,331,343,357,390,335,378,419,333,275,293,299,305,327,329,304,268,245,250,226,220,224,193,195,190,175,186,175,172,326,345,317,318,329,393,370,383,356,342,317,299,326,301,330,339,313,305,307,296,243,209,210,211,195,186,173,160,166,154,316,355,347,297,316,344,351,369,346,330,335,327,385,344,351,399,394,346,316,287,265,243,236,208,217,207,195,176,174,184,290,351,345,355,302,315,332,338,344,356,355,371,435,371,330,420,485,364,336,307,276,266,249,224,223,220,216,191,183,181,302,342,400,307,307,317,337,355,352,364,375,406,344,362,339,382,434,425,364,285,272,258,269,254,250,237,220,198,184,170,290,363,407,318,311,352,344,335,337,366,411,411,417,456,390,381,480,408,320,297,282,317,301,280,273,246,219,191,166,160,325,360,322,298,296,310,328,340,375,409,441,457,456,498,430,415,479,470,384,336,310,340,336,304,277,251,229,192,120,152,312,305,292,299,340,366,386,400,403,400,464,477,517,509,423,404,432,530,447,385,362,360,342,318,337,249,219,201,193,154,313,302,320,355,406,411,421,432,448,452,448,504,540,457,412,397,423,512,436,392,335,338,289,286,292,268,245,218,194,158,338,324,357,388,401,455,495,474,523,466,606,561,556,459,407,395,453,449,388,358,324,298,284,242,246,247,237,216,189,156]};
function hxVertconFt(lon, lat){
  const G = HX_VC, fy = (lat - G.lat0) / G.step, fx = (lon - G.lon0) / G.step;
  const y0 = Math.max(0, Math.min(G.ny - 2, Math.floor(fy))), x0 = Math.max(0, Math.min(G.nx - 2, Math.floor(fx)));
  const ty = Math.max(0, Math.min(1, fy - y0)), tx = Math.max(0, Math.min(1, fx - x0)), at = (y, x) => G.v[y * G.nx + x] / 100;
  return (1 - ty) * ((1 - tx) * at(y0, x0) + tx * at(y0, x0 + 1)) + ty * ((1 - tx) * at(y0 + 1, x0) + tx * at(y0 + 1, x0 + 1));
}
var hxDatum = {on: true, loaded: false, p: null, of: null, shifted: 0, ngvd: 0, navd: 0, unknown: 0, orig: null, note: ''};
async function hxDatumLoad(){
  if(hxDatum.p) return hxDatum.p;
  hxDatum.p = (async () => {
    const meta = await rawEnsureLoaded();
    if(!meta || !meta.R || !meta.R.sites){ hxDatum.note = 'The site table (nm-site-metadata.json) is not next to the page, so vertical datums are unknown and site elevations are used as given.'; return false; }
    const hd = parseCsv(meta.R.sites_header.replace(/\r$/, ''))[0] || [], iD = hd.indexOf('vertical_datum');
    if(!meta.sitesLines) meta.sitesLines = rawInflate(meta.R.sites).split('\n');
    const byKey = new Map();
    meta.sitesLines.forEach(l => { if(!l) return; const f = parseCsv(l.replace(/\r$/, ''))[0] || []; byKey.set(f[0] + '\u0001' + f[1], String(f[iD] || '').trim().toUpperCase()); });
    hxDatum.of = new Array(NSITES);
    for(let s = 0; s < NSITES; s++) hxDatum.of[s] = byKey.get(rawWellKey(s)) || '';
    hxDatum.orig = Float32Array.from(siteElevApi);
    hxDatum.loaded = true; return true;
  })();
  return hxDatum.p;
}
// sets siteElevApi from the original values, shifted where the datum is NGVD 29 and the option is on; returns true if anything changed
function hxDatumApply(){
  if(!hxDatum.loaded) return false;
  let shifted = 0, ngvd = 0, navd = 0, unk = 0, changed = false;
  for(let s = 0; s < NSITES; s++){
    const e0 = hxDatum.orig[s]; if(isNaN(e0)) continue;
    const dt = hxDatum.of[s]; let e = e0;
    if(/NGVD/.test(dt)){ ngvd++; const r = SITES[s]; if(hxDatum.on && r[1] != null && r[2] != null){ e = e0 + hxVertconFt(r[1], r[2]); shifted++; } }
    else if(/NAVD/.test(dt)) navd++; else unk++;
    if(siteElevApi[s] !== e){ siteElevApi[s] = e; changed = true; }
  }
  Object.assign(hxDatum, {shifted, ngvd, navd, unknown: unk});
  return changed;
}
function hxDatumStatus(){
  const el = document.getElementById('datum-status'); if(!el) return;
  if(!hxDatum.loaded){ el.textContent = hxDatum.note || 'Vertical datums load the first time elevation mode is used.'; return; }
  el.textContent = `Site elevations: ${hxDatum.navd.toLocaleString()} wells in NAVD 88, ${hxDatum.ngvd.toLocaleString()} in NGVD 29` + (hxDatum.on ? ` (raised to NAVD 88 by VERTCON, +0.5 to +6 ft)` : ' (used as given)') + `, ${hxDatum.unknown.toLocaleString()} with no datum recorded (used as given). 3DEP elevations are NAVD 88.`;
}
async function hxDatumEnsure(){
  if(state.valueMode !== 'elevation') return;
  const ok = await hxDatumLoad();
  if(ok && hxDatumApply()){ demApply(); renderChart(); if(state.activeSet && state.activeSet.size) demCheck([...state.activeSet]); }
  hxDatumStatus();
}
function hxDatumInit(){
  const row = document.getElementById('dem-row'); if(!row || document.getElementById('datum-fix')) return;
  const w = document.createElement('div'); w.style.margin = '8px 0 0';
  w.innerHTML = '<label style="display:flex; gap:6px; align-items:flex-start; font-size:12px;"><input type="checkbox" id="datum-fix" checked style="margin-top:2px;"> Convert NGVD 1929 site elevations to NAVD 1988 (NOAA VERTCON), so all wells and 3DEP share one datum</label><p class="hint" id="datum-status" style="margin-top:2px;"></p>';
  row.appendChild(w);
  w.querySelector('#datum-fix').addEventListener('change', e => { hxDatum.on = e.target.checked; if(hxDatumApply()){ demApply(); renderChart(); if(state.activeSet && state.activeSet.size) demCheck([...state.activeSet]); } hxDatumStatus(); });
  document.querySelectorAll('.mode-btn').forEach(b => b.addEventListener('click', () => { hxDatumEnsure(); }));
  hxDatumStatus();
}
hxDatumInit();
window.__hx = Object.assign(window.__hx || {}, {get datum(){ return hxDatum; }});
