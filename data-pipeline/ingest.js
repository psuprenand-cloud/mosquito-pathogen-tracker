#!/usr/bin/env node
/*
 * NEON monthly data refresh for the Vector Disease Intelligence Dashboard.
 *
 * Run by .github/workflows/refresh-data.yml once a month (or by hand:
 * `node data-pipeline/ingest.js`). Needs Node 18+ and no npm packages.
 *
 * What it does:
 *   1. Asks the NEON API which site-months exist for
 *        DP1.10043.001  Mosquitoes sampled from CO2 traps   (abundance + species IDs)
 *        DP1.10041.001  Mosquito-borne pathogen status       (pathogen test results)
 *        DP4.00001.001  Summary weather statistics (daily temperature, humidity,
 *                       rainfall) - only at NEON's ~20 core sites
 *        DP1.00002.001  Single aspirated air temperature   } used where the
 *        DP1.00098.001  Relative humidity                   } summary product
 *        DP1.00045.001  Precipitation - tipping bucket      } is missing
 *        DP1.00044.001  Precipitation - weighing gauge      }
 *        DP1.00006.001  Precipitation (retired in 2025, older months only)
 *   2. Downloads only the site-months it has not processed before (plus the
 *      most recent few, which NEON sometimes revises), summarises each one, and
 *      caches the summary in data/neon_cache/ so the next run is fast.
 *   3. Rolls the cache up into the small files the web page reads:
 *        data/neon_mosquito_snapshot.json   (all sites, summary numbers)
 *        data/neon_sites/<SITE>.json         (one site: month-by-month series for the
 *                                             season calendar and weather)
 *        data/cdc_arbovirus_snapshot.json   (CDC human cases, from
 *                                             data-pipeline/cdc_arbovirus_history.json)
 *        data/manifest.json
 *
 * Environment variables (all optional):
 *   NEON_API_TOKEN     NEON API token - raises NEON's rate limit a lot. Free at
 *                      https://data.neonscience.org (My Account > API token).
 *   NEON_START_YEAR    Earliest year to pull (default 2014).
 *   MAX_NEW_MONTHS     Cap on site-months downloaded per run (default 15000) so a
 *                      first run can't exceed the GitHub job time limit; the
 *                      next run picks up where this one stopped.
 *   REVISIT_MONTHS     How many of the newest months per site to re-download
 *                      each run to pick up NEON revisions (default 3).
 *   FULL_REFRESH       "true" to ignore the cache and re-download everything.
 *   NEON_API_BASE      Override the API base URL (used for local testing).
 */

'use strict';

const fs = require('fs');
const path = require('path');

const API = (process.env.NEON_API_BASE || 'https://data.neonscience.org/api/v0').replace(/\/$/, '');
const TOKEN = process.env.NEON_API_TOKEN || '';
const START_YEAR = parseInt(process.env.NEON_START_YEAR || '2014', 10);
const MAX_NEW_MONTHS = parseInt(process.env.MAX_NEW_MONTHS || '15000', 10);
const REVISIT_MONTHS = parseInt(process.env.REVISIT_MONTHS || '3', 10);
const FULL_REFRESH = /^(1|true|yes)$/i.test(process.env.FULL_REFRESH || '');

const ROOT = path.resolve(__dirname, '..');
const DATA_DIR = path.join(ROOT, 'data');
const CACHE_DIR = path.join(DATA_DIR, 'neon_cache');

const ABUNDANCE = 'DP1.10043.001';
const PATHOGEN = 'DP1.10041.001';
const WEATHER_SUMMARY = 'DP4.00001.001';
const AIR_TEMP = 'DP1.00002.001';
const HUMIDITY = 'DP1.00098.001';
// Rainfall products in order of preference. NEON split DP1.00006.001 into
// DP1.00044/45/46.001 in 2025; throughfall (46) is under the canopy, so it's not used.
const PRECIP_PRODUCTS = ['DP1.00045.001', 'DP1.00044.001', 'DP1.00006.001'];
const WEATHER_PRODUCTS = [WEATHER_SUMMARY, AIR_TEMP, HUMIDITY, ...PRECIP_PRODUCTS];
const WEATHER = 'weather'; // cache key for the combined monthly weather summary

// Bump when a per-month summary format changes so old cache entries are rebuilt.
const CACHE_VERSION = { [ABUNDANCE]: 2, [PATHOGEN]: 3, [WEATHER]: 2 };

const warnings = [];
const tableColumns = {}; // table name -> column names seen (written to manifest for troubleshooting)
function warn(msg) {
  warnings.push(msg);
  console.warn('WARN:', msg);
}

// ---------------------------------------------------------------------------
// HTTP with polite rate limiting and retries
// ---------------------------------------------------------------------------

const sleep = ms => new Promise(r => setTimeout(r, ms));
let requestCount = 0;

async function httpGet(url, { json = false, neon = true } = {}) {
  const headers = { 'User-Agent': 'mosquito-pathogen-tracker data refresh (GitHub Actions)' };
  if (neon && TOKEN) headers['X-API-Token'] = TOKEN;

  for (let attempt = 1; attempt <= 6; attempt++) {
    let res;
    try {
      requestCount++;
      res = await fetch(url, { headers });
    } catch (e) {
      if (attempt === 6) throw e;
      await sleep(2000 * attempt);
      continue;
    }

    if (res.status === 429 || res.status >= 500) {
      const retryAfter = parseInt(res.headers.get('retry-after') || res.headers.get('x-ratelimit-reset') || '0', 10);
      const wait = Math.max(retryAfter * 1000, 3000 * attempt);
      console.log(`  HTTP ${res.status} from ${shortUrl(url)} - waiting ${Math.round(wait / 1000)}s (attempt ${attempt})`);
      await sleep(wait);
      continue;
    }
    if (!res.ok) {
      const err = new Error(`HTTP ${res.status} for ${shortUrl(url)}`);
      err.status = res.status;
      throw err;
    }

    // Stay under NEON's limit proactively when it tells us we're close.
    if (neon) {
      const remaining = parseInt(res.headers.get('x-ratelimit-remaining') || '', 10);
      if (!Number.isNaN(remaining) && remaining < 5) await sleep(TOKEN ? 1000 : 4000);
    }
    return json ? res.json() : res.text();
  }
  throw new Error(`Gave up on ${shortUrl(url)}`);
}

function shortUrl(u) {
  return u.replace(/\?.*$/, '').replace(/^https?:\/\/[^/]+/, '');
}

// ---------------------------------------------------------------------------
// CSV parsing (RFC 4180: quoted fields, escaped quotes, embedded newlines)
// ---------------------------------------------------------------------------

function parseCsv(text) {
  const rows = [];
  let row = [];
  let field = '';
  let inQuotes = false;
  for (let i = 0; i < text.length; i++) {
    const c = text[i];
    if (inQuotes) {
      if (c === '"') {
        if (text[i + 1] === '"') { field += '"'; i++; } else inQuotes = false;
      } else field += c;
    } else if (c === '"') inQuotes = true;
    else if (c === ',') { row.push(field); field = ''; }
    else if (c === '\n' || c === '\r') {
      if (c === '\r' && text[i + 1] === '\n') i++;
      row.push(field); field = '';
      if (row.length > 1 || row[0] !== '') rows.push(row);
      row = [];
    } else field += c;
  }
  if (field !== '' || row.length) { row.push(field); rows.push(row); }
  if (!rows.length) return [];
  const header = rows[0].map(h => h.trim());
  return rows.slice(1).map(r => {
    const o = {};
    header.forEach((h, idx) => { o[h] = r[idx] === undefined ? '' : r[idx]; });
    return o;
  });
}

// Case-insensitive field lookup with fallbacks, so a renamed NEON column
// degrades into a warning instead of a crash.
function field(row, ...names) {
  for (const n of names) {
    if (row[n] !== undefined && row[n] !== '') return row[n];
  }
  const lower = Object.keys(row).reduce((m, k) => { m[k.toLowerCase()] = k; return m; }, {});
  for (const n of names) {
    const k = lower[n.toLowerCase()];
    if (k && row[k] !== '') return row[k];
  }
  return '';
}

function num(v) {
  const n = parseFloat(v);
  return Number.isFinite(n) ? n : null;
}

// ---------------------------------------------------------------------------
// NEON API helpers
// ---------------------------------------------------------------------------

async function getProductSites(productCode) {
  const body = await httpGet(`${API}/products/${productCode}`, { json: true });
  const out = {};
  for (const s of (body.data && body.data.siteCodes) || []) {
    out[s.siteCode] = (s.availableMonths || []).filter(m => parseInt(m.slice(0, 4), 10) >= START_YEAR).sort();
  }
  return out;
}

// Returns { tableName: rows[] } for the requested tables in one site-month.
// Pass tables = null to get every data table in the package.
// firstOnly: stop after the first of `tables` that exists (tables in priority order).
// tableFilter: with tables = null, only download tables whose name passes this test.
async function getMonthTables(productCode, site, month, tables, pkg = 'basic', { firstOnly = false, tableFilter = null } = {}) {
  const body = await httpGet(`${API}/data/${productCode}/${site}/${month}?package=${pkg}`, { json: true });
  const files = ((body.data && body.data.files) || []).filter(f => f.name.endsWith('.csv'));
  // NEON file names look like NEON.D01.HARV.DP1.10043.001.mos_trapping.2023-07.basic.<stamp>.csv
  // or NEON.D01.HARV.DP1.00006.001.000.060.030.SECPRE_30min.2023-07.basic.<stamp>.csv
  const tableOf = name => {
    const m = name.match(/\.(mos_[A-Za-z]+)\./) || name.match(/\.([A-Za-z][A-Za-z0-9]*_[A-Za-z0-9_]+)\.\d{4}-\d{2}\./);
    return m ? m[1] : null;
  };
  let wanted = tables || [...new Set(files.map(f => tableOf(f.name)).filter(Boolean))];
  if (!tables && tableFilter) wanted = wanted.filter(tableFilter);
  const out = {};
  // Sensor files carry HOR.VER location codes; prefer horizontal 000 (the tower)
  // and the highest vertical level (tower top, above the canopy).
  const loc = name => {
    const m = name.match(/\.(\d{3})\.(\d{3})\.(\d{3})\.[A-Za-z]/);
    return m ? { hor: m[1], ver: parseInt(m[2], 10) } : { hor: '000', ver: 0 };
  };
  const rank = f => { const l = loc(f.name); return (l.hor === '000' ? 1000 : 0) + l.ver; };
  for (const table of wanted) {
    const file = files.filter(f => tableOf(f.name) === table).sort((a, b) => rank(b) - rank(a))[0];
    if (!file) { out[table] = null; continue; }
    const text = await httpGet(file.url, { neon: false });
    out[table] = parseCsv(text);
    if (out[table].length && !tableColumns[table]) tableColumns[table] = Object.keys(out[table][0]);
    if (firstOnly) break;
  }
  return out;
}

// ---------------------------------------------------------------------------
// Pathogen name -> the disease names the dashboard already uses
// ---------------------------------------------------------------------------

const PATHOGEN_MAP = [
  [/west nile/i, 'West Nile Virus'],
  [/eastern equine/i, 'Eastern Equine Encephalitis'],
  [/western equine/i, 'Western Equine Encephalitis'],
  [/st\.?\s*louis|saint louis/i, 'St. Louis Encephalitis'],
  [/la ?crosse/i, 'La Crosse Encephalitis'],
  [/jamestown/i, 'Jamestown Canyon Virus'],
  [/snowshoe/i, 'Orthobunyavirus (Snowshoe Hare)'],
  [/chikungunya/i, 'Chikungunya'],
  [/dengue/i, 'Dengue'],
  [/zika/i, 'Zika'],
  [/cache valley/i, 'Cache Valley Virus'],
  [/highlands j/i, 'Highlands J Virus'],
  [/^flavivirus/i, 'Flavivirus (genus-level screen)'],
  [/^alphavirus/i, 'Alphavirus (genus-level screen)'],
  [/^orthobunyavirus/i, 'Orthobunyavirus (genus-level screen)'],
  [/^bunyavirus/i, 'Orthobunyavirus (genus-level screen)'],
  [/^(unknown )?virus$/i, 'Unidentified virus']
];

function diseaseName(raw) {
  const s = String(raw || '').trim();
  if (!s) return 'Unspecified pathogen';
  for (const [re, name] of PATHOGEN_MAP) if (re.test(s)) return name;
  return s;
}

// ---------------------------------------------------------------------------
// Per-month summaries
// ---------------------------------------------------------------------------

async function summariseAbundanceMonth(site, month) {
  const t = await getMonthTables(ABUNDANCE, site, month,
    ['mos_trapping', 'mos_sorting', 'mos_expertTaxonomistIDProcessed']);

  const trapping = t.mos_trapping || [];
  const sorting = t.mos_sorting || [];
  const ids = t.mos_expertTaxonomistIDProcessed || [];

  // Each trapping row is one trap deployment ("trap-night").
  const trapEvents = new Set(trapping.map(r => field(r, 'sampleID') || field(r, 'uid'))).size;

  // NEON identifies a weighed subsample; scale counts back up to the whole catch.
  const scale = {};
  for (const r of sorting) {
    const total = num(field(r, 'totalWeight'));
    const sub = num(field(r, 'subsampleWeight'));
    const id = field(r, 'subsampleID');
    if (id) scale[id] = total && sub && sub > 0 ? total / sub : 1;
  }

  let estimatedTotal = 0;
  const species = {};
  for (const r of ids) {
    const sci = field(r, 'scientificName');
    const count = num(field(r, 'individualCount')) || 0;
    const factor = scale[field(r, 'subsampleID')] || 1;
    estimatedTotal += count * factor;
    if (sci) species[sci] = (species[sci] || 0) + count * factor;
  }

  return {
    v: CACHE_VERSION[ABUNDANCE],
    trapEvents,
    mosquitoes: Math.round(estimatedTotal),
    species: Object.fromEntries(Object.entries(species).map(([k, v]) => [k, Math.round(v)]))
  };
}

// Build testingID -> species for one site-month from the trapping product.
// NEON records, for each identified subsample, the testingID of the pathogen
// pool it went into. Depending on the release that column sits in the processed
// or the raw identification table, so look in every table that has one.
async function testingIdSpeciesMap(site, month) {
  let tables;
  try {
    tables = await getMonthTables(ABUNDANCE, site, month, null, 'expanded');
  } catch (e) {
    return { byTestingId: {}, bySubsample: {} };
  }
  // subsampleID -> species, only where the subsample holds a single species
  // (otherwise the match would be a guess).
  const subSpecies = {};
  for (const rows of Object.values(tables)) {
    for (const r of rows || []) {
      const sub = field(r, 'subsampleID');
      const sci = field(r, 'scientificName');
      if (sub && sci) (subSpecies[sub] = subSpecies[sub] || new Set()).add(sci);
    }
  }
  const bySubsample = {};
  for (const [sub, set] of Object.entries(subSpecies)) if (set.size === 1) bySubsample[sub] = [...set][0];
  const votes = {};
  for (const rows of Object.values(tables)) {
    for (const r of rows || []) {
      const tid = field(r, 'testingID');
      if (!tid) continue;
      const sci = field(r, 'scientificName') || bySubsample[field(r, 'subsampleID')];
      if (!sci) continue;
      const n = num(field(r, 'individualCount')) || 1;
      votes[tid] = votes[tid] || {};
      votes[tid][sci] = (votes[tid][sci] || 0) + n;
    }
  }
  const byTestingId = {};
  for (const [tid, v] of Object.entries(votes)) {
    byTestingId[tid] = Object.entries(v).sort((a, b) => b[1] - a[1])[0][0];
  }
  return { byTestingId, bySubsample };
}

const speciesLinkStats = { linked: 0, unlinked: 0 };

async function summarisePathogenMonth(site, month) {
  const t = await getMonthTables(PATHOGEN, site, month, ['mos_pathogenpooling', 'mos_pathogenresults']);
  const pooling = t.mos_pathogenpooling || [];
  const results = t.mos_pathogenresults || [];
  if (!results.length) return { v: CACHE_VERSION[PATHOGEN], byDisease: {} };

  // Vial -> pool size, testingID and (if NEON put it there) species
  const vials = {};
  for (const r of pooling) {
    const vial = field(r, 'testingVialID');
    if (!vial) continue;
    vials[vial] = {
      poolSize: num(field(r, 'poolSize')) || 0,
      testingID: field(r, 'testingID'),
      subsampleID: field(r, 'subsampleID'),
      species: field(r, 'scientificName')
    };
  }

  const needsJoin = results.some(r => !field(r, 'scientificName') &&
    !(vials[field(r, 'testingVialID')] || {}).species);
  const link = needsJoin ? await testingIdSpeciesMap(site, month) : { byTestingId: {}, bySubsample: {} };

  const byDisease = {};
  const counted = {}; // vial|disease -> { s, positive }
  for (const r of results) {
    const vialId = field(r, 'testingVialID');
    const disease = diseaseName(field(r, 'testPathogenName', 'pathogenName'));
    const key = `${vialId}|${disease}`;
    const positive = /^pos/i.test(field(r, 'testResult', 'finalResult'));

    if (counted[key]) {
      // Replicate test of the same vial: count the vial once, positive if any replicate was.
      if (positive && !counted[key].positive) { counted[key].s.positive += 1; counted[key].positive = true; }
      continue;
    }

    const vial = vials[vialId] || {};
    const testingID = field(r, 'testingID') || vial.testingID;
    const sci = field(r, 'scientificName') || vial.species ||
      link.byTestingId[testingID] || link.bySubsample[vial.subsampleID] || '';
    if (sci) speciesLinkStats.linked++; else speciesLinkStats.unlinked++;
    const name = sci || 'Species not recorded';
    const poolSize = vial.poolSize || num(field(r, 'poolSize')) || 0;

    const d = byDisease[disease] || (byDisease[disease] = {});
    const s = d[name] || (d[name] = { tested: 0, positive: 0, pools: 0 });
    s.tested += poolSize;
    s.pools += 1;
    if (positive) s.positive += 1;
    counted[key] = { s, positive };
  }

  return { v: CACHE_VERSION[PATHOGEN], byDisease };
}

// ---------------------------------------------------------------------------
// Weather: one summary per site-month
// ---------------------------------------------------------------------------

// First column name matching one of `patterns` (in order) and not `exclude`.
function findCol(cols, patterns, exclude) {
  for (const re of patterns) {
    const c = cols.find(k => re.test(k) && !(exclude && exclude.test(k)));
    if (c) return c;
  }
  return null;
}

const NOT_A_VALUE = /variance|stder|stdev|expUncert|uncert|QF|QM|num|count|flag/i;

// NEON marks failed quality checks with QF = 1; those readings are skipped.
function qfColumn(cols, valueCol) {
  const stem = valueCol.replace(/^wss/, '').replace(/(Mean|Minimum|Maximum|Total|Bulk)$/i, '').toLowerCase();
  return cols.find(c => /QF$/.test(c) && !/QM/.test(c) && c.toLowerCase().startsWith(stem)) ||
    cols.find(c => /^finalQF$/i.test(c)) || cols.find(c => /FinalQF$/i.test(c)) || null;
}

// Physically possible ranges; anything outside is a sensor error.
const BOUNDS = { temp: [-60, 55], rh: [0, 100], precip: [0, 1000] };
function boundsFor(col) {
  if (/RH/.test(col) && !/temp/i.test(col)) return BOUNDS.rh;
  if (/precip|bulk/i.test(col)) return BOUNDS.precip;
  return BOUNDS.temp;
}

function dailyMean(rows, valueCol, dateCol) {
  const byDay = {};
  const qf = rows.length ? qfColumn(Object.keys(rows[0]), valueCol) : null;
  const [lo, hi] = boundsFor(valueCol);
  for (const r of rows) {
    if (qf && String(r[qf]).trim() === '1') continue;
    const v = num(r[valueCol]);
    if (v === null || v < lo || v > hi) continue;
    const day = String(r[dateCol] || '').slice(0, 10);
    (byDay[day] = byDay[day] || []).push(v);
  }
  const days = Object.values(byDay).map(a => a.reduce((x, y) => x + y, 0) / a.length);
  return { mean: days.length ? days.reduce((x, y) => x + y, 0) / days.length : null, days: days.length };
}

function daysInMonth(month) {
  const [y, m] = month.split('-').map(Number);
  return new Date(Date.UTC(y, m, 0)).getUTCDate();
}

const round2 = x => (x === null || x === undefined ? null : Math.round(x * 100) / 100);

const weatherStats = {}; // product -> { tried, gotValue } for the manifest
function stat(product, ok) {
  const st = weatherStats[product] = weatherStats[product] || { tried: 0, gotValue: 0 };
  st.tried++; if (ok) st.gotValue++;
}

// Mean of a sensor column over a month of 30-minute rows.
function monthMean(rows, patterns, exclude) {
  if (!rows || !rows.length) return { mean: null, days: 0 };
  const cols = Object.keys(rows[0]);
  const col = findCol(cols, patterns, exclude);
  const dateCol = findCol(cols, [/startDateTime/i, /date/i]);
  if (!col || !dateCol) return { mean: null, days: 0 };
  return dailyMean(rows, col, dateCol);
}

// Monthly rainfall total from any precipitation table (30-min, hourly or daily sums).
function monthPrecip(tables, month) {
  for (const [name, rows] of Object.entries(tables)) {
    if (!rows || !rows.length) continue;
    const cols = Object.keys(rows[0]);
    const col = findCol(cols, [/PrecipBulk$/i, /precip.*bulk/i, /bulk/i, /precip.*(total|sum)/i], NOT_A_VALUE);
    const dateCol = findCol(cols, [/startDateTime/i, /^date$/i, /date/i]);
    if (!col || !dateCol) continue;
    const qf = qfColumn(cols, col);
    let total = 0;
    const days = new Set();
    for (const r of rows) {
      if (qf && String(r[qf]).trim() === '1') continue;
      const v = num(r[col]);
      if (v === null || v < 0 || v > 200) continue; // >200 mm in one interval is a sensor error
      total += v;
      days.add(String(r[dateCol]).slice(0, 10));
    }
    const dim = daysInMonth(month);
    if (days.size >= 0.8 * dim) return { precip: round2(total * dim / days.size), days: days.size, table: name };
  }
  return null;
}

// avail: { product: true } for the products that list this site-month.
async function summariseWeatherMonth(site, month, avail) {
  const out = { v: CACHE_VERSION[WEATHER], tMean: null, tMin: null, tMax: null, rh: null, precip: null, tempDays: 0, precipDays: 0, precipSource: null, tempSource: null };

  // 1. Summary weather statistics (core sites): daily temperature, humidity, rainfall.
  if (avail[WEATHER_SUMMARY]) {
    const tables = await getMonthTables(WEATHER_SUMMARY, site, month, null, 'basic',
      { tableFilter: t => /daily/i.test(t) && /temp|humid|rh|precip/i.test(t) });
    for (const [name, rows] of Object.entries(tables)) {
      if (!rows || !rows.length) continue;
      const cols = Object.keys(rows[0]);
      const dateCol = findCol(cols, [/^date$/i, /date/i]);
      if (!dateCol) continue;
      if (/temp/i.test(name) && !/dew|soil|surface|bio/i.test(name) && out.tMean === null) {
        const meanCol = findCol(cols, [/triple.*mean/i, /temp.*mean/i, /mean/i], /min|max|variance|stder|stdev|uncert|QF|QM|num/i);
        const minCol = findCol(cols, [/triple.*min/i, /temp.*min/i, /min/i], /mean|variance|stder|stdev|uncert|QF|QM|num/i);
        const maxCol = findCol(cols, [/triple.*max/i, /temp.*max/i, /max/i], /mean|variance|stder|stdev|uncert|QF|QM|num/i);
        if (meanCol) { const r = dailyMean(rows, meanCol, dateCol); out.tMean = round2(r.mean); out.tempDays = r.days; out.tempSource = WEATHER_SUMMARY; }
        if (minCol) out.tMin = round2(dailyMean(rows, minCol, dateCol).mean);
        if (maxCol) out.tMax = round2(dailyMean(rows, maxCol, dateCol).mean);
      } else if (/humid|rh/i.test(name) && out.rh === null) {
        const col = findCol(cols, [/RH.*mean/i, /humid.*mean/i, /mean/i], /min|max|variance|stder|stdev|uncert|QF|QM|num|dew|temp/i);
        if (col) out.rh = round2(dailyMean(rows, col, dateCol).mean);
      } else if (/precip/i.test(name) && out.precip === null) {
        const col = findCol(cols, [/precip.*(total|sum|bulk)/i, /total/i, /bulk/i], NOT_A_VALUE);
        if (col) {
          const r = dailyMean(rows, col, dateCol); // one value per day = daily totals
          if (r.days >= 0.8 * daysInMonth(month)) {
            out.precip = round2(r.mean * daysInMonth(month));
            out.precipDays = r.days;
            out.precipSource = WEATHER_SUMMARY;
          }
        }
      }
    }
    stat(WEATHER_SUMMARY, out.tMean !== null || out.rh !== null);
  }

  // 2. Air temperature at the top of the tower (all terrestrial sites).
  if (out.tMean === null && avail[AIR_TEMP]) {
    const t = await getMonthTables(AIR_TEMP, site, month, ['SAAT_30min'], 'basic', { firstOnly: true });
    const rows = t.SAAT_30min;
    const ex = /variance|stder|stdev|uncert|QF|QM|num/i;
    const m = monthMean(rows, [/tempSingleMean/i, /temp.*mean/i], /min|max|variance|stder|stdev|uncert|QF|QM|num/i);
    if (m.mean !== null && m.days >= 15) {
      out.tMean = round2(m.mean); out.tempDays = m.days; out.tempSource = AIR_TEMP;
      out.tMin = round2(monthMean(rows, [/tempSingleMinimum/i, /temp.*min/i], ex).mean);
      out.tMax = round2(monthMean(rows, [/tempSingleMaximum/i, /temp.*max/i], ex).mean);
    }
    stat(AIR_TEMP, out.tMean !== null);
  }

  // 3. Relative humidity at the top of the tower.
  if (out.rh === null && avail[HUMIDITY]) {
    const t = await getMonthTables(HUMIDITY, site, month, ['RH_30min'], 'basic', { firstOnly: true });
    const m = monthMean(t.RH_30min, [/^RHMean$/i, /RH.*mean/i], /min|max|variance|stder|stdev|uncert|QF|QM|num|dew|temp/i);
    if (m.mean !== null && m.days >= 15) out.rh = round2(m.mean);
    stat(HUMIDITY, out.rh !== null);
  }

  // 4. Rainfall: tipping bucket, then weighing gauge, then the retired combined product.
  for (const product of PRECIP_PRODUCTS) {
    if (out.precip !== null) break;
    if (!avail[product]) continue;
    const tables = await getMonthTables(product, site, month, null, 'basic', {
      firstOnly: true,
      // 30-minute, hourly or daily totals; never the large 1-minute files.
      tableFilter: t => /(30min|60min|hour|1hr|daily|day)/i.test(t) && !/1min/i.test(t)
    });
    const r = monthPrecip(tables, month);
    if (r) { out.precip = r.precip; out.precipDays = r.days; out.precipSource = product; }
    stat(product, !!r);
  }
  return out;
}

// ---------------------------------------------------------------------------
// Cache
// ---------------------------------------------------------------------------

function cachePath(product, site) {
  return path.join(CACHE_DIR, product, `${site}.json`);
}
function readCache(product, site) {
  if (FULL_REFRESH) return {};
  try { return JSON.parse(fs.readFileSync(cachePath(product, site), 'utf8')); } catch { return {}; }
}
function writeCache(product, site, cache) {
  const p = cachePath(product, site);
  fs.mkdirSync(path.dirname(p), { recursive: true });
  for (const e of Object.values(cache)) if (e) delete e.testingIdToSpecies;
  const sorted = Object.fromEntries(Object.keys(cache).sort().map(k => [k, cache[k]]));
  fs.writeFileSync(p, JSON.stringify(sorted));
}

function monthsToFetch(available, cache, version, isComplete = null) {
  const revisit = new Set(REVISIT_MONTHS > 0 ? available.slice(-REVISIT_MONTHS) : []);
  return available.filter(m => {
    const e = cache[m];
    if (revisit.has(m) || !e) return true;
    if (e.v === version) return false;
    return !(isComplete && isComplete(e)); // older entry: keep it only if nothing is missing
  });
}

// ---------------------------------------------------------------------------
// Roll-up into the snapshot the page reads
// ---------------------------------------------------------------------------

function buildSiteSnapshot(abundance, pathogen, weather = {}) {
  const out = {};
  const detail = {};
  const weatherOutliers = [];

  const aMonths = Object.keys(abundance).sort();
  if (aMonths.length) {
    const perMonthSum = Array(12).fill(0);
    const perMonthTraps = Array(12).fill(0);
    const annual = {};
    const speciesTotals = {};
    const speciesByMonth = {};  // species -> [12] summed counts
    const speciesByYear = {};   // species -> { year: count }
    for (const m of aMonths) {
      const e = abundance[m];
      const mi = parseInt(m.slice(5, 7), 10) - 1;
      perMonthSum[mi] += e.mosquitoes;
      perMonthTraps[mi] += e.trapEvents;
      const y = m.slice(0, 4);
      annual[y] = annual[y] || { mosquitoes: 0, trapEvents: 0 };
      annual[y].mosquitoes += e.mosquitoes;
      annual[y].trapEvents += e.trapEvents;
      for (const [sp, n] of Object.entries(e.species || {})) {
        speciesTotals[sp] = (speciesTotals[sp] || 0) + n;
        (speciesByMonth[sp] = speciesByMonth[sp] || Array(12).fill(0))[mi] += n;
        const sy = speciesByYear[sp] = speciesByYear[sp] || {};
        sy[y] = (sy[y] || 0) + n;
      }
    }
    // Keep per-species detail for every species caught at this site.
    const keep = new Set(Object.keys(speciesTotals).filter(sp => speciesTotals[sp] > 0));
    const speciesMonths = {};
    for (const m of aMonths) for (const [sp, n] of Object.entries(abundance[m].species || {})) if (n > 0) (speciesMonths[sp] = speciesMonths[sp] || []).push(m);
    const round1 = x => Math.round(x * 100) / 100;
    out.abundance = {
      // Mean mosquitoes caught per trap-night in each calendar month, across all years.
      monthlyMeanPerTrapNight: perMonthSum.map((s, i) => perMonthTraps[i] ? Math.round((s / perMonthTraps[i]) * 10) / 10 : 0),
      annual,
      topSpecies: Object.entries(speciesTotals).sort((a, b) => b[1] - a[1]).slice(0, 15)
        .map(([name, count]) => ({ name, count })),
      // Every taxon NEON identified here: estimated number caught, number of
      // months it was found in, and the first and last year it was found.
      allSpecies: Object.entries(speciesTotals).filter(([, n]) => n > 0).sort((a, b) => b[1] - a[1])
        .map(([name, count]) => {
          const ms = speciesMonths[name] || [];
          return { name, count, months: ms.length, firstYear: ms.length ? +ms[0].slice(0, 4) : null, lastYear: ms.length ? +ms[ms.length - 1].slice(0, 4) : null };
        }),
      // Per species: mean caught per trap-night in each calendar month, and total caught per year.
      speciesMonthlyMeanPerTrapNight: Object.fromEntries([...keep].map(sp =>
        [sp, speciesByMonth[sp].map((n, i) => perMonthTraps[i] ? round1(n / perMonthTraps[i]) : 0)])),
      speciesAnnual: Object.fromEntries([...keep].map(sp => [sp, speciesByYear[sp]])),
      firstMonth: aMonths[0],
      lastMonth: aMonths[aMonths.length - 1]
    };

    // Month-by-month series for the season calendar (mean caught per trap-night).
    // A month missing from trapNights was not sampled; a sampled month missing
    // from a species' series means none of that species were caught.
    const calendar = { all: {}, trapNights: {}, species: {} };
    for (const m of aMonths) {
      const e = abundance[m];
      if (!e.trapEvents) continue;
      calendar.trapNights[m] = e.trapEvents;
      calendar.all[m] = round1(e.mosquitoes / e.trapEvents);
      for (const [sp, n] of Object.entries(e.species || {})) {
        if (!keep.has(sp) || !n) continue;
        (calendar.species[sp] = calendar.species[sp] || {})[m] = round1(n / e.trapEvents);
      }
    }
    detail.calendar = calendar;
  }

  const pMonths = Object.keys(pathogen).sort();
  const diseases = {};
  const annualPos = {};
  const diseaseAnnual = {}; // disease -> { year: { tested, positive } }
  for (const m of pMonths) {
    for (const [disease, bySpecies] of Object.entries(pathogen[m].byDisease || {})) {
      const d = diseases[disease] || (diseases[disease] = {});
      for (const [sp, s] of Object.entries(bySpecies)) {
        const t = d[sp] || (d[sp] = { tested: 0, positive: 0, pools: 0 });
        t.tested += s.tested; t.positive += s.positive; t.pools += s.pools;
        const y = m.slice(0, 4);
        const da = (diseaseAnnual[disease] = diseaseAnnual[disease] || {});
        da[y] = da[y] || { tested: 0, positive: 0 };
        da[y].tested += s.tested;
        da[y].positive += s.positive;
        annualPos[y] = annualPos[y] || { tested: 0, positivePools: 0 };
        annualPos[y].tested += s.tested;
        annualPos[y].positivePools += s.positive;
      }
    }
  }
  if (pMonths.length) {
    out.pathogen = {
      diseases: Object.fromEntries(Object.entries(diseases).map(([disease, bySpecies]) => {
        const species = Object.entries(bySpecies)
          .map(([name, s]) => ({ name, tested: s.tested, positive: s.positive, pools: s.pools }))
          .filter(s => s.tested > 0 || s.pools > 0)
          .sort((a, b) => b.tested - a.tested);
        return [disease, { species }];
      })),
      annual: annualPos,
      diseaseAnnual,
      firstMonth: pMonths[0],
      lastMonth: pMonths[pMonths.length - 1]
    };
  }

  // Weather: drop impossible values and rainfall spikes far outside the site's
  // own record (sensor errors NEON hasn't flagged yet), then build monthly
  // normals from the last 5 complete years.
  {
    const precipVals = Object.values(weather).map(e => e && e.precip).filter(v => v !== null && v !== undefined).sort((a, b) => a - b);
    const p75 = precipVals.length ? precipVals[Math.floor(precipVals.length * 0.75)] : 0;
    const cap = 3 * p75 + 100;
    const clean = {};
    for (const [m, e] of Object.entries(weather)) {
      if (!e) continue;
      const ok = (v, lo, hi) => (v !== null && v !== undefined && v >= lo && v <= hi ? v : null);
      clean[m] = {
        tMean: ok(e.tMean, -60, 55), tMin: ok(e.tMin, -70, 55), tMax: ok(e.tMax, -60, 65),
        rh: ok(e.rh, 0, 100), precip: ok(e.precip, 0, cap)
      };
      if (e.precip !== null && e.precip !== undefined && clean[m].precip === null) weatherOutliers.push(`${m} rainfall ${e.precip} mm`);
    }
    weather = clean;
  }
  const wMonths = Object.keys(weather).sort().filter(m => weather[m] && (weather[m].tMean !== null || weather[m].precip !== null));
  if (wMonths.length) {
    const yearsOf = key => {
      const counts = {};
      for (const m of wMonths) if (weather[m][key] !== null && weather[m][key] !== undefined) counts[m.slice(0, 4)] = (counts[m.slice(0, 4)] || 0) + 1;
      return Object.keys(counts).filter(y => counts[y] >= 10).sort();
    };
    const avg = a => a.length ? a.reduce((x, y) => x + y, 0) / a.length : null;
    const median = a => {
      if (!a.length) return null;
      const v = [...a].sort((x, y) => x - y), mid = Math.floor(v.length / 2);
      return v.length % 2 ? v[mid] : (v[mid - 1] + v[mid]) / 2;
    };
    const normals = key => {
      let years = yearsOf(key).slice(-5);
      if (!years.length) years = [...new Set(wMonths.map(m => m.slice(0, 4)))];
      return Array.from({ length: 12 }, (_, i) => {
        const vals = years.map(y => weather[`${y}-${String(i + 1).padStart(2, '0')}`])
          .filter(e => e && e[key] !== null && e[key] !== undefined).map(e => e[key]);
        // Rainfall: average (spikes were already removed above; a median would
        // understate places where rain comes in a few big storms).
        // Temperature and humidity: median.
        return round2(key === 'precip' ? avg(vals) : median(vals));
      });
    };
    const tYears = yearsOf('tMean').slice(-5);
    const annual = {};
    for (const y of new Set(wMonths.map(m => m.slice(0, 4)))) {
      const ms = wMonths.filter(m => m.startsWith(y)).map(m => weather[m]);
      const t = ms.filter(e => e.tMean !== null).map(e => e.tMean);
      const p = ms.filter(e => e.precip !== null).map(e => e.precip);
      const h = ms.filter(e => e.rh !== null).map(e => e.rh);
      annual[y] = {
        tMean: t.length >= 10 ? round2(avg(t)) : null,
        precip: p.length >= 10 ? Math.round(p.reduce((a, b) => a + b, 0) * 12 / p.length) : null,
        rh: h.length >= 10 ? round2(avg(h)) : null
      };
    }
    out.weather = {
      monthly: { tMean: normals('tMean'), tMin: normals('tMin'), tMax: normals('tMax'), precip: normals('precip'), rh: normals('rh') },
      normalsYears: tYears.length ? `${tYears[0]}–${tYears[tYears.length - 1]}` : null,
      annual,
      firstMonth: wMonths[0],
      lastMonth: wMonths[wMonths.length - 1]
    };
    detail.weather = Object.fromEntries(wMonths.map(m => [m, { tMean: weather[m].tMean, precip: weather[m].precip, rh: weather[m].rh }]));
  }
  return { snap: out, detail, weatherOutliers };
}

// ---------------------------------------------------------------------------
// CDC human case counts
// ---------------------------------------------------------------------------

function writeCdcSnapshot() {
  const src = path.join(__dirname, 'cdc_arbovirus_history.json');
  let history;
  try {
    history = JSON.parse(fs.readFileSync(src, 'utf8'));
  } catch (e) {
    warn(`Could not read ${path.basename(src)}: ${e.message}`);
    return {};
  }
  const out = {};
  const latest = {};
  for (const [disease, entry] of Object.entries(history)) {
    if (disease.startsWith('_') || !entry || !entry.humanCasesByYear) continue;
    out[disease] = {
      available: Object.keys(entry.humanCasesByYear).length > 0,
      humanCasesByYear: entry.humanCasesByYear,
      humanDeathsByYear: entry.humanDeathsByYear || {},
      territoryCasesByYear: entry.territoryCasesByYear || null,
      source: entry.source,
      sourceUrl: entry.sourceUrl
    };
    latest[disease] = Object.keys(entry.humanCasesByYear).sort().pop();
  }
  fs.writeFileSync(path.join(DATA_DIR, 'cdc_arbovirus_snapshot.json'), JSON.stringify(out, null, 1));
  return latest;
}

// ---------------------------------------------------------------------------
// Main
// ---------------------------------------------------------------------------

async function main() {
  const started = Date.now();
  fs.mkdirSync(DATA_DIR, { recursive: true });
  console.log(`NEON refresh: API=${API} start=${START_YEAR} token=${TOKEN ? 'yes' : 'no'} fullRefresh=${FULL_REFRESH}`);

  const abundanceSites = await getProductSites(ABUNDANCE);
  let pathogenSites = {};
  try {
    pathogenSites = await getProductSites(PATHOGEN);
  } catch (e) {
    warn(`Could not list pathogen product ${PATHOGEN}: ${e.message}`);
  }
  const weatherSites = {}; // product -> { site: [months] }
  for (const product of WEATHER_PRODUCTS) {
    try { weatherSites[product] = await getProductSites(product); }
    catch (e) { weatherSites[product] = {}; console.log(`Weather product ${product} not available: ${e.message}`); }
  }
  // Weather only matters for sites that also have mosquito data.
  const allSites = [...new Set([...Object.keys(abundanceSites), ...Object.keys(pathogenSites)])].sort();
  console.log(`${allSites.length} sites with mosquito data since ${START_YEAR}`);

  let budget = MAX_NEW_MONTHS;
  let fetched = 0;
  let incomplete = false;
  const snapshotSites = {};
  const skippedWeather = {}; // site -> months left out of the weather normals as sensor errors
  fs.mkdirSync(path.join(DATA_DIR, 'neon_sites'), { recursive: true });

  for (const site of allSites) {
    const aCache = readCache(ABUNDANCE, site);
    const pCache = readCache(PATHOGEN, site);
    const aTodo = monthsToFetch(abundanceSites[site] || [], aCache, CACHE_VERSION[ABUNDANCE]);
    const pTodo = monthsToFetch(pathogenSites[site] || [], pCache, CACHE_VERSION[PATHOGEN]);

    if (aTodo.length || pTodo.length) console.log(`${site}: ${aTodo.length} abundance + ${pTodo.length} pathogen month(s) to fetch`);

    for (const month of aTodo) {
      if (budget <= 0) { incomplete = true; break; }
      try {
        aCache[month] = await summariseAbundanceMonth(site, month);
        budget--; fetched++;
      } catch (e) {
        warn(`${site} ${month} abundance: ${e.message}`);
      }
    }
    writeCache(ABUNDANCE, site, aCache);

    for (const month of pTodo) {
      if (budget <= 0) { incomplete = true; break; }
      try {
        pCache[month] = await summarisePathogenMonth(site, month);
        budget--; fetched++;
      } catch (e) {
        warn(`${site} ${month} pathogen: ${e.message}`);
      }
    }
    writeCache(PATHOGEN, site, pCache);

    // Weather
    const wCache = readCache(WEATHER, site);
    const monthSets = Object.fromEntries(WEATHER_PRODUCTS.map(p => [p, new Set(weatherSites[p][site] || [])]));
    const wAvailable = [...new Set(WEATHER_PRODUCTS.flatMap(p => [...monthSets[p]]))].sort();
    const complete = e => e.tMean !== null && e.rh !== null && e.precip !== null;
    const wTodo = monthsToFetch(wAvailable, wCache, CACHE_VERSION[WEATHER], complete);
    if (wTodo.length) console.log(`${site}: ${wTodo.length} weather month(s) to fetch`);
    for (const month of wTodo) {
      if (budget <= 0) { incomplete = true; break; }
      try {
        const avail = Object.fromEntries(WEATHER_PRODUCTS.map(p => [p, monthSets[p].has(month)]));
        wCache[month] = await summariseWeatherMonth(site, month, avail);
        budget--; fetched++;
      } catch (e) {
        warn(`${site} ${month} weather: ${e.message}`);
      }
    }
    writeCache(WEATHER, site, wCache);

    // Drop cache months NEON no longer lists (e.g. withdrawn data).
    const aAvail = new Set(abundanceSites[site] || []);
    const pAvail = new Set(pathogenSites[site] || []);
    const aUse = Object.fromEntries(Object.entries(aCache).filter(([m]) => aAvail.has(m)));
    const pUse = Object.fromEntries(Object.entries(pCache).filter(([m]) => pAvail.has(m)));

    const wSet = new Set(wAvailable);
    const wUse = Object.fromEntries(Object.entries(wCache).filter(([m]) => wSet.has(m)));

    const { snap, detail, weatherOutliers } = buildSiteSnapshot(aUse, pUse, wUse);
    if (weatherOutliers.length) skippedWeather[site] = weatherOutliers;
    if (snap.abundance || snap.pathogen) {
      snapshotSites[site] = snap;
      fs.writeFileSync(path.join(DATA_DIR, 'neon_sites', `${site}.json`), JSON.stringify(detail));
    }
  }

  if (speciesLinkStats.unlinked && !speciesLinkStats.linked) {
    warn('No pathogen test could be linked to a mosquito species. Column names seen are listed under tableColumns.');
  }
  if (incomplete) {
    warn(`Stopped after ${MAX_NEW_MONTHS} site-months to stay within the job time limit; the next run will continue where this one left off.`);
  }

  const latest = (key) => Object.values(snapshotSites)
    .map(s => s[key] && s[key].lastMonth).filter(Boolean).sort().pop() || null;

  const cdcLatest = writeCdcSnapshot();
  const generatedAt = new Date().toISOString();
  const snapshot = {
    generatedAt,
    source: `NEON ${ABUNDANCE} (mosquitoes sampled from CO2 traps), ${PATHOGEN} (mosquito pathogen status) and NEON weather products ${WEATHER_PRODUCTS.join(', ')}, data.neonscience.org`,
    notes: {
      tested: 'Number of mosquitoes in the pools tested for that pathogen.',
      positive: 'Number of pools that tested positive (a pool holds up to ~50 mosquitoes of one species).',
      monthlyMeanPerTrapNight: 'Average mosquitoes caught per trap-night in that calendar month, across all sampled years.'
    },
    startYear: START_YEAR,
    sites: snapshotSites
  };
  fs.writeFileSync(path.join(DATA_DIR, 'neon_mosquito_snapshot.json'), JSON.stringify(snapshot));

  const manifest = {
    generatedAt,
    schedule: 'Monthly (GitHub Action .github/workflows/refresh-data.yml)',
    complete: !incomplete,
    neon: {
      sitesWithAbundance: Object.values(snapshotSites).filter(s => s.abundance).length,
      sitesWithPathogenTests: Object.values(snapshotSites).filter(s => s.pathogen).length,
      latestAbundanceMonth: latest('abundance'),
      latestPathogenMonth: latest('pathogen'),
      siteMonthsDownloadedThisRun: fetched,
      apiRequestsThisRun: requestCount,
      pathogenTestsLinkedToSpeciesThisRun: speciesLinkStats.linked,
      pathogenTestsWithoutSpeciesThisRun: speciesLinkStats.unlinked,
      sitesWithWeather: Object.values(snapshotSites).filter(s => s.weather).length,
      latestWeatherMonth: latest('weather')
    },
    weatherProducts: Object.fromEntries(WEATHER_PRODUCTS.map(p => [p, {
      sitesListed: Object.keys(weatherSites[p] || {}).length,
      ...(weatherStats[p] || { tried: 0, gotValue: 0 })
    }])),
    weatherMonthsSkippedAsSensorErrors: skippedWeather,
    cdcLatestYear: cdcLatest,
    tableColumns,
    runSeconds: Math.round((Date.now() - started) / 1000),
    warningCount: warnings.length,
    warnings: warnings.slice(0, 200)
  };
  fs.writeFileSync(path.join(DATA_DIR, 'manifest.json'), JSON.stringify(manifest, null, 2));

  console.log(`Done: ${fetched} site-months downloaded, ${requestCount} requests, ${warnings.length} warning(s), ${manifest.runSeconds}s.`);
  console.log(`Latest abundance month: ${manifest.neon.latestAbundanceMonth}; latest pathogen month: ${manifest.neon.latestPathogenMonth}`);
}

main().catch(e => {
  console.error('Refresh failed:', e);
  process.exit(1);
});
