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
 *   2. Downloads only the site-months it has not processed before (plus the
 *      most recent few, which NEON sometimes revises), summarises each one, and
 *      caches the summary in data/neon_cache/ so the next run is fast.
 *   3. Rolls the cache up into the small files the web page reads:
 *        data/neon_mosquito_snapshot.json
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

// Bump when a per-month summary format changes so old cache entries are rebuilt.
const CACHE_VERSION = { [ABUNDANCE]: 2, [PATHOGEN]: 3 };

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
async function getMonthTables(productCode, site, month, tables, pkg = 'basic') {
  const body = await httpGet(`${API}/data/${productCode}/${site}/${month}?package=${pkg}`, { json: true });
  const files = ((body.data && body.data.files) || []).filter(f => f.name.endsWith('.csv'));
  const tableOf = name => {
    const m = name.match(/\.(mos_[A-Za-z]+)\./);
    return m ? m[1] : null;
  };
  const wanted = tables || [...new Set(files.map(f => tableOf(f.name)).filter(Boolean))];
  const out = {};
  for (const table of wanted) {
    const file = files.find(f => tableOf(f.name) === table);
    if (!file) { out[table] = null; continue; }
    const text = await httpGet(file.url, { neon: false });
    out[table] = parseCsv(text);
    if (out[table].length && !tableColumns[table]) tableColumns[table] = Object.keys(out[table][0]);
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

function monthsToFetch(available, cache, version) {
  const revisit = new Set(REVISIT_MONTHS > 0 ? available.slice(-REVISIT_MONTHS) : []);
  return available.filter(m => !cache[m] || cache[m].v !== version || revisit.has(m));
}

// ---------------------------------------------------------------------------
// Roll-up into the snapshot the page reads
// ---------------------------------------------------------------------------

function buildSiteSnapshot(abundance, pathogen) {
  const out = {};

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
    // Keep per-species detail for the species the page can show (any species
    // that was pathogen-tested here, plus the 30 most-caught).
    const keep = new Set(Object.entries(speciesTotals).sort((a, b) => b[1] - a[1]).slice(0, 30).map(x => x[0]));
    for (const e of Object.values(pathogen)) {
      for (const bySp of Object.values(e.byDisease || {})) for (const sp of Object.keys(bySp)) if (speciesTotals[sp]) keep.add(sp);
    }
    const round1 = x => Math.round(x * 100) / 100;
    out.abundance = {
      // Mean mosquitoes caught per trap-night in each calendar month, across all years.
      monthlyMeanPerTrapNight: perMonthSum.map((s, i) => perMonthTraps[i] ? Math.round((s / perMonthTraps[i]) * 10) / 10 : 0),
      annual,
      topSpecies: Object.entries(speciesTotals).sort((a, b) => b[1] - a[1]).slice(0, 15)
        .map(([name, count]) => ({ name, count })),
      // Per species: mean caught per trap-night in each calendar month, and total caught per year.
      speciesMonthlyMeanPerTrapNight: Object.fromEntries([...keep].map(sp =>
        [sp, speciesByMonth[sp].map((n, i) => perMonthTraps[i] ? round1(n / perMonthTraps[i]) : 0)])),
      speciesAnnual: Object.fromEntries([...keep].map(sp => [sp, speciesByYear[sp]])),
      firstMonth: aMonths[0],
      lastMonth: aMonths[aMonths.length - 1]
    };
  }

  const pMonths = Object.keys(pathogen).sort();
  const diseases = {};
  const annualPos = {};
  for (const m of pMonths) {
    for (const [disease, bySpecies] of Object.entries(pathogen[m].byDisease || {})) {
      const d = diseases[disease] || (diseases[disease] = {});
      for (const [sp, s] of Object.entries(bySpecies)) {
        const t = d[sp] || (d[sp] = { tested: 0, positive: 0, pools: 0 });
        t.tested += s.tested; t.positive += s.positive; t.pools += s.pools;
        const y = m.slice(0, 4);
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
      firstMonth: pMonths[0],
      lastMonth: pMonths[pMonths.length - 1]
    };
  }
  return out;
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
  const allSites = [...new Set([...Object.keys(abundanceSites), ...Object.keys(pathogenSites)])].sort();
  console.log(`${allSites.length} sites with mosquito data since ${START_YEAR}`);

  let budget = MAX_NEW_MONTHS;
  let fetched = 0;
  let incomplete = false;
  const snapshotSites = {};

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

    // Drop cache months NEON no longer lists (e.g. withdrawn data).
    const aAvail = new Set(abundanceSites[site] || []);
    const pAvail = new Set(pathogenSites[site] || []);
    const aUse = Object.fromEntries(Object.entries(aCache).filter(([m]) => aAvail.has(m)));
    const pUse = Object.fromEntries(Object.entries(pCache).filter(([m]) => pAvail.has(m)));

    const snap = buildSiteSnapshot(aUse, pUse);
    if (snap.abundance || snap.pathogen) snapshotSites[site] = snap;
  }

  if (speciesLinkStats.unlinked && !speciesLinkStats.linked) {
    warn('No pathogen test could be linked to a mosquito species. Column names seen are listed under tableColumns.');
  }
  if (incomplete) {
    warn(`Stopped after ${MAX_NEW_MONTHS} site-months to stay within the job time limit; the next run will continue where this one left off.`);
  }

  const latest = (key) => Object.values(snapshotSites)
    .map(s => s[key] && s[key].lastMonth).filter(Boolean).sort().pop() || null;

  const generatedAt = new Date().toISOString();
  const snapshot = {
    generatedAt,
    source: `NEON ${ABUNDANCE} (mosquitoes sampled from CO2 traps) and ${PATHOGEN} (mosquito pathogen status), data.neonscience.org`,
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
      pathogenTestsWithoutSpeciesThisRun: speciesLinkStats.unlinked
    },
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
