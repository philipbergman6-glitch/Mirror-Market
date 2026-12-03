/* Mirror World: one fixed globe, one spacer, copy arriving at waypoints.
   Every number comes from data/world.json, written by export_world.py from the site's own builders.
   Nothing here converts units or invents a value: a missing number renders n/a with its reason. */
(() => {
  'use strict';
  // Every URL the page fetches resolves against this script's own folder, not the document's: on the
  // published site the document is <site>/index.html and these files sit under <site>/world/.
  const BASE = new URL('./', document.currentScript.src).href;
  const RM = matchMedia('(prefers-reduced-motion: reduce)').matches;
  const $ = (s, r = document) => r.querySelector(s);
  const $$ = (s, r = document) => [...r.querySelectorAll(s)];
  const ESC = { '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' };
  const esc = s => String(s ?? '').replace(/[&<>"']/g, c => ESC[c]);
  const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const DOW = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  const d10 = s => (s ? String(s).slice(0, 10) : null);
  // Dates never wrap: day and month are joined by a no-break space.
  const dShort = s => { s = d10(s); if (!s) return 'n/a'; const [, m, d] = s.split('-'); return `${+d}\u00a0${MON[+m - 1]}`; };
  const dLong = s => { s = d10(s); if (!s) return 'n/a'; const [y, m, d] = s.split('-'); return `${+d}\u00a0${MON[+m - 1]} ${y}`; };
  // Repo reason strings use em dashes; render them as colons (meaning unchanged, house style kept). ISO dates in prose read as "27 Nov".
  const tidy = s => esc(String(s ?? '').replace(/\s*—\s*/g, ': ').replace(/\b(\d{4})-(\d{2})-(\d{2})\b/g, (_, y, m, d) => (+m >= 1 && +m <= 12 ? dShort(`${y}-${m}-${d}`) : _)));
  const monthName = s => { s = d10(s); if (!s) return 'n/a'; const [y, m] = s.split('-'); return `${MON[+m - 1]} ${y}`; };
  const f1 = v => (+v).toLocaleString('en-US', { minimumFractionDigits: 1, maximumFractionDigits: 1 });
  const f0 = v => Math.round(+v).toLocaleString('en-US');
  const fx = (v, dp = 2) => (+v).toLocaleString('en-US', { minimumFractionDigits: dp, maximumFractionDigits: dp });
  const ok = v => v !== null && v !== undefined && !(typeof v === 'number' && Number.isNaN(v));
  const usd = v => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">USD/MT</span>` : '<span class="withheld"><b>n/a</b></span>';
  const kt = t => ok(t) ? `<span class="num">${f0(t / 1000)}</span><span class="unit">kt</span>` : '<span class="withheld"><b>n/a</b></span>';
  const chip = (t, c = '') => (t ? `<span class="chip ${c}">${esc(t)}</span>` : '');
  const age = (days, budget = 4) => (ok(days) && days > budget ? chip(`${days} days old`, 'chip--warn') : '');
  const signed = (v, unit, dp = 1) => `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : ''}${fx(v, dp)}</span>${unit ? `<span class="unit">${unit}</span>` : ''}`;
  const withheldLine = (b) => `<span class="reason">n/a: ${tidy(b.reason || 'no reason recorded')}</span>`;
  // One home-quote formatter: decimals follow the venue's unit, never a blanket rounding.
  const HOME_DP = { 'cents/bu': 2, 'cents/lb': 2, '$/short ton': 1, 'USD/bu': 2, 'CNY/MT': 0, 'BRL/MT': 2, 'INR/MT': 0, 'ZAR/MT': 0, 'NGN/MT': 0, 'USD/MT': 1 };
  const homeNum = (v, unit) => { if (!ok(v)) return 'n/a'; const dp = HOME_DP[unit] ?? 2; return (+v).toLocaleString('en-US', { minimumFractionDigits: dp, maximumFractionDigits: unit === 'USD/bu' ? 3 : dp }); };
  const home = (v, unit) => ok(v) ? `<span class="num">${homeNum(v, unit)}</span><span class="unit">${esc(unit)}</span>` : '<span class="withheld"><b>n/a</b></span>';
  // Readable names for the repo's layer slugs (titles from config.PRODUCTION_LAYERS, shortened).
  const LAYER_NAMES = {
    prices: 'CME/ICE futures', usda: 'US crop (NASS)', crop_progress: 'US crop progress', fred: 'US rates and dollar', cot: 'Fund positions (CFTC)',
    weather: 'Weather', psd: 'World balance (PSD)', currencies: 'Currencies', worldbank: 'World Bank prices', dce: 'Dalian futures',
    export_sales: 'US export sales', forward_curve: 'Futures curves', contract_bars: 'Named contracts', wasde: 'WASDE', eia: 'Biofuels (EIA)',
    crush_inspections: 'US crush and inspections', conab: 'Brazil crop (CONAB)', conab_precos: 'Paraná farm prices', india_domestic: 'India spot and mandi',
    cepea: 'Brazil indicators (CEPEA)', safex: 'South Africa last trade (Grain SA)', jse_mtm: 'South Africa futures (JSE MTM)', agrural: 'Paranaguá port bid', gulf_bids: 'US Gulf bids', magyp_fob: 'Argentina official FOB',
    ec_oilseeds: 'EU rapeseed (EC)', sagis: 'South Africa deliveries', sagis_smd: 'South Africa balance', cec: 'South Africa crop (CEC)', gtr_ocean_freight: 'Ocean freight (GTR)',
    gtr_vessels: 'Gulf vessel line-ups', river_us: 'Mississippi river', river_ar: 'Paraná river', epa_rfs: 'US biofuel credits (EPA)', us_processor_cash: 'US processor cash',
    comexstat: 'Brazil exports', sea_india: 'India rate sheet (SEA)', sopa_crop: 'India crop (SOPA)', cyclones_nhc: 'Storms (NHC)', cyclones_jtwc: 'Storms (JTWC)',
    afex: 'Nigeria price (AFEX)', matif: 'MATIF rapeseed', anec: 'Brazil ports (ANEC)',
  };
  const layerName = slug => LAYER_NAMES[slug] || String(slug ?? '').replace(/_/g, ' ');
  // Units the repo prints as table headers read as plain units (a label change only, no value converted).
  const UNIT_LABEL = { '(1000 MT)': 'kt' };
  const unitLabel = u => UNIT_LABEL[u] || u;

  // Regions a reader can enter as one room (#country=EU), from world.json's country_regions (config.MARKETS
  // [slug].region; filled in shape()). Membership is geography, not a market: the market a region's room shows is
  // whichever market in world.json is homed in one of its members (see marketFor).
  let REGIONS = {};
  const regionOf = iso => Object.keys(REGIONS).find(r => REGIONS[r].members.has(iso)) || null;
  // Country to market slug, read from world.json (each market names its home country), never a per-market table.
  // A region's members share the market homed in any one of them.
  let MARKET_OF = {}, REGION_ROOMS = {};
  const marketFor = iso => {
    if (!iso) return null;
    if (MARKET_OF[iso]) return MARKET_OF[iso];
    const r = REGIONS[iso] ? iso : regionOf(iso);
    if (!r) return null;
    for (const m of REGIONS[r].members) if (MARKET_OF[m]) return MARKET_OF[m];
    return null;
  };
  // Hosted on the site (app/templates/world.html.j2), the page carries the site's market pages and the scan's URL.
  // Standalone it carries none, and no link to a page that does not exist is drawn.
  const SITE = (() => {
    const host = document.querySelector('[data-market-pages]');
    if (!host) return null;
    const pages = JSON.parse(host.dataset.marketPages);
    if (!Array.isArray(pages)) throw new Error('data-market-pages is not a list');
    const bySlug = {};
    for (const p of pages) { if (!p || !p.slug || !p.href || !p.name) throw new Error('data-market-pages entry lacks slug, href or name'); bySlug[p.slug] = p; }
    if (!host.dataset.scanHref) throw new Error('data-scan-href missing beside data-market-pages');
    return { pages, bySlug, scan: host.dataset.scanHref };
  })();
  const marketPage = slug => (SITE && slug ? SITE.bySlug[slug] || null : null);
  // "Brazil market page", linked, or nothing when the site has no page for that market.
  const pageLink = (slug, label) => { const pg = marketPage(slug); return pg ? `<a class="pagelink" href="${esc(pg.href)}">${esc(label || `${pg.name} market page`)}</a>` : ''; };

  let D, G, features = [], isoByN3 = {}, weeks = [], weekRows = {}, brMonths = [], brByMonth = {};
  let maxUS = 1, maxBR = 1, wIdx = 0, userTide = false, tideOnArrival = false, hoverIso = null, roomIso = null, userOrbit = false;
  let CT = null, ctErr = null; // data/contracts.json: the listed contract behind each price leg (mods/export_contracts.py)

  Promise.all([fetch(BASE + 'data/world.json').then(r => { if (!r.ok) throw new Error('world.json ' + r.status); return r.json(); }),
               fetch(BASE + 'vendor/countries-110m.json').then(r => r.json()),
               fetch(BASE + 'data/contracts.json').then(r => { if (!r.ok) throw new Error('contracts.json ' + r.status); return r.json(); })
                 .catch(e => { ctErr = e.message; console.error('contract names unavailable:', e); return null; })])
    .then(([world, topo, ct]) => { D = world; CT = ct; patchDisplay(); boot(topo); })
    .catch(err => { const st = $('#stamp'); st.textContent = 'Edition failed to load: ' + err.message; st.classList.add('is-error'); qaGlobe('failed: ' + err.message); throw err; });

  // The site's smoke reads <meta name="qa-globe"> (app/templates/world.html.j2; absent standalone): 'drawn' once
  // three.js has rendered a frame on a live WebGL context, 'failed: <reason>' when the edition never booted.
  // A layout that fits proves nothing about a globe that never drew (E1, 2026-12-01).
  function qaGlobe(state) { const m = document.querySelector('meta[name="qa-globe"]'); if (m && m.content === 'pending') m.content = state; }
  let globeDrawn = false;
  function checkDrawn() {
    if (globeDrawn) return;
    const r = G.renderer(), gl = r.getContext();
    if (gl && !gl.isContextLost() && r.info.render.frame > 0) { globeDrawn = true; qaGlobe('drawn'); }
  }

  // Display-only corrections to repo wording, applied in memory before anything renders (data files untouched),
  // so core and every mod read the same words.
  function patchDisplay() {
    const dl = D.markets.dalian?.blocks;
    if (dl?.basis?.data?.label === 'DCE No.2 over CBOT (import parity)') dl.basis.data.label = 'DCE No.2 minus CBOT, before freight, duty and VAT';
    if (dl?.ledger?.data?.note && /Argentina is excluded/.test(dl.ledger.data.note)) dl.ledger.data.note = "Rows are the origins this ledger tracks for China: Brazil and the US Gulf. Argentina's bean exports to China are on Cheapest landed.";
    // Internal research annotations (seed-check markers) never reach the client.
    const scrub = s => typeof s !== 'string' ? s : s.replace(/\s*SEED VERIFIED(?:\s*\([^)]*\))?\.?/g, '').replace(/SEED CORRECTION:\s*(\S)/g, (_, c) => c.toUpperCase()).trim();
    for (const ps of Object.values(D.players || {})) for (const p of ps) for (const k of Object.keys(p)) p[k] = scrub(p[k]);
  }
  // The contract a price leg printed on, from data/contracts.json. Listed legs that could not be matched say so.
  function contractOf(slug, key) {
    const r = CT?.markets?.[slug]?.[key];
    if (!r) return CT || !ctErr ? null : { status: 'unmatched', reason: `contract names did not load (${ctErr})` };
    return r;
  }
  function ctrTag(slug, key) {
    const r = contractOf(slug, key);
    if (!r || r.status === 'not_listed') return '';
    if (r.status === 'matched') return ` <span class="ctr" title="${esc(r.contract.code)}, matched on its ${esc(dShort(r.as_of))} close">${esc(r.contract.label)}</span>`;
    return ` <span class="ctr ctr--na" title="${tidy(r.reason)}">contract n/a</span>`;
  }

  // ── data shaping ───────────────────────────────────────────────────────────
  function shape() {
    for (const [iso, c] of Object.entries(D.countries)) isoByN3[c.n3] = iso;
    MARKET_OF = {}; REGION_ROOMS = {};
    if (!D.country_regions) throw new Error('world.json carries no country_regions: rebuild the edition');
    REGIONS = Object.fromEntries(Object.entries(D.country_regions).map(([code, r]) => [code, { name: r.name, members: new Set(r.members) }]));
    for (const [slug, m] of Object.entries(D.markets)) { if (!m.iso) throw new Error(`world.json market ${slug} names no home country`); MARKET_OF[m.iso] = slug; }
    // A region room sits at the centre of the members world.json places (no member placed: no room). It lives beside
    // D.countries, never in it: MW.D stays exactly world.json for the mods.
    for (const [code, r] of Object.entries(REGIONS)) {
      const ms = [...r.members].map(i => D.countries[i]).filter(Boolean);
      if (ms.length && !D.countries[code]) REGION_ROOMS[code] = { name: r.name, lat: ms.reduce((a, c) => a + c.lat, 0) / ms.length, lon: ms.reduce((a, c) => a + c.lon, 0) / ms.length, region: true };
    }
    for (const r of D.flows.us_weekly) (weekRows[r.w] ||= []).push(r);
    const ws = Object.keys(weekRows).sort();
    // Mark missing weeks as gaps rather than interpolating (a blank is never a zero).
    for (let i = 0; i < ws.length; i++) {
      if (i > 0) {
        const gap = (Date.parse(ws[i]) - Date.parse(ws[i - 1])) / 864e5;
        for (let k = 7; k < gap; k += 7) weeks.push({ gap: true, w: new Date(Date.parse(ws[i - 1]) + k * 864e5).toISOString().slice(0, 10) });
      }
      const rows = weekRows[ws[i]];
      const total = rows.reduce((a, r) => a + r.mt, 0);
      const cn = rows.filter(r => r.to === 'CN').reduce((a, r) => a + r.mt, 0);
      weeks.push({ w: ws[i], total, cn });
      for (const r of rows) maxUS = Math.max(maxUS, r.mt);
    }
    for (const r of D.flows.br_monthly) if (r.p === 'Soybeans') { (brByMonth[r.m] ||= []).push(r); maxBR = Math.max(maxBR, r.mt); }
    brMonths = Object.keys(brByMonth).sort();
    wIdx = lastRealWeek();
  }
  const lastRealWeek = () => { for (let i = weeks.length - 1; i >= 0; i--) if (!weeks[i].gap) return i; return 0; };
  const brMonthFor = w => { const ym = w.slice(0, 7); const same = brMonths.find(m => m.startsWith(ym)); if (same) return { m: same, exact: true }; const prior = brMonths.filter(m => m <= w).pop(); return prior ? { m: prior, exact: false } : null; };
  const country = iso => D.countries[iso] || REGION_ROOMS[iso];
  const placesAll = () => [...Object.entries(D.countries), ...Object.entries(REGION_ROOMS)];
  const isRegion = iso => !!REGIONS[iso];
  const inRoom = iso => !!iso && !!roomIso && (iso === roomIso || (isRegion(roomIso) && REGIONS[roomIso].members.has(iso)));
  const block = (slug, id) => D.markets[slug]?.blocks?.[id];

  // ── globe ─────────────────────────────────────────────────────────────────
  // A pin shows the leg priced AT its place: `leg` picks that leg by key (e.g. Paranaguá's port index, not inland Paraná).
  const PIN_AT = {
    cbot: { lat: 41.88, lng: -87.63, where: 'Chicago' }, dalian: { lat: 38.91, lng: 121.6, where: 'Dalian' },
    brazil: { place: 'P-PNG', leg: /Paranagu/ }, argentina: 'P-UPR', india: 'P-IDR', south_africa: 'P-RFT',
    europe: { lat: 49.12, lng: 6.18, where: 'Moselle' }, nigeria: { iso: 'NG', where: 'Nigeria' },
  };
  function pinPos(slug) {
    let p = PIN_AT[slug];
    if (p.place) p = p.place;
    if (typeof p === 'string') { const pl = D.places[p]; return { lat: pl.lat, lng: pl.lon, where: pl.short }; }
    if (p.iso) { const c = country(p.iso); return { lat: c.lat, lng: c.lon, where: p.where }; }
    return p;
  }
  const pinLeg = (slug, pb) => { const re = PIN_AT[slug]?.leg; return (re && pb?.data?.legs?.find(l => re.test(l.key))) || pb?.data?.headline; };
  // The crop a price row is for. The page compares soybeans; any other crop is named wherever it shows.
  const cropOf = h => { const k = String(h?.key || ''); return /rapeseed/i.test(k) ? 'rapeseed' : /sunflower/i.test(k) ? 'sunflower' : 'soybeans'; };
  function makePins() {
    return Object.entries(D.markets).map(([slug, m]) => {
      const pb = m.blocks.price, h = pinLeg(slug, pb), pos = pinPos(slug), crop = cropOf(pb?.data?.headline);
      const where = crop === 'soybeans' ? pos.where : crop;
      const el = document.createElement('button');
      el.className = 'pin' + ({ argentina: ' pin--left', brazil: ' pin--right', nigeria: ' pin--left', south_africa: ' pin--below' }[slug] || ''); el.type = 'button';
      el.innerHTML = `${esc(m.name)}${where && where !== m.name ? ` <small class="pin__where">${esc(where)}</small>` : ''}<b>${h && ok(h.usd_mt) ? f1(h.usd_mt) : 'n/a'}<span class="unit">USD/MT</span></b><small>${esc(pb?.kind_label || '')} · ${dShort(h?.as_of)}</small>`;
      el.setAttribute('aria-label', `${m.name}${crop === 'soybeans' ? '' : ' ' + crop}: open country`);
      el.addEventListener('click', e => { e.stopPropagation(); openRoom(m.iso); });
      return { slug, lat: pos.lat, lng: pos.lng, el };
    });
  }
  // Price tags never sit under the menu, the text panel or each other: a tag that would collide fades until the turning globe clears it.
  // Earlier markets in D.markets win; zero-size tags (far side of the globe) are skipped.
  function guardPins() {
    const pins = [...document.querySelectorAll('#globe .pin')];
    const hit = (a, b) => a.left < b.right && a.right > b.left && a.top < b.bottom && a.bottom > b.top;
    const block = [document.querySelector('.route'), document.querySelector('.wp.is-on'), document.querySelector('.mast'), document.querySelector('.sheet-handle.is-on'), document.querySelector('#tide.is-on'), document.querySelector('#globe-notes')]
      .map(e => e && e.getBoundingClientRect()).filter(r => r && r.width && r.height);
    const shown = [];
    for (const el of pins) {
      const r = el.getBoundingClientRect();
      if (!r.width || !r.height) { el.classList.remove('pin--hid'); continue; }
      // A tag that would hang off the screen's edge fades too: a cut price is worse than none.
      const off = r.left < 0 || r.right > innerWidth || block.some(b => hit(r, b)) || shown.some(b => hit(r, b));
      el.classList.toggle('pin--hid', off);
      if (!off) shown.push(r);
    }
  }
  setInterval(guardPins, 150);
  // The masthead's real height (it changes when a mod strip shows or hides itself) is a CSS variable, never a constant.
  const mastObs = new ResizeObserver(([e]) => document.documentElement.style.setProperty('--mast-h', `${Math.ceil(e.target.getBoundingClientRect().height)}px`));
  mastObs.observe(document.querySelector('.mast'));
  function arcsFor(i) {
    const wk = weeks[i]; if (!wk || wk.gap) return [];
    const out = [];
    for (const r of weekRows[wk.w]) {
      const a = D.us_regions[r.from], b = country(r.to); if (!a || !b) continue;
      out.push({ src: 'us', sLat: a.lat, sLng: a.lon, eLat: b.lat, eLng: b.lon, mt: r.mt, to: r.to, w: 0.1 + 1.05 * Math.sqrt(r.mt / maxUS), label: `${a.label} to ${b.name}: ${f0(r.mt / 1000)} kt, week ending ${dShort(wk.w)}` });
    }
    const bm = brMonthFor(wk.w);
    if (bm) for (const r of brByMonth[bm.m]) {
      if (r.mt < 25000) continue;
      const a = country('BR'), b = country(r.to); if (!b) continue;
      out.push({ src: 'br', sLat: -16, sLng: -47, eLat: b.lat, eLng: b.lon, mt: r.mt, to: r.to, w: 0.1 + 1.0 * Math.sqrt(r.mt / maxBR), label: `Brazil to ${b.name}: ${f0(r.mt / 1000)} kt soybeans, ${monthName(bm.m)}` });
    }
    return out;
  }
  // Real Earth is the main view (owner, 1 Dec 2026); ?earth=drawn keeps the drawn paper globe.
  const REAL = !/[?&]earth=(drawn|flat)\b/.test(location.search);
  document.documentElement.classList.toggle('earth-real', REAL);
  document.documentElement.classList.toggle('earth-drawn', !REAL);
  const capColor = f => {
    const iso = f.properties.iso;
    if (REAL) return inRoom(iso) ? 'rgba(255,248,225,0.30)' : iso && iso === hoverIso ? 'rgba(255,248,225,0.18)' : 'rgba(0,0,0,0)';
    if (inRoom(iso)) return '#D5E6DA';
    if (iso && iso === hoverIso) return '#E5EFE8';
    return marketFor(iso) && iso !== undefined && !regionOf(iso) ? '#F2ECDB' : regionOf(iso) ? '#F6F1E4' : '#FBFAF5';
  };
  // Mod HTML markers ride core's htmlElements layer (core keeps the layer). A mod passes [{ lat, lng, el, alt? }];
  // its elements never carry the class "pin", so guardPins neither hides them nor clears room for them.
  let corePins = [];
  const modHtml = {};
  function setModHtml(name, items) {
    modHtml[name] = (items || []).filter(d => d && Number.isFinite(d.lat) && Number.isFinite(d.lng) && d.el instanceof HTMLElement && !d.el.classList.contains('pin'));
    if (G) G.htmlElementsData([...corePins, ...Object.values(modHtml).flat()]);
  }
  function buildGlobe(topo) {
    const fc = topojson.feature(topo, topo.objects.countries);
    features = fc.features.filter(f => f.properties.name !== 'Antarctica');
    for (const f of features) f.properties.iso = isoByN3[f.id];
    G = new Globe($('#globe'), { animateIn: false })
      .width(innerWidth).height(innerHeight)
      .backgroundColor('rgba(0,0,0,0)')
      .showAtmosphere(true).atmosphereColor(REAL ? '#9CC3E6' : '#B8CDBF').atmosphereAltitude(REAL ? 0.18 : 0.14)
      .polygonsData(features)
      .polygonCapColor(capColor)
      // Real Earth draws no polygon sides (M17): they were fully transparent there, yet three.js re-derived their
      // shader programs every frame, a third of a throttled phone's frame. false hides the side mesh outright.
      .polygonSideColor(() => REAL ? false : 'rgba(185,193,186,0.35)')
      .polygonStrokeColor(() => REAL ? 'rgba(255,255,255,0.28)' : '#B4BDB6')
      .polygonAltitude(f => (inRoom(f.properties.iso) ? 0.014 : 0.005))
      .polygonsTransitionDuration(RM ? 0 : 300)
      .polygonLabel(f => polyLabel(f))
      .onPolygonHover(f => { const iso = f?.properties?.iso || null; if (iso !== hoverIso) { hoverIso = iso; G.polygonCapColor(capColor); } $('#globe').style.cursor = f ? 'pointer' : 'grab'; })
      .onPolygonClick(f => { const iso = f.properties.iso; if (iso) openRoom(iso); })
      .htmlElementsData(corePins = makePins()).htmlElement(d => d.el).htmlLat('lat').htmlLng('lng').htmlAltitude(d => d.alt ?? 0.012)
      .arcsData([])
      .arcStartLat('sLat').arcStartLng('sLng').arcEndLat('eLat').arcEndLng('eLng')
      .arcColor(a => REAL ? (a.src === 'us' ? ['rgba(140,235,180,0.35)', 'rgba(170,255,205,1)'] : ['rgba(255,196,90,0.35)', 'rgba(255,214,130,1)']) : a.src === 'us' ? ['rgba(45,106,79,0.30)', 'rgba(45,106,79,0.95)'] : ['rgba(139,105,20,0.25)', 'rgba(139,105,20,0.85)'])
      .arcStroke('w').arcAltitudeAutoScale(0.38)
      .arcDashLength(RM ? 1 : 0.42).arcDashGap(RM ? 0 : 0.18).arcDashInitialGap(() => Math.random())
      .arcDashAnimateTime(RM ? 0 : 5200).arcsTransitionDuration(0)
      .arcLabel(a => `<div class="pin" style="transform:none;translate:none">${esc(a.label)}</div>`);
    if (REAL) {
      // NASA Blue Marble (public domain) + relief bump; no key, no tiles, nothing fetched from a map vendor.
      // WebP (M17): the cloud-free Blue Marble NG (#710) 0.64 MB and the bump map 0.07 MB, at 4096 and 2048 px.
      // The colour map loads first (world.html.j2 preloads it from <head>); the bump map only once it has
      // arrived, so the relief never competes with the picture for the first seconds of bandwidth.
      const EARTH = BASE + 'vendor/earth/blue-marble-ng.webp';
      G.globeImageUrl(EARTH);
      const colour = new Image();
      colour.crossOrigin = 'anonymous'; // the same request three.js makes, so the browser serves one download
      colour.onload = () => G.bumpImageUrl(BASE + 'vendor/earth/topology.webp');
      colour.onerror = () => console.error(`Earth colour map failed to load: ${EARTH} (no relief requested)`);
      colour.src = EARTH;
      const mat = G.globeMaterial(); if ('shininess' in mat) mat.shininess = 8; if ('bumpScale' in mat) mat.bumpScale = 6;
    } else {
      const mat = G.globeMaterial(); mat.color.set('#DDE5DF'); if ('shininess' in mat) mat.shininess = 4; if (mat.emissive) { mat.emissive.set('#C9D6CD'); mat.emissiveIntensity = 0.45; }
    }
    const c = G.controls(); c.enableZoom = false; c.rotateSpeed = 0.5;
    c.addEventListener('start', () => { userOrbit = true; });
    addEventListener('resize', () => { G.width(innerWidth).height(innerHeight); remeasure(); });
  }
  function polyLabel(f) {
    const iso = f.properties.iso, c = iso && country(iso);
    const name = c?.name || f.properties.name;
    const bits = [];
    if (marketFor(iso)) bits.push('prices');
    if (iso && (D.players[iso] || []).length) bits.push(`${D.players[iso].length} players`);
    return `<div class="pin" style="transform:none;translate:none"><b style="font-family:var(--f-display)">${esc(name)}</b><small>${bits.length ? esc(bits.join(' · ')) + ' · ' : ''}click to enter</small></div>`;
  }

  // ── scroll timeline ───────────────────────────────────────────────────────
  // Waypoint windows (fraction of total travel). The flow peak owns the longest stretch; the hush before it is authored silence.
  const WPS = [
    { id: 'orbit', a: 0, b: 0.06 }, { id: 'overnight', a: 0.07, b: 0.125 }, { id: 'prices', a: 0.135, b: 0.215 }, { id: 'hush', a: 0.215, b: 0.272, silent: true },
    { id: 'flow', a: 0.272, b: 0.5 },
    { id: 'origins', a: 0.522, b: 0.655, subs: [['us', 0.522], ['br', 0.57], ['ar', 0.61]] },
    { id: 'china', a: 0.665, b: 0.715 }, { id: 'landed', a: 0.725, b: 0.775 },
    { id: 'ring', a: 0.785, b: 0.855, subs: [['in', 0.785], ['za', 0.803], ['ng', 0.821], ['eu', 0.839]] },
    { id: 'hedge', a: 0.865, b: 0.925 }, { id: 'arrival', a: 0.945, b: 1.001 },
  ];
  const K = [
    [0, 16, -42, 2.05, 0.1, 0], [0.06, 14, -30, 1.95, 0.1, 0],
    // mod:overnight camera (the overnight tab may tune these two rows only)
    [0.07, 15, -30, 2.05, 0.13, 0], [0.125, 19, -22, 2.5, 0.13, 0],
    // /mod:overnight camera
    [0.135, 10, -10, 1.95, -0.16, 0], [0.215, 12, 38, 1.95, -0.16, 0],
    [0.245, 30, -110, 2.7, 0.04, 0], [0.272, 50, -158, 2.45, 0.08, 0],
    [0.42, 44, -150, 2.5, 0.08, 0], [0.5, 6, -24, 2.55, 0.08, 0],
    [0.522, 30.5, -91, 0.9, 0.17, 0], [0.565, 30.5, -91, 0.85, 0.17, 0],
    [0.578, -22, -50, 1.0, 0.17, 0], [0.605, -22, -50, 0.95, 0.17, 0],
    [0.618, -32.5, -61, 0.85, 0.17, 0], [0.655, -32.5, -61, 0.8, 0.17, 0],
    [0.665, 33, 116, 1.12, -0.15, 0], [0.715, 33, 116, 1.05, -0.15, 0],
    // mod:landed camera (the landed tab may tune these two rows only)
    [0.725, 2, -80, 2.6, 0.12, 0], [0.775, 4, -76, 2.6, 0.12, 0],
    // /mod:landed camera
    [0.785, 21, 77, 1.3, -0.15, 0], [0.799, 21, 77, 1.3, -0.15, 0],
    [0.806, -29, 26, 1.25, -0.15, 0], [0.817, -29, 26, 1.25, -0.15, 0],
    [0.824, 9, 8, 1.3, -0.15, 0], [0.835, 9, 8, 1.3, -0.15, 0],
    [0.842, 48.5, 6, 1.3, -0.15, 0], [0.855, 48.5, 6, 1.3, -0.15, 0],
    [0.865, 41.9, -87.6, 1.5, 0.17, 0], [0.925, 41.9, -87.6, 1.45, 0.17, 0],
    [0.95, 30, -38, 2.35, 0, -0.2], [1, 30, -26, 2.35, 0, -0.2],
  ];
  const smooth = t => t * t * (3 - 2 * t);
  const lngLerp = (a, b, t) => { const d = ((b - a + 540) % 360) - 180; return a + d * t; };
  function camAt(p) {
    let i = 0; while (i < K.length - 2 && p > K[i + 1][0]) i++;
    const A = K[i], B = K[i + 1], t = smooth(Math.min(1, Math.max(0, (p - A[0]) / (B[0] - A[0] || 1))));
    return { lat: A[1] + (B[1] - A[1]) * t, lng: lngLerp(A[2], B[2], t), alt: A[3] + (B[3] - A[3]) * t, sx: A[4] + (B[4] - A[4]) * t, sy: A[5] + (B[5] - A[5]) * t };
  }
  // ── reading: one scroll moves the world AND reads the card ─────────────────
  // The authored timeline is v in [0, 1] (WPS, K). The page scroll y maps onto it piecewise: every stop whose card
  // holds more than one screen gets extra scroll in proportion to what is hidden, and while the reader is in that
  // stretch the card's own offset follows the page. Cards never scroll on their own (no nested scroll trap), so a
  // wheel anywhere moves the page, and a card is read to its last line before the world moves on.
  let maxScroll = 1, narrow = false, BASE_LEN = 1, SEGS = [], KNOTS = [[0, 0], [1, 1]];
  const HOLD_IN = 0.3, HOLD_OUT = 0.35; // share of a stop's own length the card rests at its top, then at its end
  // Each reading segment: a stop, or one sub-panel of a stop (origins, ring), with its overflow in px.
  function segments() {
    const out = [];
    for (const w of WPS) {
      if (w.silent) continue;
      const el = document.getElementById(w.id); if (!el) continue;
      // The arrival window runs past 1 so it stays on at the very end; the map itself ends at 1.
      if (w.subs) w.subs.forEach(([k, at], i) => out.push({ id: w.id, sub: k, el, a: at, b: Math.min(1, i + 1 < w.subs.length ? w.subs[i + 1][1] : w.b), over: 0 }));
      else out.push({ id: w.id, el, a: w.a, b: Math.min(1, w.b), over: 0 });
    }
    return out;
  }
  // How far a card's content runs past its box. A sub-panel is measured in a clone with only that sub shown, so the
  // live card never flickers; the clone carries the card's ids for the instant it exists, so id-scoped styles apply.
  function overflowOf(seg) {
    const el = seg.el;
    if (!seg.sub) return Math.max(0, el.scrollHeight - el.clientHeight);
    const c = el.cloneNode(true);
    c.classList.add('wp--measure'); c.style.width = `${el.getBoundingClientRect().width}px`;
    c.querySelectorAll('.sub').forEach(x => x.classList.toggle('is-on', x.dataset.sub === seg.sub));
    el.after(c);
    const o = Math.max(0, c.scrollHeight - c.clientHeight);
    c.remove();
    return o;
  }
  function buildKnots() {
    const k = [[0, 0]]; let v = 0, y = 0;
    for (const s of SEGS.slice().sort((a, b) => a.a - b.a)) {
      y += (s.a - v) * BASE_LEN; v = s.a; s.y0 = y;
      y += (s.b - s.a) * BASE_LEN + s.over; v = s.b; s.y1 = y;
      k.push([s.a, s.y0], [s.b, s.y1]);
    }
    y += (1 - v) * BASE_LEN; k.push([1, y]);
    KNOTS = k;
  }
  const vOf = y => { for (let i = 1; i < KNOTS.length; i++) { const [v0, y0] = KNOTS[i - 1], [v1, y1] = KNOTS[i]; if (y <= y1) return y1 > y0 ? v0 + ((y - y0) / (y1 - y0)) * (v1 - v0) : v1; } return 1; };
  const yOf = v => { for (let i = 1; i < KNOTS.length; i++) { const [v0, y0] = KNOTS[i - 1], [v1, y1] = KNOTS[i]; if (v <= v1) return v1 > v0 ? y0 + ((v - v0) / (v1 - v0)) * (y1 - y0) : y0; } return KNOTS.at(-1)[1]; };
  // Where the card of segment s rests at page offset y: its top for the first stretch, its end for the last.
  function readAt(s, y) {
    if (!s.over) return 0;
    const own = (s.b - s.a) * BASE_LEN, h1 = HOLD_IN * own, h2 = HOLD_OUT * own;
    const t = (y - s.y0 - h1) / Math.max(1, s.y1 - s.y0 - h1 - h2);
    return s.over * Math.min(1, Math.max(0, t));
  }
  // The page offset at which segment s shows its content from `off` px down.
  const yForRead = (s, off) => { const own = (s.b - s.a) * BASE_LEN, h1 = HOLD_IN * own, h2 = HOLD_OUT * own; return s.y0 + h1 + (Math.min(s.over, Math.max(0, off)) / (s.over || 1)) * (s.y1 - s.y0 - h1 - h2); };
  const segAt = y => SEGS.find(s => y >= s.y0 && y <= s.y1) || null;
  // Re-measure every card and rebuild the map, keeping the reader where they are on the timeline.
  let mapped = false, mapSized = '', jumping = null; // jumping: the stop a smooth jump is heading for (goStop)
  function measure() {
    narrow = innerWidth <= 860;
    const vNow = mapped ? vOf(Math.min(maxScroll, Math.max(0, scrollY))) : null;
    if (!SEGS.length) SEGS = segments();
    // A collapsed phone sheet keeps the last map: its tiny box is not a reading height. A card that grew remaps at
    // once (its last line must stay reachable); one that shrank by a few px (the tide's readout redrawing as the
    // weeks move) keeps the old map, so the page never shifts under the reader.
    const spacer = $('#spacer'), lead = Math.round(spacer.getBoundingClientRect().top + scrollY);
    const sized = `${innerWidth}x${innerHeight}+${lead}`;
    if (!document.body.classList.contains('sheet-min')) {
      const next = SEGS.map(s => Math.round(overflowOf(s)));
      const moved = next.some((o, i) => o > SEGS[i].over || SEGS[i].over - o > 12);
      if (moved || mapSized !== sized || !mapped) SEGS.forEach((s, i) => { s.over = next[i]; });
      else if (mapped) return;
    }
    mapSized = sized;
    const reading = SEGS.reduce((a, s) => a + s.over, 0);
    // The authored travel is eleven screens (the old 1200vh spacer less one); reading is added on top.
    spacer.style.height = `${Math.ceil(11 * innerHeight + reading + innerHeight - lead)}px`;
    maxScroll = Math.max(1, document.documentElement.scrollHeight - innerHeight);
    BASE_LEN = Math.max(1, maxScroll - reading);
    buildKnots(); mapped = true;
    if (jumping) { goStop(jumping); return; }
    if (vNow !== null) { const y = yOf(vNow); if (Math.abs(y - scrollY) > 2) scrollTo({ top: y, behavior: 'auto' }); }
  }
  let remeasureT = 0;
  const remeasure = () => { clearTimeout(remeasureT); remeasureT = setTimeout(measure, 120); };
  const progress = () => vOf(Math.min(maxScroll, Math.max(0, scrollY)));
  // The card on screen follows the page; a fade and "More below" mark an edge with more to come.
  const moreCue = Object.assign(document.createElement('button'), { type: 'button', className: 'more-cue', textContent: 'More below', tabIndex: -1 });
  moreCue.setAttribute('aria-hidden', 'true');
  document.body.append(moreCue);
  moreCue.addEventListener('click', () => { const s = segAt(scrollY); if (s) scrollTo({ top: yForRead(s, s.el.scrollTop + s.el.clientHeight * 0.7), behavior: RM ? 'auto' : 'smooth' }); });
  function readCard() {
    const el = roomIso ? null : $('.wp.is-on');
    const s = el ? segAt(scrollY) : null;
    if (el && s && s.el === el && !document.body.classList.contains('sheet-min')) {
      const off = Math.round(readAt(s, scrollY));
      if (Math.abs(el.scrollTop - off) >= 1) el.scrollTop = off;
    } else if (el && document.body.classList.contains('sheet-min') && el.scrollTop) el.scrollTop = 0;
    const more = !!el && !document.body.classList.contains('sheet-min') && el.scrollHeight - el.clientHeight - el.scrollTop > 6;
    if (more) {
      const r = el.getBoundingClientRect();
      Object.assign(moreCue.style, { left: `${r.left + el.clientLeft}px`, width: `${el.clientWidth}px`, top: `${r.top + el.clientTop + el.clientHeight - 40}px` });
    }
    if (moreCue.classList.contains('is-on') !== more) moreCue.classList.toggle('is-on', more);
  }
  // A keyboard reader who tabs into a card's hidden part brings the page (and so the card) to it.
  document.getElementById('copy').addEventListener('focusin', e => {
    const card = e.target.closest('.wp'); if (!card) return;
    const s = SEGS.find(x => x.el === card && scrollY >= x.y0 - 1 && scrollY <= x.y1 + 1); if (!s || !s.over) return;
    const top = e.target.getBoundingClientRect().top - card.getBoundingClientRect().top + card.scrollTop;
    const off = card.scrollTop;
    if (top < off + 24 || top > off + card.clientHeight - 48) scrollTo({ top: yForRead(s, top - card.clientHeight / 3), behavior: 'auto' });
  });
  let cur = null, curWp = null, curSub = {};

  function setWaypoint(p) {
    const wp = WPS.find(w => p >= w.a && p < w.b) || WPS[WPS.length - 1];
    if (wp.id !== curWp) {
      curWp = wp.id; document.body.dataset.wp = wp.id; emit('wp', wp.id);
      // Only the stop on screen is reachable by keyboard: hidden stops are inert.
      $$('.wp').forEach(s => { const on = s.dataset.wp === wp.id && !roomIso; s.classList.toggle('is-on', on); s.inert = !on; });
      syncStopUrl(wp.id);
      const order = WPS.filter(w => !w.silent).map(w => w.id);
      const at = order.indexOf(wp.id);
      $$('#route a').forEach(a => { const k = order.indexOf(a.dataset.go); a.classList.toggle('is-on', k === at); a.classList.toggle('is-past', at >= 0 && k < at); a.toggleAttribute('aria-current', k === at); });
      const tide = $('#tide'); const on = wp.id === 'flow' && !roomIso;
      if (on) { tide.hidden = false; requestAnimationFrame(() => tide.classList.add('is-on')); } else { tide.classList.remove('is-on'); setTimeout(() => { if (curWp !== 'flow') tide.hidden = true; }, 420); }
      if (wp.id !== 'flow') userTide = false;
      else if (tideOnArrival) { tideOnArrival = false; pickWeek(lastRealWeek()); }
      refreshArcs(); centerChip();
    }
    if (wp.subs) {
      let s = wp.subs[0][0]; for (const [k, at] of wp.subs) if (p >= at) s = k;
      if (curSub[wp.id] !== s) { curSub[wp.id] = s; $$(`#${wp.id} .sub`).forEach(e => e.classList.toggle('is-on', e.dataset.sub === s)); }
    }
    if (wp.id === 'flow' && !userTide) {
      const t = Math.min(1, Math.max(0, (p - 0.29) / (0.45 - 0.29)));
      let i = Math.round(t * (weeks.length - 1)); while (i > 0 && weeks[i].gap) i--;
      if (i !== wIdx) { wIdx = i; renderTide(); refreshArcs(); }
    }
  }
  function refreshArcs() {
    if (!G) return;
    if (roomIso) { G.arcsData(arcsFor(lastRealWeek()).filter(a => inRoom(a.to) || (roomIso === 'US' && a.src === 'us') || (roomIso === 'BR' && a.src === 'br'))); return; }
    const show = ['flow', 'origins', 'china', 'landed'].includes(curWp);
    G.arcsData(show ? arcsFor(curWp === 'flow' ? wIdx : lastRealWeek()) : []);
  }
  // On a phone the route is a bar of chips: the stop on screen is always the chip in view.
  function centerChip() {
    if (!narrow) return;
    const ol = $('#route'), a = $('#route a.is-on'); if (!ol || !a) return;
    const li = a.parentElement, left = li.offsetLeft - (ol.clientWidth - li.offsetWidth) / 2;
    ol.scrollTo({ left: Math.max(0, left), behavior: RM ? 'auto' : 'smooth' });
  }

  // ── the globe fits the space it has ───────────────────────────────────────
  // The camera rows (K) are composed for a full viewport. Where less is free (the site chrome above the world at
  // load, a phone's sheet below), the globe keeps the same composition, scaled to the free band and centred in it.
  const worldFront = document.getElementById('world-front');
  let sheetTop = null, routeH = '';
  function band() {
    const H = innerHeight, W = innerWidth;
    const top = worldFront ? Math.max(0, worldFront.getBoundingClientRect().top) : 0;
    if (!narrow) return { f: Math.max(0.35, (H - top) / H), cy: top / 2 };
    const mast = $('.mast').getBoundingClientRect(), route = $('.route').getBoundingClientRect();
    const rh = `${Math.round(route.height)}px`;
    if (routeH !== rh) { routeH = rh; document.documentElement.style.setProperty('--route-h', rh); }
    let bottom = route.top;
    if (roomIso) bottom = $('#room').getBoundingClientRect().top;
    else {
      const card = $('.wp.is-on');
      if (card) sheetTop = card.getBoundingClientRect().top;
      if (sheetTop !== null) bottom = Math.min(bottom, sheetTop);
      const tide = $('#tide');
      if (curWp === 'flow' && !tide.hidden) bottom = Math.min(bottom, tide.getBoundingClientRect().top);
    }
    const t = Math.max(top, mast.bottom), h = Math.max(120, bottom - t);
    return { f: Math.min(1, Math.min(h * 1.15, W * 1.28) / H), cy: (t + h / 2) - H / 2 };
  }
  function fitAlt(alt, f) {
    if (f >= 0.999) return alt;
    const t = f * Math.tan(Math.asin(1 / (1 + alt)));
    return Math.max(0.05, 1 / Math.sin(Math.atan(t)) - 1);
  }
  // Countries too large for a close room view take the wider one; a region always does.
  const WIDE_ROOMS = new Set(['RU', 'CA', 'US', 'CN', 'BR', 'AU']);
  function frame() {
    const p = progress();
    setWaypoint(p);
    const b = band();
    // A phone's tide sits on the sheet's top edge, never over the globe's top.
    if (narrow && sheetTop !== null) document.documentElement.style.setProperty('--sheet-gap', `${Math.round(innerHeight - sheetTop)}px`);
    let target;
    if (roomIso) {
      const c = country(roomIso);
      target = { lat: c.lat, lng: c.lon, alt: WIDE_ROOMS.has(roomIso) || isRegion(roomIso) ? 1.45 : 1.05, sx: narrow ? 0 : -0.2, sy: 0 };
    } else { target = camAt(p); if (narrow) { target.sx = 0; target.sy = 0; } }
    target.alt = fitAlt(target.alt, b.f);
    target.sy = target.sy * b.f + b.cy / innerHeight;
    if (!cur) cur = { ...target };
    const k = RM ? 1 : 0.075;
    cur.lat += (target.lat - cur.lat) * k; cur.lng = lngLerp(cur.lng, target.lng, k); cur.alt += (target.alt - cur.alt) * k;
    cur.sx += (target.sx - cur.sx) * k; cur.sy += (target.sy - cur.sy) * k;
    if (!userOrbit) G.pointOfView({ lat: cur.lat, lng: cur.lng, altitude: cur.alt }, 0);
    $('#stage').style.transform = `translate3d(${(cur.sx * innerWidth).toFixed(1)}px, ${(cur.sy * innerHeight).toFixed(1)}px, 0)`;
    checkDrawn();
    readCard();
    requestAnimationFrame(frame);
  }
  addEventListener('scroll', () => { if (userOrbit) { const pov = G.pointOfView(); cur.lat = pov.lat; cur.lng = pov.lng; cur.alt = pov.altitude; userOrbit = false; } }, { passive: true });

  // ── the week tide (signature move) ────────────────────────────────────────
  function buildTide() {
    const bars = $('#tide-bars'), max = Math.max(...weeks.filter(w => !w.gap).map(w => w.total));
    bars.innerHTML = weeks.map((w, i) => w.gap
      ? `<button class="is-gap" tabindex="-1" title="No inspections file for week ending ${dShort(w.w)}"><span class="tb-gap"></span></button>`
      : `<button data-i="${i}" tabindex="-1" title="Week ending ${dShort(w.w)}: ${f0(w.total / 1000)} kt"><span class="tb-other" style="height:${(100 * (w.total - w.cn) / max).toFixed(1)}%"></span><span class="tb-cn" style="height:${(100 * w.cn / max).toFixed(1)}%"></span></button>`).join('');
    bars.addEventListener('click', e => { const b = e.target.closest('button[data-i]'); if (b) pickWeek(+b.dataset.i); });
    let drag = false;
    bars.addEventListener('pointerdown', e => { drag = true; bars.setPointerCapture(e.pointerId); dragTo(e); });
    bars.addEventListener('pointermove', e => { if (drag) dragTo(e); });
    bars.addEventListener('pointerup', () => { drag = false; });
    function dragTo(e) { const r = bars.getBoundingClientRect(); let i = Math.round(((e.clientX - r.left) / r.width) * (weeks.length - 1)); i = Math.max(0, Math.min(weeks.length - 1, i)); while (i > 0 && weeks[i].gap) i--; pickWeek(i); }
    const range = $('#tide-range'); range.max = weeks.length - 1;
    range.addEventListener('input', () => { let i = +range.value; if (weeks[i].gap) i = Math.max(0, i - 1); pickWeek(i); });
  }
  // A gap week is drawn as an empty dashed bar; the tide says what it means, once.
  function tideNote() {
    const gaps = weeks.filter(w => w.gap), el = $('#tide-note'); if (!el) return;
    el.hidden = !gaps.length;
    el.innerHTML = gaps.length ? `<span class="tb-key" aria-hidden="true"></span> No US inspections report on file for the week${gaps.length > 1 ? 's' : ''} ending ${gaps.map(w => dShort(w.w)).join(', ')}: left blank, not zero.` : '';
  }
  function pickWeek(i) { userTide = true; wIdx = i; renderTide(); refreshArcs(); }
  function renderTide() {
    const w = weeks[wIdx]; if (!w || w.gap) return;
    $('#tide-range').value = wIdx;
    $$('#tide-bars button').forEach(b => b.classList.toggle('is-on', +b.dataset.i === wIdx));
    const rows = [...weekRows[w.w]].reduce((m, r) => (m[r.to] = (m[r.to] || 0) + r.mt, m), {});
    const top = Object.entries(rows).sort((a, b) => b[1] - a[1]).slice(0, 4);
    const bm = brMonthFor(w.w);
    const brRows = bm ? brByMonth[bm.m] : [], brTot = brRows.reduce((a, r) => a + r.mt, 0), brCn = brRows.filter(r => r.to === 'CN').reduce((a, r) => a + r.mt, 0);
    $('#tide-label').textContent = `US inspections, week ending ${dLong(w.w)}`;
    $('#tide-read').innerHTML = `
      <div><div class="k">US soybeans inspected</div><div class="big">${f0(w.total / 1000)}<span class="unit">kt</span></div></div>
      <div><div class="k">of which China</div><div class="big">${w.total ? Math.round(100 * w.cn / w.total) : 0}<span class="unit">%</span></div></div>
      <div style="grid-column:1/-1"><ul class="bars">${top.map(([iso, t]) => `<li><span>${esc(country(iso).name)}</span><span class="bar"><i style="width:${(100 * t / top[0][1]).toFixed(1)}%"></i></span><span class="v">${f0(t / 1000)} kt</span></li>`).join('')}</ul></div>
      <div style="grid-column:1/-1" class="fine">${bm ? `Brazil, ${monthName(bm.m)}${bm.exact ? '' : ' (latest month published)'}: <span class="num">${fx(brTot / 1e6, 2)}</span> Mt soybeans, China <span class="num">${brTot ? Math.round(100 * brCn / brTot) : 0}</span>%.` : 'Brazil: no month published for this week.'}</div>`;
  }

  // ── panels ────────────────────────────────────────────────────────────────
  // The masthead is the one edition stamp. Mods read MW.edition rather than their own export time.
  let EDITION = null;
  function fillStamp() {
    const gen = new Date(D.generated_at);
    const sess = D.markets.cbot.blocks.price.data?.headline?.as_of;
    EDITION = Object.freeze({ date: d10(D.generated_at), session: d10(sess), label: `Edition of ${DOW[gen.getUTCDay()]} ${dLong(D.generated_at)}` });
    $('#stamp').textContent = `${EDITION.label} · prices from the ${dShort(sess)} session · daily, not live`;
  }
  // The headline's 1-day move on ONE named contract (app.block_builders.price_block via app/contract_roll.py, #701/#737): never the
  // continuous front's two prints across a roll. Withheld: the reason, as exported.
  function cbotChange() {
    const sm = block('cbot', 'price')?.data?.headline?.session_move; if (!sm) return null;
    if (!ok(sm.usd_chg)) return sm.reason ? { why: sm.reason } : null;
    return { chg: sm.usd_chg, prev: sm.prior_as_of, contract: sm.contract };
  }
  // "Jan 2027 beans / Jan 2027 products" (every leg on one month) reads "Jan 2027 contracts"; the meaning is kept.
  const periodShort = l => { const m = String(l || '').match(/^([A-Z][a-z]{2} \d{4}) beans \/ \1 products$/); return m ? `${m[1]} contracts` : String(l || ''); };
  function fillOrbit() {
    const h = block('cbot', 'price').data.headline, ch = cbotChange();
    const cr = block('cbot', 'crush'), crRow = D.crush_board.data.rows.find(r => r.market_slug === 'cbot');
    const lw = weeks[lastRealWeek()];
    $('#orbit-trio').innerHTML = `
      <div><dt>CBOT soybeans</dt><dd><span class="big">${f1(h.usd_mt)}</span><span class="unit">USD/MT</span><br>${ch?.why ? `<span class="fine">1-day move n/a: ${tidy(ch.why)}</span>` : ch ? `${signed(ch.chg)} <span class="fine">vs ${dShort(ch.prev)}${ch.contract ? `, ${esc(ch.contract)}` : ''}</span>` : ''}</dd></div>
      <div><dt>Board crush</dt><dd><span class="big">${crRow && ok(crRow.margin_usd_mt) ? f1(crRow.margin_usd_mt) : 'n/a'}</span><span class="unit">USD/MT</span><br><span class="fine">${esc(periodShort(cr?.data?.period_label))}</span></dd></div>
      <div><dt>US beans inspected</dt><dd><span class="big">${f0(lw.total / 1000)}</span><span class="unit">kt</span><br><span class="fine">week to ${dShort(lw.w)}</span></dd></div>`;
    $('#orbit-fine').innerHTML = `${chip(block('cbot', 'price').kind_label)} Delayed board closes and public assessments. Nothing here is a settlement or an executable quote.`;
  }
  function fillPrices() {
    const rows = Object.entries(D.markets).map(([slug, m]) => {
      const pb = m.blocks.price, h = pb.data?.headline;
      return { slug, m, pb, h, v: h?.usd_mt };
    }).sort((a, b) => (ok(a.v) ? a.v : 1e9) - (ok(b.v) ? b.v : 1e9));
    // Soybean rows are ranked against each other; another crop's row sits below them, named, and is never in that ranking.
    const soy = rows.filter(r => cropOf(r.h) === 'soybeans'), other = rows.filter(r => cropOf(r.h) !== 'soybeans');
    const row = ({ slug, m, pb, h }, cls = '') => {
      if (pb.state !== 'ok' || !h) return `<tr class="${cls}"><td class="l-v">${esc(m.name)}</td><td class="r l-w" colspan="4">${withheldLine(pb)}</td></tr>`;
      const crop = cropOf(h);
      const hq = h.has_home_quote && h.home_unit !== 'USD/MT' ? home(h.home_value, h.home_unit) : '<span class="fine">USD quote</span>';
      const pg = marketPage(slug), name = `<b>${esc(m.name)}${crop === 'soybeans' ? '' : ` · ${crop}`}</b>`;
      return `<tr class="${cls}"><td class="l-v">${pg ? `<a class="l-go" href="${esc(pg.href)}" title="${esc(pg.name)} market page">${name}</a>` : name}<br><span class="fine">${esc(h.key)}</span>${ctrTag(slug, h.key)}</td><td class="r l-u">${usd(h.usd_mt)}</td><td class="l-h">${hq}</td><td class="l-k">${chip(pb.kind_label)}</td><td class="l-d">${dShort(h.as_of)} ${age(h.age_days)}</td></tr>`;
    };
    $('#ladder tbody').innerHTML = soy.map(r => row(r)).join('') + other.map((r, i) => row(r, i ? 'l-other' : 'l-other l-first')).join('');
    // India's spot is a real price far above the world's: say why once, in one line.
    const notes = [];
    if (soy.some(r => r.slug === 'india' && r.pb.state === 'ok')) notes.push('India trades far above world prices: a non-GMO, import-protected market.');
    if (other.length) notes.push(`${other.map(r => r.m.name).join(', ')} prices ${[...new Set(other.map(r => cropOf(r.h)))].join(' and ')}, not soybeans.`);
    $('#ladder-note').innerHTML = notes.map(esc).join(' ');
  }
  const river = r => `<dt>${esc(r.gauge)}</dt><dd><span class="num">${fx(r.stage)}</span><span class="unit">${esc(r.unit)}</span> ${ok(r.change_7d) ? `(${signed(r.change_7d, '')} in 7 days)` : ''} ${r.low_water_breach ? chip('below low-water mark', 'chip--bad') : r.low_water_outlook_breach ? chip('forecast below low water', 'chip--warn') : ''} <span class="fine">${dShort(r.as_of)}</span></dd>`;
  const offSeason = (wb, rg) => /^out of season/i.test((wb?.data?.regions || []).find(r => r.region === rg)?.season_note || '');
  const alerts = wb => (wb?.data?.alerts || []).filter(a => !(/^dry_(spell|day)$/.test(a.rule) && offSeason(wb, a.region))).slice(0, 2).map(a => `<span class="alert">${esc(a.region)}: ${tidy(a.text)} <span class="fine">(${dShort(a.as_of)}, ${esc(a.basis)})</span></span>`).join('');
  function priceFacts(slug) {
    const pb = block(slug, 'price'); if (pb.state !== 'ok') return withheldLine(pb);
    return `<dl class="facts">${pb.data.legs.map(l => `<dt>${esc(l.key)}${ctrTag(slug, l.key)}</dt><dd>${usd(l.usd_mt)}${l.has_home_quote && l.home_unit !== 'USD/MT' ? ` <span class="fine">${homeNum(l.home_value, l.home_unit)} ${esc(l.home_unit)}</span>` : ''} <span class="fine nw">${dShort(l.as_of)}</span>${l.withheld_note ? `<span class="reason">${tidy(l.withheld_note)}</span>` : ''}</dd>`).join('')}</dl>${pb.data.legs.map(l => contractOf(slug, l.key)).filter(r => r?.status === 'unmatched').map(r => `<span class="reason">Contract n/a: ${tidy(r.reason)}.</span>`).join('')}<p>${chip(pb.kind_label)} <span class="fine">${esc(pb.data.venue)}</span></p>`;
  }
  // Crush margins: the yields a margin is struck on are always named.
  const near = (a, b) => ok(a) && Math.abs(a - b) < 1e-6;
  const yieldsLabel = y => !y ? '' : near(y.oil, 11 / 60) && near(y.meal, 44 / 60) ? 'on CBOT yields (11 lb oil, 44 lb meal per bushel)' : `on yields of ${f1(100 * y.oil)}% oil, ${f1(100 * y.meal)}% meal`;
  // A margin built from decreed FOB prices is not itself "administered": say where its legs come from.
  const crushKind = k => (k === 'administered minimum' ? 'from official FOB prices' : k);
  // Plant-yield second reading, from the SAME legs (one session, one contract month) and the block's own same-day rate.
  const PLANT_YIELDS = { dalian: { oil: 0.185, meal: 0.785, name: 'Chinese plant yields' } };
  function plantYieldLine(slug, cr) {
    const py = PLANT_YIELDS[slug], L = cr?.data?.legs; if (!py || !L || cr.state !== 'ok') return '';
    const cur = cr.data.home_currency;
    const legs = [L.bean, L.oil, L.meal];
    if (!legs.every(l => l && ok(l.home_value) && ok(l.usd_mt) && l.usd_mt > 0)) return `<span class="reason">n/a on ${py.name}: a leg has no home or USD value</span>`;
    const rate = L.bean.home_value / L.bean.usd_mt;
    // All three legs must carry the same rate (one session's FX); otherwise nothing is converted.
    if (!legs.every(l => Math.abs(l.home_value / l.usd_mt / rate - 1) < 1e-6)) return `<span class="reason">n/a on ${py.name}: the legs carry different exchange rates</span>`;
    const mHome = py.meal * L.meal.home_value + py.oil * L.oil.home_value - L.bean.home_value;
    return `<p>${signed(mHome, `${esc(cur)}/MT`, 0)} <span class="fine">·</span> ${signed(mHome / rate, 'USD/MT')} <span class="fine">on ${py.name} (${f1(100 * py.oil)}% oil, ${f1(100 * py.meal)}% meal), same contracts, gross before processing costs</span></p>`;
  }
  function crushHtml(slug, cr, { head = true, place = false } = {}) {
    if (cr.state !== 'ok') return withheldLine(cr);
    const x = cr.data, note = tidy(x.contract_note || x.period_label || x.loading_note || '');
    const homeTxt = ok(x.margin_home) && x.home_currency ? `${f0(x.margin_home)} ${esc(x.home_currency)}/MT · ` : '';
    return `${head ? `<h3>${place ? esc(place) : 'Crush'} <span class="chip">${esc(crushKind(cr.kind_label))}</span></h3>` : ''}<p>${signed(x.margin_usd_mt, 'USD/MT')} <span class="fine">${homeTxt}${yieldsLabel(x.yields)}</span><br><span class="fine">${note}${x.as_of && !note.includes(dShort(x.as_of)) ? ` · ${dShort(x.as_of)}` : ''}</span></p>${plantYieldLine(slug, cr)}`;
  }
  function basisLine(slug) {
    const b = block(slug, 'basis'); if (!b || b.state !== 'ok') return b ? withheldLine(b) : '';
    const x = b.data;
    return `<p><b>${esc(x.label)}</b>: ${signed(x.basis_usd_mt, 'USD/MT')} ${x.direction ? `<span class="fine">${esc(x.direction)}</span>` : ''}<br><span class="fine">local ${f1(x.local_usd_mt)} (${esc(x.local_kind_label)}) against board ${f1(x.board_usd_mt)}${x.board_contract ? ' ' + esc(x.board_contract) : ''}${x.loading ? ', ' + esc(x.loading) : ''}, ${dShort(x.as_of)}</span>${x.caveat ? `<span class="reason">${tidy(x.caveat)}</span>` : ''}</p>`;
  }
  // Layer 38 (ANEC, #707): soybeans by Brazilian port, the shipped week and the
  // line-up after it. Read from block 07's port_flows envelope; "scheduled
  // (line-up)" is never called shipments, and a blank cell is not drawn as 0.
  function brPortsHtml() {
    const p = block('brazil', 'supply_demand')?.data?.port_flows;
    if (!p) return '';
    const src = `<p class="fine">${esc(p.data?.attribution || '')}</p>`;
    if (p.state !== 'ok') return `<h3>Soybeans by port <span class="chip">weekly</span></h3><p>${withheldLine(p)}</p>${src}`;
    const x = p.data, i = b => x.columns.findIndex(c => c.commodity === 'Soybeans' && c.basis === b);
    const sh = i('shipped'), sc = i('scheduled');
    const win = b => x.windows.find(w => w.basis === b);
    const bars = (col, cls) => {
      if (col < 0) return '';
      const rows = x.rows.filter(r => ok(r.cells[col])).sort((a, b) => b.cells[col] - a.cells[col]).slice(0, 5);
      if (!rows.length) return ''; // no port printed this column: nothing drawn, no 0 kt
      const w = win(x.columns[col].basis), top = rows[0].cells[col] || 1;
      return `<p class="fine">${esc(w.label)}, ${esc(w.span)}: <b>${f0(x.totals[col] / 1000)} kt</b></p>
      <ul class="bars">${rows.map(r => `<li><span>${esc(r.port)}</span><span class="bar"><i class="${cls}" style="width:${(100 * r.cells[col] / top).toFixed(1)}%"></i></span><span class="v">${f0(r.cells[col] / 1000)} kt</span></li>`).join('')}</ul>`;
    };
    return `<h3>Soybeans by port <span class="chip">weekly · ANEC ${esc(x.report)}</span></h3>${bars(sh, 'bean')}${bars(sc, '')}${src}`;
  }
  function fillOrigins() {
    const ports = D.flows.us_ports, lastW = ports.length ? ports[ports.length - 1].w : null;
    const pw = ports.filter(r => r.w === lastW && r.mt > 0).sort((a, b) => b.mt - a.mt).slice(0, 5);
    const ves = D.flows.vessels.filter(v => v.port_region === 'US Gulf')[0];
    const usRivers = block('cbot', 'weather')?.data?.rivers || [];
    $('#sub-us').innerHTML = `<p class="sub__place">US Gulf · New Orleans</p>
      ${basisLine('cbot')}
      <h3>Inspected by port area <span class="chip">week to ${dShort(lastW)}</span></h3>
      <ul class="bars">${pw.map(r => `<li><span>${esc(r.port_area)}</span><span class="bar"><i style="width:${(100 * r.mt / pw[0].mt).toFixed(1)}%"></i></span><span class="v">${f0(r.mt / 1000)} kt</span></li>`).join('')}</ul>
      ${ves ? `<h3>Gulf vessels <span class="chip">week to ${dShort(ves.week_ending)}</span></h3><dl class="facts"><dt>In port</dt><dd class="num">${f0(ves.in_port)}</dd><dt>Loaded, last 7 days</dt><dd class="num">${ok(ves.loaded_7day) ? f0(ves.loaded_7day) : 'n/a'}</dd><dt>Due in 10 days</dt><dd class="num">${ok(ves.due_10day) ? f0(ves.due_10day) : 'n/a'}</dd></dl><p class="fine">Counts from the USDA Grain Transportation Report. No ship names or positions.</p>` : ''}
      <h3>River</h3><dl class="facts">${usRivers.map(river).join('')}</dl>${alerts(block('cbot', 'weather'))}`;

    const bm = D.flows.br_latest_month, st = D.flows.br_states_latest.filter(r => r.product === 'Soybeans').slice(0, 5);
    const brRows = (brByMonth[brMonths[brMonths.length - 1]] || []).slice().sort((a, b) => b.mt - a.mt), brTot = brRows.reduce((a, r) => a + r.mt, 0);
    const brIdx = block('brazil', 'price')?.data?.legs?.find(l => /Paranagu/.test(l.key)), brBid = block('brazil', 'basis');
    const twoPng = brIdx && ok(brIdx.usd_mt) && brBid?.state === 'ok' && /Paranagu/.test(brBid.data.label || '') && ok(brBid.data.local_usd_mt)
      ? `<p class="fine">Two Paranaguá figures: the ESALQ/B3 index (${f1(brIdx.usd_mt)}), CEPEA's port price, and the port bid on truck (${f1(brBid.data.local_usd_mt)}).</p>` : '';
    $('#sub-br').innerHTML = `<p class="sub__place">Brazil · Paranaguá</p>${priceFacts('brazil')}${basisLine('brazil')}${twoPng}
      <h3>Soybean exports <span class="chip">${monthName(bm)}</span></h3><p><span class="big">${fx(brTot / 1e6, 2)}</span><span class="unit">Mt</span> <span class="fine">customs, all states</span></p>
      <ul class="bars">${brRows.slice(0, 4).map(r => `<li><span>${esc(country(r.to).name)}</span><span class="bar"><i class="bean" style="width:${(100 * r.mt / brRows[0].mt).toFixed(1)}%"></i></span><span class="v">${f0(r.mt / 1000)} kt</span></li>`).join('')}</ul>
      <p class="fine">Shipped from: ${st.map(s => `${esc(s.state)} ${f0(s.mt / 1000)} kt`).join(', ')}.</p>
      ${brPortsHtml()}`;

    const arCrush = block('argentina', 'crush'), arRiv = block('argentina', 'weather')?.data?.rivers || [];
    $('#sub-ar').innerHTML = `<p class="sub__place">Argentina · Up-River Rosario</p>${priceFacts('argentina')}
      ${crushHtml('argentina', arCrush)}
      <h3>River</h3><dl class="facts">${arRiv.map(river).join('')}</dl>`;
  }
  function fillChina() {
    const cr = block('dalian', 'crush'), lw = weeks[lastRealWeek()];
    const toCN = (weekRows[lw.w] || []).filter(r => r.to === 'CN').reduce((a, r) => a + r.mt, 0);
    const bmLast = brMonths[brMonths.length - 1], brCN = (brByMonth[bmLast] || []).filter(r => r.to === 'CN').reduce((a, r) => a + r.mt, 0);
    const sales = D.flows.us_sales.find(s => s.iso === 'CN' && s.commodity === 'Soybeans');
    $('#china-body').innerHTML = `<p class="sub__place">Dalian Commodity Exchange</p>${priceFacts('dalian')}
      ${crushHtml('dalian', cr, { place: 'Dalian crush' })}
      <h3>Arriving</h3><dl class="facts">
        <dt>From the US, week to ${dShort(lw.w)}</dt><dd>${kt(toCN)} <span class="fine">inspected</span></dd>
        <dt>From Brazil, ${monthName(bmLast)}</dt><dd>${kt(brCN)} <span class="fine">customs exports</span></dd>
        ${sales ? `<dt>US sales still to ship</dt><dd>${kt(sales.outstanding_sales)} <span class="fine">outstanding, ${dShort(D.flows.us_sales_week)}</span></dd>` : ''}
      </dl>${(window.MW_MODS || []).some(x => x.name === 'chinaimport') ? '' : `<p class="fine">No China customs or port price is ingested: the arrival side is seen from the sellers' records.</p>`}`;
  }
  function ringCard(id, slug, extra = '') {
    const m = D.markets[slug];
    const room = regionOf(m.iso) && country(regionOf(m.iso)) ? regionOf(m.iso) : m.iso, link = pageLink(slug);
    $(`#sub-${id}`).innerHTML = `<p class="sub__place">${esc(m.name)}</p>${priceFacts(slug)}${basisLine(slug)}${extra}${alerts(block(slug, 'weather'))}<p class="sub__go"><button class="linkish" data-room="${esc(room)}" type="button">Open ${esc(country(room).name)}</button>${link ? ` <span class="fine">·</span> ${link}` : ''}</p>`;
  }
  function fillRing() {
    ringCard('in', 'india');
    const sd = block('south_africa', 'supply_demand');
    ringCard('za', 'south_africa', sd?.state === 'ok' ? sdLines(sd) : '');
    ringCard('ng', 'nigeria');
    // basisLine already prints a withheld basis with its reason (E2 m15: it showed twice).
    ringCard('eu', 'europe');
  }
  function sdLines(sd) { const x = sd.data; return `<h3>Supply and demand <span class="chip">MY ${esc(x.marketing_year)}</span></h3><dl class="facts">${(x.lines || []).map(l => `<dt>${esc(l.attribute)}</dt><dd><span class="num">${f0(l.value)}</span><span class="unit">${esc(unitLabel(l.unit))}</span> ${ok(l.yoy_pct) ? `<span class="fine">${l.yoy_pct > 0 ? '+' : ''}${f1(l.yoy_pct)}% y/y</span>` : ''}</dd>`).join('')}</dl><p class="fine">${tidy(x.cadence_note || '')}</p>`; }
  function curveSvg(rows) {
    const seen = new Set(), pts = rows.filter(r => !seen.has(r.ticker) && seen.add(r.ticker));
    if (pts.length < 2) return '';
    const W = 400, H = 120, P = 26, vs = pts.map(r => r.close), lo = Math.min(...vs), hi = Math.max(...vs), span = hi - lo || 1;
    const X = i => P + (i * (W - 2 * P)) / (pts.length - 1), Y = v => H - 22 - ((v - lo) / span) * (H - 44);
    const path = pts.map((r, i) => `${i ? 'L' : 'M'}${X(i).toFixed(1)},${Y(r.close).toFixed(1)}`).join('');
    return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="CBOT soybean curve, cents per bushel, ${esc(pts[0].label)} to ${esc(pts[pts.length - 1].label)}" style="width:100%;height:auto;display:block">
      <path d="${path}" fill="none" stroke="#2D6A4F" stroke-width="2"/>
      ${pts.map((r, i) => `<circle cx="${X(i).toFixed(1)}" cy="${Y(r.close).toFixed(1)}" r="2.6" fill="#2D6A4F"><title>${esc(r.label)}: ${f1(r.close)} ¢/bu</title></circle>`).join('')}
      <text x="${P}" y="${H - 6}" font-size="10" fill="#5D6660" font-family="Inter">${esc(pts[0].label)}</text>
      <text x="${W - P}" y="${H - 6}" font-size="10" fill="#5D6660" text-anchor="end" font-family="Inter">${esc(pts[pts.length - 1].label)}</text>
      <text x="${P}" y="12" font-size="10" fill="#5D6660" font-family="IBM Plex Mono">${f0(hi)}</text><text x="${P}" y="${H - 24}" font-size="10" fill="#5D6660" font-family="IBM Plex Mono" dy="-2">${f0(lo)}</text>
    </svg>`;
  }
  function spark(vals) {
    const W = 120, H = 28, lo = Math.min(0, ...vals), hi = Math.max(0, ...vals), span = hi - lo || 1;
    const X = i => (i * W) / (vals.length - 1 || 1), Y = v => H - 2 - ((v - lo) / span) * (H - 4);
    return `<svg viewBox="0 0 ${W} ${H}" width="${W}" height="${H}" aria-hidden="true" style="vertical-align:middle"><line x1="0" x2="${W}" y1="${Y(0)}" y2="${Y(0)}" stroke="#D8DCD8"/><path d="${vals.map((v, i) => `${i ? 'L' : 'M'}${X(i).toFixed(1)},${Y(v).toFixed(1)}`).join('')}" fill="none" stroke="#2D6A4F" stroke-width="1.5"/></svg>`;
  }
  function fillHedge() {
    const curve = D.hedge.curve.filter(r => r.commodity === 'Soybeans');
    const cot = ['Soybeans', 'Soybean Meal', 'Soybean Oil'].map(c => ({ c, rows: D.hedge.cot.filter(r => r.commodity === c) }));
    $('#hedge-body').innerHTML = `
      <h3>Soybean curve <span class="chip">board · delayed close</span> <span class="chip">${dShort(curve[0]?.observation_date)}</span></h3>
      ${curveSvg(curve)}<p class="fine">Named CBOT contracts in the venue's own unit, cents per bushel. Delayed close via Yahoo, not a settlement.</p>
      <h3>Is crushing paying</h3>
      <table><tbody>${D.crush_board.data.rows.map(r => `<tr><td>${esc(r.market_name)}</td><td class="r">${r.state === 'ok' ? signed(r.margin_usd_mt, 'USD/MT') : '<span class="withheld"><b>n/a</b></span>'}</td><td>${r.state === 'ok' ? chip(crushKind(r.kind_label)) + ' <span class="fine nw">' + dShort(r.as_of) + '</span>' : `<span class="fine">${tidy(r.reason)}</span>`}</td></tr>`).join('')}</tbody></table>
      ${(() => { const ys = D.crush_board.data.rows.filter(r => r.state === 'ok').map(r => yieldsLabel(block(r.market_slug, 'crush')?.data?.yields)); return ys.length && ys.every(y => y && y === ys[0]) ? `<p class="fine">All ${ys[0]}.</p>` : ''; })()}
      <h3>Where the funds sit <span class="chip">CFTC, ${dShort(cot[0].rows.at(-1)?.d)}</span></h3>
      <table><tbody>${cot.map(({ c, rows }) => { const last = rows.at(-1), prev = rows.at(-2); return last ? `<tr><td>${esc(c)}</td><td class="r"><span class="num">${f0(last.noncommercial_net)}</span><span class="unit">net</span></td><td>${prev ? signed(last.noncommercial_net - prev.noncommercial_net, 'w/w') : ''}</td><td>${spark(rows.map(r => r.noncommercial_net))}</td></tr>` : ''; }).join('')}</tbody></table>
      <p class="fine">Non-commercial net futures positions, contracts, last 26 weeks. ${esc(D.hedge.notes.cot)}.</p>`;
  }
  // Layer health. With the bundle's layer_health (cluster D's exporter field), the globe states the Morning Scan
  // masthead's own grading of the same rows, so the two pages cannot disagree. Without it, the raw run record,
  // and a layer with no stored date says so rather than a bare n/a. A layer that is not plainly on schedule gets a
  // tone (failed red, warn amber) and a full-width row, so its age is read, not truncated.
  const OFF_SCHEDULE_TONE = { old: 's-failed', partial: 's-warn', 'not-run': 's-failed', disabled: 's-warn' };
  function fillTrust() {
    const lh = D.layer_health;
    if (lh) {
      if (!Array.isArray(lh.items) || !lh.summary) throw new Error('world.json layer_health lacks items or summary');
      const named = list => list.map(i => `${esc(layerName(i.name))} <span class="fine">(${esc(i.age)})</span>`).join(', ');
      $('#trust-line').innerHTML = `${esc(lh.summary)}${lh.late?.length ? `. <b class="down">Late:</b> ${named(lh.late)}` : ', none late'}${lh.partial?.length ? `. <b>Partial:</b> ${named(lh.partial)}` : ''}. The Morning Scan's own grading, read ${dShort(lh.read_at)}.`;
      $('#trust').innerHTML = lh.items.map(i => `<li${OFF_SCHEDULE_TONE[i.status] ? ' class="is-off"' : ''} title="${esc(layerName(i.name))} · ${esc(i.source || '')}${i.cadence ? ' · ' + esc(i.cadence) : ''}: ${esc(i.age)}"><span>${esc(layerName(i.name))}</span><span class="${OFF_SCHEDULE_TONE[i.status] || 's-success'}">${esc(i.age)}</span></li>`).join('');
      return;
    }
    const fr = D.freshness, bad = fr.filter(r => r.status === 'failed');
    const seen = r => r.observed_at ? dShort(r.observed_at) : 'no date stored';
    $('#trust-line').innerHTML = `${fr.length} public layers. ${bad.length ? `<b class="down">${bad.length} failed on the last run:</b> ${bad.map(r => esc(layerName(r.layer_name))).join(', ')}.` : 'None failed on the last run.'} Run record from the deploy run of ${dShort(fr.map(r => r.last_attempt).sort().at(-1))}; the Morning Scan grades how late each one is.`;
    $('#trust').innerHTML = fr.map(r => `<li title="${esc(layerName(r.layer_name))}: ${esc(String(r.status).replace(/_/g, ' '))}, data date ${seen(r)}"><span>${esc(layerName(r.layer_name))}</span><span class="s-${esc(r.status)}">${r.status === 'success' ? seen(r) : esc(String(r.status).replace(/_/g, ' '))}</span></li>`).join('');
  }
  function fillArrival() {
    fillTrust();
    const un = Object.entries(D.flows.unmapped).filter(([, t]) => t > 0).sort((a, b) => b[1] - a[1]);
    if (un.length) { const tot = un.reduce((a, [, t]) => a + t, 0); $('#trust').insertAdjacentHTML('afterend', `<p class="fine" title="${esc(un.map(([n, t]) => `${n} ${f1(t / 1000)} kt`).join(', '))}">Left out of the lines and the totals: ${un.length} small destinations with no country shape at this scale, ${f1(tot / 1000)} kt in all (largest: ${esc(un[0][0])}, ${f1(un[0][1] / 1000)} kt).</p>`); }
    // Every market's room first (a region's market opens the region), then the large buyers no market covers.
    const quick = [...new Set([...Object.values(D.markets).map(m => (regionOf(m.iso) && country(regionOf(m.iso)) ? regionOf(m.iso) : m.iso)), 'PY', 'EG', 'MX', 'ID'])].filter(i => country(i));
    $('#quick-countries').innerHTML = quick.map(i => `<button type="button" data-room="${i}">${esc(country(i).name)}</button>`).join('');
    const names = placesAll().map(([iso, c]) => [iso, c.name]).sort((a, b) => a[1].localeCompare(b[1]));
    // The finder's suggestion list is built the first time a finder takes focus (M17: 130 options nobody sees
    // until then). A datalist offers nothing before its input is focused, so no reader can tell the difference.
    const fillList = () => { const dl = $('#country-list'); if (dl && !dl.childElementCount) dl.innerHTML = names.map(([, n]) => `<option value="${esc(n)}"></option>`).join(''); };
    $$('[data-finder]').forEach(f => {
      const input = f.querySelector('input');
      input.addEventListener('focus', fillList, { once: true });
      f.noValidate = true; // a refused entry never blocks the next one
      input.addEventListener('input', () => input.setCustomValidity(''));
      f.addEventListener('submit', e => {
        e.preventDefault(); input.setCustomValidity('');
        const r = findCountry(input.value);
        if (r.iso) { input.value = ''; finderSay(''); openRoom(r.iso); return; }
        input.setCustomValidity(r.many ? `Did you mean ${r.many.map(i => country(i).name).join(', ')}?` : 'No country by that name');
        input.reportValidity();
      });
    });
  }
  // ── country finder: codes first, then names and common names, then forgiving matches ──
  const ISO3 = Object.fromEntries('AE:ARE AL:ALB AO:AGO AR:ARG AT:AUT AU:AUS AZ:AZE BB:BRB BD:BGD BE:BEL BG:BGR BH:BHR BO:BOL BR:BRA BS:BHS BZ:BLZ CA:CAN CG:COG CH:CHE CI:CIV CL:CHL CM:CMR CN:CHN CO:COL CR:CRI CU:CUB CY:CYP CZ:CZE DE:DEU DK:DNK DO:DOM DZ:DZA EC:ECU EE:EST EG:EGY ES:ESP ET:ETH FI:FIN FR:FRA GB:GBR GD:GRD GE:GEO GH:GHA GM:GMB GR:GRC GT:GTM GY:GUY HK:HKG HN:HND HR:HRV HT:HTI HU:HUN ID:IDN IE:IRL IL:ISR IN:IND IQ:IRQ IR:IRN IS:ISL IT:ITA JM:JAM JO:JOR JP:JPN KE:KEN KH:KHM KR:KOR KW:KWT KZ:KAZ LA:LAO LB:LBN LK:LKA LR:LBR LT:LTU LU:LUX LV:LVA LY:LBY MA:MAR ME:MNE MM:MMR MT:MLT MW:MWI MX:MEX MY:MYS MZ:MOZ NG:NGA NI:NIC NL:NLD NO:NOR NP:NPL NZ:NZL OM:OMN PA:PAN PE:PER PH:PHL PK:PAK PL:POL PT:PRT PY:PRY QA:QAT RO:ROU RS:SRB RU:RUS SA:SAU SD:SDN SE:SWE SG:SGP SI:SVN SK:SVK SL:SLE SN:SEN SR:SUR SV:SLV SY:SYR TH:THA TN:TUN TR:TUR TT:TTO TW:TWN TZ:TZA UA:UKR UG:UGA US:USA UY:URY UZ:UZB VE:VEN VN:VNM YE:YEM ZA:ZAF ZM:ZMB ZW:ZWE'.split(' ').map(p => p.split(':').reverse()));
  const ALIAS = {
    uk: 'GB', britain: 'GB', 'great britain': 'GB', england: 'GB', scotland: 'GB', wales: 'GB', 'northern ireland': 'GB',
    usa: 'US', america: 'US', 'united states of america': 'US', 'the states': 'US', korea: 'KR', 'republic of korea': 'KR',
    holland: 'NL', 'the netherlands': 'NL', brasil: 'BR', deutschland: 'DE', espana: 'ES', 'ivory coast': 'CI', 'cote divoire': 'CI',
    'czech republic': 'CZ', uae: 'AE', emirates: 'AE', turkiye: 'TR', burma: 'MM', 'russian federation': 'RU', 'viet nam': 'VN',
    prc: 'CN', 'mainland china': 'CN', eu: 'EU', europe: 'EU', 'the eu': 'EU', 'europe eu': 'EU', 'dominican republic': 'DO', trinidad: 'TT', persia: 'IR', ksa: 'SA', 'south africa rsa': 'ZA', rsa: 'ZA',
  };
  const norm = s => String(s ?? '').normalize('NFD').replace(/[\u0300-\u036f]/g, '').toLowerCase().replace(/[.'\u2019]/g, '').replace(/[^a-z0-9]+/g, ' ').trim();
  // Optimal string alignment distance (a swapped pair of letters counts once), capped for speed.
  function editDist(a, b, cap = 3) {
    if (Math.abs(a.length - b.length) > cap) return cap + 1;
    const d = Array.from({ length: a.length + 1 }, (_, i) => [i, ...Array(b.length).fill(0)]);
    for (let j = 1; j <= b.length; j++) d[0][j] = j;
    for (let i = 1; i <= a.length; i++) for (let j = 1; j <= b.length; j++) {
      d[i][j] = Math.min(d[i - 1][j] + 1, d[i][j - 1] + 1, d[i - 1][j - 1] + (a[i - 1] === b[j - 1] ? 0 : 1));
      if (i > 1 && j > 1 && a[i - 1] === b[j - 2] && a[i - 2] === b[j - 1]) d[i][j] = Math.min(d[i][j], d[i - 2][j - 2] + 1);
    }
    return d[a.length][b.length];
  }
  function findCountry(raw) {
    const v = norm(raw); if (!v) return {};
    const up = v.toUpperCase().replace(/ /g, '');
    if (up.length === 2 && country(up)) return { iso: up };
    if (up.length === 3 && ISO3[up] && country(ISO3[up])) return { iso: ISO3[up] };
    const terms = [...placesAll().map(([iso, c]) => [norm(c.name), iso]), ...Object.entries(ALIAS).filter(([, iso]) => country(iso))];
    const exact = terms.find(([t]) => t === v || t === v.replace(/^the /, ''));
    if (exact) return { iso: exact[1] };
    const uniq = hits => [...new Set(hits.map(([, iso]) => iso))];
    // Prefix of the whole name, or (3+ letters) of any word in it.
    const pre = uniq(terms.filter(([t]) => t.startsWith(v) || (v.length >= 3 && t.split(' ').some(w => w.startsWith(v)))));
    if (pre.length === 1) return { iso: pre[0] };
    if (pre.length > 1) return { many: pre.slice(0, 4) };
    // Typos: names of 5+ letters within two edits; a tie is ambiguous, never a guess.
    if (v.length >= 5) {
      const scored = terms.filter(([t]) => t.length >= 5).map(([t, iso]) => [editDist(v, t), iso]).filter(([d]) => d <= 2);
      if (scored.length) { const best = Math.min(...scored.map(([d]) => d)); const top = [...new Set(scored.filter(([d]) => d === best).map(([, iso]) => iso))]; return top.length === 1 ? { iso: top[0] } : { many: top.slice(0, 4) }; }
    }
    return {};
  }

  // ── country room ──────────────────────────────────────────────────────────
  // The room's way through to the site: its market page (hosted only) and, for a region, its members.
  function roomHead(iso, c, slug, m) {
    const shared = m && D.markets[slug].iso !== iso;
    const venue = m ? `${esc(m.venue)}${shared ? ` · ${esc(country(regionOf(iso) || iso)?.name || '')} benchmark` : ''}` : 'No price venue ingested for this country';
    const link = m ? pageLink(slug, `${m.name} market page`) : '';
    return `<h2 id="room-title">${esc(c.name)}</h2><p class="room__venue">${venue}</p>${link ? `<p class="room__go">${link}</p>` : ''}`;
  }
  // 05 Currency. The level reads as the market quotes it, home currency per USD. The move is signed in a stated
  // convention, never bare: the exporter's home-per-USD move when the bundle carries one (cluster D's currency
  // fields: home_per_usd_chg_N_pct, home_move_N, chg_N_withheld), else the block's own chg_N_pct, which
  // app/block_builders.py currency_block computes on usd_per_home (USD per one unit of home currency). The sign is
  // never coloured: + means weaker in one convention and stronger in the other, and neither is good news by itself.
  function fxMove(d, n = 5) {
    const cur = esc(d.home_currency || '');
    const withheld = d[`chg_${n}_withheld`];
    const pct = v => `<span class="num">${v > 0 ? '+' : ''}${fx(v, 1)}</span><span class="unit">%</span>`;
    if (`home_per_usd_chg_${n}_pct` in d) {
      const v = d[`home_per_usd_chg_${n}_pct`];
      if (!ok(v)) return withheld ? `<br><span class="reason">${n}-session move n/a: ${tidy(withheld)}</span>` : '';
      const word = d[`home_move_${n}`] || (v === 0 ? 'unchanged' : `${cur} ${v > 0 ? 'weaker' : 'stronger'} against USD`);
      return `<br>${pct(v)} <span class="fine">${cur} per USD over ${n} sessions · ${esc(word)}</span>`;
    }
    const v = d[`chg_${n}_pct`];
    if (!ok(v)) return withheld ? `<br><span class="reason">${n}-session move n/a: ${tidy(withheld)}</span>` : '';
    // USD per home up = one unit of home currency buys more dollars = the home currency is stronger.
    const word = v === 0 ? 'unchanged' : `${cur} ${v > 0 ? 'stronger' : 'weaker'} against USD`;
    return `<br>${pct(v)} <span class="fine">USD per ${cur} over ${n} sessions · ${word}</span>`;
  }
  function currencyLine(cur) {
    const d = cur.data, c = esc(d.home_currency || '');
    return `<p><span class="num">${fx(d.home_per_usd, 4)}</span><span class="unit">${d.quote ? esc(d.quote) : `${c} per USD`}</span> ${d.rate_kind ? chip(d.rate_kind) + ' ' : ''}<span class="fine">${dShort(d.as_of)}</span>${fxMove(d)}</p>`;
  }
  // A weather pin outside its market's own ground is an origin supplying the room: Mato Grosso in the China room is
  // Brazil's crop (E2 M12), Alto Paraná in the Argentina room is Paraguay's, crushed in Rosario. Where a pin sits is
  // read from the data, never from a list of countries: its point (world.json regions, config.GROWING_REGIONS) on
  // the globe's own country shapes. The market's ground is its home country and, for a region's market, every
  // member (France, Germany and Romania all price the Europe room). A point no shape holds is not labelled.
  const inRing = (ring, x, y) => {
    let inside = false;
    for (let i = 0, j = ring.length - 1; i < ring.length; j = i++) {
      const [xi, yi] = ring[i], [xj, yj] = ring[j];
      if ((yi > y) !== (yj > y) && x < ((xj - xi) * (y - yi)) / (yj - yi) + xi) inside = !inside;
    }
    return inside;
  };
  const inPoly = (rings, x, y) => inRing(rings[0], x, y) && !rings.slice(1).some(h => inRing(h, x, y));
  const inShape = (g, x, y) => (g?.type === 'Polygon' ? inPoly(g.coordinates, x, y) : g?.type === 'MultiPolygon' ? g.coordinates.some(r => inPoly(r, x, y)) : false);
  const isoAt = (lat, lng) => features.find(f => f.properties.iso && inShape(f.geometry, lng, lat))?.properties.iso || null;
  function marketGround(slug) {
    const home = D.markets[slug]?.iso, reg = home && regionOf(home);
    return new Set([home, ...(reg ? REGIONS[reg].members : [])].filter(Boolean));
  }
  function originOutside(r, slug) {
    const pt = D.regions?.[r.region];
    if (!pt || !Number.isFinite(pt.lat) || !Number.isFinite(pt.lon)) return null;
    const at = isoAt(pt.lat, pt.lon);
    return at && !marketGround(slug).has(at) ? at : null;
  }
  // The room's storm line is the cyclones mod's Cyclone check section (this market's own ports only); the global
  // weather.storms.clear_line named New Orleans in the Brazil room, so it is not repeated here (E2 M12).
  function roomHtml(iso) {
    const c = country(iso), slug = marketFor(iso), m = slug && D.markets[slug];
    const members = isRegion(iso) ? [...REGIONS[iso].members].filter(i => country(i)) : null;
    const ps = members ? [] : D.players[iso] || [];
    const parts = [roomHead(iso, c, slug, m)];
    if (m) {
      parts.push(`<section><h3>Prices ${chip(m.blocks.price.kind_label)}</h3>${priceFacts(slug)}${basisLine(slug)}</section>`);
      const cr = m.blocks.crush;
      parts.push(`<section><h3>Crush ${cr.state === 'ok' ? chip(crushKind(cr.kind_label)) : ''}</h3>${crushHtml(slug, cr, { head: false })}</section>`);
      const cur = m.blocks.currency;
      if (cur.state === 'ok') parts.push(`<section><h3>Currency</h3>${currencyLine(cur)}</section>`);
    }
    parts.push(members ? regionFlowSection(iso, members) : flowSection(iso));
    if (m) {
      const wb = m.blocks.weather;
      if (wb.state === 'ok') parts.push(`<section><h3>Weather and rivers</h3><dl class="facts">${(wb.data.regions || []).map(r => `<dt>${esc(r.region)}${originOutside(r, slug) ? ` <span class="fine">origin supplying ${esc(c.name)}</span>` : ''}</dt><dd>${ok(r.temp_max) ? `<span class="num">${f1(r.temp_max)}</span>°C max` : ''} ${ok(r.precip_7d_mm) ? `· <span class="num">${f1(r.precip_7d_mm)}</span> mm in 7 days` : ''} <span class="fine">${dShort(r.as_of)}${r.season_note ? ', ' + tidy(r.season_note) : ''}</span></dd>`).join('')}${(wb.data.rivers || []).map(river).join('')}</dl>${alerts(wb)}</section>`);
      const sd = m.blocks.supply_demand; if (sd.state === 'ok' && (!sd.data.country || D.markets[slug].iso === iso)) parts.push(`<section>${sdLines(sd)}</section>`);
    }
    if (members) {
      const withP = members.map(i => [i, (D.players[i] || []).length]).filter(([, n]) => n).sort((a, b) => b[1] - a[1]);
      parts.push(`<section><h3>Members <span class="chip">${members.length}</span></h3><p class="fine">Players, flows and weather are held per country. Open one:</p><p class="chips">${members.map(i => [i, country(i).name]).sort((a, b) => a[1].localeCompare(b[1])).map(([i, n]) => `<button type="button" data-room="${i}">${esc(n)}${withP.find(([j]) => j === i) ? ` <span class="fine">${withP.find(([j]) => j === i)[1]} players</span>` : ''}</button>`).join('')}</p></section>`);
    } else parts.push(`<section><h3>Players <span class="chip">${ps.length}</span></h3>${ps.length ? `<ul class="players">${ps.slice().sort((a, b) => (a.tier || 2) - (b.tier || 2)).map(p => `<li><div class="pn">${tidy(p.name)} ${p.tier === 1 ? chip('major', 'chip--ok') : ''}</div><div class="pr">${esc([p.side, (p.roles || []).join(', ')].filter(Boolean).join(' · '))}${p.products?.length ? ' · ' + esc(p.products.join(', ')) : ''}</div>${p.footprint || p.ownership ? `<details><summary>Footprint</summary>${tidy(p.footprint || '')}${p.ownership ? `<br>${tidy(p.ownership)}` : ''}${p.website ? `<br><a href="${esc(p.website)}" target="_blank" rel="noopener">${esc(p.website.replace(/^https?:\/\//, ''))}</a>` : ''}</details>` : ''}</li>`).join('')}</ul><p class="fine">${(window.MW_MODS || []).some(x => x.name === 'facilities') ? 'Pinned to the country. Plants and terminals with a cited location are under Footprint on the map.' : 'Pinned to the country only. Plant and terminal locations are not geocoded.'}</p>` : '<p class="fine">No players recorded for this country.</p>'}</section>`);
    if (m) { const absent = Object.entries(m.blocks).filter(([id, b]) => b.state !== 'ok' && !(id === 'news' && (window.MW_MODS || []).some(x => x.name === 'news'))); if (absent.length) parts.push(`<section><h3>Not held here</h3>${absent.map(([id, b]) => `<span class="reason"><b>${esc(id.replace('_', ' '))}</b>: ${tidy(b.reason)}</span>`).join('')}</section>`); }
    return parts.join('');
  }
  // A region's flows: the members' rows summed (US weekly inspections, Brazil monthly customs), same periods.
  function regionFlowSection(code, members) {
    const set = new Set(members), lw = weeks[lastRealWeek()], rows = weekRows[lw.w] || [], bmLast = brMonths[brMonths.length - 1], br = brByMonth[bmLast] || [];
    const fromUS = rows.filter(r => set.has(r.to)).reduce((a, r) => a + r.mt, 0);
    const last4 = weeks.filter(w => !w.gap).slice(-4).reduce((a, w) => a + (weekRows[w.w] || []).filter(r => set.has(r.to)).reduce((b, r) => b + r.mt, 0), 0);
    const fromBR = br.filter(r => set.has(r.to)).reduce((a, r) => a + r.mt, 0);
    return `<section><h3>Coming in</h3><dl class="facts">
      <dt>US, week to ${dShort(lw.w)}</dt><dd>${kt(fromUS)}</dd><dt>US, last 4 weeks</dt><dd>${kt(last4)}</dd>
      <dt>Brazil, ${monthName(bmLast)}</dt><dd>${kt(fromBR)} <span class="fine">soybeans</span></dd></dl>
      <p class="fine">Summed over the ${members.length} members with a country shape. US inspections and Brazil customs exports only: two sellers' books, not ${esc(country(code).name)} imports.</p></section>`;
  }
  function flowSection(iso) {
    const lw = weeks[lastRealWeek()], rows = weekRows[lw.w] || [], bmLast = brMonths[brMonths.length - 1], br = brByMonth[bmLast] || [];
    const bars = (list, cls = '') => `<ul class="bars">${list.map(([n, t], _, a) => `<li><span>${esc(n)}</span><span class="bar"><i class="${cls}" style="width:${(100 * t / a[0][1]).toFixed(1)}%"></i></span><span class="v">${f0(t / 1000)} kt</span></li>`).join('')}</ul>`;
    const sum = (arr, key) => Object.entries(arr.reduce((m, r) => (m[r[key]] = (m[r[key]] || 0) + r.mt, m), {})).sort((a, b) => b[1] - a[1]);
    if (iso === 'US') return `<section><h3>Going out <span class="chip">week to ${dShort(lw.w)}</span></h3>${bars(sum(rows, 'to').slice(0, 8).map(([k, t]) => [country(k).name, t]))}<p class="fine">${esc(D.flows.notes.us_weekly)}.</p></section>`;
    if (iso === 'BR') return `<section><h3>Going out <span class="chip">${monthName(bmLast)}</span></h3>${bars(sum(br, 'to').slice(0, 8).map(([k, t]) => [country(k).name, t]), 'bean')}<p class="fine">${esc(D.flows.notes.br_monthly)}.</p></section>`;
    const fromUS = rows.filter(r => r.to === iso).reduce((a, r) => a + r.mt, 0);
    const last4 = weeks.filter(w => !w.gap).slice(-4).reduce((a, w) => a + (weekRows[w.w] || []).filter(r => r.to === iso).reduce((b, r) => b + r.mt, 0), 0);
    const fromBR = br.filter(r => r.to === iso).reduce((a, r) => a + r.mt, 0);
    const sales = D.flows.us_sales.filter(s => s.iso === iso);
    if (!fromUS && !last4 && !fromBR && !sales.length) return `<section><h3>Coming in</h3><p class="fine">No US inspections, US export sales or Brazil customs exports to ${esc(country(iso).name)} in the latest period. Absence of a record, not proof of no trade: these are two sellers' books only.</p></section>`;
    return `<section><h3>Coming in</h3><dl class="facts">
      <dt>US, week to ${dShort(lw.w)}</dt><dd>${kt(fromUS)}</dd><dt>US, last 4 weeks</dt><dd>${kt(last4)}</dd>
      <dt>Brazil, ${monthName(bmLast)}</dt><dd>${kt(fromBR)} <span class="fine">soybeans</span></dd></dl>
      ${sales.length ? `<table><thead><tr><th>US sales</th><th class="r">Shipped this MY</th><th class="r">Still to ship</th></tr></thead><tbody>${sales.map(s => `<tr><td>${esc(s.commodity)}</td><td class="r">${kt(s.accumulated_exports)}</td><td class="r">${kt(s.outstanding_sales)}</td></tr>`).join('')}</tbody></table><p class="fine">USDA export sales, week to ${dShort(D.flows.us_sales_week)}.</p>` : ''}</section>`;
  }
  // ── rooms and the URL ─────────────────────────────────────────────────────
  // Every stop has a hash (#flow, #hedge …) and every room one (#country=BR, any case), on load and on hashchange.
  // Opening a room pushes a history entry, so Back closes it; closing returns the URL to the stop's hash.
  let lastFocus = null, roomDepth = 0, urlStop = null, pendingBack = false, pendingTimer = 0;
  const STOP_IDS = new Set($$('[data-go]').map(a => a.dataset.go).filter(id => WPS.some(w => w.id === id)));
  // #country=<code or name>. A value that names no country (or several) is refused out loud, never left
  // standing under a room it does not name.
  const parseHash = () => {
    let h; try { h = decodeURIComponent(location.hash.replace(/^#/, '')); } catch { h = location.hash.replace(/^#/, ''); }
    const c = h.match(/^country=(.*)$/i);
    if (c) {
      const raw = c[1].trim(), up = raw.toUpperCase();
      if (/^[A-Z]{2}$/.test(up) && country(up)) return { room: up };
      const r = findCountry(raw);
      return r.iso ? { room: r.iso } : { bad: raw, many: r.many };
    }
    return STOP_IDS.has(h.toLowerCase()) ? { stop: h.toLowerCase() } : {};
  };
  // One status line under the masthead finder, for answers that have no input to hang on (a bad #country=).
  let finderMsgT = 0;
  function finderSay(text) {
    const el = $('#finder-msg'); if (!el) return;
    el.textContent = text; el.hidden = !text;
    clearTimeout(finderMsgT); if (text) finderMsgT = setTimeout(() => { el.hidden = true; el.textContent = ''; }, 8000);
  }
  const stopUrl = () => location.pathname + location.search + (urlStop && urlStop !== 'orbit' ? '#' + urlStop : '');
  // The URL follows the reader's stop (replaced, never pushed: scrolling adds no history).
  function syncStopUrl(id) {
    if (WPS.find(w => w.id === id)?.silent) return;
    urlStop = id;
    if (!roomIso && !pendingBack) history.replaceState(history.state, '', stopUrl());
  }
  function openRoom(iso, { fromUrl = false } = {}) {
    iso = String(iso || '').toUpperCase();
    if (!country(iso)) return;
    const wasOpen = !!roomIso;
    if (!wasOpen) lastFocus = document.activeElement;
    roomIso = iso; userOrbit = false;
    document.body.classList.add('room-open');
    const room = $('#room'); $('#room-body').innerHTML = roomHtml(iso); room.hidden = false; room.scrollTop = 0;
    requestAnimationFrame(() => room.classList.add('is-on'));
    room.focus({ preventScroll: true });
    $$('.wp').forEach(s => { s.classList.remove('is-on'); s.inert = true; });
    $('#tide').classList.remove('is-on');
    G.polygonCapColor(capColor).polygonAltitude(G.polygonAltitude());
    refreshArcs();
    const url = location.pathname + location.search + '#country=' + iso;
    if (fromUrl) history.replaceState(history.state, '', url);
    else if (location.hash !== '#country=' + iso) { roomDepth++; history.pushState({ mwRoom: iso, mwDepth: roomDepth }, '', url); }
    emit('room', iso);
  }
  // A mod's price section (data-place="price") belongs with the prices: right after core's Prices section,
  // or first in a room that has none. Mods only append; core places.
  new MutationObserver(() => {
    const body = $('#room-body'); if (!body) return;
    body.querySelectorAll(':scope > section[data-place="price"]:not([data-placed])').forEach(sec => {
      sec.dataset.placed = '1';
      const coreHead = body.querySelector(':scope > h2 + p.room__venue') || body.querySelector(':scope > h2');
      const prices = [...body.querySelectorAll(':scope > section')].find(x => /^prices/i.test(x.querySelector('h3')?.textContent || ''));
      const placedBefore = [...body.querySelectorAll(':scope > section[data-placed]')].filter(x => x !== sec).pop();
      const after = placedBefore || prices || coreHead;
      if (after) after.after(sec);
    });
  }).observe(document.getElementById('room-body'), { childList: true });
  function closeRoom({ fromUrl = false } = {}) {
    if (!roomIso) return;
    roomIso = null; document.body.classList.remove('room-open');
    // A closed room keeps no DOM (M17): every open builds its room afresh (roomHtml and the mods' 'room' handlers).
    const room = $('#room'); room.classList.remove('is-on'); setTimeout(() => { if (!roomIso) { room.hidden = true; $('#room-body').replaceChildren(); } }, 320);
    curWp = null; // force the waypoint to re-show
    G.polygonCapColor(capColor).polygonAltitude(G.polygonAltitude());
    if (!fromUrl) {
      if (roomDepth > 0) {
        // Step back over the entries this visit pushed, so Back after closing leaves the room for good.
        pendingBack = true; clearTimeout(pendingTimer); pendingTimer = setTimeout(() => { pendingBack = false; }, 1500);
        history.go(-roomDepth);
      } else history.replaceState(history.state, '', stopUrl());
    }
    roomDepth = 0;
    setWaypoint(progress()); // re-show the stop now, so the element that opened the room is focusable again
    const back = lastFocus && lastFocus.isConnected && lastFocus !== document.body && !lastFocus.closest('[inert], [hidden]') ? lastFocus : $('#finder-top');
    back?.focus?.({ preventScroll: true });
    emit('room', null);
  }
  // A jump in flight: a card that grows under it (a mod's file arriving on demand) remaps the page, and the remap's
  // instant scroll would cancel the smooth one short of its stop. measure() re-aims it; the reader's own wheel,
  // touch or key, the scroll ending, or (where 'scrollend' is not fired) 2.5 s, drops it.
  let jumpT = 0;
  const endJump = () => { jumping = null; clearTimeout(jumpT); };
  addEventListener('scrollend', endJump);
  for (const t of ['wheel', 'touchstart', 'keydown']) addEventListener(t, endJump, { passive: true });
  function goStop(id, smooth = !RM) {
    const wp = WPS.find(w => w.id === id); if (!wp) return;
    endJump();
    if (smooth) { jumping = id; jumpT = setTimeout(endJump, 2500); }
    // A stop jump lands where the card rests at its top. The flow stop shows its latest week: a card that fits lands
    // where the scroll reaches that week (0.455); one that overflows would be read to its end there, heading gone
    // (1024px, phones), so it lands at its top with the latest week pinned, as if the reader had picked it.
    const seg = SEGS.find(x => x.id === id && (!x.sub || x.sub === wp.subs?.[0]?.[0]));
    const fitsFlow = wp.id === 'flow' && !seg?.over;
    tideOnArrival = wp.id === 'flow' && !fitsFlow;
    if (tideOnArrival && curWp === 'flow') { tideOnArrival = false; pickWeek(lastRealWeek()); }
    const y = fitsFlow || !seg ? yOf(fitsFlow ? 0.455 : wp.a + 0.004) : seg.y0 + 2;
    scrollTo({ top: Math.min(maxScroll, y), behavior: smooth ? 'smooth' : 'auto' });
  }
  // Bring the page to whatever the URL names. Idempotent: popstate and hashchange may both fire for one step.
  function route({ initial = false } = {}) {
    const t = parseHash();
    if (pendingBack) {
      pendingBack = false; clearTimeout(pendingTimer);
      if (roomIso) closeRoom({ fromUrl: true });
      history.replaceState(history.state, '', stopUrl());
      return;
    }
    if (t.room) { finderSay(''); roomDepth = history.state?.mwDepth || 0; if (t.room !== roomIso) openRoom(t.room, { fromUrl: true }); return; }
    if ('bad' in t) {
      if (roomIso) { roomDepth = 0; closeRoom({ fromUrl: true }); }
      history.replaceState(history.state, '', stopUrl());
      finderSay(t.many ? `"${t.bad}" could be ${t.many.map(i => country(i).name).join(', ')}. Enter one.` : t.bad ? `No country called "${t.bad}". Enter a country.` : 'No country named in the link. Enter a country.');
      return;
    }
    const hadRoom = !!roomIso;
    if (hadRoom) { roomDepth = 0; closeRoom({ fromUrl: true }); }
    // A stop hash moves the reader unless it is where they already are (closing a room lands on the stop it opened from).
    if (t.stop && (initial || (!hadRoom && t.stop !== urlStop))) { urlStop = t.stop; goStop(t.stop, !initial && !RM); }
  }

  // ── wiring ────────────────────────────────────────────────────────────────
  function wire() {
    $('#room-close').addEventListener('click', () => closeRoom());
    addEventListener('keydown', e => { if (e.key === 'Escape' && roomIso) closeRoom(); });
    document.addEventListener('click', e => { const b = e.target.closest('[data-room]'); if (b) openRoom(b.dataset.room); });
    document.addEventListener('click', e => { const g = e.target.closest('button[data-go]'); if (g) document.querySelector(`#route a[data-go="${g.dataset.go}"]`)?.click(); });
    $$('#route a').forEach(a => a.addEventListener('click', e => {
      e.preventDefault(); closeRoom();
      goStop(a.dataset.go);
    }));
    $('.skip').addEventListener('click', e => { e.preventDefault(); closeRoom(); goStop('arrival', false); setTimeout(() => $('#finder-end').focus({ preventScroll: true }), 50); });
    if ('scrollRestoration' in history) history.scrollRestoration = 'manual';
    addEventListener('popstate', () => route());
    addEventListener('hashchange', () => route());
  }
  // ── mods: each owns mods/<name>.{js,css}, data/<name>.json and #mod-<name>. See mods/README.md ──
  const listeners = {};
  function emit(evt, arg) { for (const fn of listeners[evt] || []) { try { fn(arg); } catch (e) { console.error(`mod listener ${evt}:`, e); } } }
  // ── DOM on demand (QA M17) ────────────────────────────────────────────────
  // The stop cards and the rooms carry dozens of closed <details> (sources, legs, "more"): about half the page's
  // elements at load. A closed one's body is held as HTML text and parsed the moment it is first opened (the
  // summary's click, or any other open through 'toggle'), so the document carries what a reader can see. A closed
  // body has no height, so the reading map does not move. Only the body is parked: a listener a mod binds on the
  // <details> itself survives; one bound inside a parked body does not, so mods bind there by delegation
  // (mods/README.md), and a nested <details> re-measures through the capture 'toggle' listener on #copy.
  const PARKED = new WeakMap();
  const PARK_MIN = 6; // a body of fewer elements is not worth the round trip
  function park(root) {
    for (const d of root.querySelectorAll('details:not([open])')) {
      if (PARKED.has(d) || d.parentElement?.closest('details:not([open])')) continue; // an outer body carries it
      const sum = d.querySelector(':scope > summary');
      const body = [...d.childNodes].filter(n => n !== sum);
      const n = body.reduce((a, x) => a + (x.nodeType === 1 ? 1 + x.getElementsByTagName('*').length : 0), 0);
      if (n < PARK_MIN) continue;
      PARKED.set(d, body.map(x => (x.nodeType === 1 ? x.outerHTML : x.nodeType === 3 ? esc(x.data) : '')).join(''));
      for (const x of body) d.removeChild(x);
    }
  }
  function unpark(d) {
    const html = PARKED.get(d); if (html === undefined) return;
    PARKED.delete(d);
    d.insertAdjacentHTML('beforeend', html);
    park(d); // its own closed <details>, now in the document
  }
  const idle = window.requestIdleCallback ? fn => requestIdleCallback(fn, { timeout: 600 }) : fn => setTimeout(fn, 200);
  const parkQ = new Set();
  let parkPending = false;
  function parkSoon(root) {
    if (!root) return;
    parkQ.add(root);
    if (parkPending) return;
    parkPending = true;
    idle(() => { parkPending = false; for (const r of parkQ) if (r.isConnected) park(r); parkQ.clear(); });
  }
  // Before the browser opens it: the body is there on the first painted frame of the open state.
  document.addEventListener('click', e => { const s = e.target.closest?.('summary'); if (s && s.parentElement?.tagName === 'DETAILS' && !s.parentElement.open) unpark(s.parentElement); }, true);
  document.addEventListener('toggle', e => { if (e.target.tagName === 'DETAILS' && e.target.open) unpark(e.target); }, true);
  // Each exporter's state and reason for this edition; null where the page has none (the Mac build).
  const STATES = fetch(BASE + 'data/edition.json').then(r => (r.ok ? r.json() : null)).catch(() => null);
  function startMods() {
    window.MW = {
      G, D, WPS, REAL, RM, country, marketFor,
      // The folder the page's files are served from; a mod that fetches a URL itself prefixes it with this.
      base: BASE,
      // True on the site's front page (#world-front, app/templates/world.html.j2): no live feed runs beside
      // the page there, and its data-standalone files (the intraday strip) are not loaded. False standalone.
      hosted: !!document.getElementById('world-front'),
      h: { esc, tidy, dShort, dLong, monthName, f0, f1, fx, ok, usd, kt, chip, age, signed, withheldLine, DOW, home, homeNum, layerName, unitLabel, edition: () => EDITION, contract: contractOf },
      // The one edition stamp (the masthead's): { date, session, label }. Mods print this, never their own export time.
      edition: EDITION,
      get wp() { return curWp; }, get room() { return roomIso; }, get narrow() { return narrow; },
      on(evt, fn) { (listeners[evt] = listeners[evt] || []).push(fn); },
      openRoom, closeRoom, remeasure,
      // Mod globe markers on core's HTML layer: setHtml(modName, items) replaces that mod's items; [] clears them.
      globe: { setHtml: setModHtml },
      go(id) { document.querySelector(`#route a[data-go="${id}"]`)?.click(); },
      // The overnight mod may retune its own two camera rows (K[2], K[3]) only.
      setCamRow(i, row) { if (i !== 2 && i !== 3) throw new Error('setCamRow: only the overnight rows (2, 3)'); if (!Array.isArray(row) || row.length !== 6 || !row.every(Number.isFinite)) throw new Error('setCamRow: row must be 6 finite numbers'); K[i] = row; },
      // A mod that failed in this edition's build has no file: say the reason the build recorded
      // (data/edition.json, published beside the mods by app/world_page.py) without asking for the file,
      // so the page never logs a 404 for a failure it already knows about.
      async json(name) {
        const run = (await STATES)?.exporters?.[name];
        if (run?.state === 'failed') throw new Error(run.reason || 'it failed in this edition\u2019s build, no reason recorded');
        const r = await fetch(`${BASE}data/${name}.json`);
        if (r.ok) return r.json();
        throw new Error(`data/${name}.json ${r.status}`);
      },
    };
    for (const m of window.MW_MODS || []) {
      Promise.resolve().then(() => m.init(window.MW)).catch(err => {
        console.error(`mod ${m.name} failed:`, err);
        const el = document.getElementById('mod-' + m.name);
        if (el) el.innerHTML = `<p class="reason">n/a: this section failed to load (${esc(err.message)}).</p>`;
      });
    }
  }
  // The masthead's way out and the view switch. Hosted, the site links (Scan, the market pages) show once the site's
  // own nav has scrolled away (world.html.j2 sets html.chrome-gone); the view switch shows everywhere.
  function earthHref(style) {
    const u = new URL(location.href);
    if (style) u.searchParams.set('earth', style); else u.searchParams.delete('earth');
    return u.pathname + u.search + u.hash;
  }
  function fillSiteNav() {
    const nav = $('#mast-site'); if (!nav) return;
    const site = SITE ? `<a class="mast__link" data-site href="${esc(SITE.scan)}">Morning Scan</a><details class="mast__markets" data-site><summary>Markets</summary><ul>${SITE.pages.map(pg => `<li><a href="${esc(pg.href)}">${esc(pg.name)}</a></li>`).join('')}</ul></details>` : '';
    nav.innerHTML = `${site}<a class="mast__link mast__style" id="earth-style" href="${esc(earthHref(REAL ? 'drawn' : null))}">${REAL ? 'Drawn globe' : 'Real Earth'}</a>`;
    // The switch keeps the reader's place: the hash rides along whenever it is followed.
    $('#earth-style').addEventListener('click', e => { e.currentTarget.href = earthHref(REAL ? 'drawn' : null); });
    const md = nav.querySelector('.mast__markets');
    if (md) document.addEventListener('click', e => { if (md.open && !md.contains(e.target)) md.open = false; });
    nav.hidden = false;
  }
  // A phone's text sheet folds down to its heading, so the globe can be seen whole, and opens again.
  function wireSheet() {
    const b = Object.assign(document.createElement('button'), { type: 'button', className: 'sheet-handle' });
    const set = min => { document.body.classList.toggle('sheet-min', min); b.textContent = min ? 'Show text' : 'Hide text'; b.setAttribute('aria-expanded', String(!min)); };
    set(false);
    b.addEventListener('click', () => { set(!document.body.classList.contains('sheet-min')); sheetTop = null; if (!document.body.classList.contains('sheet-min')) remeasure(); });
    document.body.append(b);
    const place = () => {
      const card = narrow && !roomIso ? $('.wp.is-on') : null;
      b.classList.toggle('is-on', !!card);
      if (card) { const r = card.getBoundingClientRect(); b.style.top = `${Math.round(r.top) - 13}px`; }
      requestAnimationFrame(place);
    };
    requestAnimationFrame(place);
  }
  function boot(topo) {
    shape(); buildGlobe(topo); measure();
    fillStamp(); fillOrbit(); fillPrices(); fillOrigins(); fillChina(); fillRing(); fillHedge(); fillArrival();
    // Mod slots inside every origin/ring sub (us br ar in za ng eu): a mod appends its own <div class="mod-<name>-<sub>"> into #slot-<sub>.
    document.querySelectorAll('.sub[data-sub]').forEach(el => el.insertAdjacentHTML('beforeend', `<div class="mod-slot" id="slot-${el.dataset.sub}"></div>`));
    buildTide(); tideNote(); renderTide(); fillSiteNav(); wire(); wireSheet(); startMods();
    measure(); route({ initial: true });
    // Mods fill their slots after this; any change of a card's content re-measures the reading map.
    const own = n => n.nodeType === 1 && n.classList.contains('wp--measure');
    new MutationObserver(recs => { if (recs.some(r => ![...r.addedNodes, ...r.removedNodes].some(own))) { remeasure(); parkSoon($('#copy')); } })
      .observe($('#copy'), { childList: true, subtree: true, characterData: true });
    $('#copy').addEventListener('toggle', remeasure, true);
    new MutationObserver(() => { if (roomIso) parkSoon($('#room-body')); }).observe($('#room-body'), { childList: true, subtree: true });
    parkSoon($('#copy'));
    document.fonts?.ready?.then(remeasure);
    document.documentElement.dataset.ready = '1';
    requestAnimationFrame(frame);
  }
})();
