/* Mirror World mod: cyclones. Owned by the "cyclones" tab. Renders only into #mod-cyclones and its own
   globe layers (pathsData, pointsData, ringsData). Contract: mods/README.md.
   Data: data/cyclones.json, written by mods/export_cyclones.py from analysis/hazards.py through
   app/block_builders._read_place_hazards. Nothing here grades a port or measures a distance: every
   state, sentence and label is the repo's. Tracks are agency forecasts and say so. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'cyclones',
  async init(MW) {
    const el = document.getElementById('mod-cyclones');
    if (!el) return;
    const { esc, tidy, chip } = MW.h;
    const G = MW.G;
    const SHOW_AT = new Set(['flow', 'origins', 'china']);

    let C;
    try { C = await MW.json('cyclones'); } catch (err) {
      el.innerHTML = `<p class="mod-cyclones-line"><span class="withheld"><b>n/a</b></span> Cyclone check: ${esc(err.message)}.</p>`;
      return;
    }

    // ── the panel line ───────────────────────────────────────────────────
    const ok = s => s.layer_status === 'success' && s.checked_at && !(s.refresh && s.refresh.ok === false);
    const answered = C.sources.filter(ok), missing = C.sources.filter(s => !ok(s));
    const hoursOld = iso => iso ? (Date.now() - Date.parse(iso)) / 36e5 : null;
    const ageChip = iso => {
      const h = hoursOld(iso);
      if (h === null || h <= C.check_max_age_h) return '';
      return chip(h < 48 ? `check ${Math.floor(h)} h old` : `check ${Math.floor(h / 24)} days old`, 'chip--warn');
    };
    // One check time: the retrieval time stored by the layer (cyclone_source_status.checked_at), to
    // the second so it reads as the real fetch it is. Sources fetched within 15 min of each other
    // share the oldest time; further apart, each source gets its own.
    const utc = iso => { const d = new Date(iso); const p = n => String(n).padStart(2, '0'); return `${p(d.getUTCHours())}:${p(d.getUTCMinutes())}:${p(d.getUTCSeconds())} UTC ${d.getUTCDate()} ${d.toLocaleString('en-GB', { month: 'short', timeZone: 'UTC' })}`; };
    const stamp = (paren = false) => {
      const times = answered.map(s => s.checked_at).sort();
      const oldest = times[0];
      const one = times.length && Date.parse(times.at(-1)) - Date.parse(oldest) <= 15 * 60e3;
      const when = one ? `checked ${utc(oldest)}` : answered.map(s => `${s.source} checked ${utc(s.checked_at)}`).join(', ');
      const txt = `${answered.map(s => s.source).join(' + ')}, ${when}`;
      return `<span class="mod-cyclones-stamp">${esc(paren ? `(${txt})` : txt)}</span>${ageChip(oldest)}`;
    };
    const missLine = missing.map(s => {
      const why = s.refresh?.error || (s.layer_status && s.layer_status !== 'success' ? `layer ${s.layer} is ${s.layer_status}` : 'the source has never answered');
      return `<span class="reason">n/a: ${esc(s.source)} not read today (${tidy(why)}${s.last_success ? `; last success ${esc(s.last_success)}` : ''}). Its storms are not drawn.</span>`;
    }).join('');

    const by = st => C.places.filter(p => st.includes(p.state));
    const threats = by(['flag', 'watch']), clearP = by(['clear']), uncovered = by(['not_covered']), unread = by(['failed', 'stale']);
    const fixture = C.fixture ? `<span class="reason">Test fixture (${esc(C.fixture)}), not today's reading.</span>` : '';
    const storms = C.storms;

    const stormFacts = s => [
      `<b>${esc(s.name || s.storm_id)}</b>`, esc(s.basin), esc(s.class_label),
      s.vmax_kt !== null ? `<span class="num">${s.vmax_kt}</span><span class="unit">kt</span>` : '<span class="withheld"><b>n/a</b> wind</span>',
      `${esc(s.source)}${s.advisory ? ` advisory ${esc(s.advisory)}` : ''}, issued ${esc(s.issued_label)}`,
    ].join(' · ') + ` ${chip('forecast')}${s.advisory_stale ? chip(`advisory ${s.advisory_age_h} h old when read`, 'chip--warn') : ''}${s.track_state !== 'ok' ? ' ' + chip('track absent', 'chip--warn') : ''}`;

    const southGap = uncovered.length ? ' South Atlantic ports not covered.' : '';
    let head;
    if (!answered.length) {
      head = `<span class="withheld"><b>n/a</b></span> No cyclone source could be read today, so no port is assessed.`;
    } else if (!storms.length) {
      head = `No active tropical cyclone listed ${stamp(true)}.${southGap}`;
    } else if (threats.length) {
      head = threats.map(p => tidy(p.chip || `${p.storm_name || p.storm_id} (${p.source}): passes near ${p.short}, outside its forecast wind radii`)).join('<br>') + ` ${chip('forecast')} ${stamp()}`;
    } else {
      head = `${storms.length === 1 ? 'One active tropical cyclone' : `${storms.length} active tropical cyclones`}, none forecast to reach a soy port.${southGap} ${stamp()}`;
    }

    const parts = [`<p class="mod-cyclones-line"><span class="mod-cyclones-mark mod-cyclones-mark--${threats.length ? 'hit' : storms.length ? 'live' : 'calm'}" aria-hidden="true"></span><span>${head}</span></p>`, fixture, missLine];
    const detail = [];
    for (const p of threats) {
      detail.push(`<p class="mod-cyclones-sentence">${tidy(p.sentence)} <span class="mod-cyclones-legs">Legs: ${esc(p.legs.map(l => l.label).join(', ') || 'none')}</span></p>`);
    }
    if (storms.length) detail.push(`<ul class="mod-cyclones-storms">${storms.map(s => `<li>${stormFacts(s)}</li>`).join('')}</ul>`);
    const port = [];
    if (C.clear_line) port.push(`${esc(C.clear_line)} within ${C.lookahead_h} h.`);
    else if (clearP.length) port.push(`No storm within ${C.lookahead_h} h of ${esc(clearP.map(p => p.short).join(', '))}.`);
    if (unread.length) port.push(`Not assessed: ${unread.map(p => `${esc(p.short)} (${tidy(p.reason)})`).join('; ')}.`);
    if (uncovered.length) {
      const groups = {};
      for (const p of uncovered) (groups[p.reason] ||= []).push(p.short);
      port.push(`Not covered: ${Object.entries(groups).map(([r, s]) => `${esc(s.join(', '))}: ${tidy(r).replace(/: /, ', ')}`).join('; ')}. Absence of a flag is not a clear reading.`);
    }
    if (port.length) detail.push(`<p>${port.join(' ')}</p>`);
    detail.push(`<p>${tidy(C.method)}</p>`);
    parts.push(`<details class="mod-cyclones-more"><summary>${storms.length ? 'Forecast detail and ports' : 'Ports checked'}</summary>${detail.join('')}</details>`);
    el.innerHTML = parts.join('');

    // ── the country room: this market's own ports only (data/cyclones.json rooms[slug]) ─────
    // The panel's line is global; a room speaks for its own ports. Ports reached through a linked
    // leg (New Orleans for a Brazil room) sit behind one disclosure below, each under its own name.
    const PLACE = Object.fromEntries(C.places.map(p => [p.place_id, p]));
    const why = r => tidy(String(r || '').replace(/\s+\u2014\s+/g, ', '));
    const threat = p => p.state === 'flag' || p.state === 'watch';
    const portWords = p => {
      const full = PLACE[p.place_id] || p;
      if (p.state === 'clear') return `<b>${esc(p.short)}</b>: no storm within ${C.lookahead_h} h`;
      if (threat(p)) return `<b>${esc(p.short)}</b>: ${tidy(full.chip || full.sentence || p.reason)}`;
      if (p.state === 'not_covered') return `<b>${esc(p.short)}</b>: not covered, ${why(p.reason)}`;
      return `<b>${esc(p.short)}</b>: not assessed, ${why(p.reason)}`;
    };
    const mark = p => `<span class="mod-cyclones-mark mod-cyclones-mark--${p.state === 'clear' ? 'calm' : threat(p) ? 'hit' : 'gap'}" aria-hidden="true"></span>`;
    // The legs a port carries, so a port outside the country (New Orleans under Dalian's crush bean) says why it is here.
    const via = p => (p.legs || []).length ? ` <span class="mod-cyclones-via">· ${esc(p.legs.join(', '))}</span>` : '';
    function roomSection(iso) {
      const slug = MW.marketFor(iso), R = slug && C.rooms ? C.rooms[slug] : null;
      if (!slug) return null;
      const sec = document.createElement('section');
      sec.className = 'mod-cyclones-room';
      const h = `<h3>Cyclone check ${chip('agency forecast')}</h3>`;
      if (!C.rooms) { sec.innerHTML = `${h}<p class="reason">n/a: this edition's cyclone file carries no per-market port list.</p>`; return sec; }
      if (!R) { sec.innerHTML = `${h}<p class="reason">n/a: the cyclone file has no entry for this market.</p>`; return sec; }
      const home = R.home || [], linked = R.linked || [];
      if (!home.length && !linked.length) { sec.innerHTML = `${h}<p class="fine">No port of this market is on the cyclone check.</p>`; return sec; }
      const gap = home.some(p => p.state === 'not_covered');
      const own = home.length
        ? `<ul class="mod-cyclones-ports">${home.map(p => `<li class="is-${esc(p.state)}">${mark(p)}<span>${portWords(p)}${via(p)}</span></li>`).join('')}</ul>`
        : '<p class="fine">No port of this market itself is on the cyclone check.</p>';
      const link = linked.length
        ? `<details class="mod-cyclones-linked"><summary>${linked.length} more port${linked.length > 1 ? 's' : ''} on linked legs</summary><ul class="mod-cyclones-ports">${linked.map(p => `<li>${mark(p)}<span>${portWords(p)}${via(p)}</span></li>`).join('')}</ul></details>` : '';
      sec.innerHTML = `${h}${own}${answered.length ? `<p class="fine">${stamp()}</p>` : `<p class="reason">n/a: no cyclone source could be read today.</p>`}${gap ? '<p class="fine">Absence of a flag at an uncovered port is not a clear reading.</p>' : ''}${link}`;
      return sec;
    }
    function placeRoom(iso) {
      document.querySelectorAll('.mod-cyclones-room').forEach(e => e.remove());
      const body = iso && document.getElementById('room-body');
      const sec = body && roomSection(iso);
      if (!sec) return;
      // Right after the core weather section when it is there (beside it, never inside it); else appended.
      const wx = [...body.querySelectorAll(':scope > section')].find(s => /^\s*Weather\b/.test(s.querySelector('h3')?.textContent || ''));
      if (wx) wx.after(sec); else body.append(sec);
    }
    MW.on('room', placeRoom);
    if (MW.room) placeRoom(MW.room);

    // ── the globe layers (this module is their only owner) ───────────────
    const REAL = MW.REAL, RM = MW.RM;
    const COL = REAL
      ? { track: 'rgba(255,200,95,0.95)', trackDim: 'rgba(255,200,95,0.55)', wind: 'rgba(255,170,80,0.9)', cone: 'rgba(255,170,80,0.5)', eye: '#FFC14D', ring: t => `rgba(255,193,77,${(1 - t) * 0.8})`, clear: '#A6F0C2', hollow: 'rgba(255,255,255,0.75)', unread: '#F4D58A', alert: '#FF7A66', warning: '#FFC14D', info: '#F4D58A' }
      : { track: 'rgba(168,115,10,0.95)', trackDim: 'rgba(168,115,10,0.55)', wind: 'rgba(194,59,46,0.75)', cone: 'rgba(194,59,46,0.4)', eye: '#A8730A', ring: t => `rgba(168,115,10,${(1 - t) * 0.7})`, clear: '#2D6A4F', hollow: '#7D857F', unread: '#A8730A', alert: '#C23B2E', warning: '#A8730A', info: '#8B6914' };
    const ALT = 0.018;
    const pin = html => `<div class="pin" style="transform:none">${html}</div>`;
    // Every drawn thing carries its words twice: as the hover label, and as `info` for the card a click pins.
    const tag = (d, info) => Object.assign(d, { info, label: pin(info) });

    // A point at `km` along bearing `brg` from (lat, lon), on the repo's own sphere (hazards.EARTH_RADIUS_KM).
    const R = C.geometry.earth_radius_km, NM = C.geometry.nm_to_km, rad = Math.PI / 180;
    const dest = (lat, lon, brg, km) => {
      const d = km / R, p1 = lat * rad, l1 = lon * rad, b = brg * rad;
      const p2 = Math.asin(Math.sin(p1) * Math.cos(d) + Math.cos(p1) * Math.sin(d) * Math.cos(b));
      const l2 = l1 + Math.atan2(Math.sin(b) * Math.sin(d) * Math.cos(p1), Math.cos(d) - Math.sin(p1) * Math.sin(p2));
      return [p2 / rad, ((l2 / rad + 540) % 360) - 180, ALT];
    };
    // The published quadrant radii (NE, SE, SW, NW in nm), each quadrant its own arc. An unpublished
    // (null) quadrant is skipped, never drawn as 0: it breaks the outline into runs of published quadrants.
    // A published 0 stays 0. Returns one point list per run; all four published closes the loop.
    const has = v => v !== null && v !== undefined;
    const windOutlines = (pt, q) => {
      const arc = k => { const o = []; for (let a = 0; a <= 90; a += 10) o.push(dest(pt.lat, pt.lon, k * 90 + a, q[k] * NM)); return o; };
      if ([0, 1, 2, 3].every(k => has(q[k]))) { const o = [0, 1, 2, 3].flatMap(arc); o.push(o[0]); return [o]; }
      const start = [0, 1, 2, 3].find(k => !has(q[k]));
      const runs = []; let run = null;
      for (let i = 1; i <= 4; i++) {
        const k = (start + i) % 4;
        if (has(q[k])) (run ||= []).push(...arc(k)); else if (run) { runs.push(run); run = null; }
      }
      if (run) runs.push(run);
      return runs;
    };
    const circle = (lat, lon, deg) => Array.from({ length: 37 }, (_, i) => dest(lat, lon, i * 10, deg * rad * R));

    const paths = [], points = [], rings = [];
    for (const s of storms) {
      const name = esc(s.name || s.storm_id);
      const when = `${esc(s.source)}${s.advisory ? ` advisory ${esc(s.advisory)}` : ''}, issued ${esc(s.issued_label)}`;
      const t = s.track || [];
      if (t.length > 1) {
        paths.push(tag({ pts: t.map(p => [p.lat, p.lon, ALT]), kind: 'track' }, `<b style="font-family:var(--f-display)">${name}</b><small>Forecast track to +${t[t.length - 1].tau_h} h · ${when}. A forecast, not an observed path.</small>`));
      }
      const t0 = t.find(p => p.tau_h === 0) || t[0];
      const radii = p => p?.radii_nm?.['34'];
      const r34 = radii(t0);
      if (t0 && r34 && r34.some(v => has(v) && v > 0)) {
        const info = `<b style="font-family:var(--f-display)">${name}: 34 kt wind field</b><small>Quadrant radii as published, ${esc(r34.map(v => v ?? 'n/a').join(' / '))} nm (NE / SE / SW / NW) · ${when}</small>`;
        for (const pts of windOutlines(t0, r34)) paths.push(tag({ pts, kind: 'wind' }, info));
      }
      // The cone: the agency's forecast 34 kt radii at each forecast hour, each its own outline. Where a forecast
      // hour publishes no radii, nothing is drawn for it (never widened from a neighbour).
      for (const p of t) {
        const q = radii(p);
        if (p === t0 || !p.forecast || !q || !q.some(v => has(v) && v > 0)) continue;
        const info = `<b style="font-family:var(--f-display)">${name} +${p.tau_h} h: forecast 34 kt wind field</b><small>Quadrant radii ${esc(q.map(v => v ?? 'n/a').join(' / '))} nm (NE / SE / SW / NW) · ${when}. A forecast, not an observation.</small>`;
        for (const pts of windOutlines(p, q)) paths.push(tag({ pts, kind: 'cone' }, info));
      }
      for (const p of t) if (p.tau_h > 0) points.push(tag({ lat: p.lat, lng: p.lon, r: 0.32, h: 0.02, c: COL.trackDim }, `<b style="font-family:var(--f-display)">${name} +${p.tau_h} h</b><small>Forecast position · <span class="num">${p.vmax_kt}</span> kt · ${when}</small>`));
      const lat = t0?.lat ?? s.lat, lng = t0?.lon ?? s.lon;
      if (lat !== null && lat !== undefined && lng !== null && lng !== undefined) {
        points.push(tag({ lat, lng, r: 0.75, h: 0.032, c: COL.eye }, `<b style="font-family:var(--f-display)">${name}</b><small>${esc(s.class_label)}${s.vmax_kt !== null ? ` · <span class="num">${s.vmax_kt}</span> kt` : ''} · position at ${when}</small>`));
        if (!RM) rings.push({ lat, lng });
      }
    }
    for (const p of C.places) {
      const name = `<b style="font-family:var(--f-display)">${esc(p.short)}</b>`;
      if (p.state === 'not_covered' || p.state === 'failed' || p.state === 'stale') {
        const why = p.state === 'not_covered' ? `Not covered: ${tidy(p.reason)}` : `Not assessed: ${tidy(p.reason)}`;
        paths.push(tag({ pts: circle(p.lat, p.lon, 1.1), kind: p.state === 'not_covered' ? 'hollow' : 'unread' }, `${name}<small>${why}</small>`));
      } else {
        const c = p.state === 'clear' ? COL.clear : COL[p.severity] || COL.info;
        const what = p.state === 'clear' ? `Checked: no storm within ${C.lookahead_h} h` : tidy(p.chip || p.sentence);
        points.push(tag({ lat: p.lat, lng: p.lon, r: 0.6, h: 0.022, c }, `${name}<small>${what}</small>`));
      }
    }

    G.pathPoints('pts').pathPointLat(p => p[0]).pathPointLng(p => p[1]).pathPointAlt(p => p[2])
      .pathColor(p => p.kind === 'track' ? COL.track : p.kind === 'wind' ? COL.wind : p.kind === 'cone' ? COL.cone : p.kind === 'unread' ? COL.unread : COL.hollow)
      .pathStroke(p => p.kind === 'track' ? 1.8 : p.kind === 'cone' ? 1.0 : 1.3)
      .pathDashLength(p => p.kind === 'track' ? 0.025 : 1).pathDashGap(p => p.kind === 'track' ? 0.012 : 0)
      .pathDashAnimateTime(0).pathTransitionDuration(0)
      .pathLabel(p => p.label).onPathClick(d => pick(d.info));
    G.pointLat('lat').pointLng('lng').pointRadius('r').pointAltitude('h').pointColor('c')
      .pointResolution(16).pointsMerge(false).pointsTransitionDuration(0).pointLabel('label').onPointClick(d => pick(d.info));
    G.ringLat('lat').ringLng('lng').ringColor(() => COL.ring).ringMaxRadius(3.2)
      .ringPropagationSpeed(1.2).ringRepeatPeriod(1800).ringAltitude(ALT);

    // ── on the globe: one line for the storm check, and the card a click pins (#710) ─────
    const note = document.getElementById('mod-cyclones-globe');
    const noteLine = !answered.length
      ? '<span class="withheld"><b>n/a</b></span> Storms: no cyclone source could be read today.'
      : !storms.length
        ? `Storms: no active tropical cyclone ${stamp(true)}.`
        : `Storms: ${storms.length === 1 ? 'one active tropical cyclone' : `${storms.length} active tropical cyclones`}, agency forecast tracks and 34 kt wind fields drawn. Select a storm for its advisory. ${stamp()}`;
    function pick(info) {
      if (!note || !info) return;
      note.querySelector('.mod-cyclones-pick')?.remove();
      const card = document.createElement('div');
      card.className = 'mod-cyclones-pick';
      card.innerHTML = `<div class="mod-cyclones-pick-body">${info}</div><button type="button" class="mod-cyclones-pick-close" aria-label="Close storm detail">Close</button>`;
      card.querySelector('button').addEventListener('click', () => card.remove());
      note.append(card);
    }
    if (note) note.innerHTML = `<p class="mod-cyclones-globe-line">${noteLine}</p>`;

    let shown = null;
    const sync = () => {
      const on = !!MW.room || SHOW_AT.has(MW.wp);
      if (on === shown) return;
      shown = on;
      G.pathsData(on ? paths : []).pointsData(on ? points : []).ringsData(on ? rings : []);
      if (note) { note.hidden = !on; if (!on) note.querySelector('.mod-cyclones-pick')?.remove(); }
    };
    MW.on('wp', sync);
    MW.on('room', sync);
    sync();
    MW.remeasure();
  },
});
