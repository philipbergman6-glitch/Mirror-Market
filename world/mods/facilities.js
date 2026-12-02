/* Mirror World mod: facilities. Owned by the "players" tab. Contract: mods/README.md.
   The major (tier-1) players' export terminals, crush plants and refineries, each from a cited page.
   - Country room: a short "Footprint on the map" list placed right under the core Players section.
   - Globe: small quiet dots for the room's country, and for US, BR and AR at the Origins stop. They ride a mod
     HTML layer that core exposes as MW.globe.setHtml(name, items) (Core change request in facilities.NOTES.md).
     Without that API the mod draws nothing on the globe and touches no MW.G layer; the room list still renders.
   Dots never carry the class "pin", so core's guardPins neither hides them nor makes room for them.
   Data: data/facilities.json, written by mods/export_facilities.py from mods/facilities_register.yaml.
   No unit is converted: capacity is the source's own phrase, in quotes.
   On demand (QA M17): the file is fetched the first time a reader can see what it feeds (the stop before Origins,
   or any room), and a country's dots are built the first time that country is shown, never all up front. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'facilities',
  async init(MW) {
    const { esc, tidy, dShort, chip } = MW.h;
    let F = null, rows = [], loading = null;
    const ORIGINS = ['US', 'BR', 'AR'];
    const TYPE_ORDER = ['terminal', 'crush', 'refinery'];
    const PLURAL = { terminal: 'Export terminals', crush: 'Crush plants', refinery: 'Refineries' };
    const ONE = { terminal: 'export terminal', crush: 'crush plant', refinery: 'refinery' };
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0].replace(/^www\./, ''));
    const safe = u => (/^https?:\/\//.test(String(u || '')) ? esc(u) : '#');
    const glyph = t => `<i class="mod-facilities-g mod-facilities-g--${esc(t)}" aria-hidden="true"></i>`;
    const placed = r => (r.precision === 'site' ? 'site' : r.precision === 'port-level' ? 'port' : 'city');
    // The reader's citation is the OpenStreetMap map at the stored point; the geocoder query that found
    // it (a Nominatim API URL, coords_source) is provenance, kept in the link's tooltip, never shown as a source.
    const mapLink = r => {
      if (!Number.isFinite(r.lat) || !Number.isFinite(r.lon)) return '<span class="withheld"><b>n/a</b> <span class="fine">(no stored point)</span></span>';
      const la = r.lat.toFixed(4), lo = r.lon.toFixed(4);
      const how = r.coords_source ? ` title="Placed by an OpenStreetMap Nominatim search for this ${placed(r) === 'site' ? 'site' : 'town'}"` : '';
      return `<a href="https://www.openstreetmap.org/?mlat=${la}&amp;mlon=${lo}#map=12/${la}/${lo}" target="_blank" rel="noopener"${how}>OpenStreetMap</a>`;
    };
    const globeApi = MW.globe && typeof MW.globe.setHtml === 'function' ? MW.globe : null;

    // ── room list ───────────────────────────────────────────────────────────────────────────────
    function item(r) {
      const cap = r.capacity ? `<dt>Capacity</dt><dd>"${tidy(r.capacity)}" <span class="fine">as published, checked ${dShort(r.checked)}</span></dd>` : '';
      return `<li>${glyph(r.type)}<div class="mod-facilities-body"><div class="mod-facilities-n"><b>${tidy(r.name)}</b> <span class="fine">${tidy(r.city)}</span></div>
        <div class="mod-facilities-p">${tidy(r.player_label)}${r.status ? ` · <span class="mod-facilities-st">${tidy(r.status)}</span>` : ''}</div>
        <details class="mod-facilities-src"><summary>Source</summary><dl class="facts">${cap}
          <dt>Source</dt><dd>"${tidy(r.snippet)}" <a href="${safe(r.source_url)}" target="_blank" rel="noopener">${host(r.source_url)}</a>, checked ${dShort(r.checked)}</dd>
          <dt>On the map</dt><dd>${placed(r)} level: ${tidy(r.coords_match)} ${mapLink(r)}</dd></dl></details></div></li>`;
    }
    function roomSection(iso) {
      const sec = document.createElement('section');
      sec.className = 'mod-facilities-room';
      if (!F) return null;
      if (F.error) { sec.innerHTML = `<h3>Footprint on the map</h3><p class="reason">n/a: the facility register did not load (${esc(F.error)}).</p>`; return sec; }
      const mine = rows.filter(r => r.country === iso);
      const held = (F.withheld || []).filter(w => w.country === iso);
      if (!mine.length && !held.length) return null;
      const groups = TYPE_ORDER.map(t => [t, mine.filter(r => r.type === t)]).filter(([, l]) => l.length);
      const SHOW = 5;
      const list = groups.map(([t, l]) => `<h4 class="mod-facilities-h">${esc(PLURAL[t])} <span class="fine">${l.length}</span></h4>
        <ul class="mod-facilities-list">${l.slice(0, SHOW).map(item).join('')}</ul>
        ${l.length > SHOW ? `<details class="mod-facilities-more"><summary>${l.length - SHOW} more</summary><ul class="mod-facilities-list">${l.slice(SHOW).map(item).join('')}</ul></details>` : ''}`).join('');
      const lead = mine.length
        ? `<p class="fine">Where the major players above load and crush. Each row quotes the page that names it.${globeApi ? ' Dots on the globe mark the town, not the quay or the plant gate.' : ''}</p>`
        : '';
      sec.innerHTML = `<h3>Footprint on the map ${chip('cited location')} <span class="chip">${mine.length}</span></h3>${lead}${list}
        ${held.map(w => `<span class="reason"><b>${tidy(w.name)}</b> (${tidy(w.player)}): n/a, ${tidy(w.reason)}</span>`).join('')}`;
      return sec;
    }
    function placeRoom(iso) {
      document.querySelectorAll('.mod-facilities-room').forEach(e => e.remove());
      if (!iso) return;
      const body = document.getElementById('room-body');
      const sec = body && roomSection(iso);
      if (!sec) return;
      // Right under the core Players section when it is there (inserted beside it, never inside it); else appended.
      const players = [...body.querySelectorAll(':scope > section')].find(s => /^\s*Players\b/.test(s.querySelector('h3')?.textContent || ''));
      if (players) players.after(sec); else body.append(sec);
    }

    // ── Origins sub-panels: one line that says what the dots are ────────────────────────────────
    function originLines() {
      if (!globeApi) return;
      for (const iso of ORIGINS) {
        const n = rows.filter(r => r.country === iso);
        const host = document.getElementById(`slot-${iso.toLowerCase()}`);
        if (!host || !n.length) continue;
        const t = TYPE_ORDER.map(k => [k, n.filter(r => r.type === k).length]).filter(([, c]) => c);
        const el = document.createElement('div');
        el.className = `mod-facilities-${iso.toLowerCase()} mod-facilities-blk`;
        el.innerHTML = `<p class="fine">${t.map(([k, c]) => `${glyph(k)}${c} ${esc(c === 1 ? ONE[k] : PLURAL[k].toLowerCase())}`).join(' · ')} of the major players on the map. <button type="button" class="mod-facilities-open" data-room="${iso}">List and sources</button></p>`;
        host.append(el);
      }
      MW.remeasure();
    }

    // ── globe dots ──────────────────────────────────────────────────────────────────────────────
    // One dot per place and type; facilities sharing a city share a dot, its tooltip names them all.
    const dots = new Map();
    function indexDots() {
      for (const r of rows) {
        const key = `${r.country}|${r.lat.toFixed(3)}|${r.lon.toFixed(3)}|${r.type}`;
        if (!dots.has(key)) dots.set(key, { key, country: r.country, lat: r.lat, lng: r.lon, type: r.type, city: r.city, list: [] });
        dots.get(key).list.push(r);
      }
      // Types at one place sit side by side, never on top of each other.
      const atPlace = {};
      for (const d of dots.values()) {
        const pk = d.key.split('|').slice(0, 3).join('|');
        d.slot = (atPlace[pk] = (atPlace[pk] ?? -1) + 1);
      }
    }
    // A dot's element is made the first time its country is shown, then kept for the next time.
    function itemOf(d) {
      if (d.item) return d.item;
      const wrap = document.createElement('div');
      wrap.className = 'mod-facilities-mk';
      const dot = document.createElement('span');
      dot.className = `mod-facilities-dot mod-facilities-dot--${d.type}${d.list.length > 1 ? ' mod-facilities-dot--many' : ''}`;
      dot.style.setProperty('--mod-facilities-dx', `${d.slot * 9}px`);
      dot.title = `${d.city}: ${d.list.map(r => `${r.name} (${r.player_label})`).join('; ')}`;
      dot.setAttribute('aria-hidden', 'true');
      wrap.append(dot);
      return (d.item = { lat: d.lat, lng: d.lng, el: wrap, alt: 0.004 });
    }
    let shown = '';
    function sync() {
      if (!globeApi || !F) return;
      const iso = MW.room;
      const want = iso ? [iso] : MW.wp === 'origins' ? ORIGINS : [];
      const sig = want.join(',');
      if (sig === shown) return;
      shown = sig;
      globeApi.setHtml('facilities', [...dots.values()].filter(d => want.includes(d.country)).map(itemOf));
    }

    // ── on demand ───────────────────────────────────────────────────────────────────────────────
    // From the stop before Origins on (its slot lines arrive while the reader is a screen away), or any room.
    const FROM = MW.WPS.findIndex(w => w.id === 'flow');
    const near = () => !!MW.room || (FROM >= 0 && MW.WPS.findIndex(w => w.id === MW.wp) >= FROM);
    function load() {
      if (!loading) loading = MW.json('facilities').catch(e => ({ error: e.message })).then(j => {
        F = j; rows = F.facilities || [];
        indexDots(); originLines();
        if (MW.room) placeRoom(MW.room);
        sync();
      });
      return loading;
    }
    MW.on('wp', () => { if (F) sync(); else if (near()) load(); });
    MW.on('room', iso => { if (F) { placeRoom(iso); sync(); } else if (near()) load(); });
    if (near()) load();
  },
});
