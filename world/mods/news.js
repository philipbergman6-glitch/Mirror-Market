/* Mirror World mod: news. Owned by the "news" tab. Contract: mods/README.md.
   Each country room gets its latest headlines from data/news.json (written by mods/export_news.py).
   Titles are shown as published, with source, date and link. Nothing is summarised or translated.
   On demand (QA M17): the file (the page's second-largest) is fetched once the reader leaves the opening stop, opens
   a room, or 2.5 s after start, never in the first screen's critical path. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'news',
  async init(MW) {
    const { esc, tidy, dShort, age } = MW.h;
    const PER_ROOM = 5, PER_SOURCE = 2; // at most 2 of the 5 from one publisher, so one site cannot fill a room
    let N = null, loadError = null, loaded = false, loading = null;

    // Short reason for the fine-print line ("HTTP 403"); the full reason sits in the title attribute.
    const shortWhy = r => {
      const code = (/HTTP \d{3}/.exec(r) || [r.split(/[,(]/)[0].trim()])[0], part = /^(\d+ of \d+) article pages/.exec(r);
      return part ? `${part[1]} pages, ${code}` : code; // a partly reached source keeps its count
    };
    const hhmm = s => String(s || '').slice(11, 16);
    const daysOld = s => Math.floor((Date.now() - Date.parse(s)) / 864e5);

    function idsFor(iso) {
      const set = new Set(N.by_country[iso] || []);
      // EU-wide items (the EUDR, Commission rules) belong in every EU member's room; the core's own
      // marketFor rule decides membership.
      if (MW.marketFor(iso) === 'europe') (N.by_country.EU || []).forEach(i => set.add(i));
      return [...set].sort((a, b) => a - b); // ids are already newest first
    }

    function section(iso) {
      const name = MW.country(iso)?.name || iso;
      if (!N) return `<h3>News</h3><p class="reason">n/a: the headline file did not load (${esc(loadError || 'unknown error')}).</p>`;
      const ids = idsFor(iso), seen = {}, items = [];
      for (const i of ids) { const it = N.items[i]; if ((seen[it.source] = (seen[it.source] || 0) + 1) <= PER_SOURCE) items.push(it); if (items.length === PER_ROOM) break; }
      const nPolicy = ids.filter(i => N.items[i].topics.includes('policy')).length;
      const stale = age(daysOld(N.fetched_at), 1);
      const head = `<h3>News <span class="chip">last ${N.window_days} days</span>${stale}</h3>`;
      const lead = ids.length
        ? `<p class="mod-news-lead"><b>${ids.length}</b> soy headline${ids.length === 1 ? '' : 's'} matched to ${esc(name)}${nPolicy ? `, ${nPolicy} on policy` : ''}. ${ids.length > items.length ? `The latest ${items.length}, at most two per publisher:` : ''}</p>`
        : `<p class="mod-news-lead">No soy headlines matched to ${esc(name)} in the last ${N.window_days} days, across the ${N.sources.filter(s => s.ok).length} sources that answered.</p>`;
      const list = items.length ? `<ol class="mod-news-list">${items.map(it => `<li>
          <a href="${esc(it.link)}" target="_blank" rel="noopener noreferrer">${tidy(it.title)}</a>
          <span class="mod-news-meta"><time datetime="${esc(it.at)}">${dShort(it.at)}</time> · ${esc(it.source)}${it.topics.length ? ` · ${esc(it.topics.join(', '))}` : ''}</span>
        </li>`).join('')}</ol>` : '';
      const failed = N.failed.length
        ? `<p class="fine mod-news-failed">Not reached on this run: ${N.failed.map(f => `<span title="${esc(f.reason)}">${esc(f.name)} (${esc(shortWhy(f.reason))})</span>`).join(', ')}.</p>`
        : '';
      // Sources the exporter no longer reads (export_news DROPPED), each with why.
      const dropped = (N.dropped || []).length
        ? `<p class="fine mod-news-failed">Not read: ${N.dropped.map(d => `${esc(d.name)} (${tidy(d.reason)})`).join('; ')}.</p>`
        : '';
      const held = N.held_back.length
        ? `<p class="fine">${N.held_back.length} headline${N.held_back.length === 1 ? '' : 's'} held back by the wording rules (a claim this site does not make).</p>`
        : '';
      return `${head}${lead}${list}
        <p class="fine">Titles as published: not summaries, not translations. Matched to a country by the words in the title, or the publisher's home country. Dates in UTC. Fetched ${dShort(N.fetched_at)}, ${hhmm(N.fetched_at)} UTC.</p>${held}${failed}${dropped}`;
    }

    function render(iso) {
      const body = document.getElementById('room-body');
      if (!iso || !body) return;
      if (!loaded) { load(); return; } // drawn when the file arrives
      body.querySelector('.mod-news-room')?.remove();
      const s = document.createElement('section');
      s.className = 'mod-news-room';
      s.setAttribute('aria-label', 'News');
      s.innerHTML = section(iso);
      body.append(s);
    }

    function load() {
      if (!loading) loading = MW.json('news').then(j => {
        if (!Array.isArray(j.items) || !j.by_country || !Array.isArray(j.failed)) throw new Error('data/news.json has an unexpected shape');
        N = j;
      }).catch(e => {
        N = null; loadError = e.message;
        console.warn('news mod:', e.message);
      }).then(() => {
        loaded = true;
        if (MW.room) render(MW.room); // a room opened before the file arrived
        renderWatch();
      });
      return loading;
    }
    MW.on('room', render);
    MW.on('wp', id => { if (id && id !== 'orbit') load(); });
    if (MW.room || (MW.wp && MW.wp !== 'orbit')) load();
    else setTimeout(load, 2500); // the opening screen has had the network to itself by then

    // Policy watch, in the Overnight panel: the latest policy-tagged headlines, 5 at most, no more
    // than 2 per country and 2 per publisher, newest first. Country codes open that country's room.
    function renderWatch() {
      const el = document.getElementById('mod-news');
      if (!el) return;
      if (!N) { el.innerHTML = `<div class="mod-news-watch"><h3>Policy watch</h3><p class="reason">n/a: the headline file did not load (${esc(loadError || 'unknown error')}).</p></div>`; return; }
      const perC = {}, perS = {}, picks = [];
      for (const i of N.policy_watch || []) {
        const it = N.items[i], cs = it.countries.length ? it.countries : ['—'];
        if (cs.some(c => (perC[c] || 0) >= 2) || (perS[it.source] || 0) >= 2) continue;
        cs.forEach(c => { perC[c] = (perC[c] || 0) + 1; }); perS[it.source] = (perS[it.source] || 0) + 1;
        picks.push(it);
        if (picks.length === 5) break;
      }
      const where = cs => cs.map(c => (MW.country(c)
        ? `<button class="linkish mod-news-iso" type="button" data-room="${esc(c)}" title="Open ${esc(MW.country(c).name)}">${esc(c)}</button>`
        : `<span title="${c === 'EU' ? 'European Union, EU-wide' : ''}">${esc(c)}</span>`)).join(' ');
      const stale = age(daysOld(N.fetched_at), 1);
      el.innerHTML = `<div class="mod-news-watch">
        <h3>Policy watch <span class="chip">last ${N.window_days} days</span>${stale}</h3>
        ${picks.length ? `<ol class="mod-news-list">${picks.map(it => `<li>
          <a href="${esc(it.link)}" target="_blank" rel="noopener noreferrer">${tidy(it.title)}</a>
          <span class="mod-news-meta"><time datetime="${esc(it.at)}">${dShort(it.at)}</time> · ${esc(it.source)}${it.countries.length ? ` · ${where(it.countries)}` : ''}</span>
        </li>`).join('')}</ol>` : `<p class="fine">No policy-tagged soy headlines in the last ${N.window_days} days, across the ${N.sources.filter(s => s.ok).length} sources that answered.</p>`}
        <p class="fine">Titles as published, tagged policy by keyword (tariffs, export taxes, EUDR, import approvals). Open a country for its full list. Fetched ${dShort(N.fetched_at)}, ${hhmm(N.fetched_at)} UTC.</p>
      </div>`;
      MW.remeasure();
    }
  },
});
