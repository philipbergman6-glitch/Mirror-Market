/* Mirror World mod: barge. Owned by the "origins" tab. Contract: mods/README.md.
   US downbound grain barge freight in the US room: the latest week against the average of the four weeks
   before it, for St. Louis, the Illinois River and Mid-Mississippi. Data: data/barge.json, written by
   mods/export_barge.py (USDA AMS GTR Table 9 on AgTransport). The logistics mod shows this week's spot and
   forwards; this adds the 4-week comparison and USD/MT. Nothing is converted here: USD/MT arrives from
   pipeline.units. The age is counted to today; past the 8-day budget the section withholds. No globe layers. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'barge',
  async init(MW) {
    const { esc, tidy, dShort, f1, fx, ok, chip } = MW.h;
    const data = MW.json('barge');
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const gap = () => '<span class="withheld"><b>n/a</b></span>';
    const pct = v => (ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">%</span>` : gap());
    const pts = v => (ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : ''}${f1(v)}</span><span class="unit">pts</span>` : gap());
    const usd = v => (ok(v) ? `<span class="num">${fx(v, 2)}</span>` : gap());
    const safe = u => (/^https:\/\//.test(String(u || '')) ? esc(u) : '#');
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0]);
    const daysSince = iso => Math.floor((Date.now() - Date.parse(`${iso}T00:00:00Z`)) / 864e5);

    function html(P) {
      const B = P.barge;
      const head = t => `<h3>Barge freight, 4-week view ${chip(B.kind || 'weekly assessment')} ${t || ''}</h3>`;
      if (!B || B.state !== 'ok') return head() + NA(B?.reason || 'no barge data in this edition');
      const age = daysSince(B.week_ending);
      if (age > B.age_budget_days) return head(chip(`${age} days old`, 'chip--warn')) + NA(`the newest week (${dShort(B.week_ending)}) is ${age} days old, past the ${B.age_budget_days}-day budget`);
      const s = B.rows[0];
      const lede = ok(s.pct_vs_avg4)
        ? `<p class="mod-barge-lede">${esc(s.location)} ${pct(s.pct)} of tariff, ${pts(s.pct_vs_avg4)} against its 4-week average of ${pct(s.pct_avg4)}.${ok(s.usd_mt) ? ` That is <span class="num">${fx(s.usd_mt, 2)}</span><span class="unit">USD/MT</span> to the Gulf.` : ''}</p>`
        : `<p>${esc(s.location)}: ${NA(s.pct_avg4_why || s.pct_why)}</p>`;
      const sub = v => (ok(v) ? `<span class="mod-barge-sub">${fx(v, 2)} USD/MT</span>` : '<span class="mod-barge-sub">n/a</span>');
      const place = r => { const m = r.label.match(/^(.*?) \((.*)\)$/); return m ? `${esc(m[1])}<span class="mod-barge-sub">${esc(m[2])}</span>` : esc(r.label); };
      const rows = B.rows.map(r => `<tr><td>${place(r)}</td><td class="r">${pct(r.pct)}${sub(r.usd_mt)}</td><td class="r">${ok(r.pct_avg4) ? pct(r.pct_avg4) : `<span class="withheld" title="${esc(r.pct_avg4_why || '')}"><b>n/a</b></span>`}${sub(r.usd_mt_avg4)}</td><td class="r">${pts(r.pct_vs_avg4)}</td></tr>`).join('');
      const table = `<div class="tablewrap mod-barge-tw"><table class="mod-barge-t"><thead><tr><th>Week to ${dShort(B.week_ending)}</th><th class="r">Latest</th><th class="r">4-wk avg</th><th class="r">Vs avg</th></tr></thead><tbody>${rows}</tbody></table></div>`;
      const weeks = B.rows.map(r => `<tr><td>${esc(r.label.replace(/ \(.*\)$/, ""))}</td>${r.weeks.map(w => `<td class="r">${ok(w.pct) ? `<span class="num">${f1(w.pct)}</span>` : 'n/a'}<span class="mod-barge-sub">${ok(w.usd_short_ton) ? fx(w.usd_short_ton, 2) : 'n/a'}</span></td>`).join('')}</tr>`).join('');
      const more = `<details class="mod-barge-more"><summary>Weeks, method, sources</summary>
        <div class="tablewrap mod-barge-tw"><table class="mod-barge-t"><thead><tr><th>% of tariff<span class="mod-barge-sub">USD/short ton</span></th>${B.rows[0].weeks.map(w => `<th class="r">${dShort(w.week)}</th>`).join('')}</tr></thead><tbody>${weeks}</tbody></table></div>
        <p class="fine">${tidy(B.how)} Percent of the 1976 tariff benchmark is the unit USDA AMS publishes. Week dates are the dataset's "Week ending date".</p>
        <p class="fine">The ton is the short ton. The GTR glossary: <span class="mod-barge-snip">"${tidy(B.ton.snippet)}"</span> <a href="${safe(B.ton.url)}" target="_blank" rel="noopener">${host(B.ton.url)}</a></p>
        <p class="fine">Source: USDA AMS Grain Transportation Report, Table 9, on <a href="${safe(B.sources.pct)}" target="_blank" rel="noopener">${host(B.sources.pct)}</a> (percent) and <a href="${safe(B.sources.per_ton)}" target="_blank" rel="noopener">per ton</a>, retrieved ${dShort(B.source.retrieved_at)}. <span class="mod-barge-snip">"${tidy(B.source.snippet)}"</span></p>
      </details>`;
      return head(chip(`week to ${dShort(B.week_ending)}`)) + lede + table + more;
    }

    function onRoom(iso) {
      if (iso !== 'US') return;
      data.then(P => {
        if (MW.room !== 'US') return;
        const body = document.getElementById('room-body');
        if (!body || body.querySelector('.mod-barge-room')) return;
        const sec = document.createElement('section');
        sec.className = 'mod-barge-room';
        try { sec.innerHTML = html(P); } catch (e) { console.error('barge:', e); sec.innerHTML = `<h3>Barge freight</h3>${NA(`this section failed to render (${e.message})`)}`; }
        body.append(sec);
      }, e => {
        const body = document.getElementById('room-body');
        if (MW.room !== 'US' || !body || body.querySelector('.mod-barge-room')) return;
        const sec = document.createElement('section');
        sec.className = 'mod-barge-room';
        sec.innerHTML = `<h3>Barge freight</h3>${NA(`the barge edition did not load (${e.message})`)}`;
        body.append(sec);
      });
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);
  },
});
