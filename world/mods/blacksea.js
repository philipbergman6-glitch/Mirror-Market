/* Mirror World mod: blacksea. Owned by the "origins" tab. Contract: mods/README.md.
   Ukraine soybeans in the Ukraine room: the European Commission's weekly FOB (USD/t, no port and no
   shipment month named), the week's change, and the same-week gap to the other EC origins. Data:
   data/blacksea.json, written by mods/export_blacksea.py through the repo's fetchers.ec_oilseeds. Nothing is
   converted here. Age is counted to today; past the layer's own budget the price withholds. No globe layers. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'blacksea',
  async init(MW) {
    const { esc, tidy, dShort, f1, fx, ok, chip, signed } = MW.h;
    const data = MW.json('blacksea');
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const usd = v => (ok(v) ? `<span class="num">${fx(v, 1)}</span><span class="unit">USD/MT</span>` : '<span class="withheld"><b>n/a</b></span>');
    const safe = u => (/^https:\/\//.test(String(u || '')) ? esc(u) : '#');
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0]);
    const daysSince = iso => Math.floor((Date.now() - Date.parse(`${iso}T00:00:00Z`)) / 864e5);

    function html(P) {
      const U = P.ukraine || {};
      const head = t => `<h3>Soybean price ${chip(U.kind || 'weekly assessment')} ${t || ''}</h3>`;
      if (U.state !== 'ok') return head() + NA(U.reason || 'no Ukraine price in this edition');
      const age = daysSince(U.week);
      if (age > U.age_budget_days) return head(chip(`${age} days old`, 'chip--warn')) + NA(`the newest EC week (${dShort(U.week)}) is ${age} days old, past the ${U.age_budget_days}-day budget`);
      const ageChip = age > U.age_warn_days ? chip(`${age} days old`, 'chip--warn') : '';
      const chg = ok(U.chg) ? (U.chg === 0 ? `unchanged on ${dShort(U.prev_week)}` : `${signed(U.chg, 'USD/MT')} on ${dShort(U.prev_week)}`) : '';
      const gaps = U.others.map(o => `<dt>Vs ${esc(o.origin)}</dt><dd>${ok(o.ua_minus) ? signed(o.ua_minus, 'USD/MT') : `<span class="withheld"><b>n/a</b> <span class="fine">(${tidy(o.why)})</span></span>`}${ok(o.usd_t) ? ` <span class="fine">at ${fx(o.usd_t, 1)}</span>` : ''}</dd>`).join('');
      const hist = `<div class="tablewrap mod-blacksea-tw"><table class="mod-blacksea-t"><thead><tr><th>EC week</th><th class="r">USD/MT</th><th class="r">On week</th></tr></thead><tbody>${U.history.slice().reverse().map(h => `<tr><td>${dShort(h.week)}</td><td class="r num">${fx(h.usd_t, 1)}</td><td class="r">${ok(h.chg) ? (h.chg === 0 ? '<span class="fine">unch</span>' : signed(h.chg, '')) : '<span class="fine">n/a</span>'}</td></tr>`).join('')}</tbody></table></div>`;
      return head(`${chip(`week of ${dShort(U.week)}`)} ${ageChip}`) +
        `<p class="mod-blacksea-lede"><b>${usd(U.usd_t)}</b> FOB${chg ? `, ${chg}` : ''}.</p>
        <dl class="facts mod-blacksea-facts">${gaps}</dl>
        <p class="fine">Same EC week, Ukraine minus each origin.</p>
        <details class="mod-blacksea-more"><summary>Eight weeks, caveats, source</summary>${hist}
          <p class="fine">${U.caveats.map(tidy).join(' ')} Published ${dShort(U.published)}. Not costed to China: no Ukraine to China freight is published weekly (the landed ranking says so on its Ukraine row).</p>
          <p class="fine">Source: ${esc(U.source.publisher)}, <a href="${safe(U.source.url)}" target="_blank" rel="noopener">${host(U.source.url)}</a>, retrieved ${dShort(U.source.retrieved_at)}. <span class="mod-blacksea-snip">"${tidy(U.source.snippet)}"</span></p>
        </details>`;
    }

    function onRoom(iso) {
      if (iso !== 'UA') return;
      const add = inner => {
        const body = document.getElementById('room-body');
        if (MW.room !== 'UA' || !body || body.querySelector('.mod-blacksea-room')) return;
        const sec = document.createElement('section');
        sec.className = 'mod-blacksea-room'; sec.dataset.place = 'price';
        sec.innerHTML = inner;
        body.append(sec);
      };
      data.then(P => { let h; try { h = html(P); } catch (e) { console.error('blacksea:', e); h = `<h3>Soybean price</h3>${NA(`this section failed to render (${e.message})`)}`; } add(h); },
        e => add(`<h3>Soybean price</h3>${NA(`the Ukraine edition did not load (${e.message})`)}`));
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);
  },
});
