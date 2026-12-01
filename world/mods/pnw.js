/* Mirror World mod: pnw. Owned by the "origins" tab. Contract: mods/README.md.
   US Pacific Northwest soybean export bid in the US room. USDA publishes none today (data/pnw.json, written
   by mods/export_pnw.py, re-measures that each run), so this renders the n/a with the measured reason and
   the evidence. If the exporter ever writes state "ok", the bid renders. No globe layers. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'pnw',
  async init(MW) {
    const { esc, tidy, dShort, fx, ok, chip } = MW.h;
    const data = MW.json('pnw');
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const safe = u => (/^https:\/\//.test(String(u || '')) ? esc(u) : '#');
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0]);

    function html(P) {
      const X = P.pnw || {};
      const head = `<h3>US PNW soybeans ${chip('physical assessment')}</h3>`;
      if (X.state === 'ok') {
        return head + `<p class="mod-pnw-lede">Basis <span class="num">${X.basis_cents_bu > 0 ? '+' : ''}${fx(X.basis_cents_bu, 2)}</span><span class="unit">¢/bu</span> over ${esc(X.contract_label)}, flat <span class="num">${fx(X.usd_mt, 1)}</span><span class="unit">USD/MT</span> <span class="fine">${dShort(X.as_of)}</span></p>`;
      }
      if (X.state !== 'withheld') return head + NA(X.reason || 'no PNW data in this edition');
      const A = X.ams, G = X.agtransport;
      return head + NA('USDA publishes no PNW soybean bid today') + `<details class="mod-pnw-more"><summary>Why, sources</summary>
        <p class="fine">${tidy(X.reason)}</p>
        <ul class="mod-pnw-list">
          <li><a href="${safe(A.public_pdf)}" target="_blank" rel="noopener">${esc(A.report)}</a>: ${Object.entries(A.commodities).map(([k, n]) => `${esc(k.toLowerCase())} ${n}`).join(', ')} rows, ${A.issues} issues ${dShort(A.window[0])} to ${dShort(A.window[1])}. Read over the MARS API, ${dShort(A.retrieved_at)}.</li>
          <li><a href="${safe(G.url)}" target="_blank" rel="noopener">${host(G.url)}</a> grain basis, last Portland soybean row: ${G.last_portland_soybean_row ? dShort(G.last_portland_soybean_row) + ' ' + G.last_portland_soybean_row.slice(0, 4) : 'none'}. <span class="mod-pnw-snip">${esc(G.snippet)}</span></li>
          <li><a href="${safe(X.gtr_map.url)}" target="_blank" rel="noopener">${esc(X.gtr_map.where)}</a> reads "${esc(X.gtr_map.reads)}".</li>
          <li>Tried instead: ${esc(X.alternative.tried)}. Not used: ${esc(X.alternative.why_not)}.</li>
        </ul>
        <p class="fine">Age budget when a bid exists: ${esc(X.budget)}. The PNW vessel line-up and PNW to China freight sit elsewhere on the page.</p>
      </details>`;
    }

    function onRoom(iso) {
      if (iso !== 'US') return;
      const add = inner => {
        const body = document.getElementById('room-body');
        if (MW.room !== 'US' || !body || body.querySelector('.mod-pnw-room')) return;
        const sec = document.createElement('section');
        sec.className = 'mod-pnw-room'; sec.dataset.place = 'price';
        sec.innerHTML = inner;
        body.append(sec);
      };
      data.then(P => { let h; try { h = html(P); } catch (e) { console.error('pnw:', e); h = `<h3>US PNW soybeans</h3>${NA(`this section failed to render (${e.message})`)}`; } add(h); },
        e => add(`<h3>US PNW soybeans</h3>${NA(`the PNW edition did not load (${e.message})`)}`));
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);
  },
});
