/* Mirror World mod: canada. Owned by the "origins" tab. Contract: mods/README.md.
   Ontario soybean cash bids in the Canada room, from the Grain Farmers of Ontario daily report: basis in
   CAD/bu over the named CBOT contract, the report's CAD/mt, and USD/MT converted by the repo's
   Source.to_usd_mt at the Bank of Canada rate of the report's own date. Data: data/canada.json, written by
   mods/export_canada.py. Nothing is converted here. Age is counted in business days to today; past the
   3-day budget the prices withhold. No globe layers. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'canada',
  async init(MW) {
    const { esc, tidy, dShort, fx, ok, chip } = MW.h;
    const data = MW.json('canada');
    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    const safe = u => (/^https:\/\//.test(String(u || '')) ? esc(u) : '#');
    const host = u => esc(String(u || '').replace(/^https?:\/\//, '').split('/')[0]);
    const bizSince = iso => {
      const d = new Date(`${iso}T00:00:00Z`), now = new Date(); let n = 0;
      while (d.toISOString().slice(0, 10) < now.toISOString().slice(0, 10)) { d.setUTCDate(d.getUTCDate() + 1); if (d.getUTCDay() % 6) n++; }
      return n;
    };
    const basis = v => `<span class="num">${v > 0 ? '+' : ''}${fx(v, 2)}</span><span class="unit">CAD/bu</span>`;

    function html(P) {
      const O = P.ontario || {};
      const head = t => `<h3>Ontario soybeans ${chip(O.kind || 'physical assessment')} ${t || ''}</h3>`;
      if (O.state !== 'ok') return head() + NA(O.reason || 'no Ontario price in this edition');
      const age = bizSince(O.date);
      if (age > O.age_budget_business_days) return head(chip(`${age} business days old`, 'chip--warn')) + NA(`the newest report (${dShort(O.date)}) is ${age} business days old, past the ${O.age_budget_business_days}-business-day budget`);
      const ctr = `CBOT ${esc(O.contract_label.replace(/^CBOT /, '').replace(/ soybeans$/, ''))}`;
      const h = O.rows[0];
      const lede = h.state === 'ok'
        ? `<p class="mod-canada-lede"><b>${ok(h.usd_mt) ? `<span class="num">${fx(h.usd_mt, 1)}</span><span class="unit">USD/MT</span>` : gap(h.usd_why)}</b> ${esc(h.name)}, ${esc(h.what)}. Basis ${basis(h.basis_cad_bu)} over ${ctr}; <span class="num">${fx(h.cad_mt, 2)}</span><span class="unit">CAD/MT</span>.</p>`
        : `<p>${esc(h.name)}: ${NA(h.reason)}</p>`;
      const rows = O.rows.map(r => r.state === 'ok'
        ? `<tr><td>${esc(r.name)}<span class="mod-canada-sub">${esc(r.what)}</span></td><td class="r">${basis(r.basis_cad_bu)}</td><td class="r num">${fx(r.cad_mt, 2)}</td><td class="r">${ok(r.usd_mt) ? `<span class="num">${fx(r.usd_mt, 1)}</span>` : gap()}</td></tr>`
        : `<tr><td>${esc(r.name)}<span class="mod-canada-sub">${esc(r.what)}</span></td><td class="r" colspan="3"><span class="withheld"><b>n/a</b> <span class="fine">(${tidy(r.reason)})</span></span></td></tr>`).join('');
      const F = O.fx;
      const fxLine = F.state === 'ok'
        ? `Bank of Canada <span class="num">${fx(F.usd_per_cad, 4)}</span> USD per CAD, ${dShort(F.date)} (the report's own date). The report itself prints ${ok(O.report_fx_cad_per_usd) ? `${fx(O.report_fx_cad_per_usd, 4)} CAD per USD` : 'no rate'}.`
        : `USD/MT: n/a, ${tidy(F.reason)}.`;
      return head(chip(`${dShort(O.date)}, old crop`)) + lede +
        `<div class="tablewrap mod-canada-tw"><table class="mod-canada-t"><thead><tr><th>Bid, ${dShort(O.date)}</th><th class="r">Basis</th><th class="r">CAD/MT</th><th class="r">USD/MT</th></tr></thead><tbody>${rows}</tbody></table></div>
        <details class="mod-canada-more"><summary>Exchange rate, units, source</summary>
          <p class="fine">${fxLine} ${tidy(O.how)}</p>
          <p class="fine">Basis is ${tidy(O.units.basis)}, ${ctr} closed at <span class="num">${String(+O.futures_close_usd_bu.toFixed(4))}</span> USD/bu (${esc(O.contract_code)}). CAD/MT is the report's own column. Average rows also print the basis in US funds: Chatham-Kent ${ok(O.rows.find(r => r.name === 'Chatham-Kent')?.us_basis_usd_bu) ? `${fx(O.rows.find(r => r.name === 'Chatham-Kent').us_basis_usd_bu, 2)} USD/bu` : 'n/a'}.</p>
          <p class="fine">Source: Grain Farmers of Ontario, Daily Commodity Report (Farm Market News), <a href="${safe(O.source.page)}" target="_blank" rel="noopener">${host(O.source.page)}</a>, file "${esc(O.source.file)}" in its <a href="${safe(O.source.folder)}" target="_blank" rel="noopener">public archive</a>, retrieved ${dShort(O.source.retrieved_at)}. <span class="mod-canada-snip">"${tidy(O.source.snippet)}"</span>${F.state === 'ok' ? ` FX: <a href="${safe(F.source.url)}" target="_blank" rel="noopener">${host(F.source.url)}</a> <span class="mod-canada-snip">${esc(F.source.snippet)}</span>` : ''}</p>
        </details>`;
    }

    function onRoom(iso) {
      if (iso !== 'CA') return;
      const add = inner => {
        const body = document.getElementById('room-body');
        if (MW.room !== 'CA' || !body || body.querySelector('.mod-canada-room')) return;
        const sec = document.createElement('section');
        sec.className = 'mod-canada-room'; sec.dataset.place = 'price';
        sec.innerHTML = inner;
        body.append(sec);
      };
      data.then(P => { let h; try { h = html(P); } catch (e) { console.error('canada:', e); h = `<h3>Ontario soybeans</h3>${NA(`this section failed to render (${e.message})`)}`; } add(h); },
        e => add(`<h3>Ontario soybeans</h3>${NA(`the Canada edition did not load (${e.message})`)}`));
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);
  },
});
