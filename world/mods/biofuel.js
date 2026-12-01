/* Mirror World mod: biofuel. Owned by the "demand" tab. Contract: mods/README.md.
   The US soy oil demand story in four numbers: soybean oil into biofuels (EIA), the D4 RIN price (EPA, Layer 29),
   the biomass-based diesel obligation with D4 generation against it (EPA final rule; repo analysis.rfs), and any
   pending EPA RFS action (Federal Register API). Data: data/biofuel.json, written by mods/export_biofuel.py.
   Nothing here converts a unit: pounds go to tonnes in the exporter via pipeline/units.py; RINs stay USD per RIN.
   Renders into: the US room, and #mod-biofuel at the Hedge desk once core adds that slot. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'biofuel',
  async init(MW) {
    const { esc, tidy, dShort, dLong, monthName, f0, f1, fx, ok, chip } = MW.h;
    let B;
    try { B = await MW.json('biofuel'); } catch (e) { B = { error: e.message }; }
    const isOk = b => b && b.state === 'ok';
    const gap = why => `<span class="withheld"><b>n/a</b></span>${why ? ` <span class="fine">${tidy(why)}</span>` : ''}`;
    const ED = String(MW.edition?.date || MW.D.generated_at || '').slice(0, 10);
    const daysTo = iso => Math.round((Date.parse(ED) - Date.parse(iso)) / 864e5);
    const monthEnd = ym => { const [y, m] = ym.split('-').map(Number); return new Date(Date.UTC(y, m, 0)).toISOString().slice(0, 10); };
    const chg = (v, what) => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : v < 0 ? '−' : ''}${f1(Math.abs(v))}%</span> <span class="fine">${what}</span>` : '';
    const kt = t => ok(t) ? `<span class="num">${f0(t / 1e3)}</span><span class="unit">kt</span>` : gap();
    const fold = (sum, body) => `<details class="mod-biofuel-more"><summary>${sum}</summary>${body}</details>`;
    const src = list => `<ul class="mod-biofuel-src">${list.filter(Boolean).map(s => `<li><a href="${esc(s.url)}" target="_blank" rel="noopener">${esc(s.name)}</a>${s.retrieved_at ? `, retrieved ${dShort(s.retrieved_at)}` : ''}${s.via ? `, via ${esc(s.via)}` : ''}${s.snippet ? `<br><q>${esc(s.snippet)}</q>` : ''}</li>`).join('')}</ul>`;

    let html;
    if (B.error) html = `<h3>Soy oil into biofuel</h3><p class="reason">n/a: the biofuel edition did not load (${esc(B.error)}).</p>`;
    else {
      const F = B.feedstock, R = B.rin, V = B.rvo, PC = V?.pace;
      // Re-check each budget against the edition so a file left unrefreshed cannot outlive its data.
      const fOk = isOk(F) && daysTo(monthEnd(F.month)) <= F.budget_days;
      const rOk = isOk(R) && daysTo(R.week) <= R.budget_days;
      const vOk = isOk(V) && daysTo(V.checked_at) <= V.budget_days;
      const fWhy = isOk(F) ? `EIA ${monthName(F.month)} is ${daysTo(monthEnd(F.month))} days past month end, budget ${F.budget_days} days` : F?.reason;
      const rWhy = isOk(R) ? `week of ${dShort(R.week)} is ${daysTo(R.week)} days old, budget ${R.budget_days} days` : R?.reason;
      const vWhy = isOk(V) ? `Federal Register last checked ${dShort(V.checked_at)}, budget ${V.budget_days} days` : V?.reason;
      const T = F?.series?.total;
      const rows = [];
      rows.push(`<dt>Soybean oil into biofuels${fOk ? ` ${chip(monthName(F.month))}` : ''}</dt><dd>${fOk
        ? `${kt(T.t)} <span class="fine">(${f0(T.mmlb)} M lb)</span> ${chg(T.yoy_pct, `y/y vs ${monthName(F.year_ago_month).split(' ')[0]} ${F.year_ago_month.slice(0, 4)}`)}`
        : gap(fWhy)}</dd>`);
      rows.push(`<dt>D4 RIN${rOk ? ` ${chip(`week of ${dShort(R.week)}`)}` : ''}</dt><dd>${rOk
        ? `<span class="num">${fx(R.d4, 2)}</span><span class="unit">USD per RIN</span> ${ok(R.d4_chg) ? `<span class="fine">${R.d4_chg > 0 ? '+' : R.d4_chg < 0 ? '−' : ''}${fx(Math.abs(R.d4_chg), 2)} on ${R.lookback_weeks} weeks</span>` : ''}`
        : gap(rWhy)}</dd>`);
      const bbd = vOk ? V.bbd?.['2026'] : null;
      rows.push(`<dt>2026 obligation${vOk ? ` ${chip('final rule')}` : ''}</dt><dd>${vOk && bbd
        ? `<span class="num">${fx(bbd.total_bn, 2)}</span><span class="unit">bn RINs</span> <span class="fine">biomass-based diesel, ${esc(V.rule.citation)}, in force ${dShort(V.rule.effective)}</span>${isOk(PC) ? `<span class="mod-biofuel-why">D4 generated ${fx(PC.ytd_rins / 1e9, 2)} bn RINs through ${esc(PC.through)}, <b>${f0(PC.pace_pct)}%</b> of a straight-line pace${PC.latest_preliminary ? ` (${esc(PC.through)} preliminary)` : ''}.</span>` : PC?.reason ? `<span class="mod-biofuel-why">Pace: n/a, ${tidy(PC.reason)}.</span>` : ''}`
        : gap(vWhy)}</dd>`);
      const pend = vOk ? (V.pending || [])[0] : null;
      rows.push(`<dt>Pending</dt><dd>${!vOk ? gap(vWhy) : pend
        ? `${esc(pend.title.replace(/^Renewable Fuel Standard \(RFS\) Program:\s*/, ''))} <span class="fine">(proposed, ${esc(pend.citation)}, ${dShort(pend.publication_date)}${pend.comments_close_on ? `; comments close ${dShort(pend.comments_close_on)}` : ''})</span>`
        : `<span class="fine">No EPA RFS proposal since ${dShort(V.rule.published)} (Federal Register, ${dShort(V.checked_at)}).</span>`}</dd>`);

      const split = fOk ? `<dl class="facts mod-biofuel-facts"><dt>Renewable diesel plants</dt><dd>${kt(F.series.renewable_diesel.t)} <span class="fine">(${f0(F.series.renewable_diesel.mmlb)} M lb)</span> ${chg(F.series.renewable_diesel.yoy_pct, 'y/y')}</dd>
        <dt>Biodiesel plants</dt><dd>${kt(F.series.biodiesel.t)} <span class="fine">(${f0(F.series.biodiesel.mmlb)} M lb)</span> ${chg(F.series.biodiesel.yoy_pct, 'y/y')}</dd></dl>
        <ul class="bars mod-biofuel-bars">${(() => { const h = F.history, mx = Math.max(...h.map(x => x[1])); return h.map(([m, v, t]) => `<li><span>${esc(monthName(m))}</span><span class="bar"><i style="width:${(100 * v / mx).toFixed(1)}%"></i></span><span class="v" title="${f0(v)} million lb">${f0(t / 1e3)} kt</span></li>`).join(''); })()}</ul>` : '';
      const obl = vOk ? `<p class="fine">Biomass-based diesel, bn RINs: ${Object.entries(V.bbd).map(([y, b]) => `${esc(y)} ${fx(b.total_bn, 2)} (base ${fx(b.base_bn, 2)} plus ${fx(b.realloc_bn, 2)} reallocated exemptions)`).join('; ')}. ${isOk(PC) ? `Pace is our straight-line yardstick (obligation times months over 12), not EPA's; RINs are not generated evenly.` : ''}</p>` : '';
      html = `<h3>Soy oil into biofuel ${chip('official statistic')}</h3>
        <dl class="facts mod-biofuel-list">${rows.join('')}</dl>
        ${fold('Plants, last 13 months, the rule', `${split}${rOk ? `<p class="fine">D4 is EPA's weekly average of the RIN transfers it recorded, which can lag the spot market. D6 that week ${fx(R.d6, 2)}, so D4 over D6 ${fx(R.spread, 2)} USD per RIN.</p>` : ''}${obl}`)}
        ${fold('Sources', src([fOk && F.source, rOk && R.source, vOk && V.source, vOk && pend && { name: `Federal Register ${pend.citation}`, url: pend.html_url }]))}`;
    }

    const roomHtml = () => `<section class="mod-biofuel-room" aria-label="Soy oil into biofuel">${html}</section>`;
    const onRoom = iso => {
      if (iso !== 'US') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-biofuel-room')) return;
      body.insertAdjacentHTML('beforeend', roomHtml());
      body.querySelectorAll('.mod-biofuel-room details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    };
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);

    const hedge = document.getElementById('mod-biofuel');
    if (hedge) {
      hedge.innerHTML = html;
      hedge.querySelectorAll('details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    }
    MW.remeasure();
  },
});
