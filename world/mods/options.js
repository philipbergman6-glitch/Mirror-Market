/* Mirror World mod: options. Owned by the "options" tab. Contract: mods/README.md.
   Data: data/options.json, written by mods/export_options.py through the repo's own
   chain_from_csv / value_chain (Black-76). Nothing here computes a vol or a move; it only formats. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'options',
  async init(MW) {
    const el = document.getElementById('mod-options');
    if (!el) return;
    const { esc, tidy, dShort, monthName, f1, fx, ok, chip, age, withheldLine } = MW.h;
    let d;
    try { d = await MW.json('options'); } catch (e) {
      el.innerHTML = `<h3>What options price</h3>${withheldLine({ reason: `the options edition did not load (${e.message})` })}`;
      MW.remeasure(); return;
    }
    if (!d || d.state !== 'ok') {
      el.innerHTML = `<h3>What options price</h3>${withheldLine({ reason: d?.reason || 'no expiry had a usable option quote set' })}`;
      MW.remeasure(); return;
    }

    const NAME = { Soybeans: 'Soybeans', 'Soybean Meal': 'Meal', 'Soybean Oil': 'Oil' };
    const DP = { '¢/bu': 1, 'USD/st': 1, '¢/lb': 2 };
    const NOIV = d.iv_none_reason || 'no implied vol for this premium';
    // Text form (tooltips): a missing vol says n/a and why. Cell form: the house n/a with the reason on hover.
    const pct = v => (ok(v) ? `${f1(v * 100)}%` : `n/a (${NOIV})`);
    const pctCell = (v, why = NOIV) => (ok(v) ? `<span class="num">${f1(v * 100)}%</span>` : `<span class="withheld" title="${esc(why)}"><b>n/a</b></span>`);
    const pts = v => `${v > 0 ? '+' : v < 0 ? '−' : ''}${f1(Math.abs(v))}`;
    const move = m => (ok(m?.value) ? `±${fx(m.value, DP[m.unit] ?? 2)}` : 'n/a');
    const sig = s => s.one_day_sigma;  // forward x ATM vol / sqrt(252), computed by the exporter
    const ageDays = Math.round((Date.now() - Date.parse(d.session + 'T23:59:00Z')) / 864e5);
    const front = d.series.find(s => s.state === 'ok' && s.commodity === 'Soybeans');

    const row = s => {
      const label = `<b>${esc(NAME[s.commodity] || s.commodity)} ${esc(s.option_month)}</b><br><span class="fine">${esc(s.underlying)}${s.expiry ? ` · exp ${dShort(s.expiry)}` : ''}</span>`;
      if (s.state !== 'ok') return `<tr><td>${label}</td><td class="r" colspan="3">${withheldLine(s)}</td></tr>`;
      const a = s.atm, sk = s.skew_25d;
      const atmTitle = `ATM strike ${f1(a.strike)}: call ${pct(a.call_iv)}, put ${pct(a.put_iv)}; vol from bid to ask, call ${pct(a.band.call.iv_bid)} to ${pct(a.band.call.iv_ask)}, put ${pct(a.band.put.iv_bid)} to ${pct(a.band.put.iv_ask)}`;
      const skewCell = sk.state === 'ok' && ok(sk.put_minus_call_vol_pts)
        ? `<span class="num" title="${esc(`25Δ put vol ${pct(sk.put.iv)} (strike ${f1(sk.put.strike)}, delta ${fx(sk.put.delta, 2)}) minus 25Δ call vol ${pct(sk.call.iv)} (strike ${f1(sk.call.strike)}, delta ${fx(sk.call.delta, 2)})`)}">${pts(sk.put_minus_call_vol_pts)}</span><span class="unit">pts</span>`
        : `<span class="withheld" title="${esc(sk.reason || NOIV)}"><b>n/a</b></span>`;
      return `<tr><td>${label}</td>
        <td class="r"><span title="${esc(atmTitle)}">${pctCell(a.iv)}</span></td>
        <td class="r">${skewCell}</td>
        <td class="r">${ok(sig(s)?.value) ? `<span class="num">${move(sig(s))}</span><span class="unit">${esc(sig(s).unit)}</span>` : `<span class="withheld" title="${esc(`no ATM vol, so no 1σ (${NOIV})`)}"><b>n/a</b></span>`}</td></tr>`;
    };

    const lead = !front ? ''
      : !(ok(front.atm?.iv) && ok(sig(front)?.value)) ? withheldLine({ reason: `front soybean expiry: ${NOIV}` })
      : `<p class="mod-options-lead"><span class="big">${move(sig(front))}</span><span class="unit">${esc(sig(front).unit)}</span>
         <span>1-day 1σ (${sig(front).trading_days} trading days): ${esc(front.underlying)} ${fx(front.forward, 2)} ${esc(front.unit)} at ${pct(front.atm.iv)} ${esc(front.option_month)} implied vol.</span></p>`;

    const lims = (d.limitations || []).map(l => `<li><b>${esc(l.direction)}</b>: ${tidy(l.assumption)}. ${tidy(l.why)}.</li>`).join('');
    const checks = front?.checks;
    const r = d.rate;

    el.innerHTML = `
      <h3>What options price ${chip(d.iv_kind)} ${chip(dShort(d.session))} ${age(ageDays)}</h3>
      ${lead}
      ${front ? smile(front) : ''}
      <div class="tablewrap mod-options-tw"><table class="mod-options-t">
        <thead><tr><th>Expiry</th><th class="r">ATM vol</th><th class="r" title="25Δ put vol minus 25Δ call vol">25Δ skew</th><th class="r" title="Forward x ATM vol / √252">1-day 1<span class="mod-options-lc">σ</span></th></tr></thead>
        <tbody>${d.series.map(row).join('')}</tbody></table></div>
      ${(d.newer_books_not_used || []).length ? `<p class="fine">Newer option book${d.newer_books_not_used.length > 1 ? 's' : ''} not used: ${d.newer_books_not_used.map(x => `${esc(dShort(x.session))} (${esc(x.reason)})`).join('; ')}.</p>` : ''}
      <p class="fine">Black-76 model value (repo <code>value_chain</code>) from the bid/ask mids of delayed CBOT option quotes after the ${dShort(d.session)} session, against each named contract's ${dShort(d.session)} ${esc(front?.forward_kind || 'delayed close')}. Rate: FRED ${esc(r.fred_id)} ${fx(r.percent, 2)}%, ${monthName(r.observation_date)} average. A strike's vol blends its call and put, each weighted by the other leg's delta; skew is 25Δ put vol minus 25Δ call vol (below zero, calls cost more). 1-day 1σ is forward × ATM vol / √252.</p>
      <details class="mod-options-more"><summary>How far to trust it</summary>
        ${checks ? `<p>Deltas on the plotted ${esc(front.option_month)} strikes agree with CME's own published deltas within ${fx(checks.cme_delta_max_abs_diff, 3)} (median ${fx(checks.cme_delta_median_abs_diff, 3)}, ${checks.cme_delta_compared} strikes). The quotes imply a forward ${fx(Math.abs(checks.parity_gap), 1)} ${esc(front.unit)} ${checks.parity_gap < 0 ? 'below' : 'above'} the close they are valued on, which lifts every put vol and lowers every call vol in proportion to each leg's delta. Weighting each leg by the other's delta offsets that: the blend sits within ${fx(checks.blend_vs_parity_ref_max_pts, 2)} vol points of the out-of-the-money option re-solved at the forward the quotes imply.</p>` : ''}
        <p>Mids are used only where both sides quote and the spread is within ${f1(d.settings.max_rel_spread * 100)}% of the mid. Model limits, from the repo:</p>
        <ul>${lims}</ul>
      </details>`;
    MW.remeasure();

    function smile(s) {
      const pts0 = s.smile.filter(p => ok(p.iv));
      if (pts0.length < 3) return `<p class="fine">Smile n/a: fewer than three strikes valued on both sides.</p>`;
      const W = 400, H = 104, L = 30, R = 8, T = 10, B = 22;
      const ks = pts0.map(p => p.strike), vs = pts0.map(p => p.iv * 100);
      const k0 = Math.min(...ks), k1 = Math.max(...ks), v0 = Math.floor(Math.min(...vs)), v1 = Math.ceil(Math.max(...vs));
      const X = k => L + ((k - k0) / (k1 - k0 || 1)) * (W - L - R), Y = v => T + (1 - (v - v0) / (v1 - v0 || 1)) * (H - T - B);
      const path = pts0.map((p, i) => `${i ? 'L' : 'M'}${X(p.strike).toFixed(1)},${Y(p.iv * 100).toFixed(1)}`).join('');
      const fX = X(s.forward), sk = s.skew_25d;
      const mark = (p, lab) => p ? `<circle cx="${X(p.strike).toFixed(1)}" cy="${Y(p.iv * 100).toFixed(1)}" r="4" fill="var(--paper)" stroke="var(--bean)" stroke-width="1.5"/><text x="${X(p.strike).toFixed(1)}" y="${(Y(p.iv * 100) - 7).toFixed(1)}" font-size="9.5" text-anchor="middle" fill="var(--bean)" font-family="Inter">${lab}</text>` : '';
      return `<figure class="mod-options-smile"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(`${s.option_month} soybean option implied vol by strike, ${dShort(s.session)}`)}">
        <line x1="${L}" x2="${W - R}" y1="${H - B}" y2="${H - B}" stroke="var(--rule)"/>
        <line x1="${fX.toFixed(1)}" x2="${fX.toFixed(1)}" y1="${T}" y2="${H - B}" stroke="var(--dim)" stroke-dasharray="2 3"/>
        <path d="${path}" fill="none" stroke="var(--green)" stroke-width="1.8"/>
        ${pts0.map(p => `<circle cx="${X(p.strike).toFixed(1)}" cy="${Y(p.iv * 100).toFixed(1)}" r="1.7" fill="var(--green)"><title>${esc(`Strike ${f1(p.strike)}: ${pct(p.iv)} (call ${pct(p.call_iv)}, put ${pct(p.put_iv)}); ${p.right} delta ${fx(p.delta, 2)}${ok(p.cme_delta) ? `, CME ${fx(p.cme_delta, 2)}` : ''}`)}</title></circle>`).join('')}
        ${sk.state === 'ok' ? mark(sk.put, '25Δ put') + mark(sk.call, '25Δ call') : ''}
        <text x="${L - 4}" y="${T + 4}" font-size="10" text-anchor="end" fill="var(--muted)" font-family="IBM Plex Mono">${v1}%</text>
        <text x="${L - 4}" y="${H - B}" font-size="10" text-anchor="end" fill="var(--muted)" font-family="IBM Plex Mono">${v0}%</text>
        <text x="${L}" y="${H - 6}" font-size="10" fill="var(--muted)" font-family="IBM Plex Mono">${f1(k0)}</text>
        <text x="${W - R}" y="${H - 6}" font-size="10" text-anchor="end" fill="var(--muted)" font-family="IBM Plex Mono">${f1(k1)}</text>
        <text x="${fX.toFixed(1)}" y="${H - 6}" font-size="10" text-anchor="middle" fill="var(--ink)" font-family="Inter">${esc(s.underlying)} ${fx(s.forward, 2)}</text>
      </svg><figcaption class="fine">${esc(s.option_month)} smile: implied vol by strike, ${esc(s.unit)}.</figcaption></figure>`;
    }
  },
});
