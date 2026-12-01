/* Mirror World mod: spreads. Owned by the "spreads" tab. Renders only into #mod-spreads.
   Contract: see mods/README.md. Data: data/spreads.json, written by mods/export_spreads.py.
   Every spread and ratio was struck by a repo builder on one session where every leg printed.
   Nothing here converts a unit or does arithmetic across sessions; a missing value renders n/a with its reason. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'spreads',
  async init(MW) {
    const el = document.getElementById('mod-spreads');
    if (!el) return;
    const { esc, tidy, dShort, monthName, fx, ok, chip, age } = MW.h;
    let S;
    try { S = await MW.json('spreads'); } catch (e) {
      el.innerHTML = `<h3>Spreads and substitutes</h3><p class="reason">n/a: the spreads edition did not load (${esc(e.message)}).</p>`;
      MW.remeasure(); return;
    }

    // Quoting precision per venue unit (the venue's tick: beans and oil to the hundredth, meal to the tenth).
    const DP = { 'cents/bu': 2, 'cents/lb': 2, '$/short ton': 1 };
    const sgn = (v, dp) => `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : v < 0 ? '−' : ''}${fx(Math.abs(v), dp)}</span>`;
    const na = r => `<span class="withheld"><b>n/a</b></span><span class="mod-spreads-why">${tidy(r)}</span>`;
    const NAMES = { Soybeans: 'Soybeans', 'Soybean Meal': 'Meal', 'Soybean Oil': 'Oil' };
    // No full-carry figure exists in the repo, so a carry is sized only by the repo's own steep-carry
    // line (config.CURVE_STEEP_CARRY_ANNUALISED_PCT, on the carry annualised over the near price).
    const carryWord = p => p.direction === 'inverted' ? 'inverted'
      : ok(p.annualised_pct) && ok(p.steep_pct) ? (p.annualised_pct >= p.steep_pct ? 'steep carry' : 'small carry') : 'carry';

    // ── headline: the soybean nearby pair, the one a buyer storing or pricing prompt beans reads ──
    const beans = S.calendar?.Soybeans;
    const head = beans?.state === 'ok' ? beans.pairs[0] : null;
    const hist = beans?.history;
    const pts = (hist?.points || []).filter(p => ok(p[1]));
    let headline = '';
    if (head && head.state === 'ok') {
      const word = { carry: 'over', inverted: 'under' }[head.direction];
      const far = head.far_label.split(' ')[0], near = head.near_label.split(' ')[0];
      const lo = pts.length ? Math.min(...pts.map(p => p[1])) : null, hi = pts.length ? Math.max(...pts.map(p => p[1])) : null;
      headline = `<p class="mod-spreads-lede">${word
        ? `Soybeans: ${esc(far)} <b>${fx(Math.abs(head.value), DP[beans.unit] ?? 2)} ${esc(beans.unit)}</b> ${word} ${esc(near)} (${carryWord(head)})`
        : `Soybeans: ${esc(far)} level with ${esc(near)}`}</p>
        ${pts.length > 1 ? `<figure class="mod-spreads-spark">${spark(pts, hist.conflicting_sessions || [])}
          <figcaption class="fine">${esc(head.near)} / ${esc(head.far)}, ${esc(beans.unit)}, ${pts.length} sessions ${dShort(pts[0][0])} to ${dShort(pts.at(-1)[0])}: low ${fx(lo, 2)}, high ${fx(hi, 2)}, now ${fx(head.value, 2)}.</figcaption></figure>` : ''}`;
    } else if (head) {
      headline = `<p class="mod-spreads-lede">Soybean ${esc(head.name)}: ${na(head.reason)}</p>`;
    }

    // ── calendar spreads table ──
    const rows = Object.entries(S.calendar || {}).map(([c, e]) => {
      if (e.state !== 'ok') return `<tr><th scope="rowgroup" colspan="4" class="mod-spreads-grp">${esc(NAMES[c] || c)}</th></tr><tr><td colspan="4">${na(e.reason)}</td></tr>`;
      const dp = DP[e.unit] ?? 2;
      const stale = age(e.age_days);
      const grp = `<tr><th scope="rowgroup" colspan="4" class="mod-spreads-grp">${esc(NAMES[c] || c)} <span class="unit">${esc(e.unit)}</span> ${stale}${e.coherent ? '' : `<span class="mod-spreads-why">${tidy(e.coherence_note)}</span>`}</th></tr>`;
      return grp + e.pairs.map(p => `<tr${p.state === 'ok' ? '' : ' class="mod-spreads-off"'}><td>${esc(p.name)}${p.note ? ` <span class="mod-spreads-note">${esc(p.note)}</span>` : ''}</td>
        <td class="mod-spreads-k">${p.near ? `${esc(p.near)}/${esc(p.far)}` : ''}</td>
        ${p.state === 'ok' ? `<td class="r">${sgn(p.value, dp)}</td><td class="r mod-spreads-mt">${ok(p.usd_per_mt) ? sgn(p.usd_per_mt, 2) : '<span class="withheld"><b>n/a</b></span>'}</td>` : `<td class="r" colspan="2"><span class="withheld"><b>n/a</b></span></td>`}</tr>
        ${p.state === 'ok' ? '' : `<tr class="mod-spreads-off"><td></td><td colspan="3" class="mod-spreads-why">${tidy(p.reason)}</td></tr>`}`).join('');
    }).join('');
    const sessions = [...new Set(Object.values(S.calendar || {}).filter(e => e.state === 'ok').map(e => e.observation_date))];
    const table = `<h3>Calendar spreads ${chip(beans?.kind_label)} ${sessions.map(d => chip(dShort(d))).join(' ')}</h3>
      <div class="tablewrap"><table class="mod-spreads-t"><thead><tr><th>Pair</th><th>Contracts</th><th class="r">Far − near</th><th class="r">USD/MT</th></tr></thead><tbody>${rows}</tbody></table></div>
      <p class="fine">Struck only on a session where both named contracts printed, in the venue's unit; USD/MT is the repo's conversion of the same legs. Gross of storage and financing. Delayed close, not a settlement.</p>`;

    // ── substitutes: oil share, palm, soy/corn, dollar ──
    const os = S.oil_share, ps = S.palm_soy, sc = S.soy_corn, dx = S.dollar;
    const sub = [];
    sub.push(`<dt>Oil share of board crush</dt><dd>${os?.state === 'ok'
      ? `<span class="num">${fx(os.share * 100, 1)}</span><span class="unit">% of product value</span> ${age(os.age_days)}<span class="mod-spreads-why">Oil over oil plus meal value, ${os.contracts.map(esc).join('/')}, ${dShort(os.session)}.</span>`
      : na(os?.reason || 'not exported')}</dd>`);
    sub.push(`<dt>Soy oil over palm oil</dt><dd>${ps?.state === 'ok'
      ? `${sgn(ps.gap_usd_mt, 1)}<span class="unit">USD/MT</span> ${age(ps.age_days)}<span class="mod-spreads-why">Soy oil ${esc(ps.soy_oil_contract || 'front month')} ${fx(ps.soy_oil_usd_mt, 1)}, palm ${esc(ps.palm_contract || ps.palm_ticker || 'front month')} ${fx(ps.palm_usd_mt, 1)}, both ${dShort(ps.session)}${ps.palm_volume === 0 ? '; palm volume 0' : ''}.</span>`
      : na(ps?.reason || 'not exported')}</dd>`);
    const nc = sc?.new_crop, fr = sc?.front;
    sub.push(`<dt>Soy/corn, new crop${nc?.near ? ` <span class="mod-spreads-k">${esc(nc.near)} / ${esc(nc.far)}</span>` : ''}</dt><dd>${nc?.state === 'ok'
      ? `<span class="num">${fx(nc.ratio, 2)}</span><span class="unit">ratio</span><span class="mod-spreads-why">${dShort(nc.session)}, both cents/bu.</span>`
      : na(nc?.reason || 'not exported')}${fr?.state === 'ok'
      ? `<span class="mod-spreads-why">Nearby ${esc(fr.near || 'ZS=F')}/${esc(fr.far || 'ZC=F')}: <span class="num">${fx(fr.ratio, 2)}</span>, ${dShort(fr.session)}. Context, not the acreage signal.</span>` : ''}</dd>`);
    sub.push(`<dt>Dollar index</dt><dd>${dx?.state === 'ok'
      ? `<span class="num">${fx(dx.level, 2)}</span><span class="unit">index, ${dShort(dx.date)}</span> ${age(dx.age_days)}${ok(dx.change) ? `<span class="mod-spreads-why">${sgn(dx.change, 2)} (${dx.change_pct >= 0 ? '+' : '−'}${fx(Math.abs(dx.change_pct), 2)}%) vs ${dShort(dx.prev_date)}.</span>` : ''}<span class="mod-spreads-why">FRED ${esc(dx.series_id)}, broad trade-weighted, not the ICE DXY.${dx.age_days > 4 ? ` Age: ${tidy(dx.stale_reason)}.` : ''}</span>`
      : na(dx?.reason || 'not exported')}</dd>`);

    // MATIF rapeseed (ECO, Layer 37): EUR/t as Euronext quotes it; the front month's USD/MT is the builder's
    // (analysis.matif_curve) at the ECB EUR/USD of that month's own session, or n/a with its reason.
    const mt = S.matif;
    const matifUsd = m => {
      const f = m.months?.[0];
      if (!f || !ok(m.usd_per_mt) || !f.eur_usd) return `USD/MT <b>n/a</b>: ${tidy(m.usd_reason || 'not converted')}.`;
      return `${esc(monthName(f.contract_month))} <span class="num">${fx(m.usd_per_mt, 1)}</span><span class="unit">USD/MT</span> at the ECB ${fx(f.eur_usd.usd_per_eur, 4)} USD per EUR of ${dShort(f.eur_usd.observed_on)}, the same session as its ${fx(f.last, 2)} EUR/t.`;
    };
    sub.push(`<dt>MATIF rapeseed <span class="mod-spreads-k">${esc(mt?.contract || 'ECO')}</span></dt><dd>${mt?.state === 'ok'
      ? `<span class="mod-spreads-strip">${mt.months.map(m => `<span><span class="mod-spreads-mo">${esc(monthName(m.contract_month))}</span> <span class="num">${fx(m.last, 2)}</span>${m.stale ? ` ${chip(dShort(m.session), 'chip--warn')}` : ''}</span>`).join('')}</span><span class="unit">${esc(mt.unit)}</span> ${chip(mt.kind_label)} ${chip(dShort(mt.curve_session))} ${age(mt.age_days)}
        <span class="mod-spreads-why">${mt.spreads.map(sp => `${esc(monthName(sp.far).split(' ')[0])} ${sp.far_minus_near >= 0 ? 'over' : 'under'} ${esc(monthName(sp.near).split(' ')[0])} ${sgn(sp.far_minus_near, 2)}`).join(', ')}${mt.spreads.length ? ' EUR/t, same session. ' : ''}Last on-book trade, not a settlement. ${matifUsd(mt)}${mt.refresh && mt.refresh.ok === false ? ` ${tidy(mt.refresh.reason)}.` : ''}</span>`
      : na(mt?.reason || 'not exported')}</dd>`);

    el.innerHTML = `<h3>Spreads and substitutes</h3>${headline}${table}
      <h3>What soy prices against</h3><dl class="mod-spreads-subs">${sub.join('')}</dl>`;
    MW.remeasure();

    function spark(points, breaks) {
      const W = 300, H = 34, vals = points.map(p => p[1]);
      const lo = Math.min(0, ...vals), hi = Math.max(0, ...vals), span = hi - lo || 1;
      const X = i => 2 + (i * (W - 4)) / (points.length - 1), Y = v => H - 3 - ((v - lo) / span) * (H - 6);
      // A session with two different stored closes is a gap, not a point: break the line across it.
      const brk = new Set(breaks);
      let d = '';
      points.forEach(([day, v], i) => {
        const gap = i > 0 && [...brk].some(b => b > points[i - 1][0] && b < day);
        d += `${i === 0 || gap ? 'M' : 'L'}${X(i).toFixed(1)},${Y(v).toFixed(1)}`;
      });
      const last = points.at(-1);
      return `<svg viewBox="0 0 ${W} ${H}" role="img" aria-label="Spread history, ${points.length} sessions">
        <line x1="0" x2="${W}" y1="${Y(0).toFixed(1)}" y2="${Y(0).toFixed(1)}" stroke="var(--rule)" vector-effect="non-scaling-stroke"/>
        <path d="${d}" fill="none" stroke="var(--green)" stroke-width="1.5" vector-effect="non-scaling-stroke"/>
        <circle cx="${X(points.length - 1).toFixed(1)}" cy="${Y(last[1]).toFixed(1)}" r="2.5" fill="var(--ink)"/></svg>`;
    }
  },
});
