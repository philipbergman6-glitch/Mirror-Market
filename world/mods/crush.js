/* Mirror World mod: crush. Owned by the "demand" tab. Contract: mods/README.md.
   US crush volumes (USDA NASS monthly; NOPA members via press reprint) and the oil share of crush value
   (CBOT named contracts and Dalian, each struck on one session's legs, with a 1-year range).
   Data: data/crush.json, written by mods/export_crush.py. Nothing here converts a unit: tonnes are only
   rescaled to kt / Mt for display, and the share is the exporter's.
   Renders into: the US room, the China room, and #mod-crush at the Hedge desk once core adds that slot. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'crush',
  async init(MW) {
    const { esc, tidy, dShort, monthName, f0, f1, fx, ok, chip } = MW.h;
    let C;
    try { C = await MW.json('crush'); } catch (e) { C = { error: e.message }; }

    const isOk = b => b && b.state === 'ok';
    const NA = why => `<span class="reason">n/a: ${tidy(why || 'no reason recorded')}</span>`;
    const gap = () => '<span class="withheld"><b>n/a</b></span>';
    const ED = String(MW.edition?.date || MW.D.generated_at || '').slice(0, 10);
    const monthEnd = ym => { const [y, m] = ym.split('-').map(Number); return new Date(Date.UTC(y, m, 0)).toISOString().slice(0, 10); };
    const daysTo = iso => Math.round((Date.parse(ED) - Date.parse(iso)) / 864e5);
    // The exporter withholds past budget on its run day; re-check against the edition so an old file cannot sneak through.
    const fresh = (b, iso) => isOk(b) && !(b.budget_days && daysTo(iso) > b.budget_days);
    const stale = (b, iso) => `${b.kind || 'figure'} for ${monthName(iso)} is ${daysTo(monthEnd(iso))} days past month end, budget ${b.budget_days} days`;
    const kt = t => ok(t) ? (Math.abs(t) >= 1e6 ? `<span class="num">${fx(t / 1e6, 2)}</span><span class="unit">Mt</span>` : `<span class="num">${f0(t / 1e3)}</span><span class="unit">kt</span>`) : gap();
    const chg = (v, what) => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : v < 0 ? '−' : ''}${f1(Math.abs(v))}%</span> <span class="fine">${what}</span>` : '';
    const pctS = v => `${f1(v * 100)}%`;
    const fold = (sum, body) => `<details class="mod-crush-more"><summary>${sum}</summary>${body}</details>`;
    const src = list => `<ul class="mod-crush-src">${list.filter(Boolean).map(s => `<li><a href="${esc(s.url)}" target="_blank" rel="noopener">${esc(s.name)}</a>${s.retrieved_at ? `, retrieved ${dShort(s.retrieved_at)}` : ''}${s.snippet ? `<br><q>${esc(s.snippet)}</q>` : ''}</li>`).join('')}</ul>`;

    if (C.error) {
      const msg = `<h3>Crush volumes and oil share</h3><p class="reason">n/a: the crush edition did not load (${esc(C.error)}).</p>`;
      const hedge = document.getElementById('mod-crush'); if (hedge) hedge.innerHTML = msg;
      MW.on('room', iso => { if (iso === 'US' || iso === 'CN') append(iso, msg); });
      if (MW.room === 'US' || MW.room === 'CN') append(MW.room, msg);
      MW.remeasure(); return;
    }
    const N = C.nass, P = C.nopa, S = C.oil_share || {};
    const nOk = fresh(N, N?.month && monthEnd(N.month)), pOk = fresh(P, P?.month && monthEnd(P.month));
    const nWhy = isOk(N) && !nOk ? stale(N, N.month) : N?.reason;
    const pWhy = isOk(P) && !pOk ? stale(P, P.month) : P?.reason;

    // ── pieces ──
    const nassLine = () => nOk
      ? `${kt(N.rows.beans_crushed.t)} of soybeans crushed in ${monthName(N.month)}, ${chg(N.rows.beans_crushed.yoy_pct, 'y/y')}, ${chg(N.rows.beans_crushed.mom_pct, `on ${monthName(N.prior_month).split(' ')[0]}`)}`
      : `US crush (NASS): ${gap()} <span class="fine">${tidy(nWhy)}</span>`;
    const nopaLine = () => pOk
      ? `NOPA members: ${kt(P.crush_t)} in ${monthName(P.month)} (<span class="num">${fx(P.crush_mbu, 2)}</span><span class="unit">M bu</span>), ${chg(P.yoy_pct, 'y/y')}, ${chg(P.mom_pct, `on ${monthName(P.prior_month || '').split(' ')[0] || 'prior month'}`)}`
      : `NOPA members: ${gap()} <span class="fine">${tidy(pWhy)}</span>`;
    // CBOT's named set has traded all year; a Dalian month lists later, so its range runs from the listing.
    const rangeTxt = r => r ? `${daysTo(r.start) < 330 ? `Range since ${dShort(r.start)}` : '1-year range'} ${pctS(r.low)} (${dShort(r.low_on)}) to ${pctS(r.high)} (${dShort(r.high_on)}), ${r.n} sessions` : '';
    const shareDd = (s, name) => {
      if (!isOk(s)) return `<dd>${gap()} <span class="fine">${tidy(s?.reason || 'not exported')}</span></dd>`;
      if (daysTo(s.session) > 4) return `<dd>${gap()} <span class="fine">${name} session ${dShort(s.session)} is ${daysTo(s.session)} days before the edition, budget 4 days</span></dd>`;
      return `<dd><span class="num">${f1(s.share * 100)}</span><span class="unit">%</span> <span class="fine">${esc(s.contracts.join('/'))}, ${dShort(s.session)}</span>${s.range ? `<span class="mod-crush-why">${rangeTxt(s.range)}.</span>${spark(s.range, s.share)}` : `<span class="mod-crush-why">No range: ${tidy(s.range_reason)}.</span>`}</dd>`;
    };
    const shareBlock = (order = ['cbot', 'dalian']) => `<dl class="facts mod-crush-facts">${order.map(k => `<dt>${k === 'cbot' ? 'CBOT' : 'Dalian'}</dt>${shareDd(S[k], k === 'cbot' ? 'CBOT' : 'Dalian')}`).join('')}</dl>
      <p class="fine">Oil's value over oil plus meal value for one bushel's products, on one session's three legs (${f1(100 * (S.cbot?.yields?.oil ?? 0.1833))}% oil, ${f1(100 * (S.cbot?.yields?.meal ?? 0.7333))}% meal by weight). Rising: oil, where biofuel demand lands, carries more of the crush. Falling: meal does. Board, delayed close, not a settlement.</p>`;
    function spark(r, now) {
      const pts = (r.points || []).filter(p => ok(p[1]));
      if (pts.length < 2) return '';
      const W = 260, H = 30, vals = pts.map(p => p[1]), lo = Math.min(...vals), hi = Math.max(...vals), span = hi - lo || 1;
      const X = i => 2 + (i * (W - 4)) / (pts.length - 1), Y = v => H - 3 - ((v - lo) / span) * (H - 6);
      const d = pts.map((p, i) => `${i ? 'L' : 'M'}${X(i).toFixed(1)},${Y(p[1]).toFixed(1)}`).join('');
      return `<svg class="mod-crush-spark" viewBox="0 0 ${W} ${H}" role="img" aria-label="Oil share, ${pts.length} sessions, low ${pctS(lo)}, high ${pctS(hi)}, now ${pctS(now)}"><path d="${d}" fill="none" stroke="var(--green)" stroke-width="1.5" vector-effect="non-scaling-stroke"/><circle cx="${X(pts.length - 1).toFixed(1)}" cy="${Y(pts.at(-1)[1]).toFixed(1)}" r="2.5" fill="var(--ink)"/></svg>`;
    }
    const nassTable = () => {
      const R = [['beans_crushed', 'Soybeans crushed'], ['oil_produced', 'Crude oil produced'], ['meal_produced', 'Meal produced']];
      return `<div class="mod-crush-tw"><table class="mod-crush-t"><thead><tr><th></th><th class="r">${esc(monthName(N.month))}</th><th class="r">${esc(monthName(N.prior_month))}</th><th class="r">${esc(monthName(N.year_ago_month))}</th><th class="r">y/y</th></tr></thead><tbody>
        ${R.map(([k, l]) => { const r = N.rows[k]; return `<tr><td>${l}</td><td class="r">${kt(r.t)}</td><td class="r">${kt(r.prior_t)}</td><td class="r">${kt(r.year_ago_t)}</td><td class="r">${chg(r.yoy_pct, '')}</td></tr>`; }).join('')}
      </tbody></table></div>`;
    };
    const nassBars = () => {
      const h = N.history || [], max = Math.max(...h.map(x => x.beans_t));
      return `<ul class="bars mod-crush-bars">${h.map(x => `<li><span>${esc(monthName(x.m))}</span><span class="bar"><i style="width:${(100 * x.beans_t / max).toFixed(1)}%"></i></span><span class="v">${f0(x.beans_t / 1e3)} kt</span></li>`).join('')}</ul>`;
    };

    // ── US room ──
    const usRoom = () => `<section class="mod-crush-room" aria-label="US crush volumes and oil share">
      <h3>Crush volumes ${nOk ? `${chip(N.kind)} ${chip(monthName(N.month))}` : ''}</h3>
      <p class="mod-crush-lede">${nassLine()}.</p>
      ${nOk ? nassTable() : ''}
      <p class="mod-crush-lede">${nopaLine()}.${pOk ? ` ${chip(P.kind)}` : ''}</p>
      ${nOk ? fold('Last 13 months, soybeans crushed', `${nassBars()}<p class="fine">${tidy(N.note)} Short tons and pounds to tonnes via the repo's factors. NASS release of ${dShort(N.released)}.</p>`) : ''}
      <h3>Oil share of crush value ${chip(S.cbot?.kind_label || 'board · delayed close')}</h3>
      ${shareBlock()}
      ${fold('Sources', src([nOk && { ...N.source, snippet: N.rows.beans_crushed.snippet }, ...(pOk ? P.sources : []),
        pOk && { name: 'Why a reprint', url: 'https://www.nopa.org/news', snippet: P.why_reprint }]) + `<p class="fine">Oil share: ${esc(S.cbot?.method || '')}. Range: ${esc(S.cbot?.range_rule || '')}.</p>`)}
    </section>`;
    // ── China room ──
    const cnRoom = () => `<section class="mod-crush-room" aria-label="Oil share of crush value">
      <h3>Oil share of crush value ${chip(S.dalian?.kind_label || 'board · delayed close')}</h3>
      ${shareBlock(['dalian', 'cbot'])}
      ${isOk(S.dalian) ? `<p class="fine">Dalian ${esc(S.dalian.period_label)}: oil ${f0(S.dalian.closes_cny_mt.oil)}, meal ${f0(S.dalian.closes_cny_mt.meal)} CNY/MT on ${dShort(S.dalian.session)}. A ratio of one session's legs needs no FX. Range: ${esc(S.dalian.range_rule)}.</p>` : ''}
    </section>`;
    function append(iso, html) {
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-crush-room')) return;
      body.insertAdjacentHTML('beforeend', html.startsWith('<section') ? html : `<section class="mod-crush-room">${html}</section>`);
      body.querySelectorAll('.mod-crush-room details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    }
    const onRoom = iso => { if (iso === 'US') append(iso, usRoom()); else if (iso === 'CN') append(iso, cnRoom()); };
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room);

    // ── Hedge desk slot (#mod-crush; requested from core) ──
    const hedge = document.getElementById('mod-crush');
    if (hedge) {
      hedge.innerHTML = `<h3>Oil share of crush value ${chip(S.cbot?.kind_label || 'board · delayed close')}</h3>
        ${shareBlock()}
        <p class="mod-crush-lede">${nopaLine()}.</p>
        <p class="fine">${nOk ? `USDA, all plants: ${kt(N.rows.beans_crushed.t)} in ${monthName(N.month)}, ${chg(N.rows.beans_crushed.yoy_pct, 'y/y')}.` : `USDA: n/a, ${tidy(nWhy)}.`} <button type="button" class="mod-crush-open" data-room="US">Open the US room</button> for oil and meal output.</p>`;
      hedge.querySelectorAll('details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    }
    MW.remeasure();
  },
});
