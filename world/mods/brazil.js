/* Mirror World mod: brazil. Owned by the "brazil" tab. Contract: mods/README.md.
   Renders into <div class="mod-brazil-br"> appended to #slot-br (Origins / Brazil) and, on the BR room,
   <section class="mod-brazil-room">. Data: data/brazil.json, written by mods/export_brazil.py.
   Nothing here converts a unit: every USD/MT came through the repo's Source.to_usd_mt at the row's own
   date's FX; tonnes are shown as Mt by the same /1e6 display scaling the core uses. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'brazil',
  async init(MW) {
    const { esc, tidy, dShort, dLong, monthName, f0, f1, fx, ok, usd, chip, age } = MW.h;
    const slot = document.getElementById('slot-br');
    let B, loadErr = null;
    try { B = await MW.json('brazil'); } catch (e) { loadErr = e.message; }

    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    const pct = v => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">%</span>` : gap();
    const mt = v => ok(v) ? `<span class="num">${fx(v / 1e6, 1)}</span><span class="unit">Mt</span>` : gap();
    const cbu = (v, sign = true) => ok(v) ? `<span class="num">${sign && v > 0 ? '+' : ''}${f0(v)}</span><span class="unit">¢/bu</span>` : gap();
    const spct = v => ok(v) ? pct(v) : gap('CONAB left this cell blank');
    const pp = v => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : ''}${f1(v)}</span><span class="unit">pts</span>` : gap();
    const sgnNum = (v, dp = 1, unit = '') => ok(v) ? `<span class="num ${v > 0 ? 'up' : v < 0 ? 'down' : ''}">${v > 0 ? '+' : ''}${fx(v, dp)}</span>${unit ? `<span class="unit">${unit}</span>` : ''}` : gap();
    const ageOf = s => (s && s.state === 'ok' ? age(s.age_days, s.age_budget_days) : '');
    const MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
    const monShort = ym => MON[+ym.slice(5, 7) - 1];
    const monLong = ym => ['January', 'February', 'March', 'April', 'May', 'June', 'July', 'August', 'September', 'October', 'November', 'December'][+ym.slice(5, 7) - 1];
    const srcLine = s => s ? `<li><b>${esc(s.name)}</b>: <a href="${esc(s.url)}" target="_blank" rel="noopener">${esc(s.url.replace(/^https?:\/\//, '').slice(0, 64))}</a>. Retrieved ${dShort(s.retrieved_at)} ${esc(String(s.retrieved_at).slice(11, 16))} UTC. <span class="mod-brazil-snip">"${esc(s.snippet)}"</span></li>` : '';
    const stale = s => s && s.state === 'ok' && ok(s.age_days) && s.age_days > s.age_budget_days;
    const staleWhy = (s, what) => `${what}: ${s.age_days} days old, budget ${s.age_budget_days} days`;
    const sources = () => [B.premiums, B.ports, B.progress.conab, B.progress.agrural, B.abiove, B.anec].filter(s => s && s.state === 'ok').map(s => srcLine(s.source)).join('');

    // ── Paranaguá FOB premium by shipment month: the one idea ──
    function premiumFigure(P, wide) {
      const rows = P.months.filter(m => P.forward.includes(m.shipment));
      if (!rows.length) return NA('no forward shipment month on the CMA page');
      const W = wide ? 440 : (MW.narrow ? 320 : 400), L = 6, R = 6, T = 18, Bm = 24;
      const vals = rows.map(m => m.premium_c_bu), hi = Math.max(0, ...vals), lo = Math.min(0, ...vals), span = (hi - lo) || 1;
      const plot = 84, under = lo < 0 ? 16 : 0, H = T + plot + under + Bm; // room under the lowest bar for its value
      const y = v => T + plot * (hi - v) / span, bw = (W - L - R) / rows.length;
      const bars = rows.map((m, i) => {
        const x = L + i * bw + bw * 0.22, w = bw * 0.56, y0 = y(0), yv = y(m.premium_c_bu);
        const top = Math.min(y0, yv), h = Math.max(1, Math.abs(yv - y0)), neg = m.premium_c_bu < 0;
        const ty = neg ? yv + 12 : yv - 5;
        const yr = i === 0 || rows[i - 1].shipment.slice(0, 4) !== m.shipment.slice(0, 4) ? ` ${m.shipment.slice(2, 4)}` : '';
        return `<rect class="${neg ? 'is-neg' : 'is-pos'}" x="${x.toFixed(1)}" y="${top.toFixed(1)}" width="${w.toFixed(1)}" height="${h.toFixed(1)}" rx="1.5"><title>${esc(monthName(m.shipment))} shipment: ${m.premium_c_bu > 0 ? '+' : ''}${f0(m.premium_c_bu)} cents/bu over CBOT, ${dShort(m.as_of)}</title></rect>
          <text class="mod-brazil-v" x="${(x + w / 2).toFixed(1)}" y="${ty.toFixed(1)}" text-anchor="middle">${m.premium_c_bu > 0 ? '+' : ''}${f0(m.premium_c_bu)}</text>
          <text class="mod-brazil-ax" x="${(x + w / 2).toFixed(1)}" y="${H - 10}" text-anchor="middle">${monShort(m.shipment)}${yr}</text>`;
      }).join('');
      const label = `Paranaguá FOB premium over CBOT soybeans by shipment month, cents per bushel, as of ${dLong(P.as_of)}: ${rows.map(m => `${monthName(m.shipment)} ${m.premium_c_bu > 0 ? '+' : ''}${f0(m.premium_c_bu)}`).join(', ')}.`;
      return `<figure class="mod-brazil-prem"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${esc(label)}">
          <line class="mod-brazil-zero" x1="0" x2="${W}" y1="${y(0).toFixed(1)}" y2="${y(0).toFixed(1)}"/>
          <text class="mod-brazil-ax" x="${W}" y="${(y(0) - 4).toFixed(1)}" text-anchor="end">CBOT</text>${bars}
        </svg></figure>`;
    }
    function premiumLede(P) {
      const rows = P.months.filter(m => P.forward.includes(m.shipment));
      if (!rows.length) return '';
      const first = rows[0], low = rows.reduce((a, m) => (m.premium_c_bu < a.premium_c_bu ? m : a), rows[0]);
      const ou = v => v >= 0 ? `<b class="num">${f0(v)} ¢/bu</b> over` : `<b class="num">${f0(-v)} ¢/bu</b> under`;
      return `<p class="mod-brazil-lede">${monLong(first.shipment)} loading at Paranaguá is quoted ${ou(first.premium_c_bu)} CBOT.${low !== first ? ` ${monLong(low.shipment)} is the low of the curve, ${ou(low.premium_c_bu)}.` : ''}</p>`;
    }
    function premiumTable(P, withPrev) {
      return `<div class="tablewrap"><table class="mod-brazil-t"><thead><tr><th>Shipment</th><th class="r">Premium</th><th class="r">Day change</th><th>As of</th></tr></thead><tbody>${P.months.map(m => `<tr${P.forward.includes(m.shipment) ? '' : ' class="is-off"'}><td>${esc(monthName(m.shipment))}</td><td class="r">${cbu(m.premium_c_bu)}</td><td class="r">${ok(m.change_c_bu) ? sgnNum(m.change_c_bu, 0, '¢/bu') : gap()}${withPrev && ok(m.prev_c_bu) ? `<br><span class="fine">from ${m.prev_c_bu > 0 ? '+' : ''}${f0(m.prev_c_bu)} on ${dShort(m.prev_as_of)}</span>` : ''}</td><td>${dShort(m.as_of)} ${age(m.age_days, P.age_budget_days)}</td></tr>`).join('')}</tbody></table></div>`;
    }
    function premiumBlock(P) {
      if (!P || P.state !== 'ok') return `<h3>Paranaguá FOB premium</h3>${NA(P ? P.reason : 'no premium data in this edition')}`;
      return `<h3>Paranaguá FOB premium ${chip(P.kind)} ${chip(dShort(P.as_of))} ${ageOf(P)}</h3>
        ${premiumLede(P)}${premiumFigure(P)}
        <p class="fine">Cents per bushel over CBOT soybeans, FOB Paranaguá, by shipment month. CMA via Sistema FAEP: one source; others quote differently.</p>
        <p class="fine mod-brazil-out"><b>Outright USD/MT: n/a.</b> ${tidy(P.outright.reason)}.</p>
        <details class="mod-brazil-more"><summary>Every month and the day change</summary>${premiumTable(P, false)}${(() => { const cur = P.months.find(m => m.shipment === B.edition_date.slice(0, 7)); return cur ? `<p class="fine">${esc(monthName(cur.shipment))} is the current month (last printed ${dShort(cur.as_of)}), so it is listed but not charted.</p>` : ''; })()}</details>`;
    }

    // ── Santos and Rio Grande: port bids on truck ──
    function portRow(r, wantBasis) {
      return `<dt>${esc(r.port)} <span class="fine">${esc(r.state)}</span></dt><dd>${ok(r.usd_mt) ? usd(r.usd_mt) : gap(B.ports.why_usd)} <span class="fine"><span class="num">${fx(r.brl_sc, 2)}</span> R$/60 kg · <span class="num">${f0(r.brl_mt)}</span> BRL/MT</span>${!wantBasis ? '' : ok(r.basis_usd_mt) ? `<br><span class="fine">${sgnNum(r.basis_usd_mt, 1, 'USD/MT')} over CBOT ${esc(B.ports.board_contract)}, same session</span>` : `<br><span class="fine">Over CBOT: ${gap(B.ports.why_board)}</span>`}</dd>`;
    }
    function portsTable(Po, full) {
      return `<div class="tablewrap"><table class="mod-brazil-t"><thead><tr><th>Port</th><th class="r">USD/MT</th><th class="r">R$/60 kg</th><th class="r">Over CBOT${Po.board_contract ? ` ${esc(Po.board_contract)}` : ''}</th>${full ? '<th class="r">Day, R$</th><th class="r">1 week</th><th class="r">1 month</th>' : ''}</tr></thead><tbody>${Po.rows.map(r => `<tr><td>${esc(r.port)} <span class="fine">${esc(r.state)}</span></td><td class="r">${ok(r.usd_mt) ? `<span class="num">${f1(r.usd_mt)}</span>` : gap()}</td><td class="r"><span class="num">${fx(r.brl_sc, 2)}</span></td><td class="r">${ok(r.basis_usd_mt) ? sgnNum(r.basis_usd_mt, 1) : gap(Po.why_board)}</td>${full ? `<td class="r">${sgnNum(r.change_brl_sc, 2)}</td><td class="r">${sgnNum(r.change_1w_pct, 1, '%')}</td><td class="r">${sgnNum(r.change_1m_pct, 1, '%')}</td>` : ''}</tr>`).join('')}</tbody></table></div>`;
    }
    function fxNote(Po) {
      return `Converted at the BRL rate of ${dShort(Po.fx_observed_on)}${Po.fx_label ? ` (${tidy(Po.fx_label)})` : ''}. CBOT leg: ${ok(Po.board_usd_mt) ? `<span class="num">${f1(Po.board_usd_mt)}</span> USD/MT` : gap(Po.why_board_leg || Po.why_board)}, ${esc(Po.board_label)}.`;
    }
    function portsBlock(Po) {
      if (!Po || Po.state !== 'ok') return `<h3>Santos and Rio Grande</h3>${NA(Po ? Po.reason : 'no port bids in this edition')}`;
      const head = Po.rows.filter(r => ['Santos', 'Rio Grande'].includes(r.port));
      return `<h3>Santos and Rio Grande, on truck ${chip(Po.kind)} ${chip(dShort(Po.as_of))} ${ageOf(Po)}</h3>
        <dl class="facts mod-brazil-facts">${head.map(r => portRow(r, true)).join('')}</dl>
        <span class="reason">${tidy(Po.caveat)}</span>
        <details class="mod-brazil-more"><summary>All six ports on the AgRural table</summary>${portsTable(Po, false)}<p class="fine">${fxNote(Po)} AgRural port bids, ${dShort(Po.as_of)}.</p></details>`;
    }

    // ── Planting / harvest progress ──
    function progressBar(n, stage) {
      const mark = (v, cls, t) => ok(v) ? `<i class="${cls}" style="left:${Math.min(100, Math.max(0, v)).toFixed(1)}%" title="${esc(t)}"></i>` : '';
      return `<div class="mod-brazil-track" role="img" aria-label="${esc(`${f1(n.this_week)}% ${stage}; a year ago ${f1(n.year_ago)}%; 5-year average ${f1(n.avg5)}%`)}"><span style="width:${Math.min(100, n.this_week).toFixed(1)}%"></span>${mark(n.year_ago, 'is-ly', `a year ago ${f1(n.year_ago)}%`)}${mark(n.avg5, 'is-avg', `5-year average ${f1(n.avg5)}%`)}</div>`;
    }
    function stateTable(st, full) {
      return `<div class="tablewrap"><table class="mod-brazil-t"><thead><tr><th>State</th><th class="r">This week</th>${full ? '<th class="r">Week before</th><th class="r">A year ago</th>' : ''}<th class="r">5-yr avg</th><th class="r">vs avg</th></tr></thead><tbody>${st.states.map(r => `<tr><td>${esc(r.name)}</td><td class="r">${spct(r.this_week)}</td>${full ? `<td class="r">${spct(r.prior_week)}</td><td class="r">${spct(r.year_ago)}</td>` : ''}<td class="r">${spct(r.avg5)}</td><td class="r">${ok(r.this_week) && ok(r.avg5) ? pp(r.this_week - r.avg5) : gap('CONAB left a cell blank')}</td></tr>`).join('')}</tbody></table></div>`;
    }
    function progressBlock(C, A) {
      const okC = C && C.state === 'ok', okA = A && A.state === 'ok';
      if (!okC && !okA) return `<h3>Planting progress</h3>${NA(C ? C.reason : 'no CONAB progress')}${NA(A ? A.reason : 'no AgRural progress')}`;
      let out = '';
      if (okC && stale(C)) {
        const st = C.stages[C.stages.length - 1];
        out += `<h3>Planting ${esc(C.crop_year)} ${chip(C.kind)}</h3><p>${gap(staleWhy(C, `CONAB, week to ${dShort(st.dates.this_week)}`))}</p>`;
      } else if (okC) {
        const st = C.stages[C.stages.length - 1], n = st.national, word = st.stage;
        out += `<h3>${word === 'planted' ? 'Planting' : 'Harvest'} ${esc(C.crop_year)} ${chip(C.kind)} ${chip(dShort(st.dates.this_week))} ${ageOf(C)}</h3>
          <p class="mod-brazil-prog"><span class="big">${f1(n.this_week)}</span><span class="unit">% ${word}</span> <span class="fine">a year ago <span class="num">${f1(n.year_ago)}</span>%, 5-yr avg <span class="num">${f1(n.avg5)}</span>%, week before <span class="num">${f1(n.prior_week)}</span>%</span></p>
          ${progressBar(n, word)}
          <p class="fine mod-brazil-key"><span class="k-ly">a year ago</span><span class="k-avg">5-year average</span> CONAB, week to ${dShort(st.dates.this_week)}, ${esc(C.coverage || '')}.</p>`;
      } else out += `<h3>Planting progress</h3>${NA(C ? C.reason : 'no CONAB progress')}`;
      out += okA && stale(A) ? `<p class="fine mod-brazil-ag">AgRural ${chip(A.kind)}: ${gap(staleWhy(A, `survey to ${dShort(A.as_of)}`))}</p>`
        : okA
        ? `<p class="fine mod-brazil-ag">AgRural ${chip(A.kind)} ${ageOf(A)}: <span class="num">${f1(A.this_week)}</span>% of its projected area by ${dShort(A.as_of)} (week before <span class="num">${f1(A.prior_week)}</span>%, a year ago <span class="num">${f1(A.year_ago)}</span>%). Its own survey and area base: shown beside CONAB, not averaged.</p>`
        : NA(A ? A.reason : 'no AgRural progress');
      if (okC && !stale(C)) out += `<details class="mod-brazil-more"><summary>By state, against the 5-year average</summary>${stateTable(C.stages[C.stages.length - 1], false)}<p class="fine">${C.stages[C.stages.length - 1].states.length} states, most advanced first. % of area; points against the 5-year average.</p></details>`;
      return out;
    }

    // ── ABIOVE outlook ──
    const ABI_ROWS = [['crush', 'Crush'], ['meal_exports', 'Meal exports'], ['oil_exports', 'Oil exports']];
    const ABI_FULL = [['bean_production', 'Soybean production'], ['crush', 'Soybean crush'], ['bean_exports', 'Soybean exports'], ['meal_production', 'Meal production'], ['meal_exports', 'Meal exports'], ['meal_domestic', 'Meal, domestic use'], ['oil_production', 'Oil production'], ['oil_exports', 'Oil exports'], ['oil_domestic', 'Oil, domestic use']];
    function abioveTable(A, rows, years) {
      return `<div class="tablewrap"><table class="mod-brazil-t"><thead><tr><th class="mod-brazil-unit">Million t</th>${years.map(y => `<th class="r">${esc(y)}${A.outlook_years.includes(+y) ? '' : ' <span class="fine">balance</span>'}</th>`).join('')}</tr></thead><tbody>${rows.map(([k, l]) => `<tr><td>${esc(l)}</td>${years.map(y => `<td class="r">${mt(A.years[y]?.[k])}</td>`).join('')}</tr>`).join('')}</tbody></table></div>`;
    }
    function abioveBlock(A) {
      if (!A || A.state !== 'ok') return `<h3>ABIOVE outlook</h3>${NA(A ? A.reason : 'no ABIOVE balance in this edition')}`;
      const ys = A.outlook_years.map(String), a = A.years[ys[0]], b = A.years[ys[1]];
      return `<h3>ABIOVE outlook ${chip(A.kind)} ${chip(dShort(A.as_of))} ${ageOf(A)}</h3>
        <p class="mod-brazil-lede">ABIOVE, the crushers' association, projects the crush at <b class="num">${fx(b.crush / 1e6, 1)} Mt</b> in ${esc(ys[1])}, from <b class="num">${fx(a.crush / 1e6, 1)} Mt</b> in ${esc(ys[0])}, with meal exports at <b class="num">${fx(b.meal_exports / 1e6, 1)} Mt</b>.</p>
        ${abioveTable(A, ABI_ROWS, ys)}
        <p class="fine">ABIOVE projection, calendar years, million tonnes. Industry estimate, revised about monthly (last ${dShort(A.as_of)}).</p>`;
    }

    // ── ANEC weekly shipments, all ports (room only; the logistics panel carries the one-line version) ──
    const ANEC_ROWS = [['beans', 'Soybeans'], ['meal', 'Soybean meal'], ['corn', 'Corn']];
    const ktv = v => ok(v) ? `<span class="num">${f0(v / 1e3)}</span><span class="unit">kt</span>` : gap('ANEC prints a dash');
    function anecBlock(N) {
      const h = `<h3 class="mod-brazil-rh">Shipments, all ports ${N && N.state === 'ok' ? `${chip(N.kind)} ${chip(`week ${N.week}`)}` : ''}</h3>`;
      if (!N || N.state !== 'ok') return h + NA(N ? N.reason : 'no ANEC data in this edition');
      if (stale(N)) return h + `<p>${gap(`${staleWhy(N, `ANEC week ${N.week}/${N.year}, ${N.current_week.period.label}`)}. ANEC's statistics page and its sitemap both list week ${N.week} as the newest${N.pdf_last_modified ? ` (PDF posted ${dShort(new Date(N.pdf_last_modified).toISOString())})` : ''}`)}</p>`;
      const M = N.month, L = N.last_week, Cw = N.current_week;
      return h + `<div class="tablewrap"><table class="mod-brazil-t"><thead><tr><th>Thousand t</th><th class="r">${esc(L.period.label)}<br><span class="fine">last week</span></th><th class="r">${esc(Cw.period.label)}<br><span class="fine">scheduled</span></th><th class="r">${esc(M.name)}<br><span class="fine">shipped and scheduled</span></th><th class="r">${esc(M.name)} ${N.year - 1}</th></tr></thead><tbody>${ANEC_ROWS.map(([k, l]) => `<tr><td>${l}</td><td class="r">${ktv(L.t[k])}</td><td class="r">${ktv(Cw.t[k])}</td><td class="r">${ktv(M.t[k])}</td><td class="r">${ktv(M.year_ago_t[k])}</td></tr>`).join('')}</tbody></table></div>
        <p class="fine">ANEC weekly statistics, week ${N.week}/${N.year}, all Brazilian ports, tonnes shown in thousands. The current week and the month are line-up schedules (ANEC's footnote), not customs exports. Source: Cargonave.</p>`;
    }

    // ── Origins / Brazil sub-panel ──
    if (slot) {
      const box = document.createElement('div');
      box.className = 'mod-brazil-br';
      try {
        box.innerHTML = loadErr ? NA(`the Brazil edition did not load (${loadErr})`)
          : `${premiumBlock(B.premiums)}${portsBlock(B.ports)}${progressBlock(B.progress.conab, B.progress.agrural)}${abioveBlock(B.abiove)}
             <details class="mod-brazil-more mod-brazil-src"><summary>Sources and retrieval</summary><ul>${sources()}</ul></details>`;
      } catch (e) {
        box.innerHTML = NA(`the Brazil section could not render (${e.message})`);
        console.error('mod brazil:', e);
      }
      slot.append(box);
      box.addEventListener('toggle', () => MW.remeasure(), true);
      MW.remeasure();
    }

    // ── Brazil room: the fuller tables ──
    function onRoom(iso) {
      if (iso !== 'BR') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-brazil-room')) return;
      const sec = document.createElement('section');
      sec.className = 'mod-brazil-room';
      try {
        if (loadErr) sec.innerHTML = `<h3>Brazil origin detail</h3>${NA(`the Brazil edition did not load (${loadErr})`)}`;
        else {
          const P = B.premiums, Po = B.ports, C = B.progress.conab, Ag = B.progress.agrural, A = B.abiove;
          const st = C && C.state === 'ok' ? C.stages[C.stages.length - 1] : null;
          sec.innerHTML = `
            <h3>Paranaguá FOB premium ${P.state === 'ok' ? `${chip(P.kind)} ${chip(dShort(P.as_of))}` : ''}</h3>
            ${P.state === 'ok' ? `${premiumFigure(P, true)}<p class="fine">Cents per bushel over CBOT soybeans, FOB Paranaguá. CMA via Sistema FAEP: one source; others quote differently.</p><details class="mod-brazil-more"><summary>Every month and the day change</summary>${premiumTable(P, true)}<p class="fine">Page stamp ${esc(P.source.page_stamp || 'n/a')}. Outright USD/MT n/a: ${tidy(P.outright.reason)}.</p></details>` : NA(P.reason)}
            <h3 class="mod-brazil-rh">Port bids on truck ${Po.state === 'ok' ? `${chip(Po.kind)} ${chip(dShort(Po.as_of))}` : ''}</h3>
            ${Po.state === 'ok' ? `${portsTable(Po, true)}<span class="reason">${tidy(Po.caveat)}</span><p class="fine">${fxNote(Po)} Day change in R$/60 kg; week and month changes as AgRural prints them, %.</p>` : NA(Po.reason)}
            <h3 class="mod-brazil-rh">${st && st.stage === 'harvested' ? 'Harvest' : 'Planting'} by state ${C.state === 'ok' ? `${chip(C.kind)} ${chip(dShort(st.dates.this_week))}` : ''}</h3>
            ${st && stale(C) ? `<p>${gap(staleWhy(C, `CONAB, week to ${dShort(st.dates.this_week)}`))}</p>` : st ? `<p>National, ${esc(C.coverage || '')}: <span class="num">${f1(st.national.this_week)}</span>% ${esc(st.stage)}, against <span class="num">${f1(st.national.year_ago)}</span>% a year ago (${dShort(st.dates.year_ago)}) and a 5-year average of <span class="num">${f1(st.national.avg5)}</span>%.</p><details class="mod-brazil-more"><summary>By state</summary>${stateTable(st, true)}<p class="fine">CONAB Progresso de safra, % of area, week to ${dShort(st.dates.this_week)} (week before ${dShort(st.dates.prior_week)}, a year ago ${dShort(st.dates.year_ago)}).</p></details>` : NA(C.reason)}
            ${stale(Ag) ? `<p class="fine">AgRural ${chip(Ag.kind)}: ${gap(staleWhy(Ag, `survey to ${dShort(Ag.as_of)}`))}</p>` : Ag.state === 'ok' ? `<p class="fine">AgRural ${chip(Ag.kind)}: <span class="num">${f1(Ag.this_week)}</span>% of projected area by ${dShort(Ag.as_of)} (posted ${dShort(Ag.posted)}).</p>` : NA(Ag.reason)}
            <h3 class="mod-brazil-rh">ABIOVE soy complex balance ${A.state === 'ok' ? `${chip(A.kind)} ${chip(dShort(A.as_of))}` : ''}</h3>
            ${A.state === 'ok' ? `${abioveTable(A, ABI_ROWS, A.outlook_years.map(String))}<details class="mod-brazil-more"><summary>Full balance, every year</summary>${abioveTable(A, ABI_FULL, Object.keys(A.years))}<p class="fine">${tidy(A.note)} Million tonnes, from ABIOVE's 1,000 t.</p></details>` : NA(A.reason)}
            ${anecBlock(B.anec)}
            <details class="mod-brazil-more mod-brazil-src"><summary>Sources and retrieval</summary><ul>${sources()}</ul></details>`;
        }
      } catch (e) {
        sec.innerHTML = `<h3>Brazil origin detail</h3>${NA(`could not render (${e.message})`)}`;
        console.error('mod brazil room:', e);
      }
      body.append(sec);
    }
    MW.on('room', onRoom);
    if (MW.room) onRoom(MW.room); // a room opened from the URL before this mod finished loading
  },
});
