/* Mirror World mod: pace. Owned by the "pace" tab. Renders only into #mod-pace.
   Contract: see mods/README.md. Data: data/pace.json, written by mods/export_pace.py from the repo's
   export-sales builders (market_drivers._committed_mt, assess_china_pace; export_sales.wasde_soy_export_forecast).
   Nothing here converts a unit: tonnes are shown as Mt by the same /1e6 scaling the core tide readout uses. */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'pace',
  async init(MW) {
    const el = document.getElementById('mod-pace');
    if (!el) return;
    const { esc, tidy, dShort, monthName, f0, f1, fx, ok, chip, age, kt: ktCore } = MW.h;
    let P;
    try { P = await MW.json('pace'); } catch (e) {
      el.innerHTML = `<section class="mod-pace-sec"><h3>US sales pace</h3><p class="reason">n/a: the pace edition did not load (${esc(e.message)}).</p></section>`;
      MW.remeasure(); return;
    }
    if (P.state !== 'ok') {
      el.innerHTML = `<section class="mod-pace-sec"><h3>US sales pace</h3><p class="reason">n/a: ${tidy(P.reason)}</p></section>`;
      MW.remeasure(); return;
    }

    const NA = why => `<span class="reason">n/a: ${tidy(why)}</span>`;
    // A missing figure prints n/a with the exporter's reason (`why`), never a bare blank.
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    const mt = (v, why) => ok(v) ? `<span class="num">${fx(v / 1e6, 2)}</span><span class="unit">Mt</span>` : gap(why);
    const kt = (v, why) => ok(v) ? ktCore(v) : gap(why);
    const pct = (v, why) => ok(v) ? `<span class="num">${f1(v)}</span><span class="unit">%</span>` : gap(why);
    const now = P.now, fc = P.forecast, ya = P.year_ago, cw = P.china_week, K = P.kinds;
    const yaOk = ya && ya.state === 'ok';
    const yfc = yaOk ? ya.forecast : null;
    const ageChip = age(P.age_days, P.age_budget_days);
    const wasdeMonth = r => (r && r.reference_period ? `${monthName(r.reference_period)} WASDE` : 'WASDE');

    // ── the one idea: committed share of USDA's estimate, this year vs the same week last year ──
    const fig = (label, w, f, note, cls = '') => `<div class="mod-pace-fig${cls}">
        <dt>${label}</dt>
        <dd>${ok(w.pct_of_forecast) ? `<span class="big">${f1(w.pct_of_forecast)}<span class="unit">%</span></span>` : NA(w.why.pct_of_forecast)}</dd>
        <dd class="fine">${mt(w.committed_mt, w.why.committed_mt)} committed of ${mt(f.value_mt, f.reason)}${note}</dd>
      </div>`;
    const head = `<dl class="mod-pace-figs">
        ${fig(`${esc(P.marketing_year)}, to ${dShort(P.week_ending)}`, now, fc, '')}
        ${yaOk ? fig(`${esc(ya.marketing_year)}, to ${dShort(ya.week_ending)}, vs final USDA figure`, ya, yfc, '', ' is-ya')
               : `<div class="mod-pace-fig"><dt>A year ago</dt><dd>${NA(ya ? ya.reason : 'no year-ago week stored')}</dd></div>`}
      </dl>`;

    // ── China's share of the book ──
    const shareRow = (label, share, part, whole) => {
      const yv = yaOk ? ya[share] : null;
      return `<dt>${label}</dt><dd>${pct(now[share], now.why[share])}<span class="fine mod-pace-sub">${mt(now[part], now.why[part])} of ${mt(now[whole], now.why[whole])}${ok(yv) ? ` · a year ago <span class="num">${f1(yv)}</span>%` : yaOk ? ` · a year ago ${gap(ya.why[share])}` : ''}</span></dd>`;
    };
    const china = now.china_reported
      ? `<dl class="facts mod-pace-facts">
          ${shareRow('China, of commitments', 'china_share_committed_pct', 'china_committed_mt', 'committed_mt')}
          ${shareRow('China, of outstanding', 'china_share_outstanding_pct', 'china_outstanding_mt', 'outstanding_mt')}
        </dl>`
      : `<p class="reason">n/a: no China row in the week to ${dShort(P.week_ending)}.</p>`;

    // ── China's latest week vs its trailing mean: the repo's pace rule, reason as written ──
    let weekly;
    if (!cw || cw.state !== 'ok') weekly = `<p class="reason">n/a: ${tidy(cw ? cw.reason : 'no China weekly figure')}</p>`;
    else {
      const r = cw.rule;
      const verdict = r.passed === true ? chip('rule passed', 'chip--ok') : r.passed === false ? chip('rule not met') : chip('withheld', 'chip--warn');
      weekly = `<dl class="facts mod-pace-facts">
          <dt>Net sales, week to ${dShort(cw.week_ending)}</dt><dd>${kt(cw.net_sales_mt)}${ok(cw.multiple) ? ` <span class="fine">= <span class="num">${f1(cw.multiple)}</span>× the mean</span>` : cw.why.multiple ? ` ${gap(cw.why.multiple)}` : ''}</dd>
          <dt>Mean of the ${cw.trailing_weeks} weeks before</dt><dd>${kt(cw.trailing_mean_mt, cw.why.trailing_mean_mt)} <span class="fine">${cw.prior.length ? `${dShort(cw.prior[0].w)} to ${dShort(cw.prior[cw.prior.length - 1].w)}` : ''}</span></dd>
        </dl>
        <p class="fine mod-pace-rule">Pace rule ${verdict}: "strong" needs this week above ${fx(r.strong_multiple, 1)}× the trailing ${r.lookback_weeks}-week mean and commitments at or ahead of the year-ago share of the USDA forecast.</p>
        <p class="reason mod-pace-why">${tidy(r.reason)}</p>`;
    }

    el.innerHTML = `<section class="mod-pace-sec" aria-labelledby="mod-pace-h">
      <h3 id="mod-pace-h">US sales pace ${chip(K.sales)} ${ageChip}</h3>
      <p class="mod-pace-lede">${ok(now.committed_mt) ? `US soybean commitments stand at <b class="num">${fx(now.committed_mt / 1e6, 2)} Mt</b>${ok(now.pct_of_forecast) ? `, <b class="num">${f1(now.pct_of_forecast)}%</b> of USDA's ${esc(P.marketing_year)} export estimate` : ''}.${yaOk && ok(ya.committed_mt) ? ` At this point last year they were <b class="num">${fx(ya.committed_mt / 1e6, 2)} Mt</b>.` : ''}` : `US soybean commitments for the week to ${dShort(P.week_ending)} are ${NA(now.why.committed_mt)}`}${cw && cw.state === 'ok' && ok(cw.multiple) ? ` China's net purchases in the latest week were <b class="num">${f1(cw.multiple)}×</b> its ${cw.trailing_weeks}-week mean.` : ''}</p>
      ${head}
      ${chart()}
      <h3>China in the book</h3>${china}
      <h3>China this week</h3>${weekly}
      <p class="fine mod-pace-src">Commitments are accumulated exports plus outstanding sales, all destinations, metric tons (USDA FAS Export Sales, week to ${dShort(P.week_ending)}). Each year's share is measured against its latest stored USDA estimate, the ${wasdeMonth(fc)} ${chip(K.forecast)}: ${ok(fc.raw_value) ? `<span class="num">${f0(fc.raw_value)}</span> million bushels` : 'n/a'} for ${esc(fc.marketing_year)}${yfc ? `; ${ok(yfc.raw_value) ? `<span class="num">${f0(yfc.raw_value)}</span> million bushels` : 'n/a'} for ${esc(yfc.marketing_year)}${yfc.reference_period !== fc.reference_period ? ` (${wasdeMonth(yfc)})` : ''}` : ''}. The year-ago share is against that final figure, not the forecast USDA held then, so the two shares are not comparable. Marketing year starts 1 Sep.</p>
    </section>`;
    MW.remeasure();

    // ── pace line: % of each year's estimate by days since 1 Sep. SVG, no library. ──
    function chart() {
      const S = P.series; if (!S || !S.this) return '';
      const W = MW.narrow ? 320 : 400, H = MW.narrow ? 120 : 132, L = 30, R = 44, T = 10, B = 22;
      const all = [...S.this.points, ...(S.last ? S.last.points : [])].map(p => p.pct).filter(ok);
      if (!all.length) return `<p class="reason">n/a: no week has both commitments and a USDA estimate.</p>`;
      const yMax = Math.max(100, Math.ceil(Math.max(...all) / 10) * 10);
      const x = d => L + (W - L - R) * Math.min(1, d / 364);
      const y = v => T + (H - T - B) * (1 - v / yMax);
      const path = pts => {
        let d = '', prev = null;
        for (const p of pts) {
          if (!ok(p.pct)) { prev = null; continue; }
          d += `${prev === null || p.day - prev > 8 ? 'M' : 'L'}${x(p.day).toFixed(1)},${y(p.pct).toFixed(1)}`;
          prev = p.day;
        }
        return d;
      };
      const lastPt = arr => [...arr].reverse().find(p => ok(p.pct));
      const tp = lastPt(S.this.points);
      const yp = yaOk && S.last ? S.last.points.find(p => p.w === ya.week_ending && ok(p.pct)) : null;
      const months = [['Sep', 0], ['Dec', 91], ['Mar', 181], ['Jun', 273]];
      const grid = [0, 50, 100].filter(v => v <= yMax).map(v => `<line class="mod-pace-grid${v === 100 ? ' is-100' : ''}" x1="${L}" x2="${W - R}" y1="${y(v)}" y2="${y(v)}"/><text class="mod-pace-ax" x="${L - 5}" y="${y(v) + 3.5}" text-anchor="end">${v}%</text>`).join('');
      const ticks = months.map(([m, d]) => `<text class="mod-pace-ax" x="${x(d)}" y="${H - 6}" text-anchor="${d ? 'middle' : 'start'}">${m}</text>`).join('');
      const label = `Commitments as a percent of each marketing year's latest USDA export estimate. ${esc(S.this.marketing_year)}: ${tp ? `${f1(tp.pct)}% in the week to ${dShort(tp.w)}` : 'n/a'}. ${S.last ? `${esc(S.last.marketing_year)}: ${yp ? `${f1(yp.pct)}% in the week to ${dShort(yp.w)}` : 'n/a at the same week'}, ending the year at ${lastPt(S.last.points) ? f1(lastPt(S.last.points).pct) : 'n/a'}%.` : ''}`;
      return `<figure class="mod-pace-chart">
        <svg viewBox="0 0 ${W} ${H}" role="img" aria-label="${label}">
          ${grid}${ticks}
          ${S.last ? `<path class="mod-pace-last" d="${path(S.last.points)}"/>` : ''}
          <path class="mod-pace-this" d="${path(S.this.points)}"/>
          ${yp ? `<circle class="mod-pace-dot-last" cx="${x(yp.day)}" cy="${y(yp.pct)}" r="3"/>` : ''}
          ${tp ? `<circle class="mod-pace-dot" cx="${x(tp.day)}" cy="${y(tp.pct)}" r="3.5"/><text class="mod-pace-end" x="${x(tp.day) + 7}" y="${y(tp.pct) + 4}">${f1(tp.pct)}%</text>` : ''}
        </svg>
        <figcaption class="mod-pace-key"><span class="k-this">${esc(S.this.marketing_year)}</span><span class="k-last">${S.last ? esc(S.last.marketing_year) : ''}</span><span>% of each year's latest USDA estimate, by week</span></figcaption>
      </figure>`;
    }
  },
});
