/* Mirror World mod: chinaimport. Owned by the "chinaimport" tab. Renders only into #mod-chinaimport
   and appends .mod-chinaimport-room to the China room. Contract: mods/README.md.
   Data: data/chinaimport.json, written by mods/export_chinaimport.py (feedtrade CFR premiums and port
   distribution, 10jqka port spot, 100ppi cross-check, GACC preliminary imports, USDA FAS flash sales).
   Nothing here converts a unit: USD/MT figures come from the exporter (repo to_usd_per_mt + align_fx). */
(window.MW_MODS = window.MW_MODS || []).push({
  name: 'chinaimport',
  async init(MW) {
    const el = document.getElementById('mod-chinaimport');
    if (!el) return;
    const { esc, tidy, dShort, dLong, monthName, f0, f1, ok, usd, chip, age, signed } = MW.h;
    const mt = v => (v / 100).toLocaleString("en-GB", { minimumFractionDigits: 2, maximumFractionDigits: 2 }); // GACC quotes 10,000 t; shown as million tonnes
    const head = '<h3 id="mod-chinaimport-h">Is the buyer pulling?</h3>';
    let C;
    try { C = await MW.json('chinaimport'); } catch (e) {
      el.innerHTML = `<section class="mod-chinaimport-sec">${head}<p class="reason">n/a: the China import edition did not load (${esc(e.message)}).</p></section>`;
      MW.remeasure(); return;
    }
    if (C.state !== 'ok') {
      el.innerHTML = `<section class="mod-chinaimport-sec">${head}<p class="reason">n/a: ${tidy(C.reason)}</p></section>`;
      MW.remeasure(); return;
    }

    const K = C.kinds, P = C.premiums, S = C.port_spot, G = C.gacc, F = C.flash, X = C.cross_check, R = C.crush, DI = C.distribution;
    const isOk = b => b && b.state === 'ok';
    const NA = b => `<p class="reason">n/a: ${tidy(b ? b.reason : 'no data in this edition')}</p>`;
    const asof = (d, days, budget = 4) => `${chip(dShort(d))}${age(days, budget)}`;
    const mon = ym => monthName(`${ym}-01`);
    const n = (v, u) => `<span class="num">${v}</span><span class="unit">${u}</span>`;
    const gap = why => `<span class="withheld"><b>n/a</b>${why ? ` <span class="fine">(${tidy(why)})</span>` : ''}</span>`;
    const premUsd = r => r.cents_bu_lo === r.cents_bu_hi ? usd(r.usd_mt_lo) : `${n(`${f1(r.usd_mt_lo)} to ${f1(r.usd_mt_hi)}`, 'USD/MT')}`;
    const cny = leg => n(f0(leg.cny_t), 'CNY/t');
    // Table cells carry the bare number; the column head names the unit.
    const bare = (lo, hi, f) => `<span class="num">${lo === hi ? f(lo) : `${f(lo)} to ${f(hi)}`}</span>`;
    const bareUsd = leg => ok(leg.usd_mt) ? `<span class="num">${f1(leg.usd_mt)}</span>${fxNote(leg)}` : `<span class="withheld"><b>n/a</b> <span class="fine">(${tidy(leg.why_usd)})</span></span>`;
    const fxNote = leg => leg.fx && leg.fx.observed_on && leg.fx.observed_on !== leg.date ? ` <span class="fine">(FX of ${dShort(leg.fx.observed_on)})</span>` : '';
    const legUsd = leg => ok(leg.usd_mt) ? `${usd(leg.usd_mt)}${fxNote(leg)}` : `<span class="withheld"><b>n/a</b> <span class="fine">(${tidy(leg.why_usd)})</span></span>`;
    const tonnes = t => n(f0(t), 't');
    const NOPUB = 'not published by GACC: the table prints "-"';
    const gq = (v, why = NOPUB) => ok(v) ? n(mt(v), 'Mt') : gap(why);
    // A port spot level the source has not changed for more sessions than this is withheld as a possibly stale quote.
    const STALE_SESSIONS = 10;
    const beanStale = isOk(S) && S.bean.last_change && ok(S.bean.unchanged_sessions) && S.bean.unchanged_sessions > STALE_SESSIONS;
    const staleWhy = () => `unchanged since ${dShort(S.bean.last_change.date)} (${S.bean.unchanged_sessions} sessions), may be a stale quote`;
    const foldR = (sum, body) => `<details class="mod-chinaimport-more"><summary>${sum}</summary>${body}</details>`;

    // ── the one idea ───────────────────────────────────────────────────────────
    // The premium that moved most inside its current shipment month, beside China's flash buying.
    const movers = isOk(P) ? P.rows.filter(r => r.run && ok(r.run.chg_cents_bu)).sort((a, b) => Math.abs(b.run.chg_cents_bu) - Math.abs(a.run.chg_cents_bu)) : [];
    const lead = movers[0];
    const FROM = { us_gulf: 'the US Gulf', us_west: 'the US West Coast', brazil: 'Brazil', argentina: 'Argentina' };
    const premLine = !isOk(P) ? `China CFR premiums are n/a: ${tidy(P && P.reason)}.`
      : lead && lead.run.chg_cents_bu !== 0
        ? `The CFR premium for soybeans from ${esc(FROM[lead.origin] || lead.origin_label)} to China, ${mon(lead.ship_month)} shipment, ${lead.run.chg_cents_bu < 0 ? 'fell' : 'rose'} <b class="num">${f0(Math.abs(lead.run.chg_cents_bu))} ¢/bu</b> from ${dShort(lead.run.since)} to <b class="num">${lead.cents_bu_lo === lead.cents_bu_hi ? f0(lead.cents_bu_lo) : `${f0(lead.cents_bu_lo)} to ${f0(lead.cents_bu_hi)}`} ¢/bu</b> over CBOT on ${dShort(P.as_of)}.`
        : lead ? `China CFR premiums held over the sessions quoted for each current shipment month (to ${dShort(P.as_of)}).`
        : `China CFR premium changes are n/a: every origin is quoted as a range (${dShort(P.as_of)}).`;
    // Days after the FAS listing snapshot are not checked (#754): never read as days without a flash.
    const unchecked = isOk(F) ? F.days.filter(d => d.checked === false) : [];
    const span = !unchecked.length ? 'over the last 10 business days'
      : F.checked_through ? `from ${dShort(F.window[0])} to ${dShort(F.checked_through)}` : 'in the days read';
    const uncheckedNote = unchecked.length ? ` ${unchecked.map(d => dShort(d.date)).join(', ')} not checked: ${tidy(unchecked[unchecked.length - 1].not_checked)}.` : '';
    const flashLine = !isOk(F) ? '' : F.totals.china_count
      ? ` US flash sales to China: <b class="num">${f0(F.totals.china_t)} t</b> in ${F.totals.china_count} ${F.totals.china_count === 1 ? 'sale' : 'sales'} ${span}${F.totals.unknown_t ? `, plus <b class="num">${f0(F.totals.unknown_t)} t</b> to unknown destinations` : ''}.${uncheckedNote}`
      : F.checked_through || !unchecked.length ? ` No US flash sale to China ${span}.${uncheckedNote}` : ` US flash sales to China:${uncheckedNote}`;

    const brz = isOk(P) ? (P.rows.find(r => r.origin === 'brazil') || P.rows[0]) : null;
    const gulf = isOk(P) ? (P.rows.find(r => r.origin === 'us_gulf') || P.rows[0]) : null;
    const figs = `<dl class="mod-chinaimport-figs">
      <div class="mod-chinaimport-fig">
        <dt>CFR premium, ${brz ? `${esc(brz.origin_label)}, ${mon(brz.ship_month)}` : 'n/a'}</dt>
        <dd>${brz ? `<span class="big">${f0(brz.cents_bu_lo)}${brz.cents_bu_hi !== brz.cents_bu_lo ? ` to ${f0(brz.cents_bu_hi)}` : ''}<span class="unit">¢/bu</span></span>` : NA(P)}</dd>
        <dd class="fine">${brz ? `${premUsd(brz)}` : ''}</dd>
        <dd class="mod-chinaimport-chips">${brz ? `${chip(K.physical)} ${asof(P.as_of, P.age_days)}` : ''}</dd>
      </div>
      <div class="mod-chinaimport-fig">
        <dt>US flash sales to China, 10 business days</dt>
        <dd>${isOk(F) ? `<span class="big">${f0(F.totals.china_t)}<span class="unit">t</span></span>` : NA(F)}</dd>
        <dd class="fine">${isOk(F) ? `${F.totals.china_count} of ${F.totals.count} soybean flashes${unchecked.length ? `; ${unchecked.length} ${unchecked.length === 1 ? 'day' : 'days'} not checked` : ''}` : ''}</dd>
        <dd class="mod-chinaimport-chips">${isOk(F) ? `${chip(K.flash)} ${chip(`${dShort(F.window[0])} to ${dShort(F.window[1])}`)}` : ''}</dd>
      </div>
      <div class="mod-chinaimport-fig">
        <dt>China soybean imports, ${isOk(G) ? mon(G.latest.month) : 'n/a'}</dt>
        <dd>${isOk(G) ? (ok(G.latest.qty) ? `<span class="big">${mt(G.latest.qty)}<span class="unit">Mt</span></span>` : gq(null)) : NA(G)}</dd>
        <dd class="fine">${isOk(G) ? `Jan to ${mon(G.latest.month).slice(0, 3)} ${signedPct(G.latest.ytd_yoy_qty_pct)} y/y` : ''}</dd>
        <dd class="mod-chinaimport-chips">${isOk(G) ? `${chip(K.customs)} ${G.latest.posted ? chip(`posted ${dShort(G.latest.posted.replace(/\//g, '-'))}`) : ''}` : ''}</dd>
      </div>
    </dl>`;
    function signedPct(v) { return ok(v) ? signed(v, '%') : gap(NOPUB); }

    // ── detail blocks (shared by the stop and the room) ───────────────────────
    function premiumTable() {
      if (!isOk(P)) return NA(P);
      return `<div class="tablewrap"><table class="mod-chinaimport-t"><thead><tr><th>Origin</th><th>Ship</th><th class="r">¢/bu</th><th class="r">USD/MT</th><th class="r">Change</th></tr></thead><tbody>
        ${P.rows.map(r => `<tr><td>${esc(r.origin_label)}</td><td>${mon(r.ship_month)}</td><td class="r">${bare(r.cents_bu_lo, r.cents_bu_hi, f0)}</td><td class="r">${bare(r.usd_mt_lo, r.usd_mt_hi, f1)}</td>
          <td class="r">${ok(r.run && r.run.chg_cents_bu) ? `${signed(r.run.chg_cents_bu)}<span class="fine mod-chinaimport-since">since ${dShort(r.run.since)}${r.run.earlier_cut ? ', first session read' : ''}</span>` : gap('range quote')}</td></tr>`).join('')}
      </tbody></table></div>
      <p class="fine">US cents per bushel over CBOT, as quoted for delivery at a China port (CFR), ${dLong(P.as_of)}${P.updated_local ? `, updated ${esc(P.updated_local)} Beijing` : ''}. ${chip(K.physical)} USD/MT is the same premium through the repo's soybean bushel factor. Change counts only sessions quoting the same shipment month (${P.sessions} sessions read). ${P.rows.some(r => r.origin === 'argentina') ? '' : 'No Argentina quote is published.'}</p>`;
    }
    function portBlock() {
      if (!isOk(S)) return NA(S);
      const z = S.zhangjiagang.legs, b = S.bean;
      const legRow = (label, leg, why) => why
        ? `<tr><td>${label}</td><td class="r" colspan="2"><span class="withheld"><b>n/a</b> <span class="fine">(${tidy(why)})</span></span></td><td class="fine">${dShort(leg.date)}</td></tr>`
        : `<tr><td>${label}</td><td class="r"><span class="num">${f0(leg.cny_t)}</span></td><td class="r">${bareUsd(leg)}</td><td class="fine">${dShort(leg.date)}</td></tr>`;
      return `<p class="fine">${chip(K.physical)} ${asof(S.as_of, S.age_days)} 10jqka, iFinD data</p><div class="tablewrap"><table class="mod-chinaimport-t"><thead><tr><th>Zhangjiagang</th><th class="r">CNY/t</th><th class="r">USD/MT</th><th>Date</th></tr></thead><tbody>
          ${legRow('Imported soybeans', z.bean, beanStale ? staleWhy() : null)}${legRow('Soybean meal', z.meal)}${legRow('Soybean oil, first grade', z.oil)}
        </tbody></table></div>
        ${b.last_change && !beanStale ? `<p class="fine">The imported-bean level moves in steps: unchanged at <span class="num">${f0(b.cny_t)}</span> CNY/t since ${dShort(b.last_change.date)}${stepPhrase(b.last_change)}. USD/MT at the ${esc(S.bean.fx.pair)} close of ${dShort(S.bean.fx.observed_on)}.</p>` : ''}
        <p class="reason">No crush margin: ${tidy(R ? R.reason : 'n/a')}. ${R && R.legs_one_session ? `The three legs share one session, ${dShort(z.bean.date)}.` : 'The three legs do not share one session.'}</p>`;
    }
    // The verb comes from the stored step, never a fixed word.
    function stepPhrase(c) {
      if (!ok(c.from) || !ok(c.to)) return `, ${gap('the level before that step was not stored in this edition')}`;
      if (c.to === c.from) return `, when it was restated unchanged at <span class="num">${f0(c.from)}</span>`;
      return `, when it ${c.to > c.from ? 'rose' : 'fell'} from <span class="num">${f0(c.from)}</span>`;
    }
    function mealCities() {
      if (!isOk(S)) return '';
      const d = leg => ` <span class="fine">${dShort(leg.date)}</span>`;
      return `<p class="fine">Meal and oil by city ${chip(K.physical)} (10jqka, iFinD data)</p><dl class="facts mod-chinaimport-facts">${S.meal.map(m => `<dt>Meal, ${esc(m.place)}</dt><dd>${cny(m)} ${legUsd(m)}${d(m)}${ok(m.chg_cny_t) && m.chg_cny_t !== 0 ? ` <span class="fine">${signed(m.chg_cny_t)} d/d</span>` : ''}</dd>`).join('')}
        <dt>Meal, China average</dt><dd>${cny(S.national_meal)} ${legUsd(S.national_meal)}${d(S.national_meal)}</dd>
        ${S.oil.filter(o => o.place !== 'Zhangjiagang').map(o => `<dt>Oil, ${esc(o.place)}</dt><dd>${cny(o)} ${legUsd(o)}${d(o)}</dd>`).join('')}
      </dl>`;
    }
    function distribution() {
      if (!isOk(DI)) return NA(DI);
      return `<dl class="facts mod-chinaimport-facts">${DI.rows.map(r => `<dt>Imported beans, ${esc(r.port)}</dt><dd>${cny(r)} ${legUsd(r)}</dd>`).join('')}</dl>
        <p class="fine">Port distribution prices, delivered ${chip(K.physical)} ${asof(DI.as_of, DI.age_days)} (feedtrade). A second reporter at other ports: not compared with the Zhangjiagang level.</p>`;
    }
    function crossCheck() {
      if (!isOk(X)) return `<p class="fine">Cross-check: ${tidy(X ? X.reason : 'n/a')}.</p>`;
      const m = X.rows['豆粕'];
      return `<p class="fine">Cross-check ${chip(K.physical)} ${chip(dShort(X.date))}, 100ppi national spot: meal <span class="num">${f0(m.spot_cny_t)}</span> CNY/t${ok(X.meal_vs_10jqka_cny_t) ? `, ${X.meal_vs_10jqka_cny_t === 0 ? 'equal to' : `${f0(Math.abs(X.meal_vs_10jqka_cny_t))} CNY/t from`} the 10jqka China average` : ''}${X.rows['豆油'] ? `; oil <span class="num">${f0(X.rows['豆油'].spot_cny_t)}</span> CNY/t` : ''}.</p>`;
    }
    function flashList(full) {
      if (!isOk(F)) return NA(F);
      const rows = F.days.filter(d => full || (d.soy && d.soy.length)).map(d => {
        if (!d.announcements) return `<li class="mod-chinaimport-none"><span class="d">${dShort(d.date)}</span><span class="fine">not checked: ${tidy(d.not_checked)}</span></li>`;
        if (!d.soy.length) return `<li class="mod-chinaimport-none"><span class="d">${dShort(d.date)}</span><span class="fine">${d.announcements.length ? 'no soybean flash (other commodities)' : 'no flash published'}</span></li>`;
        return d.soy.map(s => `<li class="${s.flag ? `is-${s.flag}` : ''}"><span class="d">${dShort(d.date)}</span><span class="dest">${esc(s.destination.replace(/^unknown destinations$/i, 'Unknown'))}</span><span class="v">${tonnes(s.tonnes)}</span><span class="fine my">MY ${esc(s.marketing_year)}</span></li>`).join('');
      }).join('');
      return `<ul class="mod-chinaimport-flash">${rows}</ul>
        ${unchecked.length ? `<p class="reason">${uncheckedNote.trim()}</p>` : ''}
        ${F.missing_esr.length ? `<p class="reason">Not found in the FAS newsroom: ${esc(F.missing_esr.join(', '))}. Those days may be missing a sale.</p>` : ''}
        <p class="fine">Soybeans only, metric tons, ${dShort(F.window[0])} to ${dShort(F.window[1])}. China and unknown destinations are marked. ${esc(F.threshold_note)} ${esc(F.calendar_note)}${F.holidays_skipped && F.holidays_skipped.length ? ` Holidays skipped: ${F.holidays_skipped.map(dShort).join(', ')}.` : ''}</p>`;
    }
    function gaccBlock(full) {
      if (!isOk(G)) return NA(G);
      const L = G.latest;
      const facts = `<dl class="facts mod-chinaimport-facts">
        <dt>${mon(L.month)}</dt><dd>${gq(L.qty)} <span class="fine">${ok(L.value_usd_mn) ? `USD <span class="num">${f0(L.value_usd_mn)}</span> mn` : `value ${gap(NOPUB)}`}</span></dd>
        <dt>Jan to ${mon(L.month).slice(0, 3)}</dt><dd>${gq(L.ytd_qty)} <span class="fine">a year earlier ${ok(L.ytd_prev_qty) ? mt(L.ytd_prev_qty) : gap(NOPUB)}, ${signedPct(L.ytd_yoy_qty_pct)}</span></dd>
        <dt>Same month a year ago</dt><dd><span class="fine">n/a: ${tidy(G.monthly_yoy.reason)}</span></dd>
        <dt>Next release</dt><dd>${mon(G.next.month)} due ${esc(G.next.expected)}${G.posting_lag_days && G.posting_lag_days.length ? ` <span class="fine">(this year, ${Math.min(...G.posting_lag_days)} to ${Math.max(...G.posting_lag_days)} days after month end)</span>` : ''}</dd>
      </dl>`;
      return `${full ? gaccBars() : ''}${facts}<p class="fine">${chip(K.customs)} Posted ${esc(L.posted || 'n/a')}. ${esc(G.unit_note)}</p>`;
    }
    function gaccBars() {
      const ms = G.months.filter(m => ok(m.qty)); if (!ms.length) return '';
      const W = 360, H = 110, B = 18, T = 14, max = Math.max(...ms.map(m => m.qty)), bw = (W - 8) / ms.length;
      const bars = ms.map((m, i) => { const h = (H - B - T) * m.qty / max, x = 4 + i * bw; return `<rect class="${i === ms.length - 1 ? 'is-last' : ''}" x="${(x + 3).toFixed(1)}" y="${(H - B - h).toFixed(1)}" width="${(bw - 6).toFixed(1)}" height="${h.toFixed(1)}" rx="2"/><text class="ax" x="${(x + bw / 2).toFixed(1)}" y="${H - 5}" text-anchor="middle">${mon(m.month).slice(0, 3)}</text>${i === ms.length - 1 || m.qty === max ? `<text class="val" x="${(x + bw / 2).toFixed(1)}" y="${(H - B - h - 4).toFixed(1)}" text-anchor="middle">${mt(m.qty)}</text>` : ''}`; }).join('');
      return `<figure class="mod-chinaimport-bars"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="China soybean imports by month, million tonnes: ${ms.map(m => `${mon(m.month)} ${mt(m.qty)}`).join(', ')}.">${bars}</svg><figcaption class="fine">Monthly imports, million tonnes, ${mon(ms[0].month)} to ${mon(ms[ms.length - 1].month)}. January has no month link on the preliminary index, so it has no bar${ok(ms[0].ytd_qty) && ms[0].month.endsWith('-02') ? `; the Jan to Feb total is ${mt(ms[0].ytd_qty)} Mt` : ''}.</figcaption></figure>`;
    }
    function premiumSpark() {
      if (!isOk(P)) return '';
      const days = [...new Set(Object.values(P.series).flat().map(x => x.d))].sort();
      const all = Object.values(P.series).flat().flatMap(x => [x.lo, x.hi]);
      const W = 360, H = 120, L = 30, Rr = 96, T = 8, B = 18, lo = Math.min(...all), hi = Math.max(...all);
      const x = d => L + (W - L - Rr) * (days.length > 1 ? days.indexOf(d) / (days.length - 1) : 0.5);
      const y = v => T + (H - T - B) * (1 - (v - lo) / Math.max(1, hi - lo));
      // End labels, nudged apart so two close premiums never print on top of each other.
      const ends = P.rows.map(r => { const pts = P.series[r.origin] || [], last = pts[pts.length - 1]; return last ? { r, last, ly: y((last.lo + last.hi) / 2) + 3.5 } : null; }).filter(Boolean).sort((a, b) => a.ly - b.ly);
      ends.forEach((e, i) => { if (i && e.ly - ends[i - 1].ly < 12) e.ly = ends[i - 1].ly + 12; });
      const lines = P.rows.map(r => {
        const pts = P.series[r.origin] || []; let d = '', prevM = null;
        for (const p of pts) { d += `${prevM === p.ship_month ? 'L' : 'M'}${x(p.d).toFixed(1)},${y((p.lo + p.hi) / 2).toFixed(1)}`; prevM = p.ship_month; }
        const e = ends.find(e => e.r === r);
        return `<path class="ln ln-${esc(r.origin)}" d="${d}"/>${e ? `<text class="end" x="${(x(e.last.d) + 6).toFixed(1)}" y="${e.ly.toFixed(1)}">${esc(r.origin_label.replace(' ports', '').replace('US West Coast', 'US West'))} ${e.last.lo === e.last.hi ? f0(e.last.lo) : `${f0(e.last.lo)} to ${f0(e.last.hi)}`}</text>` : ''}`;
      }).join('');
      const ticks = [days[0], days[days.length - 1]].map((d, i) => `<text class="ax" x="${x(d)}" y="${H - 4}" text-anchor="${i ? 'end' : 'start'}">${dShort(d)}</text>`).join('');
      return `<figure class="mod-chinaimport-spark"><svg viewBox="0 0 ${W} ${H}" role="img" aria-label="CFR premiums to China, US cents per bushel, ${P.sessions} sessions to ${dShort(P.as_of)}. A break in a line is a new shipment month.">${ticks}<text class="ax" x="${L - 4}" y="${y(hi) + 3}" text-anchor="end">${f0(hi)}</text><text class="ax" x="${L - 4}" y="${y(lo) + 3}" text-anchor="end">${f0(lo)}</text>${lines}</svg>
        <figcaption class="fine">CFR premium, ¢/bu over CBOT, last ${P.sessions} sessions. A break in a line is a roll to the next shipment month, not a price move.</figcaption></figure>`;
    }
    const sources = () => `<p class="fine mod-chinaimport-src">Sources: ${[
      isOk(P) && `<a href="https://www.feedtrade.com.cn/" target="_blank" rel="noopener">feedtrade.com.cn</a> (CFR premiums, port distribution)`,
      isOk(S) && `<a href="https://fupage.10jqka.com.cn/" target="_blank" rel="noopener">10jqka, iFinD data</a> (port spot)`,
      isOk(X) && `<a href="${esc(X.url)}" target="_blank" rel="noopener">100ppi</a> (cross-check)`,
      isOk(G) && `<a href="${esc(G.source.url)}" target="_blank" rel="noopener">GACC preliminary release</a>`,
      isOk(F) && `<a href="${esc(F.source.url)}" target="_blank" rel="noopener">USDA FAS export sales announcements</a>`,
    ].filter(Boolean).join(', ')}. Fetched ${dShort(C.generated_at)}. ${esc(K.physical_caveat)}</p>`;

    // ── the stop: one headline, three figures, detail behind disclosures ──────
    el.innerHTML = `<section class="mod-chinaimport-sec" aria-labelledby="mod-chinaimport-h">
      ${head}
      <p class="mod-chinaimport-lede">${premLine}${flashLine}</p>
      ${figs}
      <details class="mod-chinaimport-more"><summary>CFR premiums by origin ${chip(K.physical)}</summary>${premiumTable()}</details>
      <details class="mod-chinaimport-more"><summary>Port bean, meal and oil ${isOk(S) ? chip(dShort(S.as_of)) : ''}</summary>${portBlock()}${crossCheck()}</details>
      <details class="mod-chinaimport-more"><summary>US flash sales, last 10 business days ${chip(K.flash)} ${isOk(F) ? chip(`to ${dShort(F.window[1])}`) : ''}</summary>${flashList(false)}</details>
      <details class="mod-chinaimport-more"><summary>China customs imports ${isOk(G) ? chip(mon(G.latest.month)) : ''}</summary>${gaccBlock(false)}</details>
      ${sources()}
    </section>`;
    el.querySelectorAll('details').forEach(d => d.addEventListener('toggle', () => MW.remeasure()));
    MW.remeasure();

    // ── the China room: the same figures in fuller form ───────────────────────
    const room = iso => {
      if (iso !== 'CN') return;
      const body = document.getElementById('room-body');
      if (!body || body.querySelector('.mod-chinaimport-room')) return;
      body.insertAdjacentHTML('beforeend', `<section class="mod-chinaimport-room" aria-label="China imports">
        <h3>Is the buyer pulling? ${chip(K.physical)} ${isOk(P) ? asof(P.as_of, P.age_days) : ''}</h3>
        <p class="mod-chinaimport-lede">${premLine}${flashLine}</p>
        <h4>CFR premiums</h4>${premiumTable()}
        ${isOk(P) ? foldR('Premiums, last sessions', premiumSpark()) : ''}
        ${foldR(`Port prices ${isOk(S) ? chip(dShort(S.as_of)) : ''}`, `${portBlock()}${mealCities()}${distribution()}${crossCheck()}`)}
        ${foldR(`US flash sales ${chip(K.flash)}`, flashList(true))}
        ${foldR(`China customs imports ${chip(K.customs)}`, gaccBlock(true))}
        ${foldR('Port stocks and weekly crush', `<p class="reason">n/a: ${tidy(C.port_stocks.reason)}</p><p class="reason">n/a: ${tidy(C.weekly_crush.reason)}</p>`)}
        ${sources()}
      </section>`);
    };
    MW.on('room', room);
    // A deep link (#country=CN) opens the room before this async init finishes: catch up once.
    if (MW.room === 'CN') room('CN');
  },
});
